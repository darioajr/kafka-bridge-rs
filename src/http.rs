//! The HTTP API: routing, request validation and one handler per operation of the contract.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, FromRequestParts, Path, Query, Request, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{MethodFilter, MethodRouter, on};
use axum::serve::{IncomingStream, Listener};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OnceCell, Semaphore};
use uuid::Uuid;

use crate::admin::{self, Admin};
use crate::config::{Config, ProducerMode, Props};
use crate::consumer::{Consumer, Failure, Instance, Partition};
use crate::jmx_exporter::Exporter;
use crate::json;
use crate::kafka_metrics::{Format as MetricsFormat, Naming};
use crate::metrics::Metrics;
use crate::producer::Producer;
use crate::records::{self, Format, KAFKA_JSON};
use crate::schema::{self, SchemaId, Schemas};
use crate::telemetry::RequestSpan;
use crate::tls::TlsListener;

const OPENAPI: &str = include_str!("../resources/openapi.json");
const JSON: &str = "application/json";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Send,
    SendToPartition,
    CreateConsumer,
    DeleteConsumer,
    Subscribe,
    Unsubscribe,
    ListSubscriptions,
    ListTopics,
    GetTopic,
    CreateTopic,
    ListPartitions,
    GetPartition,
    GetOffsets,
    Assign,
    Poll,
    Commit,
    Seek,
    SeekToBeginning,
    SeekToEnd,
    Healthy,
    Ready,
    Openapi,
    Info,
    Metrics,
}

/// Operations of the contract. Both servers know all of them and answer 501 to those of the other one.
const OPERATIONS: &[(&str, MethodFilter, Op)] = &[
    ("/consumers/{groupid}", MethodFilter::POST, Op::CreateConsumer),
    ("/consumers/{groupid}/instances/{name}", MethodFilter::DELETE, Op::DeleteConsumer),
    ("/consumers/{groupid}/instances/{name}/subscription", MethodFilter::POST, Op::Subscribe),
    ("/consumers/{groupid}/instances/{name}/subscription", MethodFilter::DELETE, Op::Unsubscribe),
    ("/consumers/{groupid}/instances/{name}/subscription", MethodFilter::GET, Op::ListSubscriptions),
    ("/consumers/{groupid}/instances/{name}/assignments", MethodFilter::POST, Op::Assign),
    ("/consumers/{groupid}/instances/{name}/records", MethodFilter::GET, Op::Poll),
    ("/consumers/{groupid}/instances/{name}/offsets", MethodFilter::POST, Op::Commit),
    ("/consumers/{groupid}/instances/{name}/positions", MethodFilter::POST, Op::Seek),
    ("/consumers/{groupid}/instances/{name}/positions/beginning", MethodFilter::POST, Op::SeekToBeginning),
    ("/consumers/{groupid}/instances/{name}/positions/end", MethodFilter::POST, Op::SeekToEnd),
    ("/topics", MethodFilter::GET, Op::ListTopics),
    ("/topics/{topicname}", MethodFilter::GET, Op::GetTopic),
    ("/topics/{topicname}", MethodFilter::POST, Op::Send),
    ("/topics/{topicname}/partitions", MethodFilter::GET, Op::ListPartitions),
    ("/topics/{topicname}/partitions/{partitionid}", MethodFilter::GET, Op::GetPartition),
    ("/topics/{topicname}/partitions/{partitionid}", MethodFilter::POST, Op::SendToPartition),
    ("/topics/{topicname}/partitions/{partitionid}/offsets", MethodFilter::GET, Op::GetOffsets),
    ("/admin/topics", MethodFilter::POST, Op::CreateTopic),
    ("/openapi", MethodFilter::GET, Op::Openapi),
    ("/openapi/v3", MethodFilter::GET, Op::Openapi),
    ("/", MethodFilter::GET, Op::Info),
    ("/healthy", MethodFilter::GET, Op::Healthy),
    ("/ready", MethodFilter::GET, Op::Ready),
    ("/metrics", MethodFilter::GET, Op::Metrics),
];

impl Op {
    fn is_management(self) -> bool {
        matches!(self, Op::Healthy | Op::Ready | Op::Metrics)
    }

    /// Name of the operation in the log lines of the Java bridge.
    fn java_name(self) -> &'static str {
        match self {
            Op::Send => "SEND",
            Op::SendToPartition => "SEND_TO_PARTITION",
            Op::CreateConsumer => "CREATE_CONSUMER",
            Op::DeleteConsumer => "DELETE_CONSUMER",
            Op::Subscribe => "SUBSCRIBE",
            Op::Unsubscribe => "UNSUBSCRIBE",
            Op::ListSubscriptions => "LIST_SUBSCRIPTIONS",
            Op::ListTopics => "LIST_TOPICS",
            Op::GetTopic => "GET_TOPIC",
            Op::CreateTopic => "CREATE_TOPIC",
            Op::ListPartitions => "LIST_PARTITIONS",
            Op::GetPartition => "GET_PARTITION",
            Op::GetOffsets => "GET_OFFSETS",
            Op::Assign => "ASSIGN",
            Op::Poll => "POLL",
            Op::Commit => "COMMIT",
            Op::Seek => "SEEK",
            Op::SeekToBeginning => "SEEK_TO_BEGINNING",
            Op::SeekToEnd => "SEEK_TO_END",
            Op::Healthy => "HEALTHY",
            Op::Ready => "READY",
            Op::Openapi => "OPENAPI",
            Op::Info => "INFO",
            Op::Metrics => "METRICS",
        }
    }
}

/// Logs on the logger of an operation, `http.openapi.operation.<operationId>`, as the Java bridge does: its level
/// can be set per operation. Tracing needs the target at compile time, hence one arm per operation.
macro_rules! op_log {
    ($level:ident, $op:expr, $($arg:tt)+) => {
        match $op {
            Op::Send => tracing::$level!(target: "http.openapi.operation.send", $($arg)+),
            Op::SendToPartition => tracing::$level!(target: "http.openapi.operation.sendToPartition", $($arg)+),
            Op::CreateConsumer => tracing::$level!(target: "http.openapi.operation.createConsumer", $($arg)+),
            Op::DeleteConsumer => tracing::$level!(target: "http.openapi.operation.deleteConsumer", $($arg)+),
            Op::Subscribe => tracing::$level!(target: "http.openapi.operation.subscribe", $($arg)+),
            Op::Unsubscribe => tracing::$level!(target: "http.openapi.operation.unsubscribe", $($arg)+),
            Op::ListSubscriptions => tracing::$level!(target: "http.openapi.operation.listSubscriptions", $($arg)+),
            Op::ListTopics => tracing::$level!(target: "http.openapi.operation.listTopics", $($arg)+),
            Op::GetTopic => tracing::$level!(target: "http.openapi.operation.getTopic", $($arg)+),
            Op::CreateTopic => tracing::$level!(target: "http.openapi.operation.createTopic", $($arg)+),
            Op::ListPartitions => tracing::$level!(target: "http.openapi.operation.listPartitions", $($arg)+),
            Op::GetPartition => tracing::$level!(target: "http.openapi.operation.getPartition", $($arg)+),
            Op::GetOffsets => tracing::$level!(target: "http.openapi.operation.getOffsets", $($arg)+),
            Op::Assign => tracing::$level!(target: "http.openapi.operation.assign", $($arg)+),
            Op::Poll => tracing::$level!(target: "http.openapi.operation.poll", $($arg)+),
            Op::Commit => tracing::$level!(target: "http.openapi.operation.commit", $($arg)+),
            Op::Seek => tracing::$level!(target: "http.openapi.operation.seek", $($arg)+),
            Op::SeekToBeginning => tracing::$level!(target: "http.openapi.operation.seekToBeginning", $($arg)+),
            Op::SeekToEnd => tracing::$level!(target: "http.openapi.operation.seekToEnd", $($arg)+),
            Op::Healthy => tracing::$level!(target: "http.openapi.operation.healthy", $($arg)+),
            Op::Ready => tracing::$level!(target: "http.openapi.operation.ready", $($arg)+),
            Op::Openapi => tracing::$level!(target: "http.openapi.operation.openapi", $($arg)+),
            Op::Info => tracing::$level!(target: "http.openapi.operation.info", $($arg)+),
            Op::Metrics => tracing::$level!(target: "http.openapi.operation.metrics", $($arg)+),
        }
    };
}

struct BodyRule {
    schema: SchemaId,
    required: bool,
    content_types: &'static [&'static str],
}

struct Contract {
    schemas: Schemas,
    document: Value,
    records: SchemaId,
    records_to_partition: SchemaId,
    consumer: SchemaId,
    topics: SchemaId,
    partitions: SchemaId,
    offsets: SchemaId,
    new_topic: SchemaId,
}

impl Contract {
    fn load() -> Result<Self, String> {
        let document: Value = serde_json::from_str(OPENAPI).map_err(|e| e.to_string())?;
        let schemas = Schemas::from_openapi(&document)?;
        Ok(Contract {
            records: schemas.id("ProducerRecordList")?,
            records_to_partition: schemas.id("ProducerRecordToPartitionList")?,
            consumer: schemas.id("Consumer")?,
            topics: schemas.id("Topics")?,
            partitions: schemas.id("Partitions")?,
            offsets: schemas.id("OffsetCommitSeekList")?,
            new_topic: schemas.id("NewTopic")?,
            schemas,
            document,
        })
    }

    fn body_rule(&self, op: Op) -> Option<BodyRule> {
        const RECORDS: &[&str] = &[
            "application/vnd.kafka.json.v2+json",
            "application/vnd.kafka.binary.v2+json",
            "application/vnd.kafka.text.v2+json",
        ];
        let (schema, required, content_types): (_, _, &'static [&'static str]) = match op {
            Op::Send => (self.records, true, RECORDS),
            Op::SendToPartition => (self.records_to_partition, true, RECORDS),
            Op::CreateTopic => (self.new_topic, true, &RECORDS[..1]),
            Op::CreateConsumer => (self.consumer, false, &[KAFKA_JSON]),
            Op::Subscribe => (self.topics, true, &[KAFKA_JSON]),
            Op::Assign | Op::SeekToBeginning | Op::SeekToEnd => (self.partitions, true, &[KAFKA_JSON]),
            Op::Seek => (self.offsets, true, &[KAFKA_JSON]),
            Op::Commit => (self.offsets, false, &[KAFKA_JSON]),
            _ => return None,
        };
        Some(BodyRule { schema, required, content_types })
    }

    /// Checks parameters and body, in this order. Returns the parsed body, if any.
    fn validate(&self, op: Op, call: &Call) -> Result<Option<Value>, Response> {
        let integer = |v: Option<&String>, minimum| {
            v.map_or(Ok(()), |v| schema::check_parameter(v, "integer", minimum)).map_err(schema_error)
        };
        match op {
            Op::GetPartition | Op::SendToPartition | Op::GetOffsets => integer(call.path.get("partitionid"), Some(0))?,
            Op::Poll => {
                integer(call.query.get("timeout"), None)?;
                integer(call.query.get("max_bytes"), None)?;
            }
            _ => {}
        }
        if let (Op::Send | Op::SendToPartition, Some(v)) = (op, call.query.get("async")) {
            schema::check_parameter(v, "boolean", None).map_err(schema_error)?;
        }
        let Some(rule) = self.body_rule(op) else { return Ok(None) };
        if call.body.is_empty() {
            return match rule.required {
                true => Err(validation_error("The related request does not contain the required body.")),
                false => Ok(None),
            };
        }
        let content_type = call.header("content-type").map(|v| v.split(';').next().unwrap_or(v).trim());
        if !content_type.is_some_and(|c| rule.content_types.contains(&c)) {
            return Err(validation_error("The format of the request body is not supported"));
        }
        let value: Value =
            serde_json::from_slice(&call.body).map_err(|_| validation_error("The request body can't be decoded"))?;
        match self.schemas.validate(rule.schema, &value) {
            errors if errors.is_empty() => Ok(Some(value)),
            errors => Err(schema_errors(errors)),
        }
    }
}

/// A request with its pieces extracted.
struct Call {
    method: Method,
    uri: Uri,
    path: HashMap<String, String>,
    query: HashMap<String, String>,
    headers: HeaderMap,
    body: Bytes,
    connection: Connection,
}

impl Call {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    fn param(&self, name: &str) -> &str {
        self.path.get(name).map_or("", String::as_str)
    }

    fn partition(&self) -> Result<i32, Response> {
        self.param("partitionid")
            .parse()
            .map_err(|_| error(StatusCode::UNPROCESSABLE_ENTITY, "Specified partition is not a valid number"))
    }
}

/// State of an HTTP connection, shared by its requests and dropped when it closes.
#[derive(Clone)]
pub struct Connection {
    peer: SocketAddr,
    state: Arc<ConnectionState>,
}

#[derive(Default)]
struct ConnectionState {
    /// Used in `per-connection` producer mode only.
    producer: OnceCell<Arc<Producer>>,
    /// Open connections gauge, set by the first request.
    open: OnceLock<prometheus::IntGauge>,
}

impl Drop for ConnectionState {
    fn drop(&mut self) {
        if let Some(gauge) = self.open.get() {
            gauge.dec();
        }
        if let Some(producer) = self.producer.take() {
            // Delivers what asynchronous requests left queued.
            std::thread::spawn(move || producer.flush());
        }
    }
}

/// TCP listener that disables Nagle's algorithm. A type of its own, as axum reserves `Connected` for its listeners.
pub struct PlainListener(pub TcpListener);

impl Listener for PlainListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (TcpStream, SocketAddr) {
        let (stream, peer) = Listener::accept(&mut self.0).await;
        let _ = stream.set_nodelay(true);
        (stream, peer)
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

impl Connected<IncomingStream<'_, PlainListener>> for Connection {
    fn connect_info(stream: IncomingStream<'_, PlainListener>) -> Self {
        Connection { peer: *stream.remote_addr(), state: Arc::default() }
    }
}

impl Connected<IncomingStream<'_, TlsListener>> for Connection {
    fn connect_info(stream: IncomingStream<'_, TlsListener>) -> Self {
        Connection { peer: *stream.remote_addr(), state: Arc::default() }
    }
}

pub struct App {
    config: Config,
    contract: Contract,
    admin: Arc<Admin>,
    producer: Option<Arc<Producer>>,
    consumers: Mutex<HashMap<(String, String), Arc<Instance>>>,
    /// One permit per Kafka operation in progress.
    in_flight: Arc<Semaphore>,
    metrics: Option<Arc<Metrics>>,
    next_id: AtomicU32,
}

impl App {
    pub fn new(config: Config) -> Result<Self, String> {
        let metrics = match config.metrics {
            Some(format) => {
                let naming = match format {
                    MetricsFormat::Jmx => Naming::Jmx(jmx_exporter(config.metrics_config.as_deref())?),
                    MetricsFormat::Reporter => Naming::Reporter,
                };
                Some(Arc::new(Metrics::new(naming).map_err(|e| e.to_string())?))
            }
            None => None,
        };
        let producer = if config.producer_enabled && config.producer_mode == ProducerMode::Shared {
            Some(Arc::new(Producer::new(&config.kafka_producer, metrics.clone())?))
        } else {
            None
        };
        // Consumers are created on request: report configuration mistakes now.
        crate::kafka::client_config(crate::kafka::Role::Consumer, &config.kafka_consumer)?;
        Ok(App {
            contract: Contract::load()?,
            admin: Arc::new(Admin::new(&config.kafka_admin, metrics.as_deref())?),
            producer,
            consumers: Mutex::default(),
            in_flight: Arc::new(Semaphore::new(config.max_in_flight.min(Semaphore::MAX_PERMITS))),
            metrics,
            next_id: AtomicU32::new(1),
            config,
        })
    }

    fn consumers(&self) -> MutexGuard<'_, HashMap<(String, String), Arc<Instance>>> {
        self.consumers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn scheme(&self) -> &'static str {
        if self.config.tls.is_some() { "https" } else { "http" }
    }

    fn permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, Response> {
        self.in_flight.clone().try_acquire_owned().map_err(|_| {
            tracing::error!("Too many Kafka operations in progress, bridge is overloaded");
            if let Some(m) = &self.metrics {
                m.rejected.inc();
            }
            error(StatusCode::SERVICE_UNAVAILABLE, "Bridge is overloaded, please retry later")
        })
    }

    /// Closes consumers without requests for longer than the configured timeout. Never returns.
    pub async fn close_idle_consumers(self: Arc<Self>) {
        let Some(seconds) = self.config.consumer_timeout else { return std::future::pending().await };
        let timeout = Duration::from_secs(seconds);
        let mut ticks = tokio::time::interval((timeout / 2).max(Duration::from_millis(500)));
        loop {
            ticks.tick().await;
            let idle: Vec<Arc<Instance>> = self.consumers().values().filter(|c| c.idle() > timeout).cloned().collect();
            for c in idle {
                tracing::warn!("Deleting consumer {}/{} after inactivity timeout ({seconds}s).", c.group, c.name);
                self.remove_consumer(&c).await;
            }
        }
    }

    async fn remove_consumer(&self, instance: &Arc<Instance>) {
        let key = (instance.group.clone(), instance.name.clone());
        {
            let mut consumers = self.consumers();
            // The name may belong to a newer instance by now.
            if consumers.get(&key).is_some_and(|c| Arc::ptr_eq(c, instance)) {
                consumers.remove(&key);
                if let Some(m) = &self.metrics {
                    m.consumers.dec();
                }
            }
        }
        let consumer = instance.consumer.lock().await.take();
        if let Some(consumer) = consumer {
            let _ = tokio::task::spawn_blocking(move || consumer.close()).await;
        }
    }

    /// Commits and closes all consumers and delivers queued records.
    pub async fn shutdown(&self) {
        let instances: Vec<Arc<Instance>> = self.consumers().values().cloned().collect();
        let mut closing = tokio::task::JoinSet::new();
        for instance in instances {
            closing.spawn(async move {
                let consumer = instance.consumer.lock().await.take();
                let _ = tokio::task::spawn_blocking(move || consumer.map(Consumer::close)).await;
            });
        }
        while closing.join_next().await.is_some() {}
        if let Some(producer) = self.producer.clone() {
            let _ = tokio::task::spawn_blocking(move || producer.flush()).await;
        }
    }
}

/// Router of the API server, or of the management one.
pub fn router(app: Arc<App>, management: bool) -> Router {
    let mut paths: Vec<(&str, MethodRouter)> = Vec::new();
    for &(path, method, op) in OPERATIONS {
        let app = app.clone();
        let served = op.is_management() == management;
        let handler = move |request: Request| async move {
            // GET routes also receive HEAD requests, which are not part of the contract.
            if request.method() == Method::HEAD {
                empty(StatusCode::METHOD_NOT_ALLOWED)
            } else if served {
                serve(app, path, op, request).await
            } else {
                empty(StatusCode::NOT_IMPLEMENTED)
            }
        };
        match paths.iter_mut().find(|(p, _)| *p == path) {
            Some((_, routes)) => *routes = std::mem::take(routes).on(method, handler),
            None => paths.push((path, on(method, handler))),
        }
    }
    let mut router = Router::new();
    for (path, routes) in paths {
        if path != "/" {
            router = router.route(&format!("{path}/"), routes.clone());
        }
        router = router.route(path, routes);
    }
    let router = router.fallback(|| async { error(StatusCode::NOT_FOUND, "Not Found") });
    if app.config.cors.is_some() && !management {
        router.layer(middleware::from_fn_with_state(app, cors))
    } else {
        router
    }
}

async fn cors(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let Some(config) = &app.config.cors else { return next.run(request).await };
    let Some(origin) = request.headers().get(header::ORIGIN).cloned() else {
        let mut response = next.run(request).await;
        response.headers_mut().insert(header::VARY, HeaderValue::from_static("origin"));
        return response;
    };
    let allowed = match (&config.origin, origin.to_str()) {
        (None, _) => true,
        (Some(regex), Ok(o)) => regex.is_match(o).unwrap_or(false),
        _ => false,
    };
    if !allowed {
        return respond(StatusCode::FORBIDDEN, None, "CORS Rejected - Invalid origin");
    }
    let preflight =
        request.method() == Method::OPTIONS && request.headers().contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);
    let mut response = if preflight { empty(StatusCode::NO_CONTENT) } else { next.run(request).await };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(header::VARY, HeaderValue::from_static("origin"));
    if preflight {
        if let Ok(methods) = HeaderValue::from_str(&config.methods) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, methods);
        }
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static(
                "access-control-allow-origin,content-length,x-forwarded-proto,x-forwarded-host,origin,\
                 x-requested-with,content-type,access-control-allow-methods,accept",
            ),
        );
    }
    response
}

/// Logs, measures and validates a request around its handler.
async fn serve(app: Arc<App>, path: &'static str, op: Op, request: Request) -> Response {
    let started = Instant::now();
    let (mut parts, body) = request.into_parts();
    let Some(ConnectInfo(connection)) = parts.extensions.get::<ConnectInfo<Connection>>().cloned() else {
        return empty(StatusCode::INTERNAL_SERVER_ERROR);
    };
    if let Some(m) = &app.metrics {
        connection.state.open.get_or_init(|| {
            m.connections.inc();
            m.connections.clone()
        });
    }
    let params = Path::<HashMap<String, String>>::from_request_parts(&mut parts, &()).await;
    let query = Query::<HashMap<String, String>>::from_request_parts(&mut parts, &()).await;
    let (Ok(Path(params)), Ok(Query(query))) = (params, query) else {
        return error(StatusCode::BAD_REQUEST, "Bad Request");
    };
    let id = app.next_id.fetch_add(1, Ordering::Relaxed);
    let method = parts.method;
    let quiet = op.is_management();
    let active = app.metrics.as_ref().filter(|_| !quiet).map(|m| {
        let gauge = m.active_requests.with_label_values(&[method.as_str(), path]);
        gauge.inc();
        Decrement(gauge)
    });
    // The contract sets no limit on the body, neither does the Java bridge.
    let Ok(body) = axum::body::to_bytes(body, usize::MAX).await else {
        return error(StatusCode::BAD_REQUEST, "Bad Request");
    };
    let received = body.len();
    let call = Call { method, uri: parts.uri, path: params, query, headers: parts.headers, body, connection };

    let (peer, uri_path, name) = (call.connection.peer, call.uri.path(), op.java_name());
    let response = match app.contract.validate(op, &call) {
        Ok(body) => {
            op_log!(info, op, "[{id}] {name} Request: from {peer}, method = {}, path = {uri_path}", call.method);
            op_log!(debug, op, "[{id}] {name} Request: headers = {:?}", call.headers);
            let response = handle(&app, op, &call, body).await.unwrap_or_else(|response| response);
            let status = response.status();
            let reason = status.canonical_reason().unwrap_or_default();
            op_log!(info, op, "[{id}] {name} Response: statusCode = {}, message = {reason}", status.as_u16());
            op_log!(debug, op, "[{id}] {name} Response: headers = {:?}", response.headers());
            response
        }
        // The Java bridge rejects these before the operation, on the logger of the HTTP server.
        Err(response) => {
            tracing::error!("[{id}] Request: from {peer}, method = {}, path = {uri_path}", call.method);
            let message = response.extensions().get::<ErrorMessage>().map_or("", |m| m.0.as_str());
            tracing::error!("[{id}] Response: statusCode = {}, message = {message} ", response.status().as_u16());
            response
        }
    };

    drop(active);
    let status = response.status();
    if let (false, Some(m)) = (quiet, &app.metrics) {
        let sent = response.body().size_hint().exact().unwrap_or(0);
        m.request_done(call.method.as_str(), path, status.as_u16(), started.elapsed().as_secs_f64(), received, sent);
    }
    response
}

struct Decrement(prometheus::IntGauge);

impl Drop for Decrement {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// `Err` is an early answer, not necessarily a failure of the bridge.
type Answer = Result<Response, Response>;

async fn handle(app: &Arc<App>, op: Op, call: &Call, body: Option<Value>) -> Answer {
    match op {
        Op::Send => send(app, call, body, None).await,
        Op::SendToPartition => {
            let partition = call.partition()?;
            send(app, call, body, Some(partition)).await
        }
        Op::CreateConsumer => create_consumer(app, call, body).await,
        Op::DeleteConsumer => {
            let instance = find_consumer(app, call)?;
            app.remove_consumer(&instance).await;
            tracing::info!("Deleted consumer {} from group {}", instance.name, instance.group);
            Ok(empty(StatusCode::NO_CONTENT))
        }
        Op::Subscribe => consumer_call(app, call, move |c| c.subscribe(&body.unwrap_or_default())).await,
        Op::Unsubscribe => {
            consumer_call(app, call, |c| {
                c.unsubscribe();
                Ok(())
            })
            .await
        }
        Op::ListSubscriptions => {
            let assignment = with_consumer(app, call, |c| Ok(c.assignment())).await?;
            Ok(kafka_json(StatusCode::OK, &subscriptions(assignment)))
        }
        Op::Assign => {
            let partitions = partitions(body.as_ref())?;
            consumer_call(app, call, move |c| c.assign(partitions)).await
        }
        Op::Poll => poll(app, call).await,
        Op::Commit => {
            // An empty object commits the positions of the last poll, like no body at all.
            let offsets = match body.as_ref().filter(|b| b.as_object().is_some_and(|o| !o.is_empty())) {
                Some(body) => Some(offsets(body)?),
                None => None,
            };
            consumer_call(app, call, move |c| c.commit(offsets)).await
        }
        Op::Seek => {
            find_consumer(app, call)?;
            let offsets = offsets(&body.unwrap_or_default())?;
            consumer_call(app, call, move |c| c.seek(&offsets)).await
        }
        Op::SeekToBeginning | Op::SeekToEnd => {
            find_consumer(app, call)?;
            let partitions = partitions(body.as_ref())?;
            consumer_call(app, call, move |c| c.seek_to(&partitions, op == Op::SeekToEnd)).await
        }
        Op::ListTopics => {
            let topics = admin_call(app, |a| a.list_topics()).await?;
            Ok(kafka_json(StatusCode::OK, &topics))
        }
        Op::GetTopic => get_topic(app, call).await,
        Op::CreateTopic => create_topic(app, body.unwrap_or_default()).await,
        Op::ListPartitions => {
            let topic = call.param("topicname").to_owned();
            Ok(kafka_json(StatusCode::OK, &admin_call(app, move |a| a.partitions(&topic)).await?))
        }
        Op::GetPartition => {
            let (topic, partition) = (call.param("topicname").to_owned(), call.partition()?);
            let partitions = admin_call(app, move |a| a.partitions(&topic)).await?;
            match partitions.get(partition as usize) {
                Some(p) => Ok(kafka_json(StatusCode::OK, p)),
                None => Err(error(StatusCode::NOT_FOUND, "Specified partition does not exist.")),
            }
        }
        Op::GetOffsets => get_offsets(app, call).await,
        // Being able to answer is the whole check, as in the Java bridge.
        Op::Healthy | Op::Ready => Ok(empty(StatusCode::OK)),
        Op::Openapi => Ok(openapi(app, call)),
        Op::Info => {
            Ok(respond(StatusCode::OK, Some(JSON), json::to_vec(&json!({"bridge_version": env!("CARGO_PKG_VERSION")}))))
        }
        Op::Metrics => Ok(match &app.metrics {
            Some(m) => respond(StatusCode::OK, Some("text/plain; version=0.0.4; charset=utf-8"), m.scrape()),
            None => empty(StatusCode::NOT_FOUND),
        }),
    }
}

// ---- Producer ------------------------------------------------------------------------------------------------------

async fn send(app: &Arc<App>, call: &Call, body: Option<Value>, partition: Option<i32>) -> Answer {
    if !app.config.producer_enabled {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Producer is disabled in config. To enable producer update http.producer.enabled to true",
        ));
    }
    let operation = if partition.is_some() { "sendToPartition" } else { "send" };
    let span = RequestSpan::start(operation, call.method.as_str(), app.scheme(), &call.uri, &call.headers);
    let response = send_records(app, call, body, partition, &span).await.unwrap_or_else(|response| response);
    span.finish(response.status().as_u16());
    Ok(response)
}

async fn send_records(
    app: &Arc<App>,
    call: &Call,
    body: Option<Value>,
    partition: Option<i32>,
    span: &RequestSpan,
) -> Answer {
    // Validation accepts parameters such as "; charset=utf-8" here, but the Java bridge then fails on them.
    let format = call
        .header("content-type")
        .and_then(Format::from_content_type)
        .ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error"))?;
    let topic = call.param("topicname");
    let mut records = records::from_body(format, &body.unwrap_or_default(), partition)
        .map_err(|e| error(StatusCode::UNPROCESSABLE_ENTITY, &e))?;
    let producer = match &app.producer {
        Some(p) => p,
        None => call
            .connection
            .state
            .producer
            .get_or_try_init(|| async { Producer::new(&app.config.kafka_producer, app.metrics.clone()).map(Arc::new) })
            .await
            .map_err(|e: String| error(StatusCode::INTERNAL_SERVER_ERROR, &e))?,
    };
    // As the tracing interceptor of the Java client, when the record is handed to the producer.
    for record in &mut records {
        record.headers.extend(span.record_header(topic, producer.client_id()));
    }
    // Like the threads of the Java bridge, the permit covers queueing the records but not their delivery.
    let permit = app.permit()?;
    let outcomes = producer.send(topic, records).await;
    drop(permit);

    if call.query.get("async").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
        return Ok(empty(StatusCode::NO_CONTENT));
    }
    let outcomes = outcomes.await.map_err(|_| {
        error(StatusCode::INTERNAL_SERVER_ERROR, "The producer was closed before delivering the records")
    })?;
    let mut out = Vec::with_capacity(16 + outcomes.len() * 32);
    out.extend_from_slice(b"{\"offsets\":[");
    for (i, outcome) in outcomes.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        match outcome {
            Ok((partition, offset)) => {
                out.extend_from_slice(format!("{{\"partition\":{partition},\"offset\":{offset}}}").as_bytes());
            }
            Err((code, message)) => json::write(&mut out, &ErrorBody::new(*code, message)),
        }
    }
    out.extend_from_slice(b"]}");
    Ok(respond(StatusCode::OK, Some(KAFKA_JSON), out))
}

// ---- Consumers -----------------------------------------------------------------------------------------------------

fn find_consumer(app: &App, call: &Call) -> Result<Arc<Instance>, Response> {
    let key = (call.param("groupid").to_owned(), call.param("name").to_owned());
    let instance = app
        .consumers()
        .get(&key)
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "The specified consumer instance was not found."))?;
    instance.touch();
    Ok(instance)
}

/// Runs a blocking operation with exclusive access to the consumer of the request.
async fn with_consumer<T: Send + 'static>(
    app: &Arc<App>,
    call: &Call,
    operation: impl FnOnce(&mut Consumer) -> Result<T, Failure> + Send + 'static,
) -> Result<T, Response> {
    let instance = find_consumer(app, call)?;
    run(app, &instance, operation).await
}

async fn run<T: Send + 'static>(
    app: &Arc<App>,
    instance: &Instance,
    operation: impl FnOnce(&mut Consumer) -> Result<T, Failure> + Send + 'static,
) -> Result<T, Response> {
    let permit = app.permit()?;
    let mut consumer = instance.consumer.clone().lock_owned().await;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        match consumer.as_mut() {
            Some(c) => operation(c),
            None => Err((500, "This consumer has already been closed.".to_owned())),
        }
    })
    .await
    .unwrap_or_else(|e| {
        tracing::error!("Consumer operation failed: {e}");
        Err((500, "Internal Server Error".to_owned()))
    });
    result.map_err(|(code, message)| {
        error(StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), &message)
    })
}

async fn consumer_call(
    app: &Arc<App>,
    call: &Call,
    operation: impl FnOnce(&mut Consumer) -> Result<(), Failure> + Send + 'static,
) -> Answer {
    with_consumer(app, call, operation).await.map(|()| empty(StatusCode::NO_CONTENT))
}

async fn create_consumer(app: &Arc<App>, call: &Call, body: Option<Value>) -> Answer {
    if !app.config.consumer_enabled {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Consumer is disabled in config. To enable consumer update http.consumer.enabled to true",
        ));
    }
    let body = body.unwrap_or_default();
    let setting = |name: &str| body.get(name).map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned));
    let format = Format::from_name(setting("format").as_deref().unwrap_or("binary"))
        .ok_or_else(|| error(StatusCode::UNPROCESSABLE_ENTITY, "Invalid format type."))?;
    let group = call.param("groupid").to_owned();
    let name = setting("name").unwrap_or_else(|| {
        format!("{}-{}", app.config.bridge_id.as_deref().unwrap_or("kafka-bridge-consumer"), Uuid::new_v4())
    });
    let key = (group.clone(), name.clone());
    let conflict = || {
        error(StatusCode::CONFLICT, "A consumer instance with the specified name already exists in the Kafka Bridge.")
    };
    if app.consumers().contains_key(&key) {
        return Err(conflict());
    }
    let uri = request_uri(app.scheme(), call).map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, &e))?;
    let slash = if call.uri.path().ends_with('/') { "" } else { "/" };

    let mut settings = Props::new();
    for (java, api) in [
        ("auto.offset.reset", "auto.offset.reset"),
        ("enable.auto.commit", "enable.auto.commit"),
        ("fetch.min.bytes", "fetch.min.bytes"),
        ("request.timeout.ms", "consumer.request.timeout.ms"),
        ("isolation.level", "isolation.level"),
    ] {
        settings.extend(setting(api).map(|v| (java.to_owned(), v)));
    }
    settings.insert("group.id".into(), group.clone());
    settings.insert("client.id".into(), name.clone());

    let consumer = Consumer::new(&app.config.kafka_consumer, settings, app.metrics.clone())
        .map_err(|(code, m)| error(StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR), &m))?;
    let instance = Arc::new(Instance::new(group.clone(), name.clone(), format, consumer));
    {
        let mut consumers = app.consumers();
        // Another request may have taken the name in the meantime.
        if consumers.contains_key(&key) {
            return Err(conflict());
        }
        consumers.insert(key, instance);
        if let Some(m) = &app.metrics {
            m.consumers.inc();
        }
    }
    tracing::info!("Created consumer {name} in group {group}");
    let answer = json!({"instance_id": name, "base_uri": format!("{uri}{slash}instances/{name}")});
    Ok(kafka_json(StatusCode::OK, &answer))
}

async fn poll(app: &Arc<App>, call: &Call) -> Answer {
    let instance = find_consumer(app, call)?;
    let format = instance.format;
    if call.header("accept") != Some(format.content_type()) {
        // An instance without subscription is reported first.
        run(app, &instance, |c| c.check_subscribed()).await?;
        return Err(error(
            StatusCode::NOT_ACCEPTABLE,
            "Consumer format does not match the embedded format requested by the Accept header.",
        ));
    }
    let number = |name: &str| call.query.get(name).and_then(|v| v.parse::<i64>().ok());
    let timeout = Duration::from_millis(number("timeout").unwrap_or(100).max(0) as u64);
    let max_bytes = number("max_bytes").unwrap_or(i64::MAX).max(0) as u64;

    let span = RequestSpan::start("poll", call.method.as_str(), app.scheme(), &call.uri, &call.headers);
    let scope = span.clone();
    let result = run(app, &instance, move |c| scope.scope(|| c.poll(format, timeout))).await;
    let mut response = match result {
        Ok(body) if body.len() as u64 > max_bytes => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Response exceeds the maximum number of bytes the consumer can receive",
        ),
        Ok(body) => respond(StatusCode::OK, Some(format.content_type()), body),
        Err(response) => response,
    };
    response.headers_mut().extend(span.response_header().map(|(k, v)| (Some(k), v)));
    span.finish(response.status().as_u16());
    Ok(response)
}

fn partitions(body: Option<&Value>) -> Result<Vec<Partition>, Response> {
    let list = body.and_then(|b| b.get("partitions")).and_then(Value::as_array);
    let list =
        list.ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "A list of partitions must be specified."))?;
    list.iter().map(partition).collect()
}

fn offsets(body: &Value) -> Result<Vec<(Partition, i64)>, Response> {
    let list = body.get("offsets").and_then(Value::as_array);
    let list = list.ok_or_else(|| error(StatusCode::INTERNAL_SERVER_ERROR, "A list of offsets must be specified."))?;
    list.iter().map(|o| Ok((partition(o)?, o.get("offset").and_then(Value::as_i64).unwrap_or(0)))).collect()
}

fn partition(v: &Value) -> Result<Partition, Response> {
    match (v.get("topic").and_then(Value::as_str), v.get("partition").and_then(Value::as_i64)) {
        (Some(topic), Some(partition)) => Ok((topic.to_owned(), partition as i32)),
        _ => Err(error(StatusCode::INTERNAL_SERVER_ERROR, "Partitions need a topic and a partition number.")),
    }
}

/// `{"topics":[..],"partitions":[{"topic":[0,1]},..]}`
fn subscriptions(assignment: Vec<Partition>) -> Value {
    let mut topics: Vec<(String, Vec<i32>)> = Vec::new();
    for (topic, partition) in assignment {
        match topics.last_mut() {
            Some((t, partitions)) if *t == topic => partitions.push(partition),
            _ => topics.push((topic, vec![partition])),
        }
    }
    json!({
        "topics": topics.iter().map(|(t, _)| t).collect::<Vec<_>>(),
        "partitions": topics.iter().map(|(t, p)| json!({t.as_str(): p})).collect::<Vec<_>>(),
    })
}

/// Address of the request as the client sees it, honouring the headers set by gateways.
fn request_uri(scheme: &str, call: &Call) -> Result<String, String> {
    let non_empty = |name: &str| call.header(name).filter(|v| !v.is_empty());
    let directive = |forwarded: &str, name: &str| {
        // ASCII lower case keeps byte positions.
        let start = forwarded.to_ascii_lowercase().find(name)? + name.len();
        Some(forwarded[start..].split(';').next().unwrap_or_default().to_owned()).filter(|v| !v.is_empty())
    };
    let gateway = match non_empty("forwarded") {
        Some(f) => directive(f, "host=").zip(directive(f, "proto=")),
        None => non_empty("x-forwarded-host").zip(non_empty("x-forwarded-proto")).map(|(h, p)| (h.into(), p.into())),
    };
    let (host, scheme) = gateway.unwrap_or_else(|| {
        let authority = call.uri.authority().map(|a| a.as_str()).or(call.header("host")).unwrap_or_default();
        (authority.to_owned(), scheme.to_owned())
    });
    let path = non_empty("x-forwarded-path").unwrap_or(call.uri.path());
    let has_port = host.rsplit_once(':').is_some_and(|(_, p)| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    let port = match (has_port, scheme.as_str()) {
        (true, _) => "",
        (_, "http") => ":80",
        (_, "https") => ":443",
        _ => return Err(format!("{scheme} is not a valid schema/proto.")),
    };
    Ok(format!("{scheme}://{host}{port}{path}"))
}

// ---- Administration ------------------------------------------------------------------------------------------------

async fn admin_call<T: Send + 'static>(
    app: &App,
    operation: impl FnOnce(&Admin) -> Result<T, admin::Error> + Send + 'static,
) -> Result<T, Response> {
    let admin = app.admin.clone();
    match tokio::task::spawn_blocking(move || operation(&admin)).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(admin::Error::UnknownTopic(m))) => Err(error(StatusCode::NOT_FOUND, &m)),
        Ok(Err(admin::Error::TopicDenied(m) | admin::Error::Other(m))) => {
            Err(error(StatusCode::INTERNAL_SERVER_ERROR, &m))
        }
        Err(e) => {
            tracing::error!("Admin operation failed: {e}");
            Err(error(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error"))
        }
    }
}

async fn get_topic(app: &App, call: &Call) -> Answer {
    let topic = call.param("topicname").to_owned();
    let name = topic.clone();
    let (partitions, configs) = admin_call(app, move |a| Ok((a.partitions(&name)?, a.topic_configs(&name)?))).await?;
    let mut root = serde_json::Map::new();
    root.insert("name".into(), topic.into());
    if !configs.is_empty() {
        root.insert("configs".into(), configs.into_iter().map(|(k, v)| (k, Value::from(v))).collect());
    }
    root.insert("partitions".into(), json!(partitions));
    Ok(kafka_json(StatusCode::OK, &root))
}

async fn create_topic(app: &App, body: Value) -> Answer {
    let number = |name: &str| body.get(name).and_then(Value::as_i64).map(|n| n as i32);
    let (partitions, replication) = (number("partitions_count"), number("replication_factor"));
    let topic = body.get("topic_name").and_then(Value::as_str).unwrap_or_default().to_owned();
    tracing::info!("Create topic {topic}, partitions {partitions:?}, replicationFactor {replication:?}");
    admin_call(app, move |a| a.create_topic(&topic, partitions, replication)).await?;
    Ok(kafka_json(StatusCode::CREATED, &json!({})))
}

async fn get_offsets(app: &App, call: &Call) -> Answer {
    let (topic, partition) = (call.param("topicname").to_owned(), call.partition()?);
    let (low, high) = admin_call(app, move |a| a.offsets(&topic, partition)).await?;
    Ok(kafka_json(StatusCode::OK, &json!({"beginning_offset": low, "end_offset": high})))
}

fn openapi(app: &App, call: &Call) -> Response {
    let path = call.headers.get("x-forwarded-path").or_else(|| call.headers.get("x-forwarded-prefix"));
    match path.and_then(|p| p.to_str().ok()) {
        None => respond(StatusCode::OK, Some(JSON), OPENAPI),
        Some(path) => {
            let mut document = app.contract.document.clone();
            document["basePath"] = path.into();
            respond(StatusCode::OK, Some(JSON), json::to_vec(&document))
        }
    }
}

// ---- Responses -----------------------------------------------------------------------------------------------------

#[derive(Serialize)]
struct ErrorBody<'a> {
    error_code: u16,
    message: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    validation_errors: Vec<String>,
}

impl<'a> ErrorBody<'a> {
    fn new(error_code: u16, message: &'a str) -> Self {
        ErrorBody { error_code, message, validation_errors: Vec::new() }
    }
}

fn respond(status: StatusCode, content_type: Option<&'static str>, body: impl Into<Body>) -> Response {
    let mut response = Response::new(body.into());
    *response.status_mut() = status;
    if let Some(t) = content_type {
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(t));
    }
    response
}

fn empty(status: StatusCode) -> Response {
    respond(status, None, Body::empty())
}

fn kafka_json(status: StatusCode, body: &(impl Serialize + ?Sized)) -> Response {
    respond(status, Some(KAFKA_JSON), json::to_vec(body))
}

/// Message of an error answer, for the log.
#[derive(Clone)]
struct ErrorMessage(String);

fn error(status: StatusCode, message: &str) -> Response {
    let mut response = kafka_json(status, &ErrorBody::new(status.as_u16(), message));
    response.extensions_mut().insert(ErrorMessage(message.to_owned()));
    response
}

fn validation_error(message: &str) -> Response {
    error(StatusCode::BAD_REQUEST, &format!("Validation error on: {message}"))
}

fn schema_error(validation_error: String) -> Response {
    schema_errors(vec![validation_error])
}

fn schema_errors(validation_errors: Vec<String>) -> Response {
    let message = "Validation error on: Schema validation error";
    kafka_json(StatusCode::BAD_REQUEST, &ErrorBody { error_code: 400, message, validation_errors })
}

/// The JMX exporter configuration, read as the Java bridge does when it starts.
fn jmx_exporter(path: Option<&str>) -> Result<Exporter, String> {
    let Some(path) = path else {
        tracing::info!("Using default JMX metrics configuration");
        return Ok(Exporter::java_default());
    };
    tracing::info!("Loading custom JMX metrics configuration file from {path}");
    let source =
        std::fs::read_to_string(path).map_err(|_| "Custom JMX metrics configuration file not found".to_owned())?;
    Exporter::parse(&source)
}
