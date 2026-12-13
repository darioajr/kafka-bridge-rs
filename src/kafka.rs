//! Translation of Java client settings and errors to and from librdkafka.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::client::ClientContext;
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::KafkaError;
use rdkafka::statistics::Statistics;
use rdkafka::types::RDKafkaErrorCode as Code;

use crate::config::Props;
use crate::kafka_metrics::ClientMetrics;
use crate::metrics::Metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Producer,
    Consumer,
    Admin,
}

/// Settings with the same name and meaning in both clients.
const SAME: &[&str] = &[
    "bootstrap.servers",
    "client.id",
    "client.rack",
    "client.dns.lookup",
    "group.id",
    "group.instance.id",
    "group.protocol",
    "group.remote.assignor",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "max.poll.interval.ms",
    "fetch.min.bytes",
    "fetch.max.bytes",
    "max.partition.fetch.bytes",
    "isolation.level",
    "check.crcs",
    "allow.auto.create.topics",
    "acks",
    "compression.type",
    "linger.ms",
    "batch.size",
    "delivery.timeout.ms",
    "enable.idempotence",
    "retries",
    "max.in.flight.requests.per.connection",
    "retry.backoff.ms",
    "retry.backoff.max.ms",
    "reconnect.backoff.ms",
    "reconnect.backoff.max.ms",
    "connections.max.idle.ms",
    "metadata.max.age.ms",
    "ssl.key.password",
];

/// Settings implemented by the bridge itself on top of librdkafka.
const BRIDGE: &[&str] = &[
    "enable.auto.commit",
    "auto.commit.interval.ms",
    "auto.offset.reset",
    "max.poll.records",
    "max.block.ms",
    "default.api.timeout.ms",
    "max.request.size",
    "buffer.memory",
    "exclude.internal.topics",
];

/// Builds the librdkafka configuration for one client.
pub fn client_config(role: Role, props: &Props) -> Result<ClientConfig, String> {
    let mut c = ClientConfig::new();
    // Java client defaults that differ from librdkafka's.
    c.set("socket.nagle.disable", "true").set("log.connection.close", "false").set("metadata.max.age.ms", "300000");
    c.set("topic.metadata.refresh.interval.ms", props.get("metadata.max.age.ms").map_or("300000", String::as_str));
    match role {
        Role::Producer => {
            let acks = props.get("acks").map(String::as_str);
            let retries = props.get("retries").map(String::as_str);
            // Java enables idempotence by default unless a conflicting setting is present.
            let idempotent = matches!(acks, None | Some("all" | "-1")) && retries != Some("0");
            c.set("enable.idempotence", idempotent.to_string())
                .set("partitioner", "murmur2_random")
                .set("max.in.flight.requests.per.connection", "5")
                .set("delivery.timeout.ms", "120000")
                .set(
                    "queue.buffering.max.kbytes",
                    (number(props, "buffer.memory", 33_554_432)? / 1024).max(1).to_string(),
                )
                // The record size limit is enforced by the bridge, with the Java accounting and message.
                .set(
                    "message.max.bytes",
                    (number(props, "max.request.size", 1_048_576)? + 1024).clamp(1000, 1_000_000_000).to_string(),
                );
        }
        Role::Consumer => {
            c.set("isolation.level", "read_uncommitted")
                .set("check.crcs", "true")
                .set("allow.auto.create.topics", "true")
                .set("partition.assignment.strategy", "range")
                // Positions and commits are managed by the bridge (see consumer.rs).
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "false")
                // Bounds prefetched data per consumer; the librdkafka default is 64 MiB.
                .set("queued.min.messages", "2000")
                .set("queued.max.messages.kbytes", "16384")
                .set("fetch.queue.backoff.ms", "20");
        }
        Role::Admin => {
            c.set("isolation.level", "read_uncommitted").set("allow.auto.create.topics", "false");
        }
    }

    let mechanism = props.get("sasl.mechanism").map(|m| m.trim());
    for (key, value) in props {
        let value = value.trim();
        match key.as_str() {
            k if k.starts_with("librdkafka.") => {
                c.set(&k["librdkafka.".len()..], value);
            }
            k if BRIDGE.contains(&k) || k.starts_with("ssl.truststore.") || k.starts_with("ssl.keystore.") => {}
            // Java plug-ins for metrics. The operator adds them when a resource asks for strimziMetricsReporter.
            k if k == "metric.reporters" || k.starts_with("prometheus.metrics.reporter.") => {}
            "security.protocol" => {
                c.set("security.protocol", value.to_ascii_lowercase());
            }
            "sasl.mechanism" => {
                if !matches!(value, "GSSAPI" | "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512" | "OAUTHBEARER") {
                    return Err(format!(
                        "sasl.mechanism {value} is not supported (GSSAPI, PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER)"
                    ));
                }
                c.set("sasl.mechanisms", value);
            }
            // OAUTHBEARER and GSSAPI logins are set up by the oauth and kerberos modules.
            "sasl.jaas.config" if matches!(mechanism, Some("OAUTHBEARER" | "GSSAPI")) => {}
            "sasl.jaas.config" => {
                let (user, password) = parse_jaas(value)
                    .ok_or("sasl.jaas.config: only login modules with username and password are supported")?;
                c.set("sasl.username", user).set("sasl.password", password);
            }
            k if k.starts_with("sasl.kerberos.") && mechanism != Some("GSSAPI") => {}
            "sasl.kerberos.service.name" | "sasl.kerberos.kinit.cmd" | "sasl.kerberos.min.time.before.relogin" => {}
            k if k == "sasl.login.callback.handler.class"
                || k.starts_with("sasl.oauthbearer.")
                || k.starts_with("sasl.login.") => {}
            "ssl.cipher.suites" => {
                if let Some(list) = crate::openssl::cipher_list(props)? {
                    c.set(key, list);
                }
            }
            // Apply to the whole process, see openssl::configure.
            "ssl.enabled.protocols" | "ssl.protocol" => {}
            "ssl.endpoint.identification.algorithm" => {
                c.set(key, if value.is_empty() { "none" } else { value });
            }
            "request.timeout.ms" => {
                if role == Role::Producer {
                    c.set("request.timeout.ms", value);
                } else {
                    c.set("socket.timeout.ms", value);
                }
            }
            "fetch.max.wait.ms" => {
                c.set("fetch.wait.max.ms", value);
            }
            "send.buffer.bytes" | "receive.buffer.bytes" => {
                c.set(format!("socket.{key}"), if value == "-1" { "0" } else { value });
            }
            "partition.assignment.strategy" => {
                let names: Vec<&str> = value
                    .split(',')
                    .map(str::trim)
                    .map(|n| match n.rsplit('.').next().unwrap_or(n) {
                        "RangeAssignor" => "range",
                        "RoundRobinAssignor" => "roundrobin",
                        "CooperativeStickyAssignor" => "cooperative-sticky",
                        _ => n,
                    })
                    .collect();
                // librdkafka cannot mix eager and cooperative assignors; the Java client falls back to the eager ones.
                let eager: Vec<&str> = names.iter().copied().filter(|n| *n != "cooperative-sticky").collect();
                c.set(key, if eager.is_empty() { names.join(",") } else { eager.join(",") });
            }
            k if SAME.contains(&k) => {
                c.set(k, value);
            }
            other => tracing::warn!("Kafka {role:?} setting '{other}' has no equivalent and is ignored"),
        }
    }
    ssl_stores(&mut c, props)?;
    crate::oauth::configure(&mut c, props)?;
    if mechanism == Some("GSSAPI") {
        crate::kerberos::configure(&mut c, props)?;
    }
    if role == Role::Consumer {
        c.set(
            "auto.offset.reset",
            match props.get("auto.offset.reset").map(|v| v.trim()) {
                Some("earliest") => "earliest",
                // The bridge resets by time itself.
                Some(v) if v == "none" || v.starts_with("by_duration:") => "error",
                _ => "latest",
            },
        );
    }
    if c.get("client.id").is_none() {
        // The defaults of the Java clients, numbered per kind of client.
        static PRODUCERS: AtomicU32 = AtomicU32::new(1);
        static CONSUMERS: AtomicU32 = AtomicU32::new(1);
        static ADMINS: AtomicU32 = AtomicU32::new(1);
        let id = match role {
            Role::Producer => format!("producer-{}", PRODUCERS.fetch_add(1, Ordering::Relaxed)),
            Role::Consumer => {
                let group = props.get("group.id").map_or("", String::as_str);
                format!("consumer-{group}-{}", CONSUMERS.fetch_add(1, Ordering::Relaxed))
            }
            Role::Admin => format!("adminclient-{}", ADMINS.fetch_add(1, Ordering::Relaxed)),
        };
        c.set("client.id", id);
    }
    Ok(c)
}

/// Starts measuring a client when the bridge reports metrics: librdkafka then sends its statistics regularly.
pub fn measure(
    role: Role,
    c: &mut ClientConfig,
    props: &Props,
    metrics: Option<&Metrics>,
) -> Result<Option<Arc<ClientMetrics>>, String> {
    if metrics.is_none() {
        return Ok(None);
    }
    c.set("statistics.interval.ms", "5000");
    // Strimzi's reporter lists the metrics whose names match its allow list.
    // The class of the reporter's current releases, or the one that the operator names.
    let classes = ["ClientMetricsReporter", "KafkaPrometheusMetricsReporter"];
    let reporter = if props.get("metric.reporters").is_some_and(|r| classes.iter().any(|c| r.contains(c))) {
        let list = props.get("prometheus.metrics.reporter.allowlist").map_or(".*", String::as_str);
        let patterns: Vec<&str> = list.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
        let pattern = format!("^(?:{})$", patterns.join("|"));
        Some(fancy_regex::Regex::new(&pattern).map_err(|e| format!("prometheus.metrics.reporter.allowlist: {e}"))?)
    } else {
        None
    };
    let buffer = if role == Role::Producer { number(props, "buffer.memory", 33_554_432)? as f64 } else { 0.0 };
    let id = c.get("client.id").unwrap_or_default().to_owned();
    Ok(Some(crate::kafka_metrics::register(role, &id, reporter, buffer)))
}

fn ssl_stores(c: &mut ClientConfig, props: &Props) -> Result<(), String> {
    let get = |k: &str| props.get(k).map(String::as_str);
    // Java's default store type.
    let kind = |k: &str| get(k).map_or("JKS", str::trim);
    if let Some(pem) = get("ssl.truststore.certificates") {
        c.set("ssl.ca.pem", pem);
    } else if let Some(path) = get("ssl.truststore.location") {
        if kind("ssl.truststore.type").eq_ignore_ascii_case("PEM") {
            c.set("ssl.ca.location", path);
        } else {
            let store = crate::stores::load(path, kind("ssl.truststore.type"), get("ssl.truststore.password"), None)?;
            c.set("ssl.ca.pem", store.trusted_pem());
        }
    }
    if let (Some(chain), Some(key)) = (get("ssl.keystore.certificate.chain"), get("ssl.keystore.key")) {
        c.set("ssl.certificate.pem", chain).set("ssl.key.pem", key);
    } else if let Some(path) = get("ssl.keystore.location") {
        if kind("ssl.keystore.type").eq_ignore_ascii_case("PEM") {
            // A PEM key store holds the private key followed by the certificate chain.
            c.set("ssl.certificate.location", path).set("ssl.key.location", path);
        } else {
            let store = crate::stores::load(
                path,
                kind("ssl.keystore.type"),
                get("ssl.keystore.password"),
                get("ssl.key.password"),
            )?;
            let Some(entry) = store.keys.first() else {
                return Err(format!("ssl.keystore.location {path}: no private key in the key store"));
            };
            let chain: String = entry.chain.iter().map(|c| crate::stores::pem("CERTIFICATE", c)).collect();
            c.set("ssl.certificate.pem", chain).set("ssl.key.pem", crate::stores::pem("PRIVATE KEY", &entry.key));
            // The key is decrypted already.
            c.remove("ssl.key.password");
        }
    }
    Ok(())
}

pub fn number(props: &Props, key: &str, default: i64) -> Result<i64, String> {
    props.get(key).map_or(Ok(default), |v| v.trim().parse().map_err(|_| format!("{key}: '{v}' is not a number")))
}

pub fn millis(props: &Props, key: &str, default: i64) -> Result<Duration, String> {
    number(props, key, default).map(|n| Duration::from_millis(n.max(0) as u64))
}

/// Extracts `username` and `password` from a JAAS login module line.
fn parse_jaas(jaas: &str) -> Option<(String, String)> {
    let jaas = crate::jaas::parse(jaas).ok()?;
    Some((jaas.get("username")?.to_owned(), jaas.get("password")?.to_owned()))
}

/// Topics the Java client reports as internal.
pub fn is_internal_topic(name: &str) -> bool {
    matches!(name, "__consumer_offsets" | "__transaction_state" | "__share_group_state")
}

/// Java exception class and message for a broker error, for the API answers that expose them.
pub fn java_error(code: Code) -> (&'static str, String) {
    let (class, message) = match code {
        Code::UnknownTopicOrPartition | Code::UnknownTopic | Code::UnknownPartition => {
            ("UnknownTopicOrPartitionException", "This server does not host this topic-partition.")
        }
        Code::InvalidTopic => {
            ("InvalidTopicException", "The request attempted to perform an operation on an invalid topic.")
        }
        Code::MessageSizeTooLarge => (
            "RecordTooLargeException",
            "The request included a message larger than the max message size the server will accept.",
        ),
        Code::NotEnoughReplicas => (
            "NotEnoughReplicasException",
            "Messages are rejected since there are fewer in-sync replicas than required.",
        ),
        Code::NotEnoughReplicasAfterAppend => (
            "NotEnoughReplicasAfterAppendException",
            "Messages are written to the log, but to fewer in-sync replicas than required.",
        ),
        Code::InvalidTimestamp => {
            ("InvalidTimestampException", "The timestamp of the message is out of acceptable range.")
        }
        Code::TopicAuthorizationFailed => ("TopicAuthorizationException", "Topic authorization failed."),
        Code::GroupAuthorizationFailed => ("GroupAuthorizationException", "Group authorization failed."),
        Code::ClusterAuthorizationFailed => ("ClusterAuthorizationException", "Cluster authorization failed."),
        Code::PolicyViolation => {
            ("PolicyViolationException", "Request parameters do not satisfy the configured policy.")
        }
        Code::OperationTimedOut | Code::RequestTimedOut | Code::MessageTimedOut => {
            ("TimeoutException", "The request timed out.")
        }
        Code::UnknownMemberId | Code::IllegalGeneration | Code::RebalanceInProgress => (
            "CommitFailedException",
            "Offset commit cannot be completed since the consumer is not part of an active group for auto partition \
             assignment; it is likely that the consumer was kicked out of the group.",
        ),
        other => return ("KafkaException", other.to_string()),
    };
    (class, message.to_owned())
}

/// Why the brokers refuse a client. The Java client throws these errors from the operation in progress; librdkafka
/// reports them as events, keeps trying and lets operations run into their timeout.
///
/// It also takes the statistics of the client, for its metrics.
#[derive(Default)]
pub struct Refusal(Mutex<Option<(&'static str, String)>>, pub Option<Arc<ClientMetrics>>);

impl Refusal {
    pub fn measured(metrics: Option<Arc<ClientMetrics>>) -> Self {
        Refusal(Mutex::default(), metrics)
    }

    pub fn statistics(&self, statistics: Statistics) {
        if let Some(metrics) = &self.1 {
            metrics.statistics(statistics);
        }
    }

    pub fn observe(&self, error: &KafkaError, reason: &str) {
        tracing::error!("Kafka client: {error}: {reason}");
        let found = match error.rdkafka_error_code() {
            Some(Code::Authentication | Code::SaslAuthenticationFailed) => {
                ("SaslAuthenticationException", authentication_message(reason).to_owned())
            }
            Some(Code::SSL) if reason.contains("handshake failed") => {
                ("SslAuthenticationException", "SSL handshake failed".to_owned())
            }
            // OpenSSL refused to start the handshake, as when no protocol version is left.
            Some(Code::BrokerTransportFailure)
                if reason.contains("SSL routines") && reason.contains("SSL_HANDSHAKE") =>
            {
                ("SslAuthenticationException", "SSL handshake failed".to_owned())
            }
            _ => return,
        };
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(found);
    }

    pub fn clear(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Message of the Java exception.
    pub fn message(&self) -> Option<String> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).as_ref().map(|(_, m)| m.clone())
    }

    /// Text of the Java exception, with its class.
    pub fn exception(&self) -> Option<String> {
        let refusal = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        refusal.as_ref().map(|(class, m)| format!("org.apache.kafka.common.errors.{class}: {m}"))
    }

    /// Repeats a request in growing slices of `timeout`, to notice a refusal while the request is waiting. A refusal
    /// remembered from earlier ends the wait only after a new attempt failed, so that clients recover.
    pub fn watch<T>(
        &self,
        timeout: Duration,
        mut request: impl FnMut(Duration) -> Result<T, KafkaError>,
    ) -> Result<T, KafkaError> {
        let deadline = Instant::now() + timeout;
        let mut slice = Duration::from_millis(500);
        loop {
            let started = Instant::now();
            let left = deadline.saturating_duration_since(started);
            match request(slice.min(left).max(Duration::from_millis(1))) {
                Ok(v) => {
                    self.clear();
                    return Ok(v);
                }
                Err(e) => {
                    let waiting = matches!(
                        e.rdkafka_error_code(),
                        Some(
                            Code::OperationTimedOut
                                | Code::BrokerTransportFailure
                                | Code::AllBrokersDown
                                | Code::WaitingForCoordinator
                                | Code::SSL
                                | Code::Authentication
                        )
                    );
                    if !waiting || self.message().is_some() || Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(50).saturating_sub(started.elapsed()));
                }
            }
            slice *= 2;
        }
    }
}

impl ClientContext for Refusal {
    fn error(&self, error: KafkaError, reason: &str) {
        self.observe(&error, reason);
    }

    fn stats(&self, statistics: Statistics) {
        self.statistics(statistics);
    }
}

impl ConsumerContext for Refusal {}

/// The explanation sent by the broker, without what librdkafka adds around it.
fn authentication_message(reason: &str) -> &str {
    let start = reason.find("Authentication failed").unwrap_or(0);
    let message = &reason[start..];
    message.split(" (after ").next().unwrap_or(message)
}

pub fn java_error_with_class(code: Code) -> String {
    let (class, message) = java_error(code);
    format!("org.apache.kafka.common.errors.{class}: {message}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(items: &[(&str, &str)]) -> Props {
        items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn jaas() {
        let line = r#"org.apache.kafka.common.security.scram.ScramLoginModule required username="my-user" password="p\"a;s s";"#;
        assert_eq!(parse_jaas(line), Some(("my-user".into(), "p\"a;s s".into())));
        assert_eq!(parse_jaas("x required password=b username=a;"), Some(("a".into(), "b".into())));
        assert_eq!(parse_jaas("org.x.OAuthBearerLoginModule required oauth.client.id=\"a\";"), None);
    }

    #[test]
    fn refusal_message() {
        let reason = "sasl_ssl://kafka:9094/bootstrap: SASL authentication error: Authentication failed during \
                      authentication due to invalid credentials with SASL mechanism PLAIN (after 5ms in state AUTH_REQ)";
        let expected =
            "Authentication failed during authentication due to invalid credentials with SASL mechanism PLAIN";
        assert_eq!(authentication_message(reason), expected);
        assert_eq!(authentication_message("other"), "other");
    }

    #[test]
    fn idempotence_follows_java_defaults() {
        let idempotent = |p: &[(&str, &str)]| {
            client_config(Role::Producer, &props(p)).unwrap().get("enable.idempotence").unwrap().to_owned()
        };
        assert_eq!(idempotent(&[]), "true");
        assert_eq!(idempotent(&[("acks", "1")]), "false");
        assert_eq!(idempotent(&[("retries", "0")]), "false");
        assert_eq!(idempotent(&[("enable.idempotence", "false")]), "false");
    }

    #[test]
    fn security() {
        let c = client_config(
            Role::Admin,
            &props(&[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "SCRAM-SHA-512"),
                ("sasl.jaas.config", "m required username=\"u\" password=\"p\";"),
                ("ssl.truststore.certificates", "CA"),
                ("ssl.endpoint.identification.algorithm", ""),
            ]),
        )
        .unwrap();
        assert_eq!(c.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(c.get("sasl.username"), Some("u"));
        assert_eq!(c.get("ssl.ca.pem"), Some("CA"));
        assert_eq!(c.get("ssl.endpoint.identification.algorithm"), Some("none"));
        assert!(client_config(Role::Admin, &props(&[("sasl.mechanism", "GSSAPI")])).is_err());
        assert!(client_config(Role::Admin, &props(&[("sasl.mechanism", "NTLM")])).is_err());
        let krb5 =
            "com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true keyTab=\"/k\" principal=\"p\";";
        let c = client_config(
            Role::Admin,
            &props(&[
                ("sasl.mechanism", "GSSAPI"),
                ("sasl.jaas.config", krb5),
                ("sasl.kerberos.service.name", "kafka"),
                ("sasl.kerberos.min.time.before.relogin", "30000"),
            ]),
        )
        .unwrap();
        assert_eq!(c.get("sasl.mechanisms"), Some("GSSAPI"));
        assert_eq!(c.get("sasl.kerberos.min.time.before.relogin"), Some("30000"));
        assert_eq!(c.get("sasl.username"), None);
        assert!(client_config(Role::Admin, &props(&[("ssl.truststore.location", "/missing.jks")])).is_err());
    }
}
