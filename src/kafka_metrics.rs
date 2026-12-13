//! Metrics of the Kafka clients, with the names, groups and tags of the Java client where librdkafka or the bridge
//! measures the same quantity. They come from librdkafka's statistics and from the bridge's own counts of records.
//!
//! Java exposes them in one of two ways, chosen by `bridge.metrics`:
//! - `jmxPrometheusExporter`: through JMX and the rules of the bridge's `jmx_metrics_config.yaml`, which are applied here
//!   to the same MBean names, so that names and labels, odd ones included, are those of Java;
//! - `strimziMetricsReporter`: through Strimzi's client metrics reporter, when the Kafka settings name it.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fancy_regex::Regex;
use rdkafka::statistics::Statistics;

pub use crate::kafka::Role;

/// How rates are averaged: the Java client keeps two samples of 30 seconds.
const WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Format {
    Jmx,
    Reporter,
}

/// JMX domain of the Java client, without `kafka.`.
fn domain(role: Role) -> &'static str {
    match role {
        Role::Producer => "producer",
        Role::Consumer => "consumer",
        Role::Admin => "admin.client",
    }
}

/// Prefix of the metric groups of the Java client.
fn group(role: Role) -> &'static str {
    match role {
        Role::Producer => "producer",
        Role::Consumer => "consumer",
        Role::Admin => "admin-client",
    }
}

/// One value, as the Java client names it.
#[derive(Debug, Clone, PartialEq)]
struct Sample {
    group: String,
    name: &'static str,
    /// After `client-id`, in the order of the Java client.
    tags: Vec<(&'static str, String)>,
    value: f64,
}

impl Sample {
    fn key(&self) -> String {
        let tags: Vec<String> = self.tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
        format!("{}/{}/{}", self.group, self.name, tags.join(","))
    }
}

/// How a measured value is summed up over the window.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stat {
    Avg,
    Max,
    Min,
}

/// Measurements of one interval of librdkafka's statistics, for one average, maximum or minimum.
#[derive(Debug, Clone)]
struct Measured {
    sample: Sample,
    stat: Stat,
    sum: f64,
    count: f64,
    /// The largest or smallest value.
    extreme: f64,
}

/// What the statistics of one interval add.
struct Snapshot {
    at: Instant,
    totals: HashMap<String, f64>,
    measured: Vec<Measured>,
}

#[derive(Default)]
struct State {
    stats: Option<Statistics>,
    /// Earlier statistics, for rates and averages.
    history: VecDeque<Snapshot>,
    /// Per topic: records sent, records failed, bytes sent.
    sent: BTreeMap<String, [f64; 3]>,
    /// Per topic: records and bytes returned to consumers.
    consumed: BTreeMap<String, [f64; 2]>,
}

/// The metrics of one Kafka client.
pub struct ClientMetrics {
    role: Role,
    client_id: String,
    /// The allow list of Strimzi's reporter, when this client reports through it (`metric.reporters`).
    reporter: Option<Regex>,
    /// Size of the producer's buffer, in bytes.
    buffer: f64,
    started_ms: f64,
    state: Mutex<State>,
}

static CLIENTS: LazyLock<Mutex<Vec<Weak<ClientMetrics>>>> = LazyLock::new(Mutex::default);

/// Starts measuring a client. Its metrics are reported for as long as the returned handle lives.
pub fn register(role: Role, client_id: &str, reporter: Option<Regex>, buffer: f64) -> Arc<ClientMetrics> {
    let started_ms = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |d| d.as_millis() as f64);
    let metrics = Arc::new(ClientMetrics {
        role,
        client_id: client_id.to_owned(),
        reporter,
        buffer,
        started_ms,
        state: Mutex::new(State {
            // Rates count from the start of the client.
            history: [Snapshot { at: Instant::now(), totals: HashMap::new(), measured: Vec::new() }].into(),
            ..State::default()
        }),
    });
    let mut clients = CLIENTS.lock().unwrap_or_else(PoisonError::into_inner);
    clients.retain(|c| c.strong_count() > 0);
    clients.push(Arc::downgrade(&metrics));
    metrics
}

impl ClientMetrics {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// New statistics from librdkafka.
    pub fn statistics(&self, stats: Statistics) {
        let now = Instant::now();
        let mut state = self.state();
        let measured = self.measured(&stats);
        state.stats = Some(stats);
        let totals =
            self.samples(&state).into_iter().filter(|s| is_total(s.name)).map(|s| (s.key(), s.value)).collect();
        state.history.push_back(Snapshot { at: now, totals, measured });
        // Keep one snapshot older than the window, to measure rates over all of it.
        while state.history.len() > 2 && state.history.get(1).is_some_and(|s| now.duration_since(s.at) >= WINDOW) {
            state.history.pop_front();
        }
    }

    pub fn sent(&self, topic: &str, bytes: usize, delivered: bool) {
        let mut state = self.state();
        let entry = state.sent.entry(topic.to_owned()).or_default();
        if delivered {
            entry[0] += 1.0;
            entry[2] += bytes as f64;
        } else {
            entry[1] += 1.0;
        }
    }

    pub fn consumed(&self, topic: &str, bytes: usize) {
        let mut state = self.state();
        let entry = state.consumed.entry(topic.to_owned()).or_default();
        entry[0] += 1.0;
        entry[1] += bytes as f64;
    }

    /// The averages, maximums and minimums that one interval of statistics measured.
    fn measured(&self, stats: &Statistics) -> Vec<Measured> {
        let mut out = Vec::new();
        let role = self.role;
        let mut push = |group: &str,
                        names: &[(&'static str, Stat)],
                        tags: Vec<(&'static str, String)>,
                        window: Option<&rdkafka::statistics::Window>,
                        scale: f64| {
            let (sum, count, max, min) = match window {
                Some(w) if w.cnt > 0 => {
                    (w.sum as f64 / scale, w.cnt as f64, w.max as f64 / scale, w.min as f64 / scale)
                }
                _ => (0.0, 0.0, f64::NAN, f64::NAN),
            };
            for (name, stat) in names {
                let extreme = if *stat == Stat::Min { min } else { max };
                let sample = Sample { group: group.to_owned(), name, tags: tags.clone(), value: f64::NAN };
                out.push(Measured { sample, stat: *stat, sum, count, extreme });
            }
        };
        let client = format!("{}-metrics", group(role));
        let node = format!("{}-node-metrics", group(role));
        let latency = [("request-latency-avg", Stat::Avg), ("request-latency-max", Stat::Max)];
        let brokers: Vec<_> = stats.brokers.values().filter(|b| b.source != "logical").collect();
        for b in &brokers {
            push(&node, &latency, vec![("node-id", format!("node-{}", b.nodeid))], b.rtt.as_ref(), 1000.0);
        }
        match role {
            Role::Producer => {
                for b in &brokers {
                    push(&client, &latency, vec![], b.rtt.as_ref(), 1000.0);
                    let queue = [("record-queue-time-avg", Stat::Avg), ("record-queue-time-max", Stat::Max)];
                    push(&client, &queue, vec![], b.int_latency.as_ref(), 1000.0);
                    let throttle = [("produce-throttle-time-avg", Stat::Avg), ("produce-throttle-time-max", Stat::Max)];
                    push(&client, &throttle, vec![], b.throttle.as_ref(), 1.0);
                }
                for t in stats.topics.values() {
                    let size = [("batch-size-avg", Stat::Avg), ("batch-size-max", Stat::Max)];
                    push(&client, &size, vec![], Some(&t.batchsize), 1.0);
                    push(&client, &[("records-per-request-avg", Stat::Avg)], vec![], Some(&t.batchcnt), 1.0);
                }
            }
            Role::Consumer => {
                let fetch = format!("{}-fetch-manager-metrics", group(role));
                for b in &brokers {
                    let throttle = [("fetch-throttle-time-avg", Stat::Avg), ("fetch-throttle-time-max", Stat::Max)];
                    push(&fetch, &throttle, vec![], b.throttle.as_ref(), 1.0);
                }
                for (topic, p) in partitions(stats) {
                    let tags = || vec![("topic", topic.to_owned()), ("partition", p.partition.to_string())];
                    let one =
                        |v: i64| rdkafka::statistics::Window { min: v, max: v, sum: v, cnt: 1, ..Default::default() };
                    if let Some(lag) = lag(p) {
                        let names = [("records-lag-avg", Stat::Avg), ("records-lag-max", Stat::Max)];
                        push(&fetch, &names, tags(), Some(&one(lag)), 1.0);
                        push(&fetch, &[("records-lag-max", Stat::Max)], vec![], Some(&one(lag)), 1.0);
                    }
                    if let Some(lead) = lead(p) {
                        let names = [("records-lead-avg", Stat::Avg), ("records-lead-min", Stat::Min)];
                        push(&fetch, &names, tags(), Some(&one(lead)), 1.0);
                        push(&fetch, &[("records-lead-min", Stat::Min)], vec![], Some(&one(lead)), 1.0);
                    }
                }
            }
            Role::Admin => {}
        }
        out
    }

    /// Current values, rates excepted.
    fn samples(&self, state: &State) -> Vec<Sample> {
        let mut out = Vec::new();
        let role = self.role;
        let client = format!("{}-metrics", group(role));
        let mut push = |group: &str, name: &'static str, tags: Vec<(&'static str, String)>, value: f64| {
            out.push(Sample { group: group.to_owned(), name, tags, value });
        };
        push("app-info", "start-time-ms", vec![], self.started_ms);
        if let Some(stats) = &state.stats {
            // Connections to brokers; the coordinator one of librdkafka is logical, not a connection of its own.
            let brokers: Vec<_> = stats.brokers.values().filter(|b| b.source != "logical").collect();
            let sum = |f: &dyn Fn(&rdkafka::statistics::Broker) -> f64| brokers.iter().map(|b| f(b)).sum::<f64>();
            let requests = |kind: &str| sum(&|b| b.req.get(kind).copied().unwrap_or(0) as f64);
            push(&client, "connection-count", vec![], brokers.iter().filter(|b| b.state == "UP").count() as f64);
            push(&client, "connection-creation-total", vec![], sum(&|b| b.connects.unwrap_or(0) as f64));
            push(&client, "connection-close-total", vec![], sum(&|b| b.disconnects.unwrap_or(0) as f64));
            push(&client, "request-total", vec![], sum(&|b| b.tx as f64));
            push(&client, "response-total", vec![], sum(&|b| b.rx as f64));
            push(&client, "outgoing-byte-total", vec![], sum(&|b| b.txbytes as f64));
            push(&client, "incoming-byte-total", vec![], sum(&|b| b.rxbytes as f64));
            push(&client, "network-io-total", vec![], sum(&|b| (b.tx + b.rx) as f64));
            let node = format!("{}-node-metrics", group(role));
            for b in &brokers {
                let id = || vec![("node-id", format!("node-{}", b.nodeid))];
                push(&node, "request-total", id(), b.tx as f64);
                push(&node, "response-total", id(), b.rx as f64);
                push(&node, "outgoing-byte-total", id(), b.txbytes as f64);
                push(&node, "incoming-byte-total", id(), b.rxbytes as f64);
            }
            match role {
                Role::Producer => {
                    push(&client, "record-retry-total", vec![], sum(&|b| b.txretries as f64));
                    push(&client, "requests-in-flight", vec![], sum(&|b| b.waitresp_cnt as f64));
                    push(&client, "buffer-total-bytes", vec![], self.buffer);
                    push(&client, "buffer-available-bytes", vec![], (self.buffer - stats.msg_size as f64).max(0.0));
                    let age = stats.topics.values().map(|t| t.metadata_age as f64 / 1000.0).fold(f64::NAN, f64::min);
                    push(&client, "metadata-age", vec![], age);
                }
                Role::Consumer => {
                    let fetch = format!("{}-fetch-manager-metrics", group(role));
                    push(&fetch, "fetch-total", vec![], requests("Fetch"));
                    for (topic, p) in partitions(stats) {
                        let tags = || vec![("topic", topic.to_owned()), ("partition", p.partition.to_string())];
                        if let Some(lag) = lag(p) {
                            push(&fetch, "records-lag", tags(), lag as f64);
                        }
                        if let Some(lead) = lead(p) {
                            push(&fetch, "records-lead", tags(), lead as f64);
                        }
                    }
                    let coordinator = format!("{}-coordinator-metrics", group(role));
                    if let Some(group) = &stats.cgrp {
                        push(&coordinator, "assigned-partitions", vec![], f64::from(group.assignment_size));
                        push(&coordinator, "rebalance-total", vec![], group.rebalance_cnt as f64);
                        let ago = if group.rebalance_cnt > 0 { group.rebalance_age as f64 / 1000.0 } else { -1.0 };
                        push(&coordinator, "last-rebalance-seconds-ago", vec![], ago);
                    }
                    push(&coordinator, "join-total", vec![], requests("JoinGroup"));
                    push(&coordinator, "heartbeat-total", vec![], requests("Heartbeat"));
                    push(&coordinator, "commit-total", vec![], requests("OffsetCommit"));
                }
                Role::Admin => {}
            }
        }
        if role == Role::Producer {
            let topics = "producer-topic-metrics";
            let mut all = [0.0; 3];
            for (topic, [records, errors, bytes]) in &state.sent {
                let tags = || vec![("topic", topic.clone())];
                push(topics, "record-send-total", tags(), *records);
                push(topics, "record-error-total", tags(), *errors);
                push(topics, "byte-total", tags(), *bytes);
                all[0] += records;
                all[1] += errors;
            }
            push(&client, "record-send-total", vec![], all[0]);
            push(&client, "record-error-total", vec![], all[1]);
        }
        if role == Role::Consumer {
            let fetch = "consumer-fetch-manager-metrics";
            let mut all = [0.0; 2];
            for (topic, [records, bytes]) in &state.consumed {
                push(fetch, "records-consumed-total", vec![("topic", topic.clone())], *records);
                push(fetch, "bytes-consumed-total", vec![("topic", topic.clone())], *bytes);
                all[0] += records;
                all[1] += bytes;
            }
            push(fetch, "records-consumed-total", vec![], all[0]);
            push(fetch, "bytes-consumed-total", vec![], all[1]);
        }
        out.retain(|s| !s.value.is_nan());
        out
    }

    /// Current values with their rates, per second over the window.
    fn current(&self) -> Vec<Sample> {
        let now = Instant::now();
        let state = self.state();
        let mut samples = self.samples(&state);
        // The last snapshot from before the window, or the start.
        let base = state.history.iter().rev().find(|s| now.duration_since(s.at) >= WINDOW).or(state.history.front());
        let mut rates = Vec::new();
        for s in samples.iter().filter(|s| is_total(s.name)) {
            let Some(rate) = rate_of(s.name) else { continue };
            let value = match base {
                Some(base) if now.duration_since(base.at).as_secs_f64() > 0.0 => {
                    let before = base.totals.get(&s.key()).copied().unwrap_or(0.0);
                    (s.value - before).max(0.0) / now.duration_since(base.at).as_secs_f64()
                }
                _ => 0.0,
            };
            rates.push(Sample { group: s.group.clone(), name: rate, tags: s.tags.clone(), value });
        }
        samples.extend(rates);
        // Averages, maximums and minimums over the window, of the series that the last statistics have. Without
        // measurements in the window, they are NaN, as in Java.
        let recent: Vec<&Snapshot> = state.history.iter().filter(|s| now.duration_since(s.at) < WINDOW).collect();
        let mut seen = std::collections::HashSet::new();
        for m in state.history.back().map(|s| s.measured.as_slice()).unwrap_or_default() {
            let key = m.sample.key();
            if !seen.insert(key.clone()) {
                continue;
            }
            let all = recent.iter().flat_map(|s| s.measured.iter()).filter(|o| o.sample.key() == key && o.count > 0.0);
            let (mut sum, mut count, mut extreme) = (0.0, 0.0, f64::NAN);
            for o in all {
                sum += o.sum;
                count += o.count;
                extreme = match m.stat {
                    Stat::Min => extreme.min(o.extreme),
                    _ => extreme.max(o.extreme),
                };
            }
            let value = match m.stat {
                Stat::Avg if count > 0.0 => sum / count,
                Stat::Avg => f64::NAN,
                _ => extreme,
            };
            samples.push(Sample { value, ..m.sample.clone() });
        }
        samples
    }
}

/// The partitions assigned to a consumer, with their topic.
fn partitions(stats: &Statistics) -> impl Iterator<Item = (&str, &rdkafka::statistics::Partition)> {
    stats.topics.values().flat_map(|t| {
        t.partitions.values().filter(|p| p.partition >= 0 && p.desired).map(move |p| (t.topic.as_str(), p))
    })
}

/// Records between the position of the consumer and the end of the partition.
fn lag(p: &rdkafka::statistics::Partition) -> Option<i64> {
    (p.app_offset >= 0 && p.hi_offset >= 0).then(|| (p.hi_offset - p.app_offset).max(0))
}

/// Records between the start of the partition and the position of the consumer.
fn lead(p: &rdkafka::statistics::Partition) -> Option<i64> {
    (p.app_offset >= 0 && p.lo_offset >= 0).then(|| p.app_offset - p.lo_offset)
}

fn is_total(name: &str) -> bool {
    name.ends_with("-total")
}

/// The rate that the Java client keeps next to a total.
fn rate_of(total: &'static str) -> Option<&'static str> {
    Some(match total {
        "connection-creation-total" => "connection-creation-rate",
        "connection-close-total" => "connection-close-rate",
        "request-total" => "request-rate",
        "response-total" => "response-rate",
        "outgoing-byte-total" => "outgoing-byte-rate",
        "incoming-byte-total" => "incoming-byte-rate",
        "network-io-total" => "network-io-rate",
        "record-send-total" => "record-send-rate",
        "record-error-total" => "record-error-rate",
        "record-retry-total" => "record-retry-rate",
        "byte-total" => "byte-rate",
        "records-consumed-total" => "records-consumed-rate",
        "bytes-consumed-total" => "bytes-consumed-rate",
        "fetch-total" => "fetch-rate",
        "join-total" => "join-rate",
        "heartbeat-total" => "heartbeat-rate",
        "commit-total" => "commit-rate",
        _ => return None,
    })
}

fn description(name: &str) -> &'static str {
    match name {
        "connection-count" => "The current number of active connections.",
        "connection-creation-total" => "The total number of new connections established",
        "connection-creation-rate" => "The number of new connections established per second",
        "connection-close-total" => "The total number of connections closed",
        "connection-close-rate" => "The number of connections closed per second",
        "request-total" => "The total number of requests sent",
        "request-rate" => "The number of requests sent per second",
        "response-total" => "The total number of responses received",
        "response-rate" => "The number of responses received per second",
        "outgoing-byte-total" => "The total number of outgoing bytes",
        "outgoing-byte-rate" => "The number of outgoing bytes per second",
        "incoming-byte-total" => "The total number of incoming bytes",
        "incoming-byte-rate" => "The number of incoming bytes per second",
        "network-io-total" => "The total number of network operations (reads or writes) on all connections",
        "network-io-rate" => "The number of network operations (reads or writes) on all connections per second",
        "request-latency-avg" => "The average request latency in ms",
        "request-latency-max" => "The maximum request latency in ms",
        "record-send-total" => "The total number of records sent.",
        "record-send-rate" => "The average number of records sent per second.",
        "record-error-total" => "The total number of record sends that resulted in errors",
        "record-error-rate" => "The average per-second number of record sends that resulted in errors",
        "record-retry-total" => "The total number of retried record sends",
        "record-retry-rate" => "The average per-second number of retried record sends",
        "batch-size-avg" => "The average number of bytes sent per partition per-request.",
        "batch-size-max" => "The max number of bytes sent per partition per-request.",
        "records-per-request-avg" => "The average number of records per request.",
        "record-queue-time-avg" => "The average time in ms record batches spent in the send buffer.",
        "record-queue-time-max" => "The maximum time in ms record batches spent in the send buffer.",
        "produce-throttle-time-avg" => "The average time in ms a request was throttled by a broker",
        "produce-throttle-time-max" => "The maximum time in ms a request was throttled by a broker",
        "buffer-total-bytes" => {
            "The maximum amount of buffer memory the client can use (whether or not it is currently used)."
        }
        "buffer-available-bytes" => {
            "The total amount of buffer memory that is not being used (either unallocated or in the free list)."
        }
        "metadata-age" => "The age in seconds of the current producer metadata being used.",
        "requests-in-flight" => "The current number of in-flight requests awaiting a response.",
        "byte-total" => "The total number of bytes sent for a topic.",
        "byte-rate" => "The average number of bytes sent per second for a topic.",
        "records-consumed-total" => "The total number of records consumed for a topic.",
        "records-consumed-rate" => "The average number of records consumed per second for a topic.",
        "bytes-consumed-total" => "The total number of bytes consumed for a topic.",
        "bytes-consumed-rate" => "The average number of bytes consumed per second for a topic.",
        "fetch-total" => "The total number of fetch requests.",
        "fetch-rate" => "The number of fetch requests per second.",
        "fetch-throttle-time-avg" => "The average throttle time in ms",
        "fetch-throttle-time-max" => "The maximum throttle time in ms",
        "records-lag-max" => "The max lag of the partition.",
        "records-lag-avg" => "The average lag of the partition.",
        "records-lag" => "The latest lag of the partition.",
        "records-lead-min" => "The min lead of the partition.",
        "records-lead-avg" => "The average lead of the partition.",
        "records-lead" => "The latest lead of the partition.",
        "assigned-partitions" => "The number of partitions currently assigned to this consumer",
        "rebalance-total" => {
            "The total number of successful rebalance events, each event is composed of several failed re-trials \
             until it succeeded"
        }
        "last-rebalance-seconds-ago" => "The number of seconds since the last successful rebalance event",
        "join-total" => "The total number of group joins",
        "join-rate" => "The number of group joins per second",
        "heartbeat-total" => "The total number of heartbeats",
        "heartbeat-rate" => "The number of heartbeats per second",
        "commit-total" => "The total number of commit calls",
        "commit-rate" => "The number of commit calls per second",
        "start-time-ms" => "Metric indicating start-time-ms",
        _ => "",
    }
}

/// A double as Java's `Double.toString` writes it.
pub fn java_double(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf".into() } else { "-Inf".into() };
    }
    let a = v.abs();
    if a == 0.0 || (1e-3..1e7).contains(&a) {
        let s = format!("{v}");
        if s.contains('.') { s } else { format!("{s}.0") }
    } else {
        let s = format!("{v:e}");
        let (mantissa, exponent) = s.split_once('e').unwrap_or((&s, "0"));
        let mantissa = if mantissa.contains('.') { mantissa.to_owned() } else { format!("{mantissa}.0") };
        format!("{mantissa}E{exponent}")
    }
}

/// Label value as the text format writes it.
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// A tag value in an MBean name, as Kafka's `Sanitizer.jmxSanitize` writes it.
fn jmx_value(v: &str) -> String {
    let plain = v.chars().all(|c| c.is_alphanumeric() || c == '_' || "-%. \t".contains(c));
    if plain {
        return v.to_owned();
    }
    let mut out = String::from("\"");
    for c in v.chars() {
        match c {
            '"' | '*' | '?' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

struct Rule {
    pattern: Regex,
    name: &'static str,
    counter: bool,
    labels: &'static [(&'static str, &'static str)],
}

/// The Kafka rules of the Java bridge's `jmx_metrics_config.yaml`, in its order.
static RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| {
    let rule = |pattern: &str, name, counter, labels| Rule {
        // As the JMX exporter compiles them.
        pattern: Regex::new(&format!("^.*(?:{pattern})$")).expect("valid rule"),
        name,
        counter,
        labels,
    };
    const TOPIC: &[(&str, &str)] = &[("type", "$1"), ("clientId", "$2"), ("topic", "$3")];
    const CLIENT: &[(&str, &str)] = &[("type", "$2"), ("clientId", "$3")];
    vec![
        rule(
            r"kafka.producer<type=(.+), client-id=(.+), topic=(.+)><>([a-z-]+)-total",
            "strimzi_bridge_kafka_producer_$4_total",
            true,
            TOPIC,
        ),
        rule(
            r"kafka.producer<type=(.+), client-id=(.+), topic=(.+)><>([a-z-]+)",
            "strimzi_bridge_kafka_producer_$4",
            false,
            TOPIC,
        ),
        rule(
            r"kafka.consumer<type=(.+), client-id=(.+), topic=(.+)><>([a-z-]+)-total",
            "strimzi_bridge_kafka_consumer_$4_total",
            true,
            TOPIC,
        ),
        rule(
            r"kafka.consumer<type=(.+), client-id=(.+), topic=(.+)><>([a-z-]+)",
            "strimzi_bridge_kafka_consumer_$4",
            false,
            TOPIC,
        ),
        rule(
            r"kafka.(\w+)<type=(.+), client-id=(.+)><>([a-z-]+-total-[a-z-]+)",
            "strimzi_bridge_kafka_$1_$4",
            false,
            CLIENT,
        ),
        rule(
            r"kafka.(\w+)<type=(.+), client-id=(.+)><>([a-z-]+)-total",
            "strimzi_bridge_kafka_$1_$4_total",
            true,
            CLIENT,
        ),
        rule(r"kafka.(\w+)<type=(.+), client-id=(.+)><>([a-z-]+)", "strimzi_bridge_kafka_$1_$4", false, CLIENT),
    ]
});

/// A metric name as the JMX exporter cleans it: lower case, other characters as `_`, no repeated `_`.
fn jmx_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for c in name.to_lowercase().chars() {
        let c = if c.is_ascii_alphanumeric() || c == ':' || c == '_' { c } else { '_' };
        if !(c == '_' && out.ends_with('_')) {
            out.push(c);
        }
    }
    out
}

fn substitute(template: &str, captures: &fancy_regex::Captures<'_>) -> String {
    let mut out = String::new();
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '$' && chars.peek().is_some_and(char::is_ascii_digit) {
            let mut n = String::new();
            while let Some(d) = chars.peek().filter(|d| d.is_ascii_digit()) {
                n.push(*d);
                chars.next();
            }
            out.push_str(captures.get(n.parse().unwrap_or(0)).map_or("", |m| m.as_str()));
        } else {
            out.push(c);
        }
    }
    out
}

/// One series of the text format.
struct Series {
    counter: bool,
    help: String,
    lines: Vec<String>,
}

fn labels(pairs: &mut [(String, String)]) -> String {
    pairs.sort();
    let inner: Vec<String> = pairs.iter().map(|(k, v)| format!("{k}=\"{}\"", escape(v))).collect();
    format!("{{{}}}", inner.join(","))
}

/// The Kafka metrics of all clients, in the text format.
pub fn render(format: Format) -> String {
    let clients: Vec<Arc<ClientMetrics>> = {
        let mut list = CLIENTS.lock().unwrap_or_else(PoisonError::into_inner);
        list.retain(|c| c.strong_count() > 0);
        list.iter().filter_map(Weak::upgrade).collect()
    };
    let mut families: BTreeMap<String, Series> = BTreeMap::new();
    for client in clients.iter().filter(|c| format == Format::Jmx || c.reporter.is_some()) {
        for s in client.current() {
            let tags = std::iter::once(("client-id", client.client_id.clone())).chain(s.tags.iter().cloned());
            match format {
                Format::Jmx => {
                    let properties: Vec<String> = std::iter::once(("type", s.group.clone()))
                        .chain(tags)
                        .map(|(k, v)| format!("{k}={}", jmx_value(&v)))
                        .collect();
                    let bean = format!("kafka.{}<{}><>{}", domain(client.role), properties.join(", "), s.name);
                    let Some((rule, captures)) =
                        RULES.iter().find_map(|r| r.pattern.captures(&bean).ok().flatten().map(|c| (r, c)))
                    else {
                        continue;
                    };
                    let name = jmx_name(&substitute(rule.name, &captures));
                    let mut pairs: Vec<(String, String)> =
                        rule.labels.iter().map(|(k, v)| ((*k).to_owned(), substitute(v, &captures))).collect();
                    let line = format!("{name}{} {}", labels(&mut pairs), java_double(s.value));
                    let family = families.entry(name).or_insert_with(|| Series {
                        counter: rule.counter,
                        help: format!(
                            "{} kafka.{}:name=null,type={},attribute={}",
                            description(s.name),
                            domain(client.role),
                            s.group,
                            s.name
                        ),
                        lines: Vec::new(),
                    });
                    family.lines.push(line);
                }
                Format::Reporter => {
                    let name = format!(
                        "kafka_{}_{}_{}",
                        domain(client.role).replace('.', "_"),
                        s.group.replace('-', "_"),
                        s.name.replace('-', "_")
                    );
                    if !client.reporter.as_ref().is_some_and(|r| r.is_match(&name).unwrap_or(false)) {
                        continue;
                    }
                    let mut pairs: Vec<(String, String)> = tags.map(|(k, v)| (k.replace('-', "_"), v)).collect();
                    let line = format!("{name}{} {}", labels(&mut pairs), java_double(s.value));
                    let family = families.entry(name.clone()).or_insert_with(|| Series {
                        counter: false,
                        help: format!("Use {name} in allowlist"),
                        lines: Vec::new(),
                    });
                    family.lines.push(line);
                }
            }
        }
    }
    let mut out = String::new();
    for (name, family) in families {
        let kind = if family.counter { "counter" } else { "gauge" };
        let _ = writeln!(out, "# HELP {name} {}\n# TYPE {name} {kind}", family.help);
        for line in family.lines {
            out.push_str(&line);
            out.push('\n');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_like_java() {
        assert_eq!(java_double(0.0), "0.0");
        assert_eq!(java_double(29.0), "29.0");
        assert_eq!(java_double(32.927598079627565), "32.927598079627565");
        assert_eq!(java_double(1.797193373878e12), "1.797193373878E12");
        assert_eq!(java_double(1e7), "1.0E7");
        assert_eq!(java_double(0.0005), "5.0E-4");
        assert_eq!(java_double(-1.0), "-1.0");
    }

    #[test]
    fn names_through_the_jmx_rules() {
        let consumer = register(
            Role::Consumer,
            "c1",
            Some(Regex::new("^(?:kafka_consumer_consumer_(fetch_manager|node)_metrics.*)$").unwrap()),
            0.0,
        );
        consumer.consumed("probe", 10);
        {
            use rdkafka::statistics::{Broker, ConsumerGroup, Partition, Topic};
            let mut stats = Statistics::default();
            let broker = |nodeid, source: &str| Broker {
                nodeid,
                source: source.into(),
                state: "UP".into(),
                tx: 7,
                ..Broker::default()
            };
            stats.brokers.insert("b1".into(), broker(1, "learned"));
            stats.brokers.insert("coordinator".into(), broker(1, "logical"));
            let partition = Partition {
                partition: 0,
                desired: true,
                hi_offset: 8,
                app_offset: 5,
                lo_offset: 0,
                ..Partition::default()
            };
            let topic = Topic { topic: "probe".into(), partitions: [(0, partition)].into(), ..Topic::default() };
            stats.topics.insert("probe".into(), topic);
            stats.cgrp = Some(ConsumerGroup { assignment_size: 1, ..ConsumerGroup::default() });
            consumer.statistics(stats);
        }
        let jmx = render(Format::Jmx);
        // Greedy rules put the partition into the topic label and the node into the client one, as in Java.
        assert!(jmx.contains(
            "strimzi_bridge_kafka_consumer_records_lag{clientId=\"c1\",topic=\"probe, partition=0\",type=\"consumer-fetch-manager-metrics\"} 3.0"
        ), "{jmx}");
        assert!(jmx.contains(
            "strimzi_bridge_kafka_consumer_request_total{clientId=\"c1, node-id=node-1\",type=\"consumer-node-metrics\"} 7.0"
        ));
        assert!(jmx.contains("# TYPE strimzi_bridge_kafka_consumer_records_consumed_total counter"));
        assert!(jmx.contains(
            "strimzi_bridge_kafka_consumer_records_consumed_total{clientId=\"c1\",topic=\"probe\",type=\"consumer-fetch-manager-metrics\"} 1.0"
        ));
        assert!(jmx.contains("strimzi_bridge_kafka_consumer_assigned_partitions{clientId=\"c1\",type=\"consumer-coordinator-metrics\"} 1.0"));
        let reporter = render(Format::Reporter);
        assert!(reporter.contains(
            "kafka_consumer_consumer_fetch_manager_metrics_records_lag{client_id=\"c1\",partition=\"0\",topic=\"probe\"} 3.0"
        ));
        // Not in the allow list.
        assert!(!reporter.contains("kafka_consumer_consumer_metrics_"), "{reporter}");
        assert!(
            reporter.contains(
                "kafka_consumer_consumer_node_metrics_request_total{client_id=\"c1\",node_id=\"node-1\"} 7.0"
            )
        );
        // An admin client has no series in JMX mode: its domain, kafka.admin.client, matches no rule.
        let admin = register(Role::Admin, "adminclient-1", None, 0.0);
        let stats = consumer.state().stats.clone().unwrap();
        admin.statistics(stats);
        assert!(!render(Format::Jmx).contains("adminclient-1"));
        drop((consumer, admin));
        assert_eq!(render(Format::Jmx), "");
    }
}
