//! Consumer instances with the position and commit semantics of the Java client.
//!
//! The API exposes details on which librdkafka and the Java client differ: where a consumer starts, what an empty
//! commit request commits and when automatic commits happen. Positions are therefore tracked here and handed to
//! librdkafka explicitly, instead of relying on its offset store.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fancy_regex::Regex;
use rdkafka::client::ClientContext;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, RebalanceProtocol};
use rdkafka::error::KafkaError;
use rdkafka::message::{Headers, Message};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::{RDKafkaErrorCode as Code, RDKafkaRespErr};
use serde_json::Value;

use crate::config::Props;
use crate::kafka::{self, Refusal, Role};
use crate::metrics::Metrics;
use crate::records::{self, Format};

pub type Partition = (String, i32);

/// Most time that closing a consumer waits for the group's coordinator, as `KafkaConsumer.close()`.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Most memory reserved for a response before its records are known.
const MAX_RESERVED: usize = 1024 * 1024;

/// Where the next record of a partition is read from.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Position {
    /// Committed offset, or the reset policy without one.
    Initial,
    /// The reset policy, after the position went out of range.
    Reset,
    Beginning,
    End,
    At(i64),
}

#[derive(Clone, Copy, Debug)]
struct Slot {
    position: Position,
    /// Whether librdkafka is already fetching from this position.
    applied: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Reset {
    Earliest,
    Latest,
    None,
    /// The first record not older than this, or the end.
    ByDuration(Duration),
}

struct Shared {
    slots: Mutex<BTreeMap<Partition, Slot>>,
    reset: Reset,
    auto_commit: bool,
    timeout: Duration,
    group: String,
    refusal: Refusal,
    group_denied: AtomicBool,
    /// The group's coordinator answered, so that commits do not wait for it.
    coordinator_known: AtomicBool,
}

type Client = BaseConsumer<Context>;

struct Context(Arc<Shared>);

impl ClientContext for Context {
    fn error(&self, error: KafkaError, reason: &str) {
        if error.rdkafka_error_code() == Some(Code::GroupAuthorizationFailed) {
            self.0.group_denied.store(true, Ordering::Relaxed);
        }
        self.0.refusal.observe(&error, reason);
    }

    fn stats(&self, statistics: rdkafka::statistics::Statistics) {
        self.0.refusal.statistics(statistics);
    }
}

impl ConsumerContext for Context {
    /// Runs inside `poll`. Starting offsets are resolved here so that they are known (and committable) even for
    /// partitions without records, as in the Java client.
    fn rebalance(&self, client: &BaseConsumer<Self>, event: RDKafkaRespErr, tpl: &mut TopicPartitionList) {
        let cooperative = matches!(client.rebalance_protocol(), RebalanceProtocol::Cooperative);
        let partitions = partitions_of(tpl);
        let result = if event == RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS {
            tracing::info!("Partitions assigned {partitions:?}");
            self.0.coordinator_known.store(true, Ordering::Relaxed);
            self.0.group_denied.store(false, Ordering::Relaxed);
            let wanted = partitions.iter().map(|p| (p.clone(), Position::Initial)).collect();
            match self.0.resolve(client, &wanted, self.0.timeout) {
                Ok(offsets) => {
                    let mut slots = self.0.slots();
                    for (p, offset) in offsets {
                        let _ = tpl.set_partition_offset(&p.0, p.1, Offset::Offset(offset));
                        slots.insert(p, Slot { position: Position::At(offset), applied: true });
                    }
                }
                Err(e) => {
                    // librdkafka will look the offsets up itself; positions follow from the records received.
                    tracing::warn!("Cannot resolve starting offsets: {}", e.message());
                    let mut slots = self.0.slots();
                    for p in partitions {
                        slots.insert(p, Slot { position: Position::Initial, applied: true });
                    }
                }
            }
            if cooperative { client.incremental_assign(tpl) } else { client.assign(tpl) }
        } else {
            tracing::info!("Partitions revoked {partitions:?}");
            if self.0.auto_commit && !client.assignment_lost() {
                self.0.commit_positions(client, Some(&partitions), CommitMode::Sync);
            }
            self.0.slots().retain(|p, _| !partitions.contains(p));
            if cooperative { client.incremental_unassign(tpl) } else { client.unassign() }
        };
        if let Err(e) = result {
            tracing::error!("Rebalance failed: {e}");
        }
    }
}

enum ResolveError {
    NoOffset(Vec<Partition>),
    Kafka(KafkaError),
}

impl ResolveError {
    fn message(&self) -> String {
        match self {
            ResolveError::NoOffset(p) => format!(
                "org.apache.kafka.clients.consumer.NoOffsetForPartitionException: Undefined offset with no reset \
                 policy for partitions: [{}]",
                p.iter().map(|(t, p)| format!("{t}-{p}")).collect::<Vec<_>>().join(", ")
            ),
            ResolveError::Kafka(e) => e.to_string(),
        }
    }
}

impl Shared {
    /// A request succeeded, so refusals seen before are over.
    fn accepted(&self) {
        self.refusal.clear();
        self.group_denied.store(false, Ordering::Relaxed);
    }

    /// The broker refuses this client: text of the exception the Java client throws.
    fn refused(&self) -> Option<String> {
        self.refusal.exception().or_else(|| {
            self.group_denied.load(Ordering::Relaxed).then(|| {
                format!(
                    "org.apache.kafka.common.errors.GroupAuthorizationException: Not authorized to access group: {}",
                    self.group
                )
            })
        })
    }

    fn slots(&self) -> MutexGuard<'_, BTreeMap<Partition, Slot>> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Turns positions into offsets, asking the brokers when needed.
    fn resolve(
        &self,
        client: &Client,
        wanted: &BTreeMap<Partition, Position>,
        timeout: Duration,
    ) -> Result<BTreeMap<Partition, i64>, ResolveError> {
        let mut wanted = wanted.clone();
        let initial: Vec<Partition> =
            wanted.iter().filter(|(_, p)| **p == Position::Initial).map(|(k, _)| k.clone()).collect();
        // Partitions the reset policy decides for.
        let mut by_policy: Vec<Partition> =
            wanted.iter().filter(|(_, p)| **p == Position::Reset).map(|(k, _)| k.clone()).collect();
        if !initial.is_empty() {
            let query = list(initial.iter().map(|p| (p, Offset::Invalid))).map_err(ResolveError::Kafka)?;
            let committed = client.committed_offsets(query, timeout).map_err(ResolveError::Kafka)?;
            for e in committed.elements() {
                e.error().map_err(ResolveError::Kafka)?;
                let partition = (e.topic().to_owned(), e.partition());
                match e.offset() {
                    Offset::Offset(o) => {
                        wanted.insert(partition, Position::At(o));
                    }
                    _ => by_policy.push(partition),
                }
            }
        }
        match self.reset {
            _ if by_policy.is_empty() => {}
            Reset::Earliest | Reset::Latest => {
                let position = if self.reset == Reset::Earliest { Position::Beginning } else { Position::End };
                wanted.extend(by_policy.into_iter().map(|p| (p, position)));
            }
            Reset::None => return Err(ResolveError::NoOffset(by_policy)),
            Reset::ByDuration(age) => {
                // As the Java client computes it; before 1970 every record is newer.
                let since = SystemTime::now().checked_sub(age).and_then(|t| t.duration_since(UNIX_EPOCH).ok());
                let since = since.map_or(0, |d| d.as_millis() as i64);
                let query = list(by_policy.iter().map(|p| (p, Offset::Offset(since)))).map_err(ResolveError::Kafka)?;
                let found = client.offsets_for_times(query, timeout).map_err(ResolveError::Kafka)?;
                for e in found.elements() {
                    e.error().map_err(ResolveError::Kafka)?;
                    let position = match e.offset() {
                        Offset::Offset(o) if o >= 0 => Position::At(o),
                        // No record that recent.
                        _ => Position::End,
                    };
                    wanted.insert((e.topic().to_owned(), e.partition()), position);
                }
            }
        }
        wanted
            .into_iter()
            .map(|(p, position)| {
                let offset = match position {
                    Position::At(o) => o,
                    Position::Beginning | Position::End | Position::Initial | Position::Reset => {
                        let (low, high) = client.fetch_watermarks(&p.0, p.1, timeout).map_err(ResolveError::Kafka)?;
                        if position == Position::End { high } else { low }
                    }
                };
                Ok((p, offset))
            })
            .collect()
    }

    fn commit_positions(&self, client: &Client, only: Option<&[Partition]>, mode: CommitMode) {
        let offsets: Vec<(Partition, Offset)> = self
            .slots()
            .iter()
            .filter(|(p, _)| only.is_none_or(|o| o.contains(p)))
            .filter_map(|(p, s)| match s.position {
                Position::At(o) => Some((p.clone(), Offset::Offset(o))),
                _ => None,
            })
            .collect();
        if offsets.is_empty() {
            return;
        }
        let result = list(offsets.iter().map(|(p, o)| (p, *o))).and_then(|tpl| client.commit(&tpl, mode));
        if let Err(e) = result {
            tracing::warn!("Automatic offset commit failed: {e}");
        }
    }
}

/// A duration as Java's `Duration.parse` reads it (ISO-8601 `PnDTnHnMn.nS`), if it is not negative.
fn java_duration(text: &str) -> Option<Duration> {
    let (negative, rest) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let rest = rest.strip_prefix(['P', 'p'])?;
    let (date, time) = match rest.find(['T', 't']) {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    // A signed decimal number followed by its unit letter, in this order of units.
    fn fields<'a>(mut text: &'a str, units: &[char]) -> Option<Vec<(char, &'a str)>> {
        let mut out = Vec::new();
        let mut allowed = units.iter();
        while !text.is_empty() {
            let end = text.find(|c: char| c.is_ascii_alphabetic())?;
            let unit = text[end..].chars().next()?.to_ascii_uppercase();
            allowed.find(|u| **u == unit)?;
            out.push((unit, &text[..end]));
            text = &text[end + 1..];
        }
        Some(out)
    }
    let integer = |n: &str| -> Option<i128> {
        let digits = n.strip_prefix(['+', '-']).unwrap_or(n);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value: i128 = digits.parse().ok().filter(|v: &i128| *v <= i64::MAX as i128 + 1)?;
        Some(if n.starts_with('-') { -value } else { value })
    };
    let date = fields(date, &['D'])?;
    let time = match time {
        Some(t) => Some(fields(t, &['H', 'M', 'S']).filter(|f| !f.is_empty())?),
        None => None,
    };
    if date.is_empty() && time.is_none() {
        return None;
    }
    let mut nanos: i128 = 0;
    for (unit, n) in date.into_iter().chain(time.into_iter().flatten()) {
        nanos += match unit {
            'D' => integer(n)? * 86_400_000_000_000,
            'H' => integer(n)? * 3_600_000_000_000,
            'M' => integer(n)? * 60_000_000_000,
            _ => {
                let (whole, fraction) = match n.find(['.', ',']) {
                    Some(i) => (&n[..i], &n[i + 1..]),
                    None => (n, ""),
                };
                if fraction.len() > 9 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                let seconds = integer(whole)?;
                let fraction: i128 = format!("{fraction:0<9}").parse().ok()?;
                seconds * 1_000_000_000 + if whole.starts_with('-') { -fraction } else { fraction }
            }
        };
    }
    if negative {
        nanos = -nanos;
    }
    // Java keeps whole seconds in a long.
    if nanos.div_euclid(1_000_000_000) > i64::MAX as i128 || nanos < 0 {
        return None;
    }
    Some(Duration::new((nanos / 1_000_000_000) as u64, (nanos % 1_000_000_000) as u32))
}

fn partitions_of(tpl: &TopicPartitionList) -> Vec<Partition> {
    tpl.elements().iter().map(|e| (e.topic().to_owned(), e.partition())).collect()
}

fn list<'a>(items: impl Iterator<Item = (&'a Partition, Offset)>) -> Result<TopicPartitionList, KafkaError> {
    let mut tpl = TopicPartitionList::new();
    for (p, offset) in items {
        tpl.add_partition_offset(&p.0, p.1, offset)?;
    }
    Ok(tpl)
}

fn topics_denied<S: std::borrow::Borrow<str>>(topics: &[S]) -> String {
    format!(
        "org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [{}]",
        topics.join(", ")
    )
}

/// Failure of a consumer operation: HTTP status and message.
pub type Failure = (u16, String);

fn internal(message: impl Into<String>) -> Failure {
    (500, message.into())
}

const NOT_SUBSCRIBED: &str = "Consumer is not subscribed to any topics or assigned any partitions";
const EXCLUSIVE: &str = "Subscriptions to topics, partitions, and patterns are mutually exclusive.";

/// What the instance reads, as seen by the API. The Java bridge keeps these flags apart from the Kafka client: an
/// empty list of topics leaves the flag set but the client without subscription.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Nothing,
    Subscribed,
    Assigned,
}

struct Pattern {
    regex: Regex,
    matched: Vec<String>,
    refreshed: Option<Instant>,
}

pub struct Consumer {
    client: Arc<Client>,
    shared: Arc<Shared>,
    mode: Mode,
    /// Whether the Kafka client has a subscription or assignment.
    active: bool,
    manual: bool,
    manual_started: bool,
    pattern: Option<Pattern>,
    max_poll_records: usize,
    /// Size of the last response with records, to reserve memory for the next one.
    response_size: usize,
    auto_commit_interval: Duration,
    next_auto_commit: Instant,
    metadata_max_age: Duration,
}

impl Consumer {
    /// `request` holds the settings given in the API call, with their Java names.
    pub fn new(base: &Props, request: Props, metrics: Option<Arc<Metrics>>) -> Result<Self, Failure> {
        let mut props = base.clone();
        props.extend(request);
        let invalid = |m: String| (422, m);
        let get = |k: &str| props.get(k).map(String::as_str);
        let bad = |k: &str, v: &str, why: &str| (422, format!("Invalid value {v} for configuration {k}: {why}"));
        // Kafka trims string settings.
        let reset = match get("auto.offset.reset").map_or("latest", str::trim) {
            "earliest" => Reset::Earliest,
            "latest" => Reset::Latest,
            "none" => Reset::None,
            v if let Some(age) = v.strip_prefix("by_duration:").and_then(java_duration) => Reset::ByDuration(age),
            v => {
                return Err(bad(
                    "auto.offset.reset",
                    v,
                    &format!(
                        "Invalid value `{v}` for configuration auto.offset.reset. The value must be either 'earliest', \
                 'latest', 'none' or of the format 'by_duration:<PnDTnHnMn.nS.>'."
                    ),
                ));
            }
        };
        if let Some(v) = get("isolation.level").filter(|v| !["read_committed", "read_uncommitted"].contains(v)) {
            return Err(bad("isolation.level", v, "String must be one of: read_committed, read_uncommitted"));
        }
        for key in ["fetch.min.bytes", "request.timeout.ms"] {
            let n = kafka::number(&props, key, 0).map_err(invalid)?;
            if n < 0 {
                return Err(bad(key, &n.to_string(), "Value must be at least 0"));
            }
        }
        let auto_commit = get("enable.auto.commit").is_none_or(|v| v.eq_ignore_ascii_case("true"));
        let auto_commit_interval = kafka::millis(&props, "auto.commit.interval.ms", 5000).map_err(invalid)?;
        let mut config = kafka::client_config(Role::Consumer, &props).map_err(invalid)?;
        let measured = kafka::measure(Role::Consumer, &mut config, &props, metrics.as_deref()).map_err(invalid)?;
        let shared = Arc::new(Shared {
            slots: Mutex::default(),
            reset,
            auto_commit,
            timeout: kafka::millis(&props, "default.api.timeout.ms", 60_000).map_err(invalid)?,
            group: get("group.id").unwrap_or_default().to_owned(),
            refusal: Refusal::measured(measured),
            group_denied: AtomicBool::new(false),
            coordinator_known: AtomicBool::new(false),
        });
        let client =
            config.create_with_context(Context(shared.clone())).map_err(|e: KafkaError| (422, e.to_string()))?;
        let client = Arc::new(client);
        crate::oauth::attach(&props, &client).map_err(invalid)?;
        Ok(Consumer {
            client,
            shared,
            mode: Mode::Nothing,
            active: false,
            manual: false,
            manual_started: false,
            pattern: None,
            max_poll_records: kafka::number(&props, "max.poll.records", 500).map_err(invalid)?.max(1) as usize,
            response_size: 4096,
            auto_commit_interval,
            next_auto_commit: Instant::now() + auto_commit_interval,
            metadata_max_age: kafka::millis(&props, "metadata.max.age.ms", 300_000).map_err(invalid)?,
        })
    }

    pub fn subscribe(&mut self, body: &Value) -> Result<(), Failure> {
        let topics = body.get("topics").and_then(Value::as_array);
        let pattern = body.get("topic_pattern").and_then(Value::as_str);
        if topics.is_some() && pattern.is_some() || self.mode == Mode::Assigned {
            return Err((409, EXCLUSIVE.into()));
        }
        match (topics, pattern) {
            (Some(topics), _) => {
                let topics: Vec<&str> = topics.iter().filter_map(Value::as_str).collect();
                self.pattern = None;
                if topics.is_empty() {
                    self.stop();
                } else {
                    tracing::info!("Subscribe to topics {topics:?}");
                    self.client.subscribe(&topics).map_err(|e| internal(e.to_string()))?;
                    self.active = true;
                }
            }
            (None, Some(pattern)) => {
                tracing::info!("Subscribe to topics with pattern {pattern}");
                let regex = Regex::new(&format!("\\A(?:{pattern})\\z"))
                    .map_err(|e| internal(format!("java.util.regex.PatternSyntaxException: {e}")))?;
                self.pattern = Some(Pattern { regex, matched: Vec::new(), refreshed: None });
                self.active = true;
            }
            (None, None) => return Err((422, "A list (of Topics type) or a topic_pattern must be specified.".into())),
        }
        self.mode = Mode::Subscribed;
        Ok(())
    }

    pub fn assign(&mut self, partitions: Vec<Partition>) -> Result<(), Failure> {
        if self.mode == Mode::Subscribed {
            return Err((409, EXCLUSIVE.into()));
        }
        self.mode = Mode::Assigned;
        if partitions.is_empty() {
            self.stop();
            return Ok(());
        }
        tracing::info!("Assigning to topics partitions {partitions:?}");
        if self.shared.auto_commit {
            self.shared.commit_positions(&self.client, None, CommitMode::Async);
        }
        let mut slots = self.shared.slots();
        // Partitions that stay assigned keep their position.
        let mut next: BTreeMap<Partition, Slot> = BTreeMap::new();
        for p in partitions {
            let position = slots.get(&p).map_or(Position::Initial, |s| s.position);
            next.insert(p, Slot { position, applied: false });
        }
        *slots = next;
        (self.active, self.manual, self.manual_started) = (true, true, false);
        Ok(())
    }

    pub fn unsubscribe(&mut self) {
        tracing::info!("Unsubscribe from topics");
        self.stop();
        self.mode = Mode::Nothing;
    }

    /// Drops the subscription or assignment of the Kafka client.
    fn stop(&mut self) {
        if self.manual {
            if let Err(e) = self.client.unassign() {
                tracing::warn!("Cannot drop the assignment: {e}");
            }
            self.shared.slots().clear();
        } else if self.active {
            // Without positions the revocation has nothing to commit: the Java client does not commit here either.
            self.shared.slots().clear();
            self.client.unsubscribe();
            // Leaving the group is confirmed by a rebalance event, served by polling.
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.client.assignment().is_ok_and(|a| a.count() > 0) && Instant::now() < deadline {
                let _ = self.client.poll(Duration::from_millis(50));
            }
            self.shared.slots().clear();
        }
        (self.active, self.manual, self.manual_started, self.pattern) = (false, false, false, None);
    }

    pub fn assignment(&self) -> Vec<Partition> {
        self.shared.slots().keys().cloned().collect()
    }

    pub fn check_subscribed(&self) -> Result<(), Failure> {
        if self.mode == Mode::Nothing { Err(internal(NOT_SUBSCRIBED)) } else { Ok(()) }
    }

    /// Reads records into a JSON array of the given embedded format.
    pub fn poll(&mut self, format: Format, timeout: Duration) -> Result<Vec<u8>, Failure> {
        self.check_subscribed()?;
        if !self.active {
            return Err(internal(format!("java.lang.IllegalStateException: {NOT_SUBSCRIBED}")));
        }
        let deadline = Instant::now() + timeout;
        if self.shared.auto_commit && Instant::now() >= self.next_auto_commit {
            // Only records returned by previous polls are committed: they count as processed from now on.
            self.shared.commit_positions(&self.client, None, CommitMode::Async);
            self.next_auto_commit = Instant::now() + self.auto_commit_interval;
        }
        self.refresh_pattern(timeout)?;
        self.apply_positions(timeout)?;

        let mut out = vec![b'['];
        let mut partition: Partition = (String::new(), -1);
        let mut failure = None;
        let mut count = 0;
        while count < self.max_poll_records {
            let wait = if count == 0 { deadline.saturating_duration_since(Instant::now()) } else { Duration::ZERO };
            match self.client.poll(wait) {
                Some(Ok(m)) => {
                    // Records mostly come in runs from one partition.
                    if partition.1 != m.partition() || partition.0 != m.topic() {
                        partition = (m.topic().to_owned(), m.partition());
                    }
                    match self.shared.slots().get_mut(&partition) {
                        Some(slot) => slot.position = Position::At(m.offset() + 1),
                        // Already fetched when the partition was taken away.
                        None => continue,
                    }
                    if count == 0 {
                        out.reserve(self.response_size);
                    }
                    count += 1;
                    if let Some(metrics) = &self.shared.refusal.1 {
                        metrics.consumed(m.topic(), m.key_len() + m.payload_len());
                    }
                    crate::telemetry::record_received(
                        m.topic(),
                        m.headers()
                            .map(|h| h.iter().filter_map(|h| Some((h.key, std::str::from_utf8(h.value?).ok()?)))),
                    );
                    if failure.is_none() {
                        failure = records::append_message(&mut out, format, &m).err();
                    }
                }
                Some(Err(e))
                    if matches!(self.shared.reset, Reset::ByDuration(_))
                        && e.rdkafka_error_code() == Some(Code::AutoOffsetReset) =>
                {
                    // librdkafka has no reset by time: it stops at the out of range position and the bridge seeks.
                    self.reset_out_of_range(deadline.saturating_duration_since(Instant::now()))?;
                }
                Some(Err(e)) => {
                    if let Some(message) = self.fatal(&e) {
                        return Err(internal(message));
                    }
                    tracing::debug!("Ignored while polling: {e}");
                }
                // `None` also means that an event other than a record was served.
                None if count == 0 && Instant::now() < deadline => {}
                None => break,
            }
        }
        match failure {
            Some(message) => Err((406, message)),
            // librdkafka reports that the group is denied once, the Java client at every poll.
            None if count == 0 && !self.manual && self.shared.group_denied.load(Ordering::Relaxed) => {
                Err(internal(self.shared.refused().unwrap_or_default()))
            }
            None => {
                out.push(b']');
                if count > 0 {
                    self.response_size = out.len().min(MAX_RESERVED);
                }
                Ok(out)
            }
        }
    }

    /// Message for the errors the Java client throws from `poll`. Others are temporary and handled by the client.
    fn fatal(&self, e: &KafkaError) -> Option<String> {
        let code = e.rdkafka_error_code()?;
        match code {
            Code::TopicAuthorizationFailed => {
                let mut topics: Vec<String> = self.shared.slots().keys().map(|p| p.0.clone()).collect();
                if let (true, Ok(subscription)) = (topics.is_empty(), self.client.subscription()) {
                    topics = partitions_of(&subscription).into_iter().map(|p| p.0).collect();
                }
                topics.dedup();
                Some(topics_denied(&topics))
            }
            // Partitions assigned by hand are read without the group.
            Code::GroupAuthorizationFailed if self.manual => None,
            Code::GroupAuthorizationFailed | Code::Authentication | Code::SaslAuthenticationFailed | Code::SSL => {
                self.shared.refused()
            }
            Code::ClusterAuthorizationFailed | Code::AutoOffsetReset | Code::Fatal => {
                Some(format!("org.apache.kafka.common.KafkaException: {e}"))
            }
            _ => None,
        }
    }

    /// Matches the pattern against the cluster topics, at the interval the Java client refreshes its metadata.
    fn refresh_pattern(&mut self, timeout: Duration) -> Result<(), Failure> {
        let Some(pattern) = &mut self.pattern else { return Ok(()) };
        let max_age = if pattern.matched.is_empty() { Duration::from_secs(1) } else { self.metadata_max_age };
        if pattern.refreshed.is_some_and(|t| t.elapsed() < max_age) {
            return Ok(());
        }
        let metadata = match self.client.fetch_metadata(None, timeout.max(Duration::from_secs(1))) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("Cannot list topics for the subscription pattern: {e}");
                return Ok(());
            }
        };
        pattern.refreshed = Some(Instant::now());
        let mut matched: Vec<String> = metadata
            .topics()
            .iter()
            .map(|t| t.name())
            .filter(|n| !kafka::is_internal_topic(n) && pattern.regex.is_match(n).unwrap_or(false))
            .map(str::to_owned)
            .collect();
        matched.sort();
        if matched != pattern.matched && !matched.is_empty() {
            let names: Vec<&str> = matched.iter().map(String::as_str).collect();
            self.client.subscribe(&names).map_err(|e| internal(e.to_string()))?;
        }
        pattern.matched = matched;
        Ok(())
    }

    /// Hands positions set since the last poll to librdkafka. They are resolved now and not when they were requested,
    /// as in the Java client: records written in between are part of "the end".
    fn apply_positions(&mut self, timeout: Duration) -> Result<(), Failure> {
        let pending: BTreeMap<Partition, Position> =
            self.shared.slots().iter().filter(|(_, s)| !s.applied).map(|(p, s)| (p.clone(), s.position)).collect();
        if pending.is_empty() {
            return Ok(());
        }
        let offsets = match self.shared.resolve(&self.client, &pending, timeout.max(Duration::from_secs(1))) {
            Ok(offsets) => {
                // Only committed offsets are asked from the group.
                if pending.values().any(|p| *p == Position::Initial) {
                    self.shared.accepted();
                } else {
                    self.shared.refusal.clear();
                }
                offsets
            }
            Err(e @ ResolveError::NoOffset(_)) => return Err(internal(e.message())),
            Err(e) => {
                if let Some(message) = self.refused_now() {
                    return Err(internal(message));
                }
                // Brokers unavailable: the poll returns no records and the next one tries again.
                tracing::warn!("Cannot resolve positions: {}", e.message());
                return Ok(());
            }
        };
        let result = if self.manual && !self.manual_started {
            list(offsets.iter().map(|(p, o)| (p, Offset::Offset(*o)))).and_then(|tpl| self.client.assign(&tpl))
        } else {
            offsets.iter().try_for_each(|(p, offset)| self.seek_client(p, *offset))
        };
        result.map_err(|e| internal(e.to_string()))?;
        self.manual_started = self.manual;
        let mut slots = self.shared.slots();
        for (p, offset) in offsets {
            slots.insert(p, Slot { position: Position::At(offset), applied: true });
        }
        Ok(())
    }

    /// Moves the partitions whose position is out of range to where the reset policy says. librdkafka stopped fetching
    /// them, which a seek does not undo: they are assigned again.
    fn reset_out_of_range(&mut self, timeout: Duration) -> Result<(), Failure> {
        let timeout = timeout.max(Duration::from_secs(1));
        let positions: Vec<(Partition, i64)> = self
            .shared
            .slots()
            .iter()
            .filter_map(|(p, s)| match s.position {
                Position::At(o) => Some((p.clone(), o)),
                _ => None,
            })
            .collect();
        let mut stopped = BTreeMap::new();
        for (p, offset) in positions {
            let Ok((low, high)) = self.client.fetch_watermarks(&p.0, p.1, timeout) else { continue };
            if offset < low || offset > high {
                tracing::info!("Resetting offset for partition {}-{}: {offset} is out of range", p.0, p.1);
                stopped.insert(p, Position::Reset);
            }
        }
        if stopped.is_empty() {
            return Ok(());
        }
        let offsets = self.shared.resolve(&self.client, &stopped, timeout).map_err(|e| internal(e.message()))?;
        let fail = |e: KafkaError| internal(e.to_string());
        if matches!(self.client.rebalance_protocol(), RebalanceProtocol::Cooperative) {
            let restart = list(offsets.iter().map(|(p, o)| (p, Offset::Offset(*o)))).map_err(fail)?;
            self.client.incremental_unassign(&restart).map_err(fail)?;
            self.client.incremental_assign(&restart).map_err(fail)?;
        } else {
            // The whole assignment, the other partitions where they are.
            let current = self.client.assignment().map_err(fail)?;
            let slots = self.shared.slots();
            let all: Vec<(Partition, Offset)> = partitions_of(&current)
                .into_iter()
                .map(|p| {
                    let offset = match (offsets.get(&p).copied(), slots.get(&p).map(|s| s.position)) {
                        (Some(o), _) | (None, Some(Position::At(o))) => Offset::Offset(o),
                        _ => Offset::Invalid,
                    };
                    (p, offset)
                })
                .collect();
            drop(slots);
            let tpl = list(all.iter().map(|(p, o)| (p, *o))).map_err(fail)?;
            self.client.assign(&tpl).map_err(fail)?;
        }
        let mut slots = self.shared.slots();
        for (p, offset) in offsets {
            slots.insert(p, Slot { position: Position::At(offset), applied: true });
        }
        Ok(())
    }

    /// Like `Shared::refused`, after serving the events waiting. Only done while nothing is assigned, as the events
    /// share their queue with the records.
    fn refused_now(&self) -> Option<String> {
        if self.client.assignment().is_ok_and(|a| a.count() == 0) {
            let _ = self.client.poll(Duration::ZERO);
        }
        self.shared.refused()
    }

    /// Waits until the group's coordinator answers. librdkafka holds a commit back for as long as the session timeout
    /// while it knows no coordinator, also when the brokers refuse to name one. Returns whether it
    /// answered in time, or the message of a refusal.
    fn reach_coordinator(&self, offsets: &TopicPartitionList, deadline: Instant) -> Result<bool, String> {
        // librdkafka reports a refusal once and asks again every 500 ms: one seen before may be over by now.
        let mut slice = Duration::from_millis(if self.shared.refused().is_some() { 1000 } else { 50 });
        while !self.shared.coordinator_known.load(Ordering::Relaxed) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(false);
            }
            let answer = self.client.committed_offsets(offsets.clone(), slice.min(left));
            let waiting = answer.err().and_then(|e| e.rdkafka_error_code()).is_some_and(|code| {
                matches!(
                    code,
                    Code::OperationTimedOut
                        | Code::BrokerTransportFailure
                        | Code::AllBrokersDown
                        | Code::WaitingForCoordinator
                )
            });
            if !waiting {
                self.shared.coordinator_known.store(true, Ordering::Relaxed);
            } else {
                self.serve_events();
                if let Some(message) = self.shared.refused() {
                    return Err(message);
                }
            }
            slice = (slice * 2).min(Duration::from_secs(1));
        }
        Ok(true)
    }

    /// Serves the events waiting behind records already fetched. Those records are read again by the next poll.
    fn serve_events(&self) {
        while let Some(event) = self.client.poll(Duration::ZERO) {
            let Ok(m) = event else { continue };
            if let Some(slot) = self.shared.slots().get_mut(&(m.topic().to_owned(), m.partition()))
                && slot.applied
            {
                let position = if let Position::At(o) = slot.position { o } else { m.offset() };
                *slot = Slot { position: Position::At(position), applied: false };
            }
        }
    }

    fn seek_client(&self, p: &Partition, offset: i64) -> Result<(), KafkaError> {
        let deadline = Instant::now() + self.shared.timeout;
        loop {
            match self.client.seek(&p.0, p.1, Offset::Offset(offset), Duration::from_secs(1)) {
                // The partition fetcher may still be starting right after a rebalance.
                Err(KafkaError::Seek(_)) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
                other => return other,
            }
        }
    }

    pub fn seek(&mut self, offsets: &[(Partition, i64)]) -> Result<(), Failure> {
        for (p, offset) in offsets {
            if *offset < 0 {
                return Err(internal("seek offset must not be a negative number"));
            }
            self.set_position(p, Position::At(*offset))?;
        }
        Ok(())
    }

    /// Moves to the beginning or end of the given partitions, or of all assigned ones when none is given.
    pub fn seek_to(&mut self, partitions: &[Partition], end: bool) -> Result<(), Failure> {
        let all;
        let partitions = if partitions.is_empty() {
            all = self.assignment();
            &all
        } else {
            partitions
        };
        partitions.iter().try_for_each(|p| self.set_position(p, if end { Position::End } else { Position::Beginning }))
    }

    fn set_position(&self, p: &Partition, position: Position) -> Result<(), Failure> {
        match self.shared.slots().get_mut(p) {
            Some(slot) => {
                *slot = Slot { position, applied: false };
                Ok(())
            }
            None => Err((404, format!("No current assignment for partition {}-{}", p.0, p.1))),
        }
    }

    /// Commits the given offsets, or the current positions.
    pub fn commit(&mut self, offsets: Option<Vec<(Partition, i64)>>) -> Result<(), Failure> {
        let offsets = offsets.unwrap_or_else(|| {
            let slots = self.shared.slots();
            let known = slots.iter().filter_map(|(p, s)| match s.position {
                Position::At(o) => Some((p.clone(), o)),
                _ => None,
            });
            known.collect()
        });
        if let Some((_, o)) = offsets.iter().find(|(_, o)| *o < 0) {
            return Err(internal(format!("Invalid negative offset {o}")));
        }
        if offsets.is_empty() {
            return Ok(());
        }
        let tpl = list(offsets.iter().map(|(p, o)| (p, Offset::Offset(*o)))).map_err(|e| internal(e.to_string()))?;
        let deadline = Instant::now() + self.shared.timeout;
        let expired = || {
            let offsets: Vec<String> = offsets
                .iter()
                .map(|((t, p), o)| format!("{t}-{p}=OffsetAndMetadata{{offset={o}, leaderEpoch=null, metadata=''}}"))
                .collect();
            internal(format!(
                "org.apache.kafka.common.errors.TimeoutException: Timeout of {}ms expired before successfully \
                 committing offsets {{{}}}",
                self.shared.timeout.as_millis(),
                offsets.join(", ")
            ))
        };
        loop {
            if !self.reach_coordinator(&tpl, deadline).map_err(internal)? {
                return Err(expired());
            }
            let Err(e) = self.client.commit(&tpl, CommitMode::Sync) else {
                self.shared.accepted();
                return Ok(());
            };
            self.shared.coordinator_known.store(false, Ordering::Relaxed);
            let code = e.rdkafka_error_code().unwrap_or(Code::Fail);
            let retriable = matches!(
                code,
                Code::UnknownTopicOrPartition
                    | Code::WaitingForCoordinator
                    | Code::CoordinatorLoadInProgress
                    | Code::CoordinatorNotAvailable
                    | Code::NotCoordinator
                    | Code::BrokerTransportFailure
                    | Code::OperationTimedOut
                    | Code::RequestTimedOut
            );
            if !retriable {
                return Err(internal(match code {
                    Code::OffsetMetadataTooLarge => e.to_string(),
                    Code::TopicAuthorizationFailed => {
                        let mut topics: Vec<&str> = offsets.iter().map(|((t, _), _)| t.as_str()).collect();
                        topics.sort_unstable();
                        topics.dedup();
                        topics_denied(&topics)
                    }
                    Code::GroupAuthorizationFailed => {
                        self.shared.group_denied.store(true, Ordering::Relaxed);
                        self.shared.refused().unwrap_or_default()
                    }
                    code => kafka::java_error_with_class(code),
                }));
            }
            if let Some(message) = self.refused_now() {
                return Err(internal(message));
            }
            if Instant::now() >= deadline {
                return Err(expired());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Commits when automatic commits are on and leaves the group.
    pub fn close(self) {
        if self.shared.auto_commit {
            let partitions = self.assignment();
            let deadline = Instant::now() + self.shared.timeout.min(CLOSE_TIMEOUT);
            let reached = list(partitions.iter().map(|p| (p, Offset::Invalid)))
                .map_err(|e| e.to_string())
                .and_then(|tpl| if partitions.is_empty() { Ok(true) } else { self.reach_coordinator(&tpl, deadline) });
            match reached {
                Ok(true) => self.shared.commit_positions(&self.client, None, CommitMode::Sync),
                Ok(false) => tracing::warn!("Automatic offset commit failed: no answer from the group's coordinator"),
                Err(message) => tracing::warn!("Automatic offset commit failed: {message}"),
            }
        }
        // Dropping the client closes it; the revocation it triggers must not commit a second time.
        self.shared.slots().clear();
        drop(self.client);
    }
}

/// A consumer reachable through the API.
pub struct Instance {
    pub group: String,
    pub name: String,
    pub format: Format,
    last_activity: AtomicU64,
    /// `None` once deleted. Held for the duration of each operation: a Kafka consumer is not concurrent.
    pub consumer: Arc<tokio::sync::Mutex<Option<Consumer>>>,
}

impl Instance {
    pub fn new(group: String, name: String, format: Format, consumer: Consumer) -> Self {
        let consumer = Arc::new(tokio::sync::Mutex::new(Some(consumer)));
        Instance { group, name, format, last_activity: AtomicU64::new(now_millis()), consumer }
    }

    pub fn touch(&self) {
        self.last_activity.store(now_millis(), Ordering::Relaxed);
    }

    pub fn idle(&self) -> Duration {
        Duration::from_millis(now_millis().saturating_sub(self.last_activity.load(Ordering::Relaxed)))
    }
}

fn now_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_like_java() {
        let d = |s| java_duration(s).map(|d| d.as_millis());
        assert_eq!(d("PT1H"), Some(3_600_000));
        assert_eq!(d("P1DT2H3M4.5S"), Some(93_784_500));
        assert_eq!(d("pt10m"), Some(600_000));
        assert_eq!(d("PT0.001S"), Some(1));
        assert_eq!(d("PT1,5S"), Some(1500));
        assert_eq!(d("P2D"), Some(172_800_000));
        assert_eq!(d("PT0S"), Some(0));
        // Signs inside, as long as the total is not negative.
        assert_eq!(d("PT2H-30M"), Some(5_400_000));
        assert_eq!(d("-PT-1H"), Some(3_600_000));
        assert_eq!(d("PT-0.5S"), None);
        for bad in [
            "",
            "P",
            "PT",
            "P1DT",
            "1H",
            "PT1D",
            "PT1M1H",
            "PT1H1H",
            "PT1.5H",
            "PT1.1234567891S",
            "-PT1S",
            "P1W",
            "PT 1H",
            "PT1H ",
            "PT99999999999999999999H",
        ] {
            assert_eq!(java_duration(bad), None, "{bad}");
        }
    }
}
