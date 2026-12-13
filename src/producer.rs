//! Kafka producer with the behaviour the HTTP API exposes from the Java client.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer as _, ProducerContext, ThreadedProducer};
use rdkafka::types::{RDKafkaErrorCode as Code, RDKafkaRespErr};
use tokio::sync::oneshot;

use crate::config::Props;
use crate::kafka::{self, Refusal, Role};
use crate::metrics::Metrics;
use crate::records::Record;
use rdkafka::statistics::Statistics;

/// Partition and offset, or the error code and message reported for the record.
pub type Outcome = Result<(i32, i64), (u16, String)>;

/// Collects the delivery reports of one request.
struct Batch {
    state: Mutex<BatchState>,
}

struct BatchState {
    outcomes: Vec<Option<Outcome>>,
    missing: usize,
    done: Option<oneshot::Sender<Vec<Outcome>>>,
}

impl Batch {
    fn new(size: usize) -> (Arc<Self>, oneshot::Receiver<Vec<Outcome>>) {
        let (tx, rx) = oneshot::channel();
        let state = BatchState { outcomes: vec![None; size], missing: size, done: Some(tx) };
        (Arc::new(Batch { state: Mutex::new(state) }), rx)
    }

    fn complete(&self, index: usize, outcome: Outcome) {
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        s.outcomes[index] = Some(outcome);
        s.missing -= 1;
        if s.missing == 0
            && let Some(tx) = s.done.take()
        {
            let outcomes = s.outcomes.drain(..).flatten().collect();
            // The receiver is gone when the request asked not to wait, or the client disconnected.
            let _ = tx.send(outcomes);
        }
    }
}

pub struct Delivery {
    batch: Arc<Batch>,
    index: usize,
}

pub struct Context {
    refusal: Refusal,
}

impl ClientContext for Context {
    fn error(&self, error: KafkaError, reason: &str) {
        self.refusal.observe(&error, reason);
    }

    fn stats(&self, statistics: Statistics) {
        self.refusal.statistics(statistics);
    }
}

impl ProducerContext for Context {
    type DeliveryOpaque = Box<Delivery>;

    fn delivery(&self, result: &DeliveryResult<'_>, delivery: Self::DeliveryOpaque) {
        let outcome = match result {
            Ok(m) => Ok((m.partition(), m.offset())),
            Err((e, m)) => {
                let message = match e.rdkafka_error_code() {
                    Some(Code::TopicAuthorizationFailed) => format!("Not authorized to access topics: [{}]", m.topic()),
                    Some(code) => kafka::java_error(code).1,
                    None => e.to_string(),
                };
                tracing::error!("Failed to deliver record to topic {}: {e}", m.topic());
                Err((500, message))
            }
        };
        if let Some(metrics) = &self.refusal.1 {
            let m = match result {
                Ok(m) | Err((_, m)) => m,
            };
            metrics.sent(m.topic(), m.key_len() + m.payload_len(), outcome.is_ok());
        }
        delivery.batch.complete(delivery.index, outcome);
    }
}

pub struct Producer {
    inner: Arc<ThreadedProducer<Context>>,
    /// Partition counts of the topics written to, with the time they were read.
    topics: Mutex<HashMap<String, (i32, Instant)>>,
    max_block: Duration,
    metadata_max_age: Duration,
    max_request_size: usize,
    client_id: String,
}

impl Producer {
    pub fn new(props: &Props, metrics: Option<Arc<Metrics>>) -> Result<Self, String> {
        let mut config = kafka::client_config(Role::Producer, props)?;
        let measured = kafka::measure(Role::Producer, &mut config, props, metrics.as_deref())?;
        let client_id = config.get("client.id").unwrap_or_default().to_owned();
        let inner: ThreadedProducer<Context> =
            config.create_with_context(Context { refusal: Refusal::measured(measured) }).map_err(|e| e.to_string())?;
        let inner = Arc::new(inner);
        crate::oauth::attach(props, &inner)?;
        Ok(Producer {
            inner,
            topics: Mutex::default(),
            max_block: kafka::millis(props, "max.block.ms", 60_000)?,
            metadata_max_age: kafka::millis(props, "metadata.max.age.ms", 300_000)?,
            max_request_size: kafka::number(props, "max.request.size", 1_048_576)?.max(0) as usize,
            client_id,
        })
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Queues the records and returns a channel with their outcomes, in order.
    pub async fn send(&self, topic: &str, records: Vec<Record>) -> oneshot::Receiver<Vec<Outcome>> {
        let (batch, receiver) = Batch::new(records.len());
        if records.is_empty() {
            let mut state = batch.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(tx) = state.done.take() {
                let _ = tx.send(Vec::new());
            }
            return receiver;
        }
        let deadline = Instant::now() + self.max_block;
        let mut partitions = self.partition_count(topic, deadline, 0).await;
        for (index, record) in records.into_iter().enumerate() {
            if let (Ok(count), Some(p)) = (&partitions, record.partition)
                && p >= *count
            {
                // The partition may have been added since the metadata was read.
                partitions = match self.partition_count(topic, deadline, p).await {
                    Ok(count) if p >= count => {
                        batch.complete(index, Err((404, format!(
                            "Partition {p} of topic {topic} with partition count {count} is not present in metadata after {} ms.",
                            self.max_block.as_millis()
                        ))));
                        partitions = Ok(count);
                        continue;
                    }
                    other => other,
                };
            }
            if let Err(error) = &partitions {
                batch.complete(index, Err(error.clone()));
                continue;
            }
            let size = serialized_size(&record);
            if size > self.max_request_size {
                batch.complete(index, Err((500, format!(
                    "The message is {size} bytes when serialized which is larger than {}, which is the value of the \
                     max.request.size configuration.",
                    self.max_request_size
                ))));
                continue;
            }
            if let Err(error) = self.enqueue(topic, &record, Delivery { batch: batch.clone(), index }, deadline).await {
                batch.complete(index, Err((500, error)));
            }
        }
        receiver
    }

    /// Hands a record to librdkafka, waiting for buffer space until `deadline` as the Java client does.
    async fn enqueue(&self, topic: &str, record: &Record, delivery: Delivery, deadline: Instant) -> Result<(), String> {
        let mut message = BaseRecord::<[u8], [u8], Box<Delivery>>::with_opaque_to(topic, Box::new(delivery));
        message.key = record.key.as_deref();
        message.payload = record.value.as_deref();
        message.partition = record.partition;
        message.timestamp = record.timestamp;
        if !record.headers.is_empty() {
            let headers = OwnedHeaders::new_with_capacity(record.headers.len());
            message.headers = Some(
                record.headers.iter().fold(headers, |h, (key, value)| h.insert(Header { key, value: Some(value) })),
            );
        }
        loop {
            match self.inner.send(message) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(Code::QueueFull), m)) => {
                    if Instant::now() >= deadline {
                        return Err(format!(
                            "Failed to allocate memory within the configured max blocking time {} ms.",
                            self.max_block.as_millis()
                        ));
                    }
                    message = m;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err((e, _)) => return Err(e.rdkafka_error_code().map_or(e.to_string(), |c| kafka::java_error(c).1)),
            }
        }
    }

    /// Number of partitions of a topic, waiting until it exists and has more than `beyond` of them, or `deadline`.
    async fn partition_count(&self, topic: &str, deadline: Instant, beyond: i32) -> Result<i32, (u16, String)> {
        let cached = self.topics.lock().unwrap_or_else(PoisonError::into_inner).get(topic).copied();
        if let Some((count, read)) = cached
            && count > beyond
            && read.elapsed() < self.metadata_max_age
        {
            return Ok(count);
        }
        let mut last = cached.map(|c| c.0);
        loop {
            let (client, name) = (self.inner.clone(), topic.to_owned());
            let wait = deadline.saturating_duration_since(Instant::now()).max(Duration::from_millis(1));
            let lookup = tokio::task::spawn_blocking(move || {
                let refusal = &client.context().refusal;
                let metadata = refusal.watch(wait, |t| client.client().fetch_metadata(Some(&name), t)).ok()?;
                let topic = metadata.topics().first()?;
                Some((topic.error(), topic.partitions().len() as i32))
            });
            match lookup.await.ok().flatten() {
                Some((None, count)) if count > 0 => {
                    last = Some(count);
                    let mut topics = self.topics.lock().unwrap_or_else(PoisonError::into_inner);
                    topics.insert(topic.to_owned(), (count, Instant::now()));
                    if count > beyond {
                        return Ok(count);
                    }
                }
                Some((Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_EXCEPTION), _)) => {
                    return Err((500, format!("Invalid topics: [{topic}]")));
                }
                Some((Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED), _)) => {
                    return Err((500, format!("Not authorized to access topics: [{topic}]")));
                }
                _ => {}
            }
            if let Some(message) = self.inner.context().refusal.message() {
                return Err((500, message));
            }
            if Instant::now() + Duration::from_millis(100) >= deadline {
                return last.ok_or_else(|| {
                    (404, format!("Topic {topic} not present in metadata after {} ms.", self.max_block.as_millis()))
                });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Waits for queued records to be delivered. Blocking.
    pub fn flush(&self) {
        if let Err(e) = self.inner.flush(Duration::from_secs(30)) {
            tracing::warn!("Records left undelivered on close: {e}");
        }
    }
}

/// Upper bound of the batch size for a single record, as computed by the Java producer for `max.request.size`.
fn serialized_size(r: &Record) -> usize {
    const BATCH_OVERHEAD: usize = 61;
    const RECORD_OVERHEAD: usize = 21;
    let field = |v: &Option<Vec<u8>>| v.as_ref().map_or(1, |v| varint_size(v.len()) + v.len());
    let headers: usize =
        r.headers.iter().map(|(k, v)| varint_size(k.len()) + k.len() + varint_size(v.len()) + v.len()).sum();
    BATCH_OVERHEAD + RECORD_OVERHEAD + field(&r.key) + field(&r.value) + varint_size(r.headers.len()) + headers
}

/// Size of a non-negative number as a zigzag variable-length integer.
fn varint_size(n: usize) -> usize {
    let zigzag = (n as u64) << 1;
    (64 - zigzag.leading_zeros() as usize).div_ceil(7).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_matches_the_java_client() {
        // "The message is 1100088 bytes when serialized", captured from the Java bridge.
        let r =
            Record { key: None, value: Some(vec![0; 1_100_000]), partition: None, timestamp: None, headers: vec![] };
        assert_eq!(serialized_size(&r), 1_100_088);
        assert_eq!([0, 63, 64, 8191, 8192].map(varint_size), [1, 1, 2, 2, 3]);
    }
}
