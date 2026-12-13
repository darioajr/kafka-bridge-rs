//! Topic administration. All functions block.

use std::ffi::{CStr, CString, c_char};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rdkafka::bindings as rd;
use rdkafka::client::Client;
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::error::KafkaError;
use rdkafka::types::{RDKafkaErrorCode as Code, RDKafkaRespErr};
use serde::Serialize;

use crate::config::Props;
use crate::kafka::{self, Refusal, Role};
use crate::metrics::Metrics;

#[derive(Debug)]
pub enum Error {
    UnknownTopic(String),
    TopicDenied(String),
    Other(String),
}

impl Error {
    fn from_code(code: Code) -> Self {
        let message = kafka::java_error_with_class(code);
        match code {
            Code::UnknownTopicOrPartition | Code::UnknownTopic => Error::UnknownTopic(message),
            Code::TopicAuthorizationFailed => Error::TopicDenied(message),
            _ => Error::Other(message),
        }
    }
}

#[derive(Serialize)]
pub struct PartitionInfo {
    partition: i32,
    leader: i32,
    replicas: Vec<Replica>,
}

#[derive(Serialize)]
struct Replica {
    broker: i32,
    leader: bool,
    in_sync: bool,
}

pub struct Admin {
    // A consumer handle, unlike a producer one, can look topics up without creating them.
    client: Arc<BaseConsumer<Refusal>>,
    timeout: Duration,
}

impl Admin {
    pub fn new(props: &Props, metrics: Option<&Metrics>) -> Result<Self, String> {
        let mut config = kafka::client_config(Role::Admin, props)?;
        let measured = kafka::measure(Role::Admin, &mut config, props, metrics)?;
        let client: BaseConsumer<Refusal> =
            config.create_with_context(Refusal::measured(measured)).map_err(|e| e.to_string())?;
        let client = Arc::new(client);
        crate::oauth::attach(props, &client)?;
        // Serves error events. Nothing is subscribed, so there are no records to lose.
        let events = Arc::downgrade(&client);
        std::thread::spawn(move || {
            while let Some(client) = events.upgrade() {
                let _ = client.poll(Duration::from_secs(1));
            }
        });
        Ok(Admin { client, timeout: kafka::millis(props, "default.api.timeout.ms", 60_000)? })
    }

    fn request<T>(&self, request: impl FnMut(Duration) -> Result<T, KafkaError>) -> Result<T, Error> {
        let refusal = self.client.context();
        refusal
            .watch(self.timeout, request)
            .map_err(|e| refusal.exception().map_or_else(|| kafka_error(e), Error::Other))
    }

    pub fn list_topics(&self) -> Result<Vec<String>, Error> {
        let metadata = self.request(|t| self.client.fetch_metadata(None, t))?;
        Ok(metadata
            .topics()
            .iter()
            .map(|t| t.name())
            .filter(|n| !kafka::is_internal_topic(n))
            .map(str::to_owned)
            .collect())
    }

    pub fn partitions(&self, topic: &str) -> Result<Vec<PartitionInfo>, Error> {
        let metadata = self.request(|t| self.client.fetch_metadata(Some(topic), t))?;
        let Some(t) = metadata.topics().first() else {
            return Err(Error::from_code(Code::UnknownTopicOrPartition));
        };
        if let Some(e) = t.error() {
            return Err(Error::from_code(e.into()));
        }
        let mut partitions: Vec<PartitionInfo> = t
            .partitions()
            .iter()
            .map(|p| PartitionInfo {
                partition: p.id(),
                leader: p.leader(),
                replicas: p
                    .replicas()
                    .iter()
                    .map(|r| Replica { broker: *r, leader: *r == p.leader(), in_sync: p.isr().contains(r) })
                    .collect(),
            })
            .collect();
        partitions.sort_by_key(|p| p.partition);
        Ok(partitions)
    }

    /// Beginning and end offset.
    pub fn offsets(&self, topic: &str, partition: i32) -> Result<(i64, i64), Error> {
        let offsets = self.partitions(topic).and_then(|partitions| {
            if partitions.len() <= partition as usize {
                return Err(Error::UnknownTopic(format!(
                    "Topic '{topic}' does not have partition with id {partition}"
                )));
            }
            self.request(|t| self.client.fetch_watermarks(topic, partition, t))
        });
        offsets.map_err(|e| match e {
            Error::TopicDenied(_) => Error::TopicDenied(format!(
                "org.apache.kafka.common.errors.TopicAuthorizationException: Failed to fetch metadata for partition \
                 {topic}-{partition} due to topic authorization failure"
            )),
            other => other,
        })
    }

    /// Settings of a topic, in broker order.
    pub fn topic_configs(&self, topic: &str) -> Result<Vec<(String, Option<String>)>, Error> {
        let client = self.client.client();
        let name = c_string(topic)?;
        // SAFETY: every pointer comes from librdkafka and is used before the object owning it is destroyed. The event
        // owns the result, its resources and all strings read here; those are copied before returning.
        unsafe {
            let resource =
                rd::rd_kafka_ConfigResource_new(rd::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC, name.as_ptr());
            let mut resources = [resource];
            let event = self.admin_call(
                client,
                rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS,
                |options, queue| {
                    rd::rd_kafka_DescribeConfigs(client.native_ptr(), resources.as_mut_ptr(), 1, options, queue);
                },
            );
            rd::rd_kafka_ConfigResource_destroy(resource);
            let event = event?;
            let mut count = 0;
            let described = rd::rd_kafka_DescribeConfigs_result_resources(
                rd::rd_kafka_event_DescribeConfigs_result(event.0),
                &mut count,
            );
            if count == 0 {
                return Err(Error::Other("The broker did not describe the topic".into()));
            }
            let described = *described;
            check(rd::rd_kafka_ConfigResource_error(described), rd::rd_kafka_ConfigResource_error_string(described))?;
            let mut entries = 0;
            let first = rd::rd_kafka_ConfigResource_configs(described, &mut entries);
            Ok((0..entries)
                .map(|i| {
                    let entry = *first.add(i);
                    let value = rd::rd_kafka_ConfigEntry_value(entry);
                    (text(rd::rd_kafka_ConfigEntry_name(entry)), (!value.is_null()).then(|| text(value)))
                })
                .collect())
        }
    }

    /// Creates a topic, with the broker defaults for what is not given. The `rdkafka` wrapper is not used because it
    /// drops the explanation sent by the broker, which is part of the API answer.
    pub fn create_topic(&self, topic: &str, partitions: Option<i32>, replication: Option<i32>) -> Result<(), Error> {
        if partitions.is_some_and(|p| p < 1) {
            return Err(Error::Other("Number of partitions was set to an invalid non-positive value.".into()));
        }
        if replication.is_some_and(|r| r < 1) {
            return Err(Error::Other(
                "Replication factor must be larger than 0, or -1 to use the default value.".into(),
            ));
        }
        let client = self.client.client();
        let name = c_string(topic)?;
        let mut error: [c_char; 512] = [0; 512];
        // SAFETY: as in `topic_configs`; the new topic is destroyed once the request was sent, as documented.
        unsafe {
            let new = rd::rd_kafka_NewTopic_new(
                name.as_ptr(),
                partitions.unwrap_or(-1),
                replication.unwrap_or(-1),
                error.as_mut_ptr(),
                error.len(),
            );
            if new.is_null() {
                return Err(Error::Other(text(error.as_ptr())));
            }
            let mut topics = [new];
            let event =
                self.admin_call(client, rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_CREATETOPICS, |options, queue| {
                    rd::rd_kafka_CreateTopics(client.native_ptr(), topics.as_mut_ptr(), 1, options, queue);
                });
            rd::rd_kafka_NewTopic_destroy(new);
            let event = event?;
            let mut count = 0;
            let results =
                rd::rd_kafka_CreateTopics_result_topics(rd::rd_kafka_event_CreateTopics_result(event.0), &mut count);
            (0..count).try_for_each(|i| {
                let result = *results.add(i);
                check(rd::rd_kafka_topic_result_error(result), rd::rd_kafka_topic_result_error_string(result))
            })
        }
    }

    /// Sends an admin request on a private queue and waits for its result event.
    unsafe fn admin_call(
        &self,
        client: &Client<Refusal>,
        operation: rd::rd_kafka_admin_op_t,
        send: impl FnOnce(*const rd::rd_kafka_AdminOptions_t, *mut rd::rd_kafka_queue_t),
    ) -> Result<Event, Error> {
        // SAFETY: the options and the queue live until the result event was taken from the queue.
        unsafe {
            let native = client.native_ptr();
            let millis = self.timeout.as_millis().min(i32::MAX as u128) as i32;
            let options = rd::rd_kafka_AdminOptions_new(native, operation);
            let queue = rd::rd_kafka_queue_new(native);
            rd::rd_kafka_AdminOptions_set_request_timeout(options, millis, std::ptr::null_mut(), 0);
            send(options, queue);
            let deadline = Instant::now() + self.timeout + Duration::from_secs(1);
            let mut event: *mut rd::rd_kafka_event_t = std::ptr::null_mut();
            while event.is_null() && Instant::now() < deadline {
                event = rd::rd_kafka_queue_poll(queue, 500);
                if event.is_null() && client.context().message().is_some() {
                    break;
                }
            }
            rd::rd_kafka_queue_destroy(queue);
            rd::rd_kafka_AdminOptions_destroy(options);
            if event.is_null() {
                let refusal = client.context().exception();
                return Err(refusal.map_or_else(|| Error::from_code(Code::OperationTimedOut), Error::Other));
            }
            let event = Event(event);
            check(rd::rd_kafka_event_error(event.0), rd::rd_kafka_event_error_string(event.0))?;
            Ok(event)
        }
    }
}

struct Event(*mut rd::rd_kafka_event_t);

impl Drop for Event {
    fn drop(&mut self) {
        // SAFETY: the pointer was returned by rd_kafka_queue_poll and is destroyed only here.
        unsafe { rd::rd_kafka_event_destroy(self.0) }
    }
}

fn c_string(s: &str) -> Result<CString, Error> {
    CString::new(s).map_err(|_| Error::Other("Topic name is invalid: it contains a NUL character".into()))
}

/// # Safety
/// `s` must be null or a valid C string.
unsafe fn text(s: *const c_char) -> String {
    if s.is_null() { String::new() } else { unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned() }
}

/// Maps a librdkafka result to an error carrying the broker explanation when there is one.
///
/// # Safety
/// `message` must be null or a valid C string.
unsafe fn check(error: RDKafkaRespErr, message: *const c_char) -> Result<(), Error> {
    if error == RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR {
        return Ok(());
    }
    let code = Code::from(error);
    if matches!(code, Code::UnknownTopicOrPartition) {
        return Err(Error::from_code(code));
    }
    let message = unsafe { text(message) };
    Err(Error::Other(if message.is_empty() { kafka::java_error(code).1 } else { message }))
}

fn kafka_error(e: KafkaError) -> Error {
    e.rdkafka_error_code().map_or_else(|| Error::Other(e.to_string()), Error::from_code)
}
