//! OpenTelemetry tracing with the spans of the Java bridge: one per produce or poll request, one per record.
//!
//! The exporter is configured with the standard `OTEL_*` environment variables and uses OTLP over gRPC. Everything
//! here does nothing until `init` succeeded.

use std::collections::HashMap;
use std::sync::OnceLock;

use axum::http::{HeaderMap, HeaderName, HeaderValue, Uri};
use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::{Link, Span as _, SpanKind, Status, TraceContextExt, Tracer, TracerProvider};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider};

static TRACER: OnceLock<SdkTracer> = OnceLock::new();

/// Returns the provider, to be shut down on exit. Needs a Tokio runtime.
pub fn init() -> Option<SdkTracerProvider> {
    if std::env::var_os("OTEL_SERVICE_NAME").is_none() {
        tracing::error!("Tracing cannot be initialized because OTEL_SERVICE_NAME environment variable is not defined");
        return None;
    }
    let exporter = match opentelemetry_otlp::SpanExporter::builder().with_tonic().build() {
        Ok(e) => e,
        Err(e) => {
            tracing::error!("Tracing cannot be initialized: {e}");
            return None;
        }
    };
    let provider = SdkTracerProvider::builder().with_batch_exporter(exporter).build();
    let _ = TRACER.set(provider.tracer("strimzi-kafka-bridge"));
    tracing::info!("OpenTelemetry tracing initialized");
    Some(provider)
}

struct Headers<'a>(&'a HeaderMap);

impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(HeaderName::as_str).collect()
    }
}

/// Span of a request, and whether its trace ID is random (the flag 0x02 of W3C Trace Context level 2). Empty when
/// tracing is off.
#[derive(Clone, Default)]
pub struct RequestSpan(Option<Context>, bool);

impl RequestSpan {
    pub fn start(operation: &'static str, method: &str, scheme: &'static str, uri: &Uri, headers: &HeaderMap) -> Self {
        let Some(tracer) = TRACER.get() else { return RequestSpan(None, false) };
        let parent = TraceContextPropagator::new().extract(&Headers(headers));
        // As the Java SDK: a trace started here has a random ID, one continued keeps the flag of its parent, which the
        // propagator drops.
        let random = !parent.span().span_context().is_valid()
            || headers
                .get("traceparent")
                .and_then(|v| v.to_str().ok()?.rsplit_once('-'))
                .and_then(|(_, flags)| u8::from_str_radix(flags, 16).ok())
                .is_some_and(|flags| flags & RANDOM != 0);
        let mut attributes = vec![
            KeyValue::new("server.address", "kafka"),
            KeyValue::new("http.request.method", method.to_owned()),
            KeyValue::new("url.scheme", scheme),
            KeyValue::new("url.path", uri.path().to_owned()),
        ];
        attributes.extend(uri.query().map(|q| KeyValue::new("url.query", q.to_owned())));
        let span = tracer
            .span_builder(operation)
            .with_kind(SpanKind::Server)
            .with_attributes(attributes)
            .start_with_context(tracer, &parent);
        RequestSpan(Some(parent.with_span(span)), random)
    }

    pub fn finish(&self, status: u16) {
        let Some(cx) = &self.0 else { return };
        cx.span().set_attribute(KeyValue::new("http.response.status_code", i64::from(status)));
        cx.span().set_status(if (200..300).contains(&status) { Status::Ok } else { Status::error("") });
        cx.span().end();
    }

    /// Starts and ends the producer span of a record, returning the header that links consumers to it. As the
    /// Java client's tracing interceptor, which sees keys as bytes and so does not report them (and records always
    /// have a value, so there are no tombstones to report).
    pub fn record_header(&self, topic: &str, client_id: &str) -> Option<(String, Vec<u8>)> {
        let (cx, tracer) = (self.0.as_ref()?, TRACER.get()?);
        let mut attributes = messaging(topic);
        attributes.push(KeyValue::new("messaging.operation", "publish"));
        attributes.push(KeyValue::new("messaging.client_id", client_id.to_owned()));
        let mut span = tracer
            .span_builder(format!("{topic} publish"))
            .with_kind(SpanKind::Producer)
            .with_attributes(attributes)
            .start_with_context(tracer, cx);
        let value = carrier(&Context::new().with_remote_span_context(span.span_context().clone()), self.1);
        span.end();
        value.map(|v| ("traceparent".to_owned(), v.into_bytes()))
    }

    /// Trace header for the HTTP response.
    pub fn response_header(&self) -> Option<(HeaderName, HeaderValue)> {
        let value = HeaderValue::from_str(&carrier(self.0.as_ref()?, self.1)?).ok()?;
        Some((HeaderName::from_static("traceparent"), value))
    }

    /// Runs `f` with this span as the parent of those started by `record_received`.
    pub fn scope<T>(&self, f: impl FnOnce() -> T) -> T {
        let _guard = self.0.clone().map(Context::attach);
        f()
    }
}

/// Span of a consumed record, linked to the trace that produced it.
pub fn record_received<'a>(topic: &str, headers: Option<impl Iterator<Item = (&'a str, &'a str)>>) {
    let Some(tracer) = TRACER.get() else { return };
    let headers: HashMap<String, String> =
        headers.into_iter().flatten().map(|(k, v)| (k.to_owned(), v.to_owned())).collect();
    let producer = TraceContextPropagator::new().extract(&headers).span().span_context().clone();
    let links = if producer.is_valid() { vec![Link::with_context(producer)] } else { Vec::new() };
    tracer
        .span_builder(format!("{topic} receive"))
        .with_kind(SpanKind::Consumer)
        .with_attributes(messaging(topic))
        .with_links(links)
        .start_with_context(tracer, &Context::current())
        .end();
}

fn messaging(topic: &str) -> Vec<KeyValue> {
    vec![KeyValue::new("messaging.destination.name", topic.to_owned()), KeyValue::new("messaging.system", "kafka")]
}

/// The random trace ID flag of W3C Trace Context level 2.
const RANDOM: u8 = 0x02;

fn carrier(cx: &Context, random: bool) -> Option<String> {
    let mut out: HashMap<String, String> = HashMap::new();
    TraceContextPropagator::new().inject_context(cx, &mut out);
    let value = out.remove("traceparent")?;
    if !random {
        return Some(value);
    }
    let (head, flags) = value.rsplit_once('-')?;
    Some(format!("{head}-{:02x}", u8::from_str_radix(flags, 16).ok()? | RANDOM))
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};

    #[test]
    fn random_flag() {
        let span = SpanContext::new(
            TraceId::from_bytes(1u128.to_be_bytes()),
            SpanId::from_bytes(2u64.to_be_bytes()),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        );
        let cx = Context::new().with_remote_span_context(span);
        assert_eq!(carrier(&cx, false).unwrap(), "00-00000000000000000000000000000001-0000000000000002-01");
        assert_eq!(carrier(&cx, true).unwrap(), "00-00000000000000000000000000000001-0000000000000002-03");
    }
}
