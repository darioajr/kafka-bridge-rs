//! Conversion between the HTTP embedded formats and Kafka records.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use serde_json::Value;

use crate::json;

pub const KAFKA_JSON: &str = "application/vnd.kafka.v2+json";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Binary,
    Text,
}

impl Format {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "json" => Some(Format::Json),
            "binary" => Some(Format::Binary),
            "text" => Some(Format::Text),
            _ => None,
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Format::Json => "application/vnd.kafka.json.v2+json",
            Format::Binary => "application/vnd.kafka.binary.v2+json",
            Format::Text => "application/vnd.kafka.text.v2+json",
        }
    }

    pub fn from_content_type(value: &str) -> Option<Self> {
        [Format::Json, Format::Binary, Format::Text].into_iter().find(|f| f.content_type() == value)
    }
}

#[derive(Debug, PartialEq)]
pub struct Record {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub partition: Option<i32>,
    pub timestamp: Option<i64>,
    pub headers: Vec<(String, Vec<u8>)>,
}

/// `Base64.getDecoder()`: padding may be missing altogether but not partially.
const JAVA_BASE64: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

fn decode_base64(s: &str) -> Option<Vec<u8>> {
    if s.ends_with('=') && !s.len().is_multiple_of(4) {
        return None;
    }
    JAVA_BASE64.decode(s).ok()
}

/// Converts a request body that already passed schema validation. Errors are messages for a 422 answer.
pub fn from_body(format: Format, body: &Value, path_partition: Option<i32>) -> Result<Vec<Record>, String> {
    let records = body.get("records").and_then(Value::as_array).ok_or("The request does not contain any records")?;
    records.iter().map(|r| from_json(format, r, path_partition)).collect()
}

fn from_json(format: Format, record: &Value, path_partition: Option<i32>) -> Result<Record, String> {
    let field = |name: &str| {
        let Some(node) = record.get(name) else { return Ok(None) };
        match (format, node) {
            (Format::Json, node) => Ok(Some(json::to_vec(node))),
            (Format::Text, Value::String(s)) => Ok(Some(s.clone().into_bytes())),
            (Format::Text, _) => Err(format!("Because the embedded format is 'text', the {name} must be a string")),
            (Format::Binary, node) => node.as_str().and_then(decode_base64).map(Some).ok_or_else(|| {
                format!("Because the embedded format is 'binary', the {name} must be a valid base64 encoded string")
            }),
        }
    };
    let key = field("key")?;
    let value = field("value")?;
    let timestamp = record.get("timestamp").and_then(Value::as_i64);
    let mut headers = Vec::new();
    for h in record.get("headers").and_then(Value::as_array).into_iter().flatten() {
        let text = |name| h.get(name).and_then(Value::as_str).unwrap_or_default();
        let value = decode_base64(text("value")).ok_or("Header values must be valid base64 encoded strings")?;
        headers.push((text("key").to_owned(), value));
    }
    let body_partition = record.get("partition").and_then(Value::as_i64).map(|p| p as i32);
    if let Some(t) = timestamp.filter(|t| *t < 0) {
        return Err(format!("Invalid timestamp: {t}. Timestamp should always be non-negative or null."));
    }
    if let Some(p) = body_partition.filter(|p| *p < 0) {
        return Err(format!("Invalid partition: {p}. Partition number should always be non-negative or null."));
    }
    Ok(Record { key, value, partition: path_partition.or(body_partition), timestamp, headers })
}

/// Appends a consumed message to a JSON array under construction. On failure `out` is left as it was.
pub fn append_message(out: &mut Vec<u8>, format: Format, m: &BorrowedMessage<'_>) -> Result<(), String> {
    let start = out.len();
    if out.last() != Some(&b'[') {
        out.push(b',');
    }
    out.extend_from_slice(b"{\"topic\":");
    json::write(out, m.topic());
    for (name, bytes) in [("key", m.key()), ("value", m.payload())] {
        out.extend_from_slice(b",\"");
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(b"\":");
        if let Err(e) = append_payload(out, format, bytes) {
            out.truncate(start);
            return Err(e);
        }
    }
    let timestamp = m.timestamp().to_millis().unwrap_or(-1);
    out.extend_from_slice(
        format!(",\"partition\":{},\"offset\":{},\"timestamp\":{timestamp}", m.partition(), m.offset()).as_bytes(),
    );
    if let Some(headers) = m.headers().filter(|h| h.count() > 0) {
        out.extend_from_slice(b",\"headers\":[");
        for (i, h) in headers.iter().enumerate() {
            out.extend_from_slice(if i == 0 { b"{\"key\":" } else { b",{\"key\":" });
            json::write(out, h.key);
            out.extend_from_slice(b",\"value\":");
            append_base64(out, h.value);
            out.push(b'}');
        }
        out.push(b']');
    }
    out.push(b'}');
    Ok(())
}

fn append_payload(out: &mut Vec<u8>, format: Format, bytes: Option<&[u8]>) -> Result<(), String> {
    match (format, bytes) {
        (_, None) | (Format::Json, Some([])) => out.extend_from_slice(b"null"),
        (Format::Json, Some(b)) if json::copy(out, b) => {}
        (Format::Json, Some(b)) => {
            let value: Value = serde_json::from_slice(b).map_err(|e| format!("Failed to decode:{e}"))?;
            json::write(out, &value);
        }
        (Format::Text, Some(b)) => json::write(out, &*String::from_utf8_lossy(b)),
        (Format::Binary, b) => append_base64(out, b),
    }
    Ok(())
}

fn append_base64(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        Some(b) => {
            out.push(b'"');
            let start = out.len();
            out.resize(start + b.len().div_ceil(3) * 4, 0);
            // The slice is exactly the encoded size, so this cannot fail.
            let _ = STANDARD.encode_slice(b, &mut out[start..]);
            out.push(b'"');
        }
        None => out.extend_from_slice(b"null"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(format: Format, record: &str) -> Result<Record, String> {
        let body = serde_json::from_str(&format!("{{\"records\":[{record}]}}")).unwrap();
        from_body(format, &body, None).map(|mut r| r.remove(0))
    }

    #[test]
    fn base64_like_java() {
        assert_eq!(decode_base64("YQ==").unwrap(), b"a");
        assert_eq!(decode_base64("YQ").unwrap(), b"a");
        assert_eq!(decode_base64("").unwrap(), b"");
        for bad in ["YQ=", "Y", "-_-_", "Y Q="] {
            assert_eq!(decode_base64(bad), None, "{bad}");
        }
    }

    #[test]
    fn formats() {
        let r = one(Format::Json, r#"{"key":"k","value":{"a": 1.0},"headers":[{"key":"h","value":"dg=="}]}"#).unwrap();
        assert_eq!(r.key.unwrap(), b"\"k\"");
        assert_eq!(r.value.unwrap(), b"{\"a\":1.0}");
        assert_eq!(r.headers, [("h".to_owned(), b"v".to_vec())]);
        // A JSON null is the four bytes "null", not a tombstone.
        assert_eq!(one(Format::Json, r#"{"value":null}"#).unwrap().value.unwrap(), b"null");
        assert!(one(Format::Text, r#"{"value":null}"#).is_err());
        assert!(one(Format::Binary, r#"{"value":{}}"#).is_err());
        assert!(one(Format::Text, r#"{"value":"x","partition":-1}"#).is_err());
    }
}
