//! JSON output identical to what the Java bridge writes.
//!
//! Records pass through the bridge as parsed JSON, so the bytes stored in Kafka depend on the serializer: numbers with
//! a fraction or exponent become Java doubles and control characters are escaped with upper case hexadecimal digits.

use std::io;

use serde::Serialize;
use serde_json::ser::{CharEscape, Formatter, Serializer};

struct JavaFormatter;

impl Formatter for JavaFormatter {
    fn write_number_str<W: ?Sized + io::Write>(&mut self, w: &mut W, value: &str) -> io::Result<()> {
        if !value.contains(['.', 'e', 'E']) {
            return w.write_all(if value == "-0" { b"0" } else { value.as_bytes() });
        }
        match value.parse::<f64>() {
            Ok(d) if d.is_finite() => w.write_all(java_double(d).as_bytes()),
            _ => w.write_all(value.as_bytes()),
        }
    }

    fn write_char_escape<W: ?Sized + io::Write>(&mut self, w: &mut W, escape: CharEscape) -> io::Result<()> {
        let short: &[u8] = match escape {
            CharEscape::Quote => b"\\\"",
            CharEscape::ReverseSolidus => b"\\\\",
            CharEscape::Solidus => b"/",
            CharEscape::Backspace => b"\\b",
            CharEscape::FormFeed => b"\\f",
            CharEscape::LineFeed => b"\\n",
            CharEscape::CarriageReturn => b"\\r",
            CharEscape::Tab => b"\\t",
            CharEscape::AsciiControl(c) => return write!(w, "\\u{c:04X}"),
        };
        w.write_all(short)
    }
}

/// `Double.toString`: plain notation for magnitudes in [10^-3, 10^7), otherwise one digit, fraction and exponent.
fn java_double(d: f64) -> String {
    if d == 0.0 || (1e-3..1e7).contains(&d.abs()) {
        return format!("{d:?}");
    }
    let s = format!("{d:e}");
    let (mantissa, exponent) = s.split_once('e').unwrap_or((&s, "0"));
    let fraction = if mantissa.contains('.') { "" } else { ".0" };
    format!("{mantissa}{fraction}E{exponent}")
}

pub fn write<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) {
    // Writing JSON values to memory cannot fail: there is no I/O and all map keys are strings.
    let _ = value.serialize(&mut Serializer::with_formatter(out, JavaFormatter));
}

pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    write(&mut out, value);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round(s: &str) -> String {
        String::from_utf8(to_vec(&serde_json::from_str::<serde_json::Value>(s).unwrap())).unwrap()
    }

    #[test]
    fn numbers_like_java() {
        for (input, expected) in [
            ("1", "1"),
            ("-0", "0"),
            ("12345678901234567890123", "12345678901234567890123"),
            ("1.0", "1.0"),
            ("1.10", "1.1"),
            ("1e5", "100000.0"),
            ("-0.0", "-0.0"),
            ("0.001", "0.001"),
            ("0.00001", "1.0E-5"),
            ("12345678.9", "1.23456789E7"),
            ("1e7", "1.0E7"),
            ("9999999.5", "9999999.5"),
            ("-2.5E-10", "-2.5E-10"),
            ("1.7976931348623157e308", "1.7976931348623157E308"),
        ] {
            assert_eq!(round(input), expected, "{input}");
        }
    }

    #[test]
    fn strings_like_java() {
        assert_eq!(round(r#""\u001f\u0001\b\/\u007f é🚀""#), "\"\\u001F\\u0001\\b/\u{7f}\u{2028}é🚀\"");
        assert_eq!(round(r#"{"b":1, "a":[ 1 , null ],"b":2}"#), r#"{"b":2,"a":[1,null]}"#);
    }
}
