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
            return w.write_all(java_integer(value));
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

fn java_integer(number: &str) -> &[u8] {
    if number == "-0" { b"0" } else { number.as_bytes() }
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

/// Appends JSON text as `write` does with the value parsed from it, without building that value. The result is `false`,
/// with `out` left as it was, for text that needs the parsed value: strings with escapes, objects with a repeated key
/// or many keys, deep nesting, numbers beyond a double, and anything that is not JSON.
pub fn copy(out: &mut Vec<u8>, text: &[u8]) -> bool {
    let start = out.len();
    let done = std::str::from_utf8(text).is_ok_and(|text| {
        let mut copier = Copier { text, at: 0, out, keys: Vec::new() };
        copier.value(0).is_some() && copier.peek().is_none()
    });
    if !done {
        out.truncate(start);
    }
    done
}

/// Number of bytes before the first quote, backslash or control character.
fn plain_length(text: &[u8]) -> usize {
    let special = |b: &u8| (*b == b'"') | (*b == b'\\') | (*b < 0x20);
    // Whole blocks are checked without leaving early, which the compiler turns into vector instructions.
    let blocks = text.chunks_exact(32).take_while(|block| !block.iter().fold(false, |found, b| found | special(b)));
    let clean = blocks.count() * 32;
    clean + text[clean..].iter().position(special).unwrap_or(text.len() - clean)
}

struct Copier<'a> {
    text: &'a str,
    at: usize,
    out: &'a mut Vec<u8>,
    /// Keys of the objects being read, the innermost last.
    keys: Vec<&'a str>,
}

impl<'a> Copier<'a> {
    /// More keys than this are not compared one by one.
    const MAX_KEYS: usize = 32;
    const MAX_DEPTH: usize = 64;

    fn byte(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    /// The next byte that is not white space.
    fn peek(&mut self) -> Option<u8> {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.byte() {
            self.at += 1;
        }
        self.byte()
    }

    /// Takes a structural character, which is also written.
    fn take(&mut self, c: u8) -> Option<()> {
        (self.peek()? == c).then(|| {
            self.at += 1;
            self.out.push(c);
        })
    }

    fn value(&mut self, depth: usize) -> Option<()> {
        if depth > Self::MAX_DEPTH {
            return None;
        }
        match self.peek()? {
            b'"' => self.string().map(|_| ()),
            b'{' => self.object(depth),
            b'[' => self.array(depth),
            b't' => self.word("true"),
            b'f' => self.word("false"),
            b'n' => self.word("null"),
            _ => self.number(),
        }
    }

    fn word(&mut self, word: &str) -> Option<()> {
        self.text.as_bytes()[self.at..].starts_with(word.as_bytes()).then(|| {
            self.at += word.len();
            self.out.extend_from_slice(word.as_bytes());
        })
    }

    fn string(&mut self) -> Option<&'a str> {
        let start = self.at + 1;
        let end = start + plain_length(&self.text.as_bytes()[start..]);
        if self.text.as_bytes().get(end) != Some(&b'"') {
            return None;
        }
        self.at = end + 1;
        self.out.extend_from_slice(&self.text.as_bytes()[start - 1..=end]);
        Some(&self.text[start..end])
    }

    fn array(&mut self, depth: usize) -> Option<()> {
        self.take(b'[')?;
        if self.peek()? != b']' {
            self.value(depth + 1)?;
            while self.peek()? == b',' {
                self.take(b',')?;
                self.value(depth + 1)?;
            }
        }
        self.take(b']')
    }

    fn object(&mut self, depth: usize) -> Option<()> {
        let first = self.keys.len();
        self.take(b'{')?;
        if self.peek()? != b'}' {
            self.member(first, depth)?;
            while self.peek()? == b',' {
                self.take(b',')?;
                self.member(first, depth)?;
            }
        }
        self.keys.truncate(first);
        self.take(b'}')
    }

    fn member(&mut self, first: usize, depth: usize) -> Option<()> {
        if self.peek()? != b'"' {
            return None;
        }
        let key = self.string()?;
        let others = &self.keys[first..];
        if others.len() == Self::MAX_KEYS || others.contains(&key) {
            return None;
        }
        self.keys.push(key);
        self.take(b':')?;
        self.value(depth + 1)
    }

    fn digits(&mut self) -> Option<()> {
        let start = self.at;
        while self.byte().is_some_and(|b| b.is_ascii_digit()) {
            self.at += 1;
        }
        (self.at > start).then_some(())
    }

    fn number(&mut self) -> Option<()> {
        let start = self.at;
        if self.byte() == Some(b'-') {
            self.at += 1;
        }
        // No digit may follow a leading zero.
        if self.byte() == Some(b'0') {
            self.at += 1;
        } else {
            self.digits()?;
        }
        let integer = self.at;
        if self.byte() == Some(b'.') {
            self.at += 1;
            self.digits()?;
        }
        if let Some(b'e' | b'E') = self.byte() {
            self.at += 1;
            if let Some(b'+' | b'-') = self.byte() {
                self.at += 1;
            }
            self.digits()?;
        }
        let number = &self.text[start..self.at];
        if self.at == integer {
            self.out.extend_from_slice(java_integer(number));
        } else {
            let d = number.parse::<f64>().ok().filter(|d| d.is_finite())?;
            self.out.extend_from_slice(java_double(d).as_bytes());
        }
        Some(())
    }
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

    /// The copy of a text, checked against what the parsed value gives.
    fn copied(text: &[u8]) -> bool {
        let mut out = b"[".to_vec();
        let done = copy(&mut out, text);
        if done {
            let parsed: serde_json::Value = serde_json::from_slice(text)
                .unwrap_or_else(|e| panic!("copied invalid JSON {:?}: {e}", String::from_utf8_lossy(text)));
            assert_eq!(String::from_utf8_lossy(&out[1..]), String::from_utf8_lossy(&to_vec(&parsed)));
        } else {
            assert_eq!(out, b"[");
        }
        done
    }

    #[test]
    fn copies_what_needs_no_parsing() {
        for text in [
            r#"{"id":1,"active":true,"amount":12.5,"note":"abc é🚀"}"#,
            " { \"a\" : [ 1 , -0 , 1.10 , 1E+5 , null ] ,\r\n\t\"b\" : { } , \"c\" : [ ] } ",
            r#"{"a":{"a":1},"b":[{"a":1},{"a":2}]}"#,
            "\"\u{7f}\u{2028}\"",
            "12345678901234567890123",
            "false",
        ] {
            assert!(copied(text.as_bytes()), "{text}");
        }
        let nested = |n: usize| [vec![b'['; n], vec![b']'; n]].concat();
        let keys = |n: usize| format!("{{{}}}", (0..n).map(|i| format!("\"{i}\":0")).collect::<Vec<_>>().join(","));
        assert!(copied(&nested(60)) && copied(keys(32).as_bytes()));
        assert!(!copied(&nested(100)) && !copied(&nested(200)) && !copied(keys(33).as_bytes()));
        for text in [
            r#""a\nb""#,
            r#"{"\u0061":1,"a":2}"#,
            r#"{"b":1,"a":0,"b":2}"#,
            "1e400",
            "",
            " ",
            "01",
            "-",
            "1.",
            ".5",
            "+1",
            "1e",
            "1 2",
            "[1,]",
            "[1",
            "[,1]",
            r#"{"a":1,}"#,
            r#"{"a"}"#,
            r#"{a:1}"#,
            r#"{"a":1"#,
            "{,}",
            "tru",
            "nulls",
            "NaN",
            "\"a",
            "\"a\nb\"",
            "]",
        ] {
            assert!(!copied(text.as_bytes()), "{text}");
        }
        assert!(!copied(b"\"\xff\""));
    }

    /// Damaged texts: whatever is copied must be valid and equal to the parsed value.
    #[test]
    fn copies_like_the_parsed_value() {
        let seeds: [&[u8]; 3] = [
            r#"{"id":-10,"on":true,"x":[1.50,2e-7,0,{}],"é":{"id":null,"s":"a b"}}"#.as_bytes(),
            br#"[{"a":0.1,"b":"x"},{"a":-0.0,"b":[]},[[false]],12345678.9]"#,
            br#" { "k" : "v\t" , "l" : [ 1 , 2 ] } "#,
        ];
        let alphabet = br#"{}[]",:.-+eE0199 \tnabk"#;
        let mut random = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |n: usize| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            (random >> 16) as usize % n
        };
        let mut done = 0;
        for i in 0..200_000 {
            let mut text = seeds[i % seeds.len()].to_vec();
            for _ in 0..=next(3) {
                let at = next(text.len());
                match next(3) {
                    0 => text[at] = alphabet[next(alphabet.len())],
                    1 => text.insert(at, alphabet[next(alphabet.len())]),
                    _ => drop(text.remove(at)),
                }
            }
            done += usize::from(copied(&text));
        }
        assert!(done > 10_000, "{done}");
    }
}
