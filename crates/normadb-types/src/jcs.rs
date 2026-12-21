//! RFC 8785 JSON Canonicalization Scheme (JCS).
//!
//! Every JSON document that is hashed or stored (manifests, views,
//! `EvidencePacks`, pack hashing, replay tokens) uses this form
//! (spec 09 §2):
//!
//! * no insignificant whitespace;
//! * object members sorted by their names as arrays of UTF-16 code units
//!   (RFC 8785 §3.2.3);
//! * strings with the minimal escapes of RFC 8785 §3.2.2.2: `\"`, `\\`,
//!   `\b`, `\f`, `\n`, `\r`, `\t`, other code points below U+0020 as
//!   `\u00xx` (lowercase hex), everything else literal;
//! * numbers in the ECMAScript `Number.prototype.toString` form
//!   (RFC 8785 §3.2.2.3): `-0` is `0`, integers have no fraction, NaN and
//!   infinities are rejected.
//!
//! Numbers: integers (`u64`/`i64`) are emitted as exact canonical base-10
//! digits with no fractional part or exponent (lossless for 64-bit IDs and
//! `u64` BM25 scores per spec 08 §1 / spec 09 §6.2); floating-point values use
//! the ECMAScript `Number.prototype.toString` form (RFC 8785 §3.2.2.3).

use std::cmp::Ordering;
use std::fmt;

use serde::Serialize;
use serde_json::{Map, Number, Value};

use crate::error::{NormaError, Result};
use crate::id::Sha256;

/// The largest integer magnitude a double represents exactly (2^53).
pub const MAX_SAFE_INTEGER: u64 = 1 << 53;

trait Sink: fmt::Write {
    fn put(&mut self, s: &str) {
        let _ = self.write_str(s);
    }

    fn put_char(&mut self, c: char) {
        let _ = self.write_char(c);
    }

    fn reserve_hint(&mut self, _additional: usize) {}
}

impl Sink for String {
    #[inline]
    fn put(&mut self, s: &str) {
        self.push_str(s);
    }

    #[inline]
    fn put_char(&mut self, c: char) {
        self.push(c);
    }

    #[inline]
    fn reserve_hint(&mut self, additional: usize) {
        self.reserve(additional);
    }
}

struct HashSink(sha2::Sha256);

impl fmt::Write for HashSink {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        sha2::Digest::update(&mut self.0, s.as_bytes());
        Ok(())
    }
}

impl Sink for HashSink {}

/// Serializes a JSON value in RFC 8785 canonical form.
///
/// # Errors
///
/// `invalid_request` when `value` holds a number that has no canonical form
/// (a non-finite float).
pub fn to_jcs_string(value: &Value) -> Result<String> {
    let mut out = String::new();
    write_value(&mut out, value)?;
    Ok(out)
}

/// Serializes any `Serialize` value in RFC 8785 canonical form, as UTF-8
/// bytes. Non-finite floats anywhere in `value` are rejected.
///
/// # Errors
///
/// `invalid_request` when `value` holds a non-finite float or cannot be
/// represented as JSON (for example a map with non-string keys).
pub fn to_jcs_bytes<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    Ok(to_jcs_string(&to_json_value(value)?)?.into_bytes())
}

/// Converts `value` to a JSON value, rejecting the non-finite floats that
/// `serde_json::to_value` would turn into `null`.
///
/// # Errors
///
/// As [`to_jcs_bytes`].
pub fn to_json_value<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    value
        .serialize(finite::FiniteCheck)
        .map_err(|e| NormaError::invalid_request(e.0))?;
    serde_json::to_value(value)
        .map_err(|e| NormaError::invalid_request(format!("cannot serialize to JSON: {e}")))
}

/// The SHA-256 of `prefix` followed by the canonical JSON bytes of
/// `value`, hashed as they are written instead of buffered.
///
/// # Errors
///
/// As [`to_jcs_string`].
pub fn prefixed_jcs_sha256(prefix: &[u8], value: &Value) -> Result<Sha256> {
    let mut sink = HashSink(sha2::Digest::new());
    sha2::Digest::update(&mut sink.0, prefix);
    write_value(&mut sink, value)?;
    Ok(Sha256(sha2::Digest::finalize(sink.0).into()))
}

/// The SHA-256 of the canonical JSON bytes of `value`.
///
/// # Errors
///
/// As [`to_jcs_bytes`].
pub fn jcs_sha256<T: Serialize + ?Sized>(value: &T) -> Result<Sha256> {
    prefixed_jcs_sha256(b"", &to_json_value(value)?)
}

/// A JSON object held as its RFC 8785 members, each serialised once, so a
/// member can be added without serialising the others again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CanonicalObject {
    members: Vec<(String, String)>,
}

impl CanonicalObject {
    /// The canonical members of `map`.
    ///
    /// # Errors
    ///
    /// As [`to_jcs_string`].
    pub fn new(map: &Map<String, Value>) -> Result<Self> {
        let mut members = Vec::with_capacity(map.len());
        for (key, value) in map {
            members.push((key.clone(), member_text(key, value)?));
        }
        members.sort_unstable_by(|a, b| cmp_utf16(&a.0, &b.0));
        Ok(Self { members })
    }

    /// Sets member `key` to `value`.
    ///
    /// # Errors
    ///
    /// As [`to_jcs_string`].
    pub fn insert(&mut self, key: &str, value: &Value) -> Result<()> {
        let text = member_text(key, value)?;
        match self.members.binary_search_by(|(k, _)| cmp_utf16(k, key)) {
            Ok(i) => self.members[i].1 = text,
            Err(i) => self.members.insert(i, (key.to_owned(), text)),
        }
        Ok(())
    }

    /// The object in canonical form.
    #[must_use]
    pub fn to_jcs_bytes(&self) -> Vec<u8> {
        let len = self.members.iter().map(|(_, t)| t.len() + 1).sum::<usize>() + 2;
        let mut out = Vec::with_capacity(len);
        out.push(b'{');
        for (i, (_, text)) in self.members.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(text.as_bytes());
        }
        out.push(b'}');
        out
    }

    /// The SHA-256 of [`Self::to_jcs_bytes`].
    #[must_use]
    pub fn sha256(&self) -> Sha256 {
        let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
        sha2::Digest::update(&mut hasher, b"{");
        for (i, (_, text)) in self.members.iter().enumerate() {
            if i > 0 {
                sha2::Digest::update(&mut hasher, b",");
            }
            sha2::Digest::update(&mut hasher, text.as_bytes());
        }
        sha2::Digest::update(&mut hasher, b"}");
        Sha256(sha2::Digest::finalize(hasher).into())
    }
}

fn member_text(key: &str, value: &Value) -> Result<String> {
    let mut text = String::new();
    write_string(&mut text, key);
    text.push(':');
    write_value(&mut text, value)?;
    Ok(text)
}

/// Compares two strings by UTF-16 code units (RFC 8785 §3.2.3).
///
/// Equal to `a.encode_utf16().cmp(b.encode_utf16())`, but skips the common
/// prefix byte-wise and transcodes only the first differing characters.
#[must_use]
pub fn cmp_utf16(a: &str, b: &str) -> Ordering {
    let (ab, bb) = (a.as_bytes(), b.as_bytes());
    let common = ab.iter().zip(bb).take_while(|(x, y)| x == y).count();
    let mut first_diff_char_start = common;
    while !a.is_char_boundary(first_diff_char_start) {
        first_diff_char_start -= 1;
    }
    match (
        a[first_diff_char_start..].chars().next(),
        b[first_diff_char_start..].chars().next(),
    ) {
        (Some(x), Some(y)) => utf16_units(x).cmp(&utf16_units(y)),
        _ => ab.len().cmp(&bb.len()),
    }
}

/// The UTF-16 code units of `c`, padded with 0 for a BMP character. Tuple
/// order is UTF-16 order: a BMP character never equals a high surrogate.
#[inline]
fn utf16_units(c: char) -> (u16, u16) {
    let mut buf = [0u16; 2];
    match *c.encode_utf16(&mut buf) {
        [hi, lo] => (hi, lo),
        [unit] => (unit, 0),
        _ => (0, 0),
    }
}

fn write_value<S: Sink>(out: &mut S, v: &Value) -> Result<()> {
    match v {
        Value::Null => out.put("null"),
        Value::Bool(true) => out.put("true"),
        Value::Bool(false) => out.put("false"),
        Value::Number(n) => write_number(out, n)?,
        Value::String(s) => write_string(out, s),
        Value::Array(items) => {
            out.put_char('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.put_char(',');
                }
                write_value(out, item)?;
            }
            out.put_char(']');
        }
        Value::Object(map) => {
            let mut unique_key_members: Vec<(&String, &Value)> = map.iter().collect();
            unique_key_members.sort_unstable_by(|a, b| cmp_utf16(a.0, b.0));
            out.put_char('{');
            for (i, (k, val)) in unique_key_members.into_iter().enumerate() {
                if i > 0 {
                    out.put_char(',');
                }
                write_string(out, k);
                out.put_char(':');
                write_value(out, val)?;
            }
            out.put_char('}');
        }
    }
    Ok(())
}

/// Appends `s` as an RFC 8785 canonical JSON string (quotes included).
#[inline]
pub fn write_jcs_string(out: &mut String, s: &str) {
    write_string(out, s);
}

fn write_string<S: Sink>(out: &mut S, s: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve_hint(s.len() + 2);
    out.put_char('"');
    let mut unescaped_ascii_safe_run_start = 0;
    for (i, &b) in s.as_bytes().iter().enumerate() {
        let short: Option<&str> = match b {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            0x08 => Some("\\b"),
            0x0C => Some("\\f"),
            b'\n' => Some("\\n"),
            b'\r' => Some("\\r"),
            b'\t' => Some("\\t"),
            0x00..=0x1F => None,
            _ => continue,
        };
        out.put(&s[unescaped_ascii_safe_run_start..i]);
        unescaped_ascii_safe_run_start = i + 1;
        match short {
            Some(escape) => out.put(escape),
            None => {
                out.put("\\u00");
                out.put_char(char::from(HEX[usize::from(b >> 4)]));
                out.put_char(char::from(HEX[usize::from(b & 0x0F)]));
            }
        }
    }
    out.put(&s[unescaped_ascii_safe_run_start..]);
    out.put_char('"');
}

fn write_number<S: Sink>(out: &mut S, n: &Number) -> Result<()> {
    if let Some(u) = n.as_u64() {
        let _ = write!(out, "{u}");
        return Ok(());
    }
    if let Some(i) = n.as_i64() {
        let _ = write!(out, "{i}");
        return Ok(());
    }
    match n.as_f64() {
        Some(f) => write_f64_to(out, f),
        None => Err(NormaError::invalid_request(format!(
            "unsupported JSON number {n}"
        ))),
    }
}

/// Formats a double as ECMAScript `Number.prototype.toString` does
/// (ECMA-262 §7.1.12.1, "`Number::toString`"), as RFC 8785 requires.
///
/// # Errors
///
/// `invalid_request` when `f` is NaN or infinite; nothing is written then.
pub fn write_f64(out: &mut String, f: f64) -> Result<()> {
    write_f64_to(out, f)
}

fn write_f64_to<S: Sink>(out: &mut S, f: f64) -> Result<()> {
    if !f.is_finite() {
        return Err(NormaError::invalid_request(format!(
            "{f} is not allowed in canonical JSON"
        )));
    }
    if f == 0.0 {
        out.put_char('0');
        return Ok(());
    }
    if f < 0.0 {
        out.put_char('-');
    }
    let decimal = Decimal::shortest(f.abs());
    let digits = decimal.digits();
    let digit_count = i64::try_from(digits.len()).unwrap_or(i64::MAX);
    let decimal_point_pos = decimal.point;
    if digit_count <= decimal_point_pos && decimal_point_pos <= 21 {
        out.put(digits);
        put_zeros(out, decimal_point_pos - digit_count);
    } else if 0 < decimal_point_pos && decimal_point_pos <= 21 {
        let split = usize::try_from(decimal_point_pos).unwrap_or(0);
        out.put(&digits[..split]);
        out.put_char('.');
        out.put(&digits[split..]);
    } else if -6 < decimal_point_pos && decimal_point_pos <= 0 {
        out.put("0.");
        put_zeros(out, -decimal_point_pos);
        out.put(digits);
    } else {
        let e = decimal_point_pos - 1;
        out.put(&digits[..1]);
        if digit_count > 1 {
            out.put_char('.');
            out.put(&digits[1..]);
        }
        out.put_char('e');
        out.put_char(if e < 0 { '-' } else { '+' });
        let _ = write!(out, "{}", e.unsigned_abs());
    }
    Ok(())
}

fn put_zeros<S: Sink>(out: &mut S, n: i64) {
    for _ in 0..n {
        out.put_char('0');
    }
}

/// The shortest decimal `0.d₁d₂…dₖ × 10^point` that round-trips to a
/// finite positive double, chosen as ECMA-262 §7.1.12.1 requires: closest
/// to the value, and on an exact tie the even digit string. Ryū makes the
/// same choice, so its digits are only reshaped here, on the stack.
struct Decimal {
    digits: [u8; 24],
    len: usize,
    point: i64,
}

impl Decimal {
    fn shortest(a: f64) -> Self {
        let mut buffer = ryu::Buffer::new();
        let text = buffer.format_finite(a);
        let (mantissa, exp) = match text.split_once('e') {
            Some((m, e)) => (m, e.parse::<i64>().unwrap_or(0)),
            None => (text, 0),
        };
        let mut d = Self {
            digits: [0; 24],
            len: 0,
            point: exp,
        };
        let mut fraction = false;
        for b in mantissa.bytes() {
            if b == b'.' {
                fraction = true;
                continue;
            }
            if !fraction {
                d.point += 1;
            }
            if d.len == 0 && b == b'0' {
                d.point -= 1;
            } else if let Some(slot) = d.digits.get_mut(d.len) {
                *slot = b;
                d.len += 1;
            }
        }
        while d.len > 1 && d.digits[d.len - 1] == b'0' {
            d.len -= 1;
        }
        d
    }

    #[inline]
    fn digits(&self) -> &str {
        std::str::from_utf8(&self.digits[..self.len]).unwrap_or_default()
    }
}

/// A serializer that produces nothing and fails on a non-finite float.
///
/// `serde_json::to_value` turns NaN and infinities into `null`; running this
/// check first makes canonicalization reject them instead.
mod finite {
    use std::fmt;

    use serde::ser::{self, Serialize};

    #[derive(Debug)]
    pub(super) struct CheckError(pub(super) String);

    impl fmt::Display for CheckError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for CheckError {}

    impl ser::Error for CheckError {
        fn custom<T: fmt::Display>(msg: T) -> Self {
            Self(msg.to_string())
        }
    }

    type R = Result<(), CheckError>;

    pub(super) struct FiniteCheck;

    fn check(f: f64) -> R {
        if f.is_finite() {
            Ok(())
        } else {
            Err(CheckError(format!("{f} is not allowed in canonical JSON")))
        }
    }

    impl ser::Serializer for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        type SerializeSeq = Self;
        type SerializeTuple = Self;
        type SerializeTupleStruct = Self;
        type SerializeTupleVariant = Self;
        type SerializeMap = Self;
        type SerializeStruct = Self;
        type SerializeStructVariant = Self;

        fn serialize_bool(self, _: bool) -> R {
            Ok(())
        }
        fn serialize_i8(self, _: i8) -> R {
            Ok(())
        }
        fn serialize_i16(self, _: i16) -> R {
            Ok(())
        }
        fn serialize_i32(self, _: i32) -> R {
            Ok(())
        }
        fn serialize_i64(self, _: i64) -> R {
            Ok(())
        }
        fn serialize_i128(self, _: i128) -> R {
            Ok(())
        }
        fn serialize_u8(self, _: u8) -> R {
            Ok(())
        }
        fn serialize_u16(self, _: u16) -> R {
            Ok(())
        }
        fn serialize_u32(self, _: u32) -> R {
            Ok(())
        }
        fn serialize_u64(self, _: u64) -> R {
            Ok(())
        }
        fn serialize_u128(self, _: u128) -> R {
            Ok(())
        }
        fn serialize_f32(self, v: f32) -> R {
            check(f64::from(v))
        }
        fn serialize_f64(self, v: f64) -> R {
            check(v)
        }
        fn serialize_char(self, _: char) -> R {
            Ok(())
        }
        fn serialize_str(self, _: &str) -> R {
            Ok(())
        }
        fn serialize_bytes(self, _: &[u8]) -> R {
            Ok(())
        }
        fn serialize_none(self) -> R {
            Ok(())
        }
        fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> R {
            v.serialize(self)
        }
        fn serialize_unit(self) -> R {
            Ok(())
        }
        fn serialize_unit_struct(self, _: &'static str) -> R {
            Ok(())
        }
        fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> R {
            Ok(())
        }
        fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, v: &T) -> R {
            v.serialize(self)
        }
        fn serialize_newtype_variant<T: Serialize + ?Sized>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            v: &T,
        ) -> R {
            v.serialize(self)
        }
        fn serialize_seq(self, _: Option<usize>) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_tuple(self, _: usize) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, CheckError> {
            Ok(self)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Self, CheckError> {
            Ok(self)
        }
    }

    impl ser::SerializeSeq for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeTuple for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeTupleStruct for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_field<T: Serialize + ?Sized>(&mut self, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeTupleVariant for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_field<T: Serialize + ?Sized>(&mut self, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeMap for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_key<T: Serialize + ?Sized>(&mut self, k: &T) -> R {
            k.serialize(Self)
        }
        fn serialize_value<T: Serialize + ?Sized>(&mut self, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeStruct for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_field<T: Serialize + ?Sized>(&mut self, _: &'static str, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }

    impl ser::SerializeStructVariant for FiniteCheck {
        type Ok = ();
        type Error = CheckError;
        fn serialize_field<T: Serialize + ?Sized>(&mut self, _: &'static str, v: &T) -> R {
            v.serialize(Self)
        }
        fn end(self) -> R {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
