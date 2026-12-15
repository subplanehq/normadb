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
use serde_json::{Number, Value};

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
    Ok(Sha256::digest(&to_jcs_bytes(value)?))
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
    let (digits, exp) = shortest_digits(f.abs());
    let digit_count = i64::try_from(digits.len()).unwrap_or(i64::MAX);
    let decimal_point_pos = exp + 1;
    if digit_count <= decimal_point_pos && decimal_point_pos <= 21 {
        out.put(&digits);
        put_zeros(out, decimal_point_pos - digit_count);
    } else if 0 < decimal_point_pos && decimal_point_pos <= 21 {
        let split = usize::try_from(decimal_point_pos).unwrap_or(0);
        out.put(&digits[..split]);
        out.put_char('.');
        out.put(&digits[split..]);
    } else if -6 < decimal_point_pos && decimal_point_pos <= 0 {
        out.put("0.");
        put_zeros(out, -decimal_point_pos);
        out.put(&digits);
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

/// Splits Rust's `{:e}` output `d[.ddd]e<exp>` into its digits and exponent.
fn split_sci(sci: &str) -> (String, i64) {
    let (mantissa, exp) = sci.split_once('e').unwrap_or((sci, "0"));
    let digits = mantissa.chars().filter(char::is_ascii_digit).collect();
    (digits, exp.parse().unwrap_or(0))
}

/// The shortest decimal digits `s` and exponent `e` with
/// `s[0].s[1..] × 10^e` round-tripping to `a` (finite, positive), chosen as
/// ECMA-262 requires: closest to `a`, and on an exact tie the even one.
///
/// Rust's `{:e}` yields the shortest round-tripping digits closest to `a` but
/// resolves an exact tie upward, so ties are detected from the exact decimal
/// expansion of `a` (at most 767 significant digits) and re-resolved.
fn shortest_digits(a: f64) -> (String, i64) {
    let (digits, exp) = split_sci(&format!("{a:e}"));
    if !may_be_tie(a, digits.len(), exp) {
        return (digits, exp);
    }
    let (exact, exact_exp) = split_sci(&format!("{a:.800e}"));
    let exact = exact.trim_end_matches('0');
    let k = digits.len();
    if exact_exp != exp || exact.len() != k + 1 || !exact.ends_with('5') {
        return (digits, exp);
    }
    let low = &exact[..k];
    let mut high = low.as_bytes().to_vec();
    let mut i = k;
    while i > 0 {
        i -= 1;
        if high[i] == b'9' {
            high[i] = b'0';
        } else {
            high[i] += 1;
            break;
        }
    }
    let carried_into_new_digit = high.first() == Some(&b'0');
    if carried_into_new_digit {
        return (digits, exp);
    }
    let high = String::from_utf8(high).unwrap_or_default();
    let even = if low.as_bytes()[k - 1] % 2 == 0 {
        low.to_owned()
    } else {
        high
    };
    if even == digits {
        return (digits, exp);
    }
    let k_exp = i64::try_from(k).unwrap_or(0) - 1;
    let candidate = format!("{even}e{}", exp - k_exp);
    if candidate.parse::<f64>() == Ok(a) {
        (even, exp)
    } else {
        (digits, exp)
    }
}

/// A cheap necessary condition for the exact tie test of [`shortest_digits`].
///
/// A tie needs the exact expansion of `a` to have exactly `k + 1 ≤ 18`
/// significant digits (shortest digits of a double number at most 17). Any
/// value with at most 20 significant digits prints exactly, with no
/// rounding, at 20 significant digits (`{:.19e}`), so a true tie always
/// passes this filter. A rounded non-tie may pass too; the caller then runs
/// the exact (800-digit) test, so the result never changes, only the cost
/// for the common case.
fn may_be_tie(a: f64, k: usize, exp: i64) -> bool {
    let (approx, approx_exp) = split_sci(&format!("{a:.19e}"));
    let approx = approx.trim_end_matches('0');
    approx_exp == exp && approx.len() == k + 1 && approx.ends_with('5')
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
mod tests {
    use super::*;
    use serde_json::json;

    fn num(bits: u64) -> String {
        let mut s = String::new();
        write_f64(&mut s, f64::from_bits(bits)).unwrap();
        s
    }

    /// RFC 8785 Appendix B.
    #[test]
    fn rfc8785_number_vectors() {
        let vectors: &[(u64, &str)] = &[
            (0x0000000000000000, "0"),
            (0x8000000000000000, "0"),
            (0x0000000000000001, "5e-324"),
            (0x8000000000000001, "-5e-324"),
            (0x7fefffffffffffff, "1.7976931348623157e+308"),
            (0xffefffffffffffff, "-1.7976931348623157e+308"),
            (0x4340000000000000, "9007199254740992"),
            (0xc340000000000000, "-9007199254740992"),
            (0x4430000000000000, "295147905179352830000"),
            (0x44b52d02c7e14af5, "9.999999999999997e+22"),
            (0x44b52d02c7e14af6, "1e+23"),
            (0x44b52d02c7e14af7, "1.0000000000000001e+23"),
            (0x444b1ae4d6e2ef4e, "999999999999999700000"),
            (0x444b1ae4d6e2ef4f, "999999999999999900000"),
            (0x444b1ae4d6e2ef50, "1e+21"),
            (0x3eb0c6f7a0b5ed8c, "9.999999999999997e-7"),
            (0x3eb0c6f7a0b5ed8d, "0.000001"),
            (0x41b3de4355555553, "333333333.3333332"),
            (0x41b3de4355555554, "333333333.33333325"),
            (0x41b3de4355555555, "333333333.3333333"),
            (0x41b3de4355555556, "333333333.3333334"),
            (0x41b3de4355555557, "333333333.33333343"),
            (0xbecbf647612f3696, "-0.0000033333333333333333"),
            (0x43143ff3c1cb0959, "1424953923781206.2"),
        ];
        for &(bits, expected) in vectors {
            assert_eq!(num(bits), expected, "{bits:#018x}");
        }
        for bits in [
            0x7fffffffffffffff_u64,
            0x7ff0000000000000,
            0xfff0000000000000,
        ] {
            assert!(write_f64(&mut String::new(), f64::from_bits(bits)).is_err());
        }
    }

    #[test]
    fn more_numbers() {
        assert_eq!(num(1.0f64.to_bits()), "1");
        assert_eq!(num(1.5f64.to_bits()), "1.5");
        assert_eq!(num(0.1f64.to_bits()), "0.1");
        assert_eq!(num(1e21f64.to_bits()), "1e+21");
        assert_eq!(num(1e-7f64.to_bits()), "1e-7");
        assert_eq!(num(123e-20f64.to_bits()), "1.23e-18");
        assert_eq!(
            to_jcs_string(&json!([-0.0, 4.50, 2e-3, 1e30, 56])).unwrap(),
            "[0,4.5,0.002,1e+30,56]"
        );
        assert_eq!(
            to_jcs_string(&json!(9007199254740992u64)).unwrap(),
            "9007199254740992"
        );
        assert_eq!(
            to_jcs_string(&json!(-9007199254740992i64)).unwrap(),
            "-9007199254740992"
        );
        assert_eq!(
            to_jcs_string(&json!(9007199254740993u64)).unwrap(),
            "9007199254740993"
        );
        assert_eq!(
            to_jcs_string(&json!(i64::MIN)).unwrap(),
            "-9223372036854775808"
        );
    }

    #[test]
    fn non_finite_rejected_through_serialize() {
        assert!(to_jcs_bytes(&f64::NAN).is_err());
        assert!(to_jcs_bytes(&vec![1.0f32, f32::INFINITY]).is_err());
        #[derive(Serialize)]
        struct S {
            x: Option<f64>,
        }
        assert!(to_jcs_bytes(&S {
            x: Some(f64::NEG_INFINITY)
        })
        .is_err());
        assert_eq!(to_jcs_bytes(&S { x: Some(2.0) }).unwrap(), br#"{"x":2}"#);
    }

    /// RFC 8785 §3.2.3 sorting example.
    #[test]
    fn utf16_key_order() {
        let v = json!({
            "\u{20ac}": "Euro Sign",
            "\r": "Carriage Return",
            "\u{fb33}": "Hebrew Letter Dalet With Dagesh",
            "1": "One",
            "\u{1f600}": "Emoji: Grinning Face",
            "\u{80}": "Control",
            "\u{f6}": "Latin Small Letter O With Diaeresis"
        });
        let s = to_jcs_string(&v).unwrap();
        let expected = "{\"\\r\":\"Carriage Return\",\"1\":\"One\",\"\u{80}\":\"Control\",\
                        \"\u{f6}\":\"Latin Small Letter O With Diaeresis\",\
                        \"\u{20ac}\":\"Euro Sign\",\"\u{1f600}\":\"Emoji: Grinning Face\",\
                        \"\u{fb33}\":\"Hebrew Letter Dalet With Dagesh\"}";
        assert_eq!(s, expected);
        assert_eq!(cmp_utf16("\u{1f600}", "\u{fb33}"), Ordering::Less);
        assert!("\u{1f600}".as_bytes() > "\u{fb33}".as_bytes());
        assert_eq!(cmp_utf16("a", "ab"), Ordering::Less);
    }

    /// RFC 8785 §3.2.2 / Appendix example "structures".
    #[test]
    fn rfc8785_main_example() {
        let v: Value = serde_json::from_str(
            r#"{
              "numbers": [333333333.33333329, 1E30, 4.50, 2e-3, 0.000000000000000000000000001],
              "string": "\u20ac$\u000F\u000aA'\u0042\u0022\u005c\\\"\/",
              "literals": [null, true, false]
            }"#,
        )
        .unwrap();
        let expected = "{\"literals\":[null,true,false],\
            \"numbers\":[333333333.3333333,1e+30,4.5,0.002,1e-27],\
            \"string\":\"\u{20ac}$\\u000f\\nA'B\\\"\\\\\\\\\\\"/\"}";
        assert_eq!(to_jcs_string(&v).unwrap(), expected);
    }

    #[test]
    fn string_escapes() {
        let v = json!("\u{0}\u{1f}\u{7f}\u{8}\u{c}\t\n\r\"\\/\u{2028}é");
        assert_eq!(
            to_jcs_string(&v).unwrap(),
            "\"\\u0000\\u001f\u{7f}\\b\\f\\t\\n\\r\\\"\\\\/\u{2028}é\""
        );
    }

    /// A tiny deterministic generator, so the equivalence tests below need no
    /// extra dependency and are reproducible.
    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    /// The original definitions, kept as references for the optimized ones.
    mod reference {
        use super::super::split_sci;
        use std::cmp::Ordering;
        use std::fmt::Write as _;

        pub(super) fn cmp_utf16(a: &str, b: &str) -> Ordering {
            a.encode_utf16().cmp(b.encode_utf16())
        }

        pub(super) fn write_string(out: &mut String, s: &str) {
            out.push('"');
            for c in s.chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\u{08}' => out.push_str("\\b"),
                    '\u{0C}' => out.push_str("\\f"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c if u32::from(c) < 0x20 => {
                        let _ = write!(out, "\\u{:04x}", u32::from(c));
                    }
                    c => out.push(c),
                }
            }
            out.push('"');
        }

        /// `shortest_digits` without the `may_be_tie` pre-filter.
        pub(super) fn shortest_digits(a: f64) -> (String, i64) {
            let (digits, exp) = split_sci(&format!("{a:e}"));
            let (exact, exact_exp) = split_sci(&format!("{a:.800e}"));
            let exact = exact.trim_end_matches('0');
            let k = digits.len();
            if exact_exp != exp || exact.len() != k + 1 || !exact.ends_with('5') {
                return (digits, exp);
            }
            let low = &exact[..k];
            let mut high = low.as_bytes().to_vec();
            let mut i = k;
            while i > 0 {
                i -= 1;
                if high[i] == b'9' {
                    high[i] = b'0';
                } else {
                    high[i] += 1;
                    break;
                }
            }
            if high.first() == Some(&b'0') {
                return (digits, exp);
            }
            let high = String::from_utf8(high).unwrap();
            let even = if low.as_bytes()[k - 1] % 2 == 0 {
                low.to_owned()
            } else {
                high
            };
            if even == digits {
                return (digits, exp);
            }
            let k_exp = i64::try_from(k).unwrap() - 1;
            let candidate = format!("{even}e{}", exp - k_exp);
            if candidate.parse::<f64>() == Ok(a) {
                (even, exp)
            } else {
                (digits, exp)
            }
        }
    }

    #[test]
    fn cmp_utf16_matches_reference() {
        let alphabet = [
            "",
            "a",
            "b",
            "z",
            "\u{7f}",
            "é",
            "\u{7ff}",
            "\u{800}",
            "\u{d7ff}",
            "\u{e000}",
            "\u{ffff}",
            "\u{10000}",
            "\u{1f600}",
            "\u{10ffff}",
            "ab",
            "a\u{e000}",
            "a\u{10000}",
        ];
        for x in alphabet {
            for y in alphabet {
                for z in ["", "a", "\u{fffd}", "\u{1f600}"] {
                    let (a, b) = (format!("{x}{z}"), format!("{y}{z}"));
                    assert_eq!(
                        cmp_utf16(&a, &b),
                        reference::cmp_utf16(&a, &b),
                        "{a:?} {b:?}"
                    );
                    let (a, b) = (format!("{z}{x}"), format!("{z}{y}"));
                    assert_eq!(
                        cmp_utf16(&a, &b),
                        reference::cmp_utf16(&a, &b),
                        "{a:?} {b:?}"
                    );
                }
            }
        }
        assert_eq!(cmp_utf16("\u{10000}", "\u{e000}"), Ordering::Less);
    }

    #[test]
    fn write_string_matches_reference() {
        let mut state = 0x9e37_79b9_7f4a_7c15;
        let pieces = [
            'a',
            '"',
            '\\',
            '\u{0}',
            '\u{8}',
            '\u{c}',
            '\n',
            '\r',
            '\t',
            '\u{1f}',
            '\u{7f}',
            'é',
            '\u{2028}',
            '\u{1f600}',
            '/',
        ];
        for len in 0..40 {
            let s: String = (0..len)
                .map(|_| pieces[usize::try_from(xorshift(&mut state) % 15).unwrap()])
                .collect();
            let (mut fast, mut slow) = (String::new(), String::new());
            write_string(&mut fast, &s);
            reference::write_string(&mut slow, &s);
            assert_eq!(fast, slow, "{s:?}");
        }
    }

    #[test]
    fn shortest_digits_matches_reference() {
        let mut state = 0x2545_f491_4f6c_dd1d;
        let mut filter_hits = 0u32;
        let mut check = |a: f64| {
            if a.is_finite() && a > 0.0 {
                assert_eq!(shortest_digits(a), reference::shortest_digits(a), "{a:e}");
                let (digits, exp) = split_sci(&format!("{a:e}"));
                filter_hits += u32::from(may_be_tie(a, digits.len(), exp));
            }
        };
        for _ in 0..4000 {
            check(f64::from_bits(xorshift(&mut state)));
        }
        for n in 1..2000u32 {
            check(f64::from(n) / 1000.0);
            check(f64::from(n) * 0.5f64.powi(i32::try_from(n % 60).unwrap()));
            check(f64::from(n) * 2f64.powi(i32::try_from(n % 80).unwrap() + 40));
        }
        for bits in [1u64, 2, 3, 0x0010_0000_0000_0000, 0x7fef_ffff_ffff_ffff] {
            check(f64::from_bits(bits));
        }
        assert!(filter_hits > 0);
    }

    #[test]
    fn nested_and_hash() {
        let v = json!({"b": [1, {"z": null, "a": true}], "a": {}, "c": []});
        assert_eq!(
            to_jcs_string(&v).unwrap(),
            r#"{"a":{},"b":[1,{"a":true,"z":null}],"c":[]}"#
        );
        let h1 = jcs_sha256(&v).unwrap();
        let reordered: Value =
            serde_json::from_str(r#"{ "c": [], "a": {}, "b": [1, {"a": true, "z": null}] }"#)
                .unwrap();
        assert_eq!(jcs_sha256(&reordered).unwrap(), h1);
        assert_eq!(
            h1,
            Sha256::digest(br#"{"a":{},"b":[1,{"a":true,"z":null}],"c":[]}"#)
        );
        assert_eq!(prefixed_jcs_sha256(b"", &v).unwrap(), h1);
        let odd = json!({"s": "tab\t\u{1}\"é", "n": [-0.0, 1e21, 1.5e-7, 123_456_789_012_u64, -3]});
        let mut prefixed = b"tag\n".to_vec();
        prefixed.extend_from_slice(to_jcs_string(&odd).unwrap().as_bytes());
        assert_eq!(
            prefixed_jcs_sha256(b"tag\n", &odd).unwrap(),
            Sha256::digest(&prefixed)
        );
    }
}
