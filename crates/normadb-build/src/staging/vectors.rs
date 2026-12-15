//! The wire forms of a passage vector (spec 08 §6.2): a JSON array of
//! numbers, or a base64 string of little-endian `f32` values.

use std::collections::BTreeMap;
use std::fmt;

use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use normadb_types::{NormaError, Result};
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

const F32_BYTES: usize = 4;

const CHUNK_BYTES: usize = 768 * F32_BYTES;

const CHUNK_CHARS: usize = CHUNK_BYTES / 3 * 4;

const MAX_PREALLOCATED_DIMS: usize = 65_536;

const VECTOR_BASE64: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

#[cold]
#[inline(never)]
fn rejected(s: &str) -> NormaError {
    match VECTOR_BASE64.decode(s) {
        Err(e) => NormaError::invalid_request(format!("vector is not valid base64: {e}")),
        Ok(bytes) => NormaError::invalid_request(format!(
            "base64 vector decodes to {} bytes, not a multiple of {F32_BYTES}",
            bytes.len()
        )),
    }
}

#[cold]
#[inline(never)]
fn non_finite(index: usize) -> NormaError {
    NormaError::invalid_request(format!("vector component {index} is not finite"))
}

/// Decodes a base64 vector: the standard alphabet, padding optional, of
/// little-endian `f32` values.
///
/// A NaN or infinite value is rejected here, as a JSON array cannot carry
/// one; dimension and norm are checked later, exactly as for an array.
///
/// # Errors
///
/// `invalid_request` when `s` is not base64, does not decode to a whole
/// number of `f32` values, or holds a NaN or infinite value.
pub fn decode_vector_base64(s: &str) -> Result<Vec<f32>> {
    let mut out = Vec::with_capacity(base64::decoded_len_estimate(s.len()) / F32_BYTES);
    let mut buf = [0u8; CHUNK_BYTES];
    for chars in s.as_bytes().chunks(CHUNK_CHARS) {
        let n = VECTOR_BASE64
            .decode_slice(chars, &mut buf)
            .map_err(|_| rejected(s))?;
        let floats = buf.get(..n).unwrap_or_default().chunks_exact(F32_BYTES);
        if !floats.remainder().is_empty() {
            return Err(rejected(s));
        }
        out.extend(floats.map(|b| {
            let mut le = [0u8; F32_BYTES];
            le.copy_from_slice(b);
            f32::from_le_bytes(le)
        }));
    }
    if let Some(index) = out.iter().position(|x| !x.is_finite()) {
        return Err(non_finite(index));
    }
    Ok(out)
}

struct WireVector(Vec<f32>);

struct WireVectorVisitor;

impl<'de> Visitor<'de> for WireVectorVisitor {
    type Value = WireVector;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array of numbers or a base64 string of little-endian f32 values")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<WireVector, A::Error> {
        let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(MAX_PREALLOCATED_DIMS));
        while let Some(x) = seq.next_element::<f32>()? {
            out.push(x);
        }
        Ok(WireVector(out))
    }

    fn visit_str<E: de::Error>(self, s: &str) -> std::result::Result<WireVector, E> {
        decode_vector_base64(s)
            .map(WireVector)
            .map_err(|e| E::custom(e.message()))
    }
}

impl<'de> Deserialize<'de> for WireVector {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        d.deserialize_any(WireVectorVisitor)
    }
}

struct VectorsVisitor;

impl<'de> Visitor<'de> for VectorsVisitor {
    type Value = BTreeMap<String, Vec<f32>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map from vector space name to vector")
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut out = BTreeMap::new();
        while let Some((space, WireVector(v))) = map.next_entry::<String, WireVector>()? {
            out.insert(space, v);
        }
        Ok(out)
    }
}

/// Deserializes the `vectors` member of a passage: each vector is a JSON
/// array of numbers or a base64 string ([`decode_vector_base64`]). Both
/// forms yield the same `f32` values, so the stored bytes do not depend on
/// the form used.
///
/// # Errors
///
/// A deserialization error for a value of neither form, or a string that
/// [`decode_vector_base64`] rejects.
pub fn deserialize_vectors<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, Vec<f32>>, D::Error> {
    d.deserialize_map(VectorsVisitor)
}

/// Deserializes one vector: a JSON array of numbers or a base64 string
/// ([`decode_vector_base64`]), as in [`deserialize_vectors`].
///
/// # Errors
///
/// A deserialization error for a value of neither form, or a string that
/// [`decode_vector_base64`] rejects.
pub fn deserialize_vector<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Vec<f32>, D::Error> {
    WireVector::deserialize(d).map(|WireVector(v)| v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::{STANDARD as PADDED, STANDARD_NO_PAD};
    use serde_json::json;

    #[derive(Debug, Deserialize)]
    struct Passage {
        #[serde(default, deserialize_with = "deserialize_vectors")]
        vectors: BTreeMap<String, Vec<f32>>,
    }

    fn le_bytes(v: &[f32]) -> Vec<u8> {
        v.iter().flat_map(|x| x.to_le_bytes()).collect()
    }

    fn bits(v: &[f32]) -> Vec<u32> {
        v.iter().map(|x| x.to_bits()).collect()
    }

    fn parse(v: serde_json::Value) -> std::result::Result<Passage, serde_json::Error> {
        serde_json::from_value(v)
    }

    fn parse_text(s: &str) -> std::result::Result<Passage, serde_json::Error> {
        serde_json::from_str(s)
    }

    const SAMPLE: [f32; 7] = [
        0.1,
        -0.25,
        1.0e-30,
        -0.0,
        3.402_823_5e38,
        0.333_333_34,
        -7.5,
    ];

    #[test]
    fn base64_and_array_forms_decode_to_the_same_bits() {
        let array = parse_text(
            &serde_json::to_string(&json!({"vectors": {"s": SAMPLE}})).unwrap_or_default(),
        );
        let padded = parse(json!({"vectors": {"s": PADDED.encode(le_bytes(&SAMPLE))}}));
        let unpadded = parse(json!({"vectors": {"s": STANDARD_NO_PAD.encode(le_bytes(&SAMPLE))}}));
        for p in [array, padded, unpadded] {
            let p = p.map_err(|e| e.to_string());
            assert_eq!(p.as_ref().map(|p| bits(&p.vectors["s"])), Ok(bits(&SAMPLE)));
        }
    }

    #[test]
    fn forms_mix_within_one_map_and_absent_is_empty() {
        let p = parse_text(&format!(
            r#"{{"vectors": {{"a": [1.0, 0.0], "b": "{}"}}}}"#,
            PADDED.encode(le_bytes(&[0.0, 1.0]))
        ))
        .map_err(|e| e.to_string());
        assert_eq!(
            p.map(|p| p.vectors),
            Ok(BTreeMap::from([
                ("a".to_owned(), vec![1.0, 0.0]),
                ("b".to_owned(), vec![0.0, 1.0])
            ]))
        );
        assert!(parse(json!({})).is_ok_and(|p| p.vectors.is_empty()));
        assert!(parse(json!({"vectors": {"e": ""}})).is_ok_and(|p| p.vectors["e"].is_empty()));
    }

    #[test]
    fn non_finite_values_are_rejected_like_out_of_range_numbers() {
        for x in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let e = decode_vector_base64(&PADDED.encode(le_bytes(&[0.5, x]))).map(|_| ());
            assert!(e.is_err_and(|e| e.message() == "vector component 1 is not finite"));
        }
        assert!(parse_text(r#"{"vectors": {"s": [0.5, 1e39]}}"#).is_err());
    }

    #[test]
    fn long_vectors_decode_across_chunks() {
        let mut v: Vec<f32> = (0..2001u16).map(|i| f32::from(i) / 7.0).collect();
        let padded = PADDED.encode(le_bytes(&v));
        for s in [padded.as_str(), padded.trim_end_matches('=')] {
            assert_eq!(
                decode_vector_base64(s).map(|d| bits(&d)).ok(),
                Some(bits(&v))
            );
        }
        v[1500] = f32::NAN;
        let e = decode_vector_base64(&PADDED.encode(le_bytes(&v))).map(|_| ());
        assert!(e.is_err_and(|e| e.message() == "vector component 1500 is not finite"));
        let inner_padding = format!("{}AAAA", PADDED.encode([0u8; CHUNK_BYTES - 2]));
        assert_eq!(inner_padding.find('='), Some(CHUNK_CHARS - 2));
        let e = decode_vector_base64(&inner_padding).map(|_| ());
        assert!(e.is_err_and(|e| e.message().starts_with("vector is not valid base64")));
    }

    #[test]
    fn malformed_strings_are_rejected() {
        let three_bytes = PADDED.encode([1u8, 2, 3]);
        for bad in [
            three_bytes.as_str(),
            "AAAA*AAA",
            "AAAAAA-_",
            "AAAA AAA",
            "AAAAAA==AA",
            "A",
            "AAB=",
        ] {
            let e = parse(json!({"vectors": {"s": bad}})).map(|_| ());
            assert!(e.is_err(), "{bad:?} was accepted");
        }
        let e = decode_vector_base64(&three_bytes).map(|_| ());
        assert!(e.is_err_and(|e| e.message().contains("not a multiple of 4")));
        for bad in [json!(7), json!({"x": 1}), json!(["a"]), json!(true)] {
            assert!(
                parse(json!({"vectors": {"s": bad}})).is_err(),
                "{bad} was accepted"
            );
        }
    }
}
