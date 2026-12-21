//! The wire forms of a passage vector (spec 08 §6.2). Requests carry
//! vectors as base64 strings of little-endian `f32` values, about half the
//! size of a JSON array; the server stores both forms identically.

use std::collections::BTreeMap;
use std::fmt;

use base64::alphabet::STANDARD;
use base64::engine::general_purpose::STANDARD as PADDED;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serializer};

const F32_BYTES: usize = 4;

const CHUNK_FLOATS: usize = 768;

const MAX_PREALLOCATED_DIMS: usize = 65_536;

const LENIENT: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Encodes a vector as the server's compact wire form: standard, padded
/// base64 of its little-endian `f32` values.
#[must_use]
pub fn encode_vector_base64(v: &[f32]) -> String {
    let mut out = String::with_capacity(
        v.len()
            .saturating_mul(F32_BYTES)
            .div_ceil(3)
            .saturating_mul(4),
    );
    let mut buf = [0u8; CHUNK_FLOATS * F32_BYTES];
    for floats in v.chunks(CHUNK_FLOATS) {
        for (dst, x) in buf.chunks_exact_mut(F32_BYTES).zip(floats) {
            dst.copy_from_slice(&x.to_le_bytes());
        }
        PADDED.encode_string(
            buf.get(..floats.len() * F32_BYTES).unwrap_or_default(),
            &mut out,
        );
    }
    out
}

/// Decodes a vector from base64 (padding optional) of little-endian `f32`
/// values.
///
/// # Errors
///
/// A message when `s` is not base64 or does not decode to a whole number of
/// `f32` values.
pub fn decode_vector_base64(s: &str) -> std::result::Result<Vec<f32>, String> {
    let bytes = LENIENT
        .decode(s.as_bytes())
        .map_err(|e| format!("vector is not valid base64: {e}"))?;
    if bytes.len() % F32_BYTES != 0 {
        return Err(format!(
            "base64 vector decodes to {} bytes, not a multiple of {F32_BYTES}",
            bytes.len()
        ));
    }
    let mut out = Vec::with_capacity(bytes.len() / F32_BYTES);
    for chunk in bytes.chunks_exact(F32_BYTES) {
        let mut le = [0u8; F32_BYTES];
        le.copy_from_slice(chunk);
        out.push(f32::from_le_bytes(le));
    }
    Ok(out)
}

pub(crate) fn serialize_vector<S: Serializer>(
    v: &[f32],
    s: S,
) -> std::result::Result<S::Ok, S::Error> {
    s.serialize_str(&encode_vector_base64(v))
}

pub(crate) fn serialize_vectors<S: Serializer>(
    vectors: &BTreeMap<String, Vec<f32>>,
    s: S,
) -> std::result::Result<S::Ok, S::Error> {
    let mut map = s.serialize_map(Some(vectors.len()))?;
    for (space, v) in vectors {
        map.serialize_entry(space, &encode_vector_base64(v))?;
    }
    map.end()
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
        decode_vector_base64(s).map(WireVector).map_err(E::custom)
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

pub(crate) fn deserialize_vector<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Vec<f32>, D::Error> {
    WireVector::deserialize(d).map(|WireVector(v)| v)
}

pub(crate) fn deserialize_vectors<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, Vec<f32>>, D::Error> {
    d.deserialize_map(VectorsVisitor)
}

#[cfg(feature = "schemars")]
pub(crate) fn vector_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "oneOf": [
            {"type": "array", "items": {"type": "number"}},
            {"type": "string", "contentEncoding": "base64"}
        ]
    })
}

#[cfg(feature = "schemars")]
pub(crate) fn vectors_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "object",
        "additionalProperties": vector_schema(generator)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_vectors_encode_like_one_base64_run() {
        let v: Vec<f32> = (0..2001u16).map(|i| f32::from(i) / 7.0).collect();
        let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
        let s = encode_vector_base64(&v);
        assert_eq!(s, PADDED.encode(&bytes));
        assert_eq!(s.capacity(), s.len());
    }

    #[test]
    fn encoding_round_trips_bits() {
        let v = [0.1f32, -0.0, f32::MAX, f32::MIN_POSITIVE, -7.5];
        let s = encode_vector_base64(&v);
        assert!(s.ends_with('='));
        let back = decode_vector_base64(&s).unwrap_or_default();
        let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(&back), bits(&v));
        let unpadded = decode_vector_base64(s.trim_end_matches('=')).unwrap_or_default();
        assert_eq!(bits(&unpadded), bits(&v));
        assert_eq!(encode_vector_base64(&[1.0]), "AACAPw==");
        assert!(decode_vector_base64("AAAA*AAA").is_err());
        assert!(decode_vector_base64("AQID").is_err());
    }

    #[test]
    fn passages_send_base64_and_read_either_form() {
        let p = crate::InlinePassage::whole().vector("s", vec![1.0, 0.5]);
        let wire = serde_json::to_value(&p).unwrap_or_default();
        assert_eq!(wire, serde_json::json!({"vectors": {"s": "AACAPwAAAD8="}}));
        for form in [wire, serde_json::json!({"vectors": {"s": [1.0, 0.5]}})] {
            let back: Result<crate::InlinePassage, _> = serde_json::from_value(form);
            assert_eq!(back.ok().as_ref(), Some(&p));
        }
        let bad: Result<crate::InlinePassage, _> =
            serde_json::from_value(serde_json::json!({"vectors": {"s": "AQID"}}));
        assert!(bad.is_err());
    }

    #[test]
    fn vector_rows_send_base64_and_read_either_form() {
        let row = crate::InputVector::new(7, 0, "s", vec![1.0, 0.5]);
        let wire = serde_json::to_value(&row).unwrap_or_default();
        assert_eq!(wire["vector"], serde_json::json!("AACAPwAAAD8="));
        let mut array = wire.clone();
        array["vector"] = serde_json::json!([1.0, 0.5]);
        for form in [wire, array] {
            let back: Result<crate::InputVector, _> = serde_json::from_value(form);
            assert_eq!(back.ok().as_ref(), Some(&row));
        }
    }
}
