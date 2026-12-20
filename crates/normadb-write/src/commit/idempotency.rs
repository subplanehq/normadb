//! Request digests of idempotent writes: a retried request with the key of
//! a committed one replays only when its digest matches the recorded one.

use std::collections::BTreeMap;

use normadb_types::{jcs, ErrorCode, ErrorDetail, NormaError, Result, Sha256};
use serde::Serialize;
use serde_json::Value;

/// The rule of the `conflict` answered when a request reuses the
/// idempotency key of a committed request with another body.
pub const IDEMPOTENCY_MISMATCH_RULE: &str = "idempotency_key";

/// The manifest `summary` member mapping each `batch_id` of the commit to
/// the request digest it was committed with.
pub const REQUEST_DIGESTS_SUMMARY_KEY: &str = "request_digests";

const DIGEST_DOMAIN: &[u8] = b"normadb:request-digest:v1\n";

/// The most bytes of an idempotency key.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;

/// Whether `key` is a valid idempotency key: 1 to
/// [`MAX_IDEMPOTENCY_KEY_BYTES`] printable ASCII characters that neither
/// start nor end with a space. HTTP strips those spaces from a header
/// value, so such a key could not mean the same thing in the
/// `Idempotency-Key` header and in a body.
#[must_use]
#[inline]
pub fn is_idempotency_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    match (bytes.first(), bytes.last()) {
        (Some(first), Some(last)) => {
            bytes.len() <= MAX_IDEMPOTENCY_KEY_BYTES
                && *first != b' '
                && *last != b' '
                && bytes.iter().all(|b| (0x20..=0x7e).contains(b))
        }
        _ => false,
    }
}

/// The request digest of `body` sent to `endpoint`: the SHA-256 of a
/// domain tag, the endpoint and the RFC 8785 (JCS) bytes of `body`, so
/// whitespace and member order do not change it.
///
/// # Errors
///
/// `invalid_request` when `body` has no canonical JSON form.
pub fn request_digest<T: Serialize + ?Sized>(endpoint: &str, body: &T) -> Result<Sha256> {
    value_digest(endpoint, &jcs::to_json_value(body)?)
}

pub(crate) fn value_digest(endpoint: &str, body: &Value) -> Result<Sha256> {
    let mut prefix = Vec::with_capacity(DIGEST_DOMAIN.len() + endpoint.len() + 1);
    prefix.extend_from_slice(DIGEST_DOMAIN);
    prefix.extend_from_slice(endpoint.as_bytes());
    prefix.push(b'\n');
    jcs::prefixed_jcs_sha256(&prefix, body)
}

#[cold]
#[inline(never)]
fn mismatch(batch_id: &str) -> NormaError {
    let msg = format!(
        "batch {batch_id} was committed by a request with the same idempotency key and another body"
    );
    NormaError::with_details(
        ErrorCode::Conflict,
        msg.clone(),
        vec![ErrorDetail::rule(IDEMPOTENCY_MISMATCH_RULE, msg)],
    )
}

pub(crate) fn check_replay(
    batch_id: &str,
    recorded: Option<&Sha256>,
    given: Option<&Sha256>,
) -> Result<()> {
    match (recorded, given) {
        (Some(r), Some(g)) if r != g => Err(mismatch(batch_id)),
        _ => Ok(()),
    }
}

pub(crate) fn recorded_digest(extra: &BTreeMap<String, Value>, batch_id: &str) -> Option<Sha256> {
    let hex = extra
        .get(REQUEST_DIGESTS_SUMMARY_KEY)?
        .get(batch_id)?
        .as_str()?;
    Sha256::from_hex(hex).ok()
}

pub(crate) fn record_digests<'a>(
    extra: &mut BTreeMap<String, Value>,
    digests: impl IntoIterator<Item = (&'a str, &'a Sha256)>,
) {
    let map: serde_json::Map<String, Value> = digests
        .into_iter()
        .map(|(b, d)| (b.to_owned(), Value::String(d.to_hex())))
        .collect();
    if !map.is_empty() {
        extra.insert(REQUEST_DIGESTS_SUMMARY_KEY.to_owned(), Value::Object(map));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn digest_ignores_member_order_and_whitespace() {
        let a: Value = serde_json::from_str(r#"{"a": 1, "b": [1, 2]}"#).unwrap();
        let b: Value = serde_json::from_str("{\"b\":[1,2],\n\"a\":1}").unwrap();
        assert_eq!(
            request_digest("sync", &a).unwrap(),
            request_digest("sync", &b).unwrap()
        );
        assert_ne!(
            request_digest("sync", &a).unwrap(),
            request_digest("mutate", &a).unwrap()
        );
        assert_ne!(
            request_digest("sync", &a).unwrap(),
            request_digest("sync", &json!({"a": 2, "b": [1, 2]})).unwrap()
        );
    }

    #[test]
    fn replay_conflicts_only_on_two_different_digests() {
        let x = Sha256::digest(b"x");
        let y = Sha256::digest(b"y");
        assert!(check_replay("b", Some(&x), Some(&x)).is_ok());
        assert!(check_replay("b", None, Some(&x)).is_ok());
        assert!(check_replay("b", Some(&x), None).is_ok());
        let e = check_replay("b", Some(&x), Some(&y)).unwrap_err();
        assert_eq!(e.code(), ErrorCode::Conflict);
        assert_eq!(
            e.details()[0].rule.as_deref(),
            Some(IDEMPOTENCY_MISMATCH_RULE)
        );
    }

    #[test]
    fn digests_round_trip_through_the_summary() {
        let x = Sha256::digest(b"x");
        let mut extra = BTreeMap::new();
        record_digests(&mut extra, std::iter::empty());
        assert!(extra.is_empty());
        record_digests(&mut extra, [("01A", &x)]);
        assert_eq!(recorded_digest(&extra, "01A"), Some(x));
        assert_eq!(recorded_digest(&extra, "01B"), None);
    }
}
