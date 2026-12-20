//! Idempotency keys of interactive writes (spec 08 §6.5): the header and
//! body field a request may carry, and the batch ID a key commits under so
//! that a retry replays instead of committing twice.

use axum::http::HeaderMap;
use normadb_types::{BatchId, Sha256};
use normadb_write::commit::{is_idempotency_key, MAX_IDEMPOTENCY_KEY_BYTES};

use crate::error::{ApiError, ApiResult};

/// The idempotency header.
pub const IDEMPOTENCY_HEADER: &str = "idempotency-key";
/// Longest idempotency key, in bytes.
pub const MAX_IDEMPOTENCY_KEY: usize = MAX_IDEMPOTENCY_KEY_BYTES;

/// Checks an idempotency key: 1 to [`MAX_IDEMPOTENCY_KEY`] printable
/// ASCII characters that do not start or end with a space.
///
/// # Errors
///
/// `invalid_request` for any other key.
pub(super) fn check_idempotency_key(key: &str) -> ApiResult<()> {
    if is_idempotency_key(key) {
        Ok(())
    } else {
        Err(ApiError::invalid_with(
            format!(
                "an idempotency key is 1 to {MAX_IDEMPOTENCY_KEY} printable ASCII characters \
                 that do not start or end with a space"
            ),
            Some("idempotency_key"),
            "send a key of 1 to 128 printable ASCII characters, such as a UUID",
        ))
    }
}

/// The `Idempotency-Key` header, checked.
///
/// # Errors
///
/// `invalid_request` for a header that is not a valid key.
pub(super) fn header_key(headers: &HeaderMap) -> ApiResult<Option<String>> {
    let Some(v) = headers.get(IDEMPOTENCY_HEADER) else {
        return Ok(None);
    };
    let key = v
        .to_str()
        .map_err(|_| ApiError::invalid("the Idempotency-Key header is not ASCII"))?;
    check_idempotency_key(key)?;
    Ok(Some(key.to_owned()))
}

/// The idempotency key of a request: the header or the body field (both
/// only when equal), else `fallback`.
///
/// # Errors
///
/// `invalid_request` for an invalid key or a header and body field that
/// differ.
pub(super) fn resolve_key(
    header: Option<String>,
    body: Option<String>,
    fallback: Option<String>,
) -> ApiResult<Option<String>> {
    if let Some(b) = &body {
        check_idempotency_key(b)?;
    }
    match (header, body) {
        (Some(h), Some(b)) if h != b => Err(ApiError::invalid(
            "the Idempotency-Key header and the idempotency_key field differ",
        )),
        (Some(k), _) | (None, Some(k)) => Ok(Some(k)),
        (None, None) => Ok(fallback),
    }
}

/// The batch ID an idempotency key maps to: the key itself when it is a
/// canonical ULID, else a ULID derived from the SHA-256 of the principal
/// and the key, so retries of one caller replay and keys of different
/// callers never collide.
///
/// # Errors
///
/// `invalid_request` when the derived ID does not parse (never for a valid
/// key).
pub(super) fn batch_id_for(principal: &str, key: Option<&str>) -> ApiResult<BatchId> {
    let Some(key) = key else {
        return Ok(BatchId::generate());
    };
    if let Ok(id) = BatchId::parse(key) {
        return Ok(id);
    }
    let mut material = Vec::with_capacity(32 + principal.len() + key.len());
    material.extend_from_slice(b"normadb:idempotency:v1\n");
    material.extend_from_slice(principal.as_bytes());
    material.push(b'\n');
    material.extend_from_slice(key.as_bytes());
    let digest = Sha256::digest(&material);
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    let ulid = ulid::Ulid(u128::from_be_bytes(bytes));
    Ok(BatchId::parse(&ulid.to_string())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idempotency_keys_are_checked_and_map_deterministically() {
        assert!(check_idempotency_key("").is_err());
        assert!(check_idempotency_key(&"k".repeat(129)).is_err());
        assert!(check_idempotency_key("tab\there").is_err());
        assert!(check_idempotency_key("é").is_err());
        assert!(check_idempotency_key("order 42/retry-1").is_ok());
        assert!(check_idempotency_key(" k1").is_err());
        assert!(check_idempotency_key("k1 ").is_err());
        assert!(check_idempotency_key(" ").is_err());
        assert!(check_idempotency_key("!").is_ok());
        let a = batch_id_for("alice", Some("k1")).unwrap();
        assert_eq!(a, batch_id_for("alice", Some("k1")).unwrap());
        assert_ne!(a, batch_id_for("bob", Some("k1")).unwrap());
        assert_ne!(a, batch_id_for("alice", Some("k2")).unwrap());
        let ulid = BatchId::generate();
        assert_eq!(batch_id_for("x", Some(ulid.as_str())).unwrap(), ulid);
        assert!(resolve_key(Some("a".into()), Some("b".into()), None).is_err());
        assert_eq!(
            resolve_key(None, None, Some("f".into()))
                .unwrap()
                .as_deref(),
            Some("f")
        );
        assert_eq!(
            resolve_key(Some("a".into()), Some("a".into()), None)
                .unwrap()
                .as_deref(),
            Some("a")
        );
    }
}
