//! Retry policy and object-store error mapping.

use std::time::Duration;

use normadb_types::{ErrorCode, ErrorDetail, NormaError};
use object_store::{BackoffConfig, RetryConfig};

/// The default retry policy for remote stores: at most 5 retries within
/// 30 seconds, with exponential backoff from 100 ms capped at 5 s.
///
/// Retried: `5xx`, `429 Too Many Requests`, `408 Request Timeout` and
/// connection errors (timeouts only for idempotent requests).
#[must_use]
pub fn default_retry_config() -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            base: 2.0,
        },
        max_retries: 5,
        retry_timeout: Duration::from_secs(30),
    }
}

/// The timeout of one attempt of a remote store request, set explicitly on
/// every remote client built here.
pub const STORE_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest a remote write of the default retry policy can take before
/// the client gives up by itself: the retry window, then one last attempt
/// started at its end. Fenced writes are abandoned after it (`W`).
#[must_use]
pub fn default_write_bound() -> Duration {
    default_retry_config()
        .retry_timeout
        .saturating_add(STORE_REQUEST_TIMEOUT)
}

/// The rule of the `unavailable` error for an object the store does not have.
pub const MISSING_OBJECT_RULE: &str = "missing_object";

/// Whether `e` reports an object the store does not have.
///
/// The store cannot tell an object that was never written from one that is
/// referenced but lost or not yet visible, so a miss is `unavailable` with
/// rule [`MISSING_OBJECT_RULE`]; callers that probe for an optional object
/// match it with this predicate.
#[must_use]
pub fn is_missing_object(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(MISSING_OBJECT_RULE))
}

/// The rule of the `unavailable` error for an operation the configured
/// object store does not support (create-if-absent, or aborting a
/// multipart upload without the store's multipart API): retrying never
/// clears it, only another store configuration does.
pub const UNSUPPORTED_STORE_RULE: &str = "unsupported_store";

/// The `unavailable` error, rule [`UNSUPPORTED_STORE_RULE`], for an
/// operation the store does not support.
#[cold]
#[inline(never)]
pub(crate) fn unsupported(message: String) -> NormaError {
    NormaError::with_details(
        ErrorCode::Unavailable,
        message.clone(),
        vec![ErrorDetail::rule(UNSUPPORTED_STORE_RULE, message)],
    )
}

#[cold]
#[inline(never)]
fn missing_object(what: &str) -> NormaError {
    let message = format!("{what}: not found");
    NormaError::with_details(
        ErrorCode::Unavailable,
        message.clone(),
        vec![ErrorDetail::rule(MISSING_OBJECT_RULE, message)],
    )
}

/// Maps an `object_store` error to a NormaDB error.
///
/// A missing object is `unavailable` with rule [`MISSING_OBJECT_RULE`]
/// (see [`is_missing_object`]); a lost precondition and a bad key have
/// dedicated codes; everything else (HTTP `5xx` / `429` after retries are
/// exhausted, connection failures, timeouts, unparseable responses) is
/// `unavailable`, which callers treat as retryable. Store failures are never
/// `corrupt`: corruption is only ever declared after verifying bytes that
/// were read.
pub(crate) fn map_err(e: object_store::Error, what: &str) -> NormaError {
    use object_store::Error as E;
    match e {
        E::NotFound { .. } => missing_object(what),
        E::AlreadyExists { .. } | E::Precondition { .. } => {
            NormaError::new(ErrorCode::Conflict, format!("{what}: {e}"))
        }
        E::InvalidPath { .. } => NormaError::invalid_request(format!("{what}: {e}")),
        other => NormaError::new(
            ErrorCode::Unavailable,
            format!("object store error on {what}: {other}"),
        ),
    }
}
