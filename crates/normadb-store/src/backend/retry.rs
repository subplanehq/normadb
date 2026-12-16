//! Retry policy and object-store error mapping.

use std::time::Duration;

use normadb_types::{ErrorCode, NormaError};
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

/// Maps an `object_store` error to a NormaDB error.
///
/// Only a missing object, a lost precondition and a bad key have dedicated
/// codes; everything else (HTTP `5xx` / `429` after retries are exhausted,
/// connection failures, timeouts, unparseable responses) is `unavailable`,
/// which callers treat as retryable. Store failures are never `corrupt`:
/// corruption is only ever declared after verifying bytes that were read.
pub(crate) fn map_err(e: object_store::Error, what: &str) -> NormaError {
    use object_store::Error as E;
    match e {
        E::NotFound { .. } => NormaError::new(ErrorCode::NotFound, format!("{what}: not found")),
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
