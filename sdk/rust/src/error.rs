//! Errors of the SDK (spec 08 §8).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One violation reported by the server (or found locally).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ErrorDetail {
    /// The rule that failed, e.g. `K9`, `K13`, `span`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// What it is about: `{"type": "version", "id": 1}` or `{"type", "ref"}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<Value>,
    /// What is wrong.
    pub message: String,
}

/// The `error` member of an error body.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// The error code, e.g. `invariant_violation`.
    pub code: String,
    /// A human-readable message.
    pub message: String,
    /// Every violation found, not only the first.
    #[serde(default)]
    pub details: Vec<ErrorDetail>,
}

/// An error of the NormaDB client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NormaClientError {
    /// An error response of the API (spec 08 §8).
    #[error("{code} ({status}): {message}")]
    Api {
        /// HTTP status.
        status: u16,
        /// Error code, e.g. `invariant_violation`.
        code: String,
        /// The server's message.
        message: String,
        /// Every violation found.
        details: Vec<ErrorDetail>,
        /// `x-normadb-request-id` of the response.
        request_id: Option<String>,
        /// `x-normadb-tx` of the response.
        tx: Option<u64>,
    },
    /// A batch the committer rejected (spec 08 §6.1).
    #[error("batch {batch_id} rejected: {code}: {message}")]
    BatchRejected {
        /// The batch.
        batch_id: String,
        /// The error code (`invariant_violation`, `conflict`, …).
        code: String,
        /// The server's message.
        message: String,
        /// Every violation found.
        details: Vec<ErrorDetail>,
    },
    /// Records or arguments rejected locally, before anything was sent.
    #[error("validation failed: {0}")]
    Validation(String),
    /// A request or a wait that did not complete in time.
    #[error("timed out: {0}")]
    Timeout(String),
    /// A transport-level failure.
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    /// A body that could not be encoded or decoded.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// A base URL or path that is not a valid URL.
    #[error("invalid url: {0}")]
    InvalidUrl(String),
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<NormaClientError>() <= MAX_ERROR_SIZE_BYTES);
#[cfg(target_pointer_width = "64")]
const MAX_ERROR_SIZE_BYTES: usize = 128;

/// A result of the client.
pub type Result<T, E = NormaClientError> = std::result::Result<T, E>;

impl NormaClientError {
    /// The error code: the API code, the rejected batch's code, or a local
    /// code (`validation`, `timeout`, `http`, `json`, `invalid_url`).
    #[must_use]
    pub fn code(&self) -> &str {
        match self {
            Self::Api { code, .. } | Self::BatchRejected { code, .. } => code,
            Self::Validation(_) => "validation",
            Self::Timeout(_) => "timeout",
            Self::Http(_) => "http",
            Self::Json(_) => "json",
            Self::InvalidUrl(_) => "invalid_url",
        }
    }

    /// The HTTP status of an API error.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => Some(*status),
            Self::Http(e) => e.status().map(|s| s.as_u16()),
            _ => None,
        }
    }

    /// The violations of an API error, a rejected batch, or none.
    #[must_use]
    pub fn details(&self) -> &[ErrorDetail] {
        match self {
            Self::Api { details, .. } | Self::BatchRejected { details, .. } => details,
            _ => &[],
        }
    }

    /// Whether retrying the same request may succeed: HTTP 429 or 503, a
    /// timeout, or a connection failure.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Api { status, .. } => matches!(status, 429 | 503),
            Self::Timeout(_) => true,
            Self::Http(e) => e.is_timeout() || e.is_connect(),
            _ => false,
        }
    }

    /// Whether some detail names `rule` (e.g. `"K13"`).
    #[must_use]
    pub fn has_rule(&self, rule: &str) -> bool {
        self.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(rule))
    }
}

/// Default code for an HTTP status whose body carries none.
pub(crate) fn code_for_status(status: u16) -> &'static str {
    match status {
        400 => "invalid_request",
        401 => "unauthenticated",
        403 => "forbidden",
        404 => "not_found",
        409 => "conflict",
        410 => "replay_unavailable",
        421 => "not_committer",
        422 => "invariant_violation",
        503 => "unavailable",
        s if s >= 500 => "internal",
        _ => "http_error",
    }
}
