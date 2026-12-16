//! Error body and violation detail wire types.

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

impl ErrorBody {
    /// Whether retrying the same request later may succeed.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self.code.as_str(), "unavailable")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_codes_match_canonical_wire_codes() {
        let body = |code: &str| ErrorBody {
            code: code.to_owned(),
            message: String::new(),
            details: Vec::new(),
        };
        assert!(body("unavailable").is_retryable());
        for code in [
            "invalid_request",
            "unauthenticated",
            "forbidden",
            "not_found",
            "conflict",
            "invariant_violation",
            "review_required",
            "pack_change_forbidden",
            "trigger_too_large",
            "replay_unavailable",
            "reconstruction_limit",
            "not_committer",
            "corrupt",
            "nope",
        ] {
            assert!(!body(code).is_retryable(), "{code}");
        }
    }
}
