//! Error body and violation detail wire types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One violation reported by the server (or found locally).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ErrorBody {
    /// The error code, e.g. `invariant_violation`.
    pub code: String,
    /// The first violated rule, e.g. `K13` or `wal_backpressure`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// The request field at fault, e.g. `state_changes[0].correction`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param: Option<String>,
    /// A human-readable message.
    pub message: String,
    /// A short imperative fix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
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
            ..ErrorBody::default()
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

    #[test]
    fn bodies_parse_with_or_without_rule_param_and_hint() {
        let old: ErrorBody =
            serde_json::from_str(r#"{"code":"conflict","message":"moved"}"#).unwrap();
        assert_eq!((&old.rule, &old.param, &old.hint), (&None, &None, &None));
        let new: ErrorBody = serde_json::from_str(
            r#"{"code":"invariant_violation","rule":"K13","param":"correction",
                "message":"m","hint":"h","details":[{"rule":"K13","message":"m"}]}"#,
        )
        .unwrap();
        assert_eq!(new.rule.as_deref(), Some("K13"));
        assert_eq!(new.param.as_deref(), Some("correction"));
        assert_eq!(new.hint.as_deref(), Some("h"));
        let back = serde_json::to_value(&old).unwrap();
        assert_eq!(
            back,
            serde_json::json!({"code": "conflict", "message": "moved", "details": []})
        );
    }
}
