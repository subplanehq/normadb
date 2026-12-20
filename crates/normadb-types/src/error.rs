//! Errors shared by every NormaDB crate, and their HTTP JSON envelope
//! (spec 08 §8).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// The result type used throughout NormaDB.
pub type Result<T> = std::result::Result<T, NormaError>;

/// Every error code of the HTTP API (spec 08 §8).
///
/// The serialized form is the `snake_case` string of the spec table; the HTTP
/// status is given by [`ErrorCode::http_status`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// Malformed or unknown fields (400).
    InvalidRequest,
    /// Missing or invalid token (401).
    Unauthenticated,
    /// Permission or database not granted (403).
    Forbidden,
    /// Unknown database, batch or pin (404).
    NotFound,
    /// Stale base, `expect_tx` mismatch, rollback conflict (409).
    Conflict,
    /// A kernel or pack invariant failed (422).
    InvariantViolation,
    /// A lifecycle change lacks the required approvals (422).
    ReviewRequired,
    /// A pack change is in the forbidden class (422).
    PackChangeForbidden,
    /// A trigger would exceed `max_targets` (422).
    TriggerTooLarge,
    /// The commit can no longer be replayed (410).
    ReplayUnavailable,
    /// A reconstructed read exceeded its bounds (422).
    ReconstructionLimit,
    /// This process does not hold the committer role (421).
    NotCommitter,
    /// Object store or cache not ready (503).
    Unavailable,
    /// A file failed verification (500).
    Corrupt,
}

impl ErrorCode {
    /// Every error code, in the order of the spec table.
    pub const ALL: [Self; 14] = [
        Self::InvalidRequest,
        Self::Unauthenticated,
        Self::Forbidden,
        Self::NotFound,
        Self::Conflict,
        Self::InvariantViolation,
        Self::ReviewRequired,
        Self::PackChangeForbidden,
        Self::TriggerTooLarge,
        Self::ReplayUnavailable,
        Self::ReconstructionLimit,
        Self::NotCommitter,
        Self::Unavailable,
        Self::Corrupt,
    ];

    /// The wire string of the code, for example `"invalid_request"`.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::Unauthenticated => "unauthenticated",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::InvariantViolation => "invariant_violation",
            Self::ReviewRequired => "review_required",
            Self::PackChangeForbidden => "pack_change_forbidden",
            Self::TriggerTooLarge => "trigger_too_large",
            Self::ReplayUnavailable => "replay_unavailable",
            Self::ReconstructionLimit => "reconstruction_limit",
            Self::NotCommitter => "not_committer",
            Self::Unavailable => "unavailable",
            Self::Corrupt => "corrupt",
        }
    }

    /// Whether retrying the same request later may succeed.
    #[must_use]
    #[inline]
    pub const fn is_retryable(self) -> bool {
        match self {
            Self::Unavailable => true,
            Self::InvalidRequest
            | Self::Unauthenticated
            | Self::Forbidden
            | Self::NotFound
            | Self::Conflict
            | Self::InvariantViolation
            | Self::ReviewRequired
            | Self::PackChangeForbidden
            | Self::TriggerTooLarge
            | Self::ReplayUnavailable
            | Self::ReconstructionLimit
            | Self::NotCommitter
            | Self::Corrupt => false,
        }
    }

    /// The error code for a wire string, if known.
    #[must_use]
    pub fn from_wire_code(code: &str) -> Option<Self> {
        match code {
            "invalid_request" => Some(Self::InvalidRequest),
            "unauthenticated" => Some(Self::Unauthenticated),
            "forbidden" => Some(Self::Forbidden),
            "not_found" => Some(Self::NotFound),
            "conflict" => Some(Self::Conflict),
            "invariant_violation" => Some(Self::InvariantViolation),
            "review_required" => Some(Self::ReviewRequired),
            "pack_change_forbidden" => Some(Self::PackChangeForbidden),
            "trigger_too_large" => Some(Self::TriggerTooLarge),
            "replay_unavailable" => Some(Self::ReplayUnavailable),
            "reconstruction_limit" => Some(Self::ReconstructionLimit),
            "not_committer" => Some(Self::NotCommitter),
            "unavailable" => Some(Self::Unavailable),
            "corrupt" => Some(Self::Corrupt),
            _ => None,
        }
    }

    /// The HTTP status code returned with this error.
    #[must_use]
    #[inline]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::InvalidRequest => 400,
            Self::Unauthenticated => 401,
            Self::Forbidden => 403,
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::InvariantViolation
            | Self::ReviewRequired
            | Self::PackChangeForbidden
            | Self::TriggerTooLarge
            | Self::ReconstructionLimit => 422,
            Self::ReplayUnavailable => 410,
            Self::NotCommitter => 421,
            Self::Unavailable => 503,
            Self::Corrupt => 500,
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ErrorCode {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_wire_code(s)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown error code {s:?}")))
    }
}

/// One violation reported in an error's `details` list.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ErrorDetail {
    /// The rule that failed, for example `"K9"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// The item the violation is about, for example
    /// `{"type": "version", "ref": "v1"}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<serde_json::Value>,
    /// A human-readable description.
    pub message: String,
}

impl ErrorDetail {
    /// A detail with only a message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            rule: None,
            target: None,
            message: message.into(),
        }
    }

    /// A detail naming the rule that failed.
    #[must_use]
    pub fn rule(rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            rule: Some(rule.into()),
            target: None,
            message: message.into(),
        }
    }

    /// Sets the target of this detail.
    #[must_use]
    pub fn with_target(mut self, target: serde_json::Value) -> Self {
        self.target = Some(target);
        self
    }
}

/// The error type of every NormaDB crate.
///
/// It carries an [`ErrorCode`], a message, every violation found
/// (spec 08 §8: "`details` lists every violation found, not only the
/// first"), and, when known, the request field at fault and a short fix.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("{code}: {message}")]
pub struct NormaError {
    code: ErrorCode,
    message: Box<str>,
    details: Vec<ErrorDetail>,
    guidance: Option<Box<Guidance>>,
}

/// The request field at fault and the short fix of a [`NormaError`],
/// boxed so the error stays small on the `Err` path of every `Result`.
#[derive(Clone, Debug, Default, PartialEq)]
struct Guidance {
    param: Option<String>,
    hint: Option<String>,
}

impl NormaError {
    /// An error with a code and message and no details.
    #[cold]
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::build(code, message.into(), Vec::new())
    }

    /// An error with a list of details.
    #[cold]
    #[must_use]
    pub fn with_details(
        code: ErrorCode,
        message: impl Into<String>,
        details: Vec<ErrorDetail>,
    ) -> Self {
        Self::build(code, message.into(), details)
    }

    /// An `invalid_request` error.
    #[cold]
    #[must_use]
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::build(ErrorCode::InvalidRequest, message.into(), Vec::new())
    }

    /// An `invariant_violation` error carrying one detail for `rule`.
    #[cold]
    #[must_use]
    pub fn invariant(rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self::with_rule(ErrorCode::InvariantViolation, rule.into(), message.into())
    }

    /// A `corrupt` error: a file or encoded structure failed verification.
    #[cold]
    #[must_use]
    pub fn corrupt(message: impl Into<String>) -> Self {
        Self::build(ErrorCode::Corrupt, message.into(), Vec::new())
    }

    /// An arithmetic error (overflow, division by zero, argument out of
    /// domain). Spec 09 §4 makes overflow fatal; it is only reachable when a
    /// request or pack exceeds the limits of spec 00 §6, so it is reported as
    /// `invalid_request` with rule `"arith"`.
    #[cold]
    #[must_use]
    pub fn arithmetic(message: impl Into<String>) -> Self {
        Self::with_rule(
            ErrorCode::InvalidRequest,
            "arith".to_owned(),
            message.into(),
        )
    }

    #[cold]
    #[inline(never)]
    fn build(code: ErrorCode, message: String, details: Vec<ErrorDetail>) -> Self {
        Self {
            code,
            message: message.into_boxed_str(),
            details,
            guidance: None,
        }
    }

    #[cold]
    #[inline(never)]
    fn with_rule(code: ErrorCode, rule: String, message: String) -> Self {
        let detail = ErrorDetail {
            rule: Some(rule),
            target: None,
            message: message.clone(),
        };
        Self::build(code, message, vec![detail])
    }

    /// Appends a detail.
    #[must_use]
    pub fn push_detail(mut self, detail: ErrorDetail) -> Self {
        self.details.push(detail);
        self
    }

    /// Names the request field at fault, as a path into the request body
    /// such as `state_changes[0].correction`.
    #[must_use]
    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.guidance.get_or_insert_with(Box::default).param = Some(param.into());
        self
    }

    /// Sets a short imperative fix, such as `pass a non-empty correction`.
    #[must_use]
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.guidance.get_or_insert_with(Box::default).hint = Some(hint.into());
        self
    }

    /// The error code.
    #[must_use]
    #[inline]
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// The HTTP status of the error code.
    #[must_use]
    #[inline]
    pub const fn http_status(&self) -> u16 {
        self.code.http_status()
    }

    /// The message.
    #[must_use]
    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Every violation found.
    #[must_use]
    #[inline]
    pub fn details(&self) -> &[ErrorDetail] {
        &self.details
    }

    /// Every violation found, to annotate in place.
    #[must_use]
    #[inline]
    pub fn details_mut(&mut self) -> &mut [ErrorDetail] {
        &mut self.details
    }

    /// The first violated rule: the rule of the first detail that names
    /// one.
    #[must_use]
    pub fn rule(&self) -> Option<&str> {
        self.details.iter().find_map(|d| d.rule.as_deref())
    }

    /// The request field at fault, when known.
    #[must_use]
    #[inline]
    pub fn param(&self) -> Option<&str> {
        self.guidance.as_ref()?.param.as_deref()
    }

    /// The short fix, when known.
    #[must_use]
    #[inline]
    pub fn hint(&self) -> Option<&str> {
        self.guidance.as_ref()?.hint.as_deref()
    }

    /// The JSON body returned by the HTTP API. Clones the message and
    /// details; use [`NormaError::into_envelope`] when the error is no longer
    /// needed.
    #[must_use]
    pub fn to_envelope(&self) -> ErrorEnvelope {
        self.clone().into_envelope()
    }

    /// The JSON body returned by the HTTP API, moving the message and details
    /// out of the error without cloning them.
    #[must_use]
    pub fn into_envelope(self) -> ErrorEnvelope {
        let rule = self.rule().map(str::to_owned);
        let Guidance { param, hint } = self.guidance.map(|g| *g).unwrap_or_default();
        ErrorEnvelope {
            error: ErrorBody {
                code: self.code,
                rule,
                param,
                message: self.message.into_string(),
                hint,
                details: self.details,
            },
        }
    }
}

impl From<ErrorEnvelope> for NormaError {
    fn from(e: ErrorEnvelope) -> Self {
        let ErrorBody {
            code,
            message,
            details,
            param,
            hint,
            ..
        } = e.error;
        let guidance =
            (param.is_some() || hint.is_some()).then(|| Box::new(Guidance { param, hint }));
        Self {
            guidance,
            ..Self::build(code, message, details)
        }
    }
}

impl From<NormaError> for ErrorEnvelope {
    fn from(e: NormaError) -> Self {
        e.into_envelope()
    }
}

/// The JSON error body:
/// `{"error": {"code", "rule"?, "param"?, "message", "hint"?, "details"}}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    /// The error.
    pub error: ErrorBody,
}

/// The content of an [`ErrorEnvelope`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// The error code.
    pub code: ErrorCode,
    /// The first violated rule (the rule of the first detail naming one).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    /// The request field at fault, such as `state_changes[0].correction`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param: Option<String>,
    /// A human-readable message.
    pub message: String,
    /// A short imperative fix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// Every violation found; may be empty.
    #[serde(default)]
    pub details: Vec<ErrorDetail>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_and_statuses_match_spec_table() {
        let expected = [
            ("invalid_request", 400),
            ("unauthenticated", 401),
            ("forbidden", 403),
            ("not_found", 404),
            ("conflict", 409),
            ("invariant_violation", 422),
            ("review_required", 422),
            ("pack_change_forbidden", 422),
            ("trigger_too_large", 422),
            ("replay_unavailable", 410),
            ("reconstruction_limit", 422),
            ("not_committer", 421),
            ("unavailable", 503),
            ("corrupt", 500),
        ];
        for (code, (s, status)) in ErrorCode::ALL.into_iter().zip(expected) {
            assert_eq!(code.as_str(), s);
            assert_eq!(code.http_status(), status);
            assert_eq!(serde_json::to_value(code).unwrap(), serde_json::json!(s));
            assert_eq!(s.parse::<ErrorCode>().unwrap(), code);
        }
        assert!("nope".parse::<ErrorCode>().is_err());
    }

    #[test]
    fn wire_code_round_trip_and_retryability() {
        for code in ErrorCode::ALL {
            assert_eq!(ErrorCode::from_wire_code(code.as_str()), Some(code));
            if code == ErrorCode::Unavailable {
                assert!(code.is_retryable());
            } else {
                assert!(!code.is_retryable(), "{code:?}");
            }
        }
        assert_eq!(ErrorCode::from_wire_code("nope"), None);
    }

    #[test]
    fn envelope_shape() {
        let err = NormaError::invariant("K9", "overlaps version 220101").push_detail(
            ErrorDetail::rule("K5", "valid_from >= valid_to")
                .with_target(serde_json::json!({"type": "version", "ref": "v1"})),
        );
        assert_eq!(err.http_status(), 422);
        assert_eq!(err.details().len(), 2);
        let v = serde_json::to_value(err.to_envelope()).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"error": {"code": "invariant_violation",
                "rule": "K9",
                "message": "overlaps version 220101",
                "details": [
                    {"rule": "K9", "message": "overlaps version 220101"},
                    {"rule": "K5", "target": {"type": "version", "ref": "v1"},
                     "message": "valid_from >= valid_to"}]}})
        );
        let back: ErrorEnvelope = serde_json::from_value(v).unwrap();
        assert_eq!(back, ErrorEnvelope::from(err.clone()));
        assert_eq!(NormaError::from(back), err);
        assert_eq!(
            err.to_string(),
            "invariant_violation: overlaps version 220101"
        );
    }

    #[test]
    fn envelope_carries_param_and_hint_and_omits_unknown_members() {
        let err = NormaError::invariant("K13", "needs a correction note")
            .with_param("state_changes[0].correction")
            .with_hint("pass a non-empty correction note");
        assert_eq!(err.rule(), Some("K13"));
        let v = serde_json::to_value(err.to_envelope()).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"error": {"code": "invariant_violation", "rule": "K13",
                "param": "state_changes[0].correction",
                "message": "needs a correction note",
                "hint": "pass a non-empty correction note",
                "details": [{"rule": "K13", "message": "needs a correction note"}]}})
        );
        let back: ErrorEnvelope = serde_json::from_value(v).unwrap();
        assert_eq!(NormaError::from(back), err);

        let plain = NormaError::invalid_request("bad");
        assert_eq!(plain.rule(), None);
        let v = serde_json::to_value(plain.to_envelope()).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"error": {"code": "invalid_request", "message": "bad", "details": []}})
        );
        let old: ErrorEnvelope = serde_json::from_value(
            serde_json::json!({"error": {"code": "unavailable", "message": "later"}}),
        )
        .unwrap();
        assert_eq!(old.error.rule, None);
        assert!(old.error.details.is_empty());
    }
}
