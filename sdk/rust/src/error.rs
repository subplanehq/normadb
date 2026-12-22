//! The one error type of the SDK: API errors, local validation, transport.

use std::time::Duration;

use serde::Deserialize;

pub use normadb_protocol::ErrorDetail;
use normadb_protocol::Tx;

/// What kind of failure a [`NormaError`] is.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// An error response of the API.
    Api,
    /// A batch the committer rejected.
    BatchRejected,
    /// A batch whose commit failed for a reason that is not its own (such
    /// as `unavailable`): it is still open and can be committed again.
    BatchCommitFailed,
    /// Records or arguments rejected locally, before anything was sent.
    Validation,
    /// A request or a wait that did not complete in time.
    Timeout,
    /// A connection failure or a response that never arrived.
    Transport,
    /// A body that could not be encoded or decoded.
    Decode,
    /// A client setting (base URL, header, token) that is not valid.
    Config,
}

struct Inner {
    kind: ErrorKind,
    status: Option<u16>,
    code: String,
    message: String,
    rule: Option<String>,
    param: Option<String>,
    hint: Option<String>,
    details: Vec<ErrorDetail>,
    request_id: Option<String>,
    tx: Option<Tx>,
    retry_after: Option<Duration>,
    batch_id: Option<String>,
    source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

/// An error of the NormaDB client.
///
/// Every error carries the same fields, whether the server or the SDK
/// found it: [`status`](Self::status), [`code`](Self::code),
/// [`rule`](Self::rule), [`param`](Self::param), [`hint`](Self::hint),
/// [`message`](Self::message), [`details`](Self::details) and
/// [`request_id`](Self::request_id). Local validation errors use the codes
/// `invalid_request` and `invariant_violation`, like the server.
pub struct NormaError {
    inner: Box<Inner>,
}

/// A result of the client.
pub type Result<T, E = NormaError> = std::result::Result<T, E>;

impl NormaError {
    fn new(kind: ErrorKind, code: &str, message: String) -> Self {
        Self {
            inner: Box::new(Inner {
                kind,
                status: None,
                code: code.to_owned(),
                message,
                rule: None,
                param: None,
                hint: None,
                details: Vec::new(),
                request_id: None,
                tx: None,
                retry_after: None,
                batch_id: None,
                source: None,
            }),
        }
    }

    /// A local `invalid_request` error.
    #[cold]
    #[inline(never)]
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Validation, "invalid_request", message.into())
    }

    /// This error naming the request member `param` it is about.
    #[must_use]
    pub(crate) fn at_param(mut self, param: &str) -> Self {
        self.inner.param = Some(param.to_owned());
        self
    }

    /// A local error for `problems`, each naming the rule it breaks:
    /// `invariant_violation` when some rule is a kernel invariant (`K…`),
    /// `invalid_request` otherwise.
    #[cold]
    #[inline(never)]
    pub(crate) fn local(what: &str, problems: Vec<ErrorDetail>) -> Self {
        let invariant = problems
            .iter()
            .find_map(|d| d.rule.clone().filter(|r| r.starts_with('K')));
        let code = if invariant.is_some() {
            "invariant_violation"
        } else {
            "invalid_request"
        };
        let first_rule = invariant.or_else(|| problems.iter().find_map(|d| d.rule.clone()));
        let joined = problems
            .iter()
            .map(|d| d.message.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        let mut e = Self::new(
            ErrorKind::Validation,
            code,
            format!("invalid {what}: {joined}"),
        );
        e.inner.rule = first_rule;
        e.inner.details = problems;
        e
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn timeout(message: String) -> Self {
        Self::new(ErrorKind::Timeout, "timeout", message)
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn config(message: String) -> Self {
        Self::new(ErrorKind::Config, "invalid_config", message)
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn decode(e: serde_json::Error) -> Self {
        let mut err = Self::new(ErrorKind::Decode, "decode", e.to_string());
        err.inner.source = Some(Box::new(e));
        err
    }

    /// A transport failure; the URL is stripped so that no credential in
    /// it is ever shown.
    #[cold]
    #[inline(never)]
    pub(crate) fn transport(e: reqwest::Error, what: &str) -> Self {
        let e = e.without_url();
        let mut err = if e.is_timeout() {
            Self::new(ErrorKind::Timeout, "timeout", format!("{what}: {e}"))
        } else {
            Self::new(ErrorKind::Transport, "transport", format!("{what}: {e}"))
        };
        err.inner.source = Some(Box::new(e));
        err
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn batch(
        kind: ErrorKind,
        batch_id: String,
        code: String,
        message: String,
        details: Vec<ErrorDetail>,
    ) -> Self {
        let mut e = Self::new(kind, "rejected", message);
        if !code.is_empty() {
            e.inner.code = code;
        }
        e.inner.rule = details.iter().find_map(|d| d.rule.clone());
        e.inner.details = details;
        e.inner.batch_id = Some(batch_id);
        e
    }

    /// Builds an API error from a non-2xx response, with or without the
    /// optional `rule`, `param` and `hint` members.
    #[cold]
    #[inline(never)]
    pub(crate) fn api(status: u16, body: &str, meta: ResponseMeta) -> Self {
        #[derive(Deserialize)]
        struct Envelope {
            error: normadb_protocol::ErrorBody,
        }
        let mut e = match serde_json::from_str::<Envelope>(body) {
            Ok(Envelope { error }) => {
                let mut e = Self::new(ErrorKind::Api, &error.code, error.message);
                e.inner.rule = error.rule;
                e.inner.param = error.param;
                e.inner.hint = error.hint;
                e.inner.details = error.details;
                e
            }
            Err(_) => Self::new(
                ErrorKind::Api,
                code_for_status(status),
                match body.trim() {
                    "" => format!("HTTP {status}"),
                    trimmed => trimmed.to_owned(),
                },
            ),
        };
        e.inner.status = Some(status);
        e.inner.request_id = meta.request_id;
        e.inner.tx = meta.tx;
        e.inner.retry_after = meta.retry_after;
        e
    }

    /// What kind of failure this is.
    #[must_use]
    #[inline]
    pub fn kind(&self) -> ErrorKind {
        self.inner.kind
    }

    /// The HTTP status of an API error.
    #[must_use]
    #[inline]
    pub fn status(&self) -> Option<u16> {
        self.inner.status
    }

    /// The error code: the API code (`invariant_violation`, `conflict`,
    /// …), the code of a batch's failure, or a local code (`invalid_request`,
    /// `invariant_violation`, `timeout`, `transport`, `decode`,
    /// `invalid_config`).
    #[must_use]
    #[inline]
    pub fn code(&self) -> &str {
        &self.inner.code
    }

    /// The message.
    #[must_use]
    #[inline]
    pub fn message(&self) -> &str {
        &self.inner.message
    }

    /// The rule that failed, e.g. `K13` or `wal_backpressure`.
    #[must_use]
    #[inline]
    pub fn rule(&self) -> Option<&str> {
        self.inner.rule.as_deref()
    }

    /// The request member at fault, e.g. `state_changes[0].correction`.
    #[must_use]
    #[inline]
    pub fn param(&self) -> Option<&str> {
        self.inner.param.as_deref()
    }

    /// How to fix the request.
    #[must_use]
    #[inline]
    pub fn hint(&self) -> Option<&str> {
        self.inner.hint.as_deref()
    }

    /// Every violation found.
    #[must_use]
    #[inline]
    pub fn details(&self) -> &[ErrorDetail] {
        &self.inner.details
    }

    /// `x-normadb-request-id` of the response.
    #[must_use]
    #[inline]
    pub fn request_id(&self) -> Option<&str> {
        self.inner.request_id.as_deref()
    }

    /// `x-normadb-tx` of the response.
    #[must_use]
    #[inline]
    pub fn tx(&self) -> Option<Tx> {
        self.inner.tx
    }

    /// The `Retry-After` delay of the response, if any.
    #[must_use]
    #[inline]
    pub fn retry_after(&self) -> Option<Duration> {
        self.inner.retry_after
    }

    /// The batch of a [`BatchRejected`](ErrorKind::BatchRejected) or
    /// [`BatchCommitFailed`](ErrorKind::BatchCommitFailed) error.
    #[must_use]
    #[inline]
    pub fn batch_id(&self) -> Option<&str> {
        self.inner.batch_id.as_deref()
    }

    /// Whether the rule or some detail names `rule` (e.g. `"K13"`).
    #[must_use]
    pub fn has_rule(&self, rule: &str) -> bool {
        self.rule() == Some(rule)
            || self
                .details()
                .iter()
                .any(|d| d.rule.as_deref() == Some(rule))
    }

    /// Whether the same request may succeed later: HTTP 429, 502 or 504,
    /// a 503 carrying `Retry-After` (the server's sign that it clears with
    /// time), a timeout, a transport failure, or a batch commit that failed
    /// for a reason that is not the batch's own.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self.inner.kind {
            ErrorKind::Api => match self.inner.status {
                Some(429 | 502 | 504) => true,
                Some(503) => self.inner.retry_after.is_some(),
                _ => false,
            },
            ErrorKind::Timeout | ErrorKind::Transport | ErrorKind::BatchCommitFailed => true,
            ErrorKind::BatchRejected
            | ErrorKind::Validation
            | ErrorKind::Decode
            | ErrorKind::Config => false,
        }
    }

    /// Whether the server refused the request before doing any work, so
    /// that even a write without an idempotency key is safe to repeat:
    /// HTTP 429, or 503 with rule `wal_backpressure` and `Retry-After`.
    #[must_use]
    pub(crate) fn is_refused_before_work(&self) -> bool {
        match self.inner.status {
            Some(429) => true,
            Some(503) => {
                self.inner.retry_after.is_some() && self.rule() == Some("wal_backpressure")
            }
            _ => false,
        }
    }
}

impl std::fmt::Display for NormaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let i = &self.inner;
        f.write_str(&i.code)?;
        match (i.status, &i.rule) {
            (Some(s), Some(r)) => write!(f, " ({s}, {r})")?,
            (Some(s), None) => write!(f, " ({s})")?,
            (None, Some(r)) => write!(f, " ({r})")?,
            (None, None) => {}
        }
        if let Some(b) = &i.batch_id {
            write!(f, " batch {b}")?;
        }
        write!(f, ": {}", i.message)?;
        if let Some(p) = &i.param {
            write!(f, " [param {p}]")?;
        }
        if let Some(h) = &i.hint {
            write!(f, " (hint: {h})")?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for NormaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let i = &self.inner;
        f.debug_struct("NormaError")
            .field("kind", &i.kind)
            .field("status", &i.status)
            .field("code", &i.code)
            .field("message", &i.message)
            .field("rule", &i.rule)
            .field("param", &i.param)
            .field("hint", &i.hint)
            .field("details", &i.details)
            .field("request_id", &i.request_id)
            .field("tx", &i.tx)
            .field("batch_id", &i.batch_id)
            .finish_non_exhaustive()
    }
}

impl std::error::Error for NormaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner
            .source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

impl From<serde_json::Error> for NormaError {
    fn from(e: serde_json::Error) -> Self {
        Self::decode(e)
    }
}

/// The metadata of a response that an error keeps.
#[derive(Clone, Debug, Default)]
pub(crate) struct ResponseMeta {
    pub(crate) request_id: Option<String>,
    pub(crate) tx: Option<Tx>,
    pub(crate) retry_after: Option<Duration>,
}

/// One local problem, naming the rule it breaks.
#[cold]
pub(crate) fn problem(rule: &str, message: String) -> ErrorDetail {
    ErrorDetail {
        rule: Some(rule.to_owned()),
        target: None,
        message,
    }
}

/// Default code for an HTTP status whose body carries none.
fn code_for_status(status: u16) -> &'static str {
    match status {
        400 => "invalid_request",
        401 => "unauthenticated",
        403 => "forbidden",
        404 => "not_found",
        409 => "conflict",
        410 => "replay_unavailable",
        421 => "not_committer",
        422 => "invariant_violation",
        429 => "rate_limited",
        503 => "unavailable",
        s if s >= 500 => "internal",
        _ => "http_error",
    }
}
