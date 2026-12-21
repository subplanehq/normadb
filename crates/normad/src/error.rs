//! HTTP error responses: the exact envelope and status of spec 08 §8,
//! with a short fix for the common rules and `Retry-After` on every
//! refusal that clears with time. An `unavailable` refusal that never
//! clears by itself carries no `Retry-After`, and one that is a defect or
//! a missing capability of the server answers 500 or 501, not 503.

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use normadb_maint::STALE_LEASE_RULE;
use normadb_store::{BLOCKING_RUNTIME_RULE, UNSUPPORTED_STORE_RULE, WRITE_PERMIT_RULE};
use normadb_types::{ErrorCode, ErrorDetail, NormaError};
use normadb_write::commit::{BACKPRESSURE_RULE, DUPLICATE_REVIEW_RULE};

use crate::middleware::TX_HEADER;

/// The rule of an `unavailable` refusal for a database whose manifest log
/// holds no commit: only creating the database (or repairing its storage)
/// clears it.
pub const NO_COMMIT_RULE: &str = "no_commit";

/// The rule of an `unavailable` refusal of a read by a process configured
/// without the `query` role: only another node, or a restart with the
/// role, serves it.
pub const QUERY_ROLE_RULE: &str = "query_role";

/// The status of an `unavailable` refusal and the seconds a client waits
/// before retrying it, or `None` when it cannot clear by itself and must
/// not be retried. A full write-ahead log waits for the flush the refusal
/// started; every other refusal that clears with time (a timeout, a store
/// or committer error, a committer starting, a missing object or stale
/// sidecar under maintenance) one second. A database without a commit, a
/// node without the query role and a stale lease stay 503 without
/// `Retry-After` (another node, or another request, is the way on); a
/// store that lacks an operation NormaDB needs is 501 and blocking I/O in
/// the wrong runtime, a server defect, 500.
fn unavailable_refusal(rule: Option<&str>) -> (StatusCode, Option<u32>) {
    match rule {
        Some(BACKPRESSURE_RULE) => (StatusCode::SERVICE_UNAVAILABLE, Some(2)),
        Some(NO_COMMIT_RULE | QUERY_ROLE_RULE | STALE_LEASE_RULE) => {
            (StatusCode::SERVICE_UNAVAILABLE, None)
        }
        Some(UNSUPPORTED_STORE_RULE) => (StatusCode::NOT_IMPLEMENTED, None),
        Some(BLOCKING_RUNTIME_RULE) => (StatusCode::INTERNAL_SERVER_ERROR, None),
        _ => (StatusCode::SERVICE_UNAVAILABLE, Some(1)),
    }
}

/// The `unavailable` error of database `db`, whose manifest log holds no
/// commit.
#[cold]
#[inline(never)]
#[must_use]
pub fn no_commit(db: &str) -> NormaError {
    let message = format!("database {db:?} has no commit yet");
    NormaError::with_details(
        ErrorCode::Unavailable,
        message.clone(),
        vec![ErrorDetail::rule(NO_COMMIT_RULE, message)],
    )
}

/// The short imperative fix of a violated rule, for the rules a client can
/// act on.
fn rule_hint(rule: &str) -> Option<&'static str> {
    Some(match rule {
        "K1" => "use a new URI, or the kind and scope the node already has",
        "K3" => "write a new version or a state change instead of rewriting a committed item",
        "K4" => "keep every span inside the text and on UTF-8 character boundaries",
        "K5" => "give real YYYY-MM-DD days with valid_from before valid_to",
        "K7" => "use a lifecycle transition and tier the domain pack allows",
        "K8" => "use only the kinds, tiers and flags the domain pack declares",
        "K9" => {
            "give overlapping versions distinct known asserted_at days, or end the older one first"
        }
        "K11" => "remove the redirect that closes the cycle",
        "K12" => "add at least one evidence span to the claim version",
        "K13" => "pass a non-empty `correction` note saying why the dates changed",
        "K14" => "set end_asserted_at only on a closed edge, on or after its asserted_at",
        "K15" => "send a void version without text, passages or vectors",
        "expected_head_tx" => "read GET /head again and retry with its tx",
        "expect_tx" | "expect_state_hash" => "read the item again and retry with its current state",
        "idempotency_key" => "use a new Idempotency-Key for a different request",
        BACKPRESSURE_RULE => "retry after Retry-After seconds; nothing was written",
        "missing_object" => "retry later; if it persists, verify the database",
        DUPLICATE_REVIEW_RULE => {
            "drop the repeated review; to verify with the reviews already recorded, PATCH the state"
        }
        NO_COMMIT_RULE => "create the database again or repair its storage; retrying does not help",
        QUERY_ROLE_RULE => "send reads to a node with the query role",
        STALE_LEASE_RULE => {
            "read at the current head, or from another node; retrying this commit here does not help"
        }
        UNSUPPORTED_STORE_RULE => {
            "configure an object store with create-if-absent and multipart support; retrying does \
             not help"
        }
        BLOCKING_RUNTIME_RULE => "report this server defect; retrying does not help",
        "stale_sidecar" => "retry later; background maintenance is rebuilding the index",
        "flush_removal" | "group_conflict" => {
            "send the request again; a concurrent commit got in first"
        }
        _ => return None,
    })
}

/// A response extension naming the error envelope code of an error
/// response (read by the metrics middleware).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ErrorCodeExt(pub ErrorCode);

/// A response extension carrying the reason of a `not_found` the storage
/// layer raised rather than the request (the manifest log is empty or
/// gone, or the location's write permit refuses), which the request log
/// reports as a warning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageNotFound(pub String);

impl StorageNotFound {
    /// The extension of `e` when it is a `not_found` of the storage layer.
    #[must_use]
    pub fn of(e: &NormaError) -> Option<Self> {
        let from_store =
            e.message().starts_with("the manifest log is ") || e.rule() == Some(WRITE_PERMIT_RULE);
        (e.code() == ErrorCode::NotFound && from_store).then(|| Self(e.message().to_owned()))
    }
}

/// An error returned by a handler: a [`NormaError`] plus the commit the
/// request was served against, when one is known.
#[derive(Clone, Debug)]
pub struct ApiError {
    /// The error.
    pub error: NormaError,
    /// The commit served (`x-normadb-tx`), when known.
    pub tx: Option<u64>,
}

impl ApiError {
    /// An error with a code and message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        NormaError::new(code, message).into()
    }

    /// An `invalid_request` error.
    #[must_use]
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// An `invalid_request` error naming the field at fault (when there is
    /// one) and a short fix.
    #[must_use]
    pub fn invalid_with(
        message: impl Into<String>,
        param: Option<&str>,
        hint: &'static str,
    ) -> Self {
        let error = NormaError::invalid_request(message).with_hint(hint);
        match param {
            Some(p) => error.with_param(p).into(),
            None => error.into(),
        }
    }

    /// A `not_found` error.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// A `forbidden` error.
    #[must_use]
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    /// Records the commit served.
    #[must_use]
    pub fn with_tx(mut self, tx: u64) -> Self {
        if self.tx.is_none() && tx > 0 {
            self.tx = Some(tx);
        }
        self
    }
}

impl From<NormaError> for ApiError {
    fn from(error: NormaError) -> Self {
        Self { error, tx: None }
    }
}

impl From<normadb_canonical::CanonicalError> for ApiError {
    fn from(e: normadb_canonical::CanonicalError) -> Self {
        NormaError::from(e).into()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        match e.downcast::<NormaError>() {
            Ok(n) => n.into(),
            Err(e) => Self::new(ErrorCode::Unavailable, e.to_string()),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let Self { error, tx } = self;
        let code = error.code();
        let fallback =
            StatusCode::from_u16(error.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let (status, retry_after) = if code == ErrorCode::Unavailable {
            unavailable_refusal(error.rule())
        } else {
            (fallback, None)
        };
        let error = match (error.hint(), error.rule().and_then(rule_hint)) {
            (None, Some(hint)) => error.with_hint(hint),
            _ => error,
        };
        let storage = StorageNotFound::of(&error);
        if status.is_server_error() {
            tracing::warn!(%code, message = error.message(), "request failed");
        } else {
            tracing::debug!(%code, message = error.message(), "request rejected");
        }
        let body = serde_json::to_vec(&error.into_envelope()).unwrap_or_else(|_| {
            br#"{"error":{"code":"corrupt","message":"cannot encode error","details":[]}}"#.to_vec()
        });
        let mut resp = (
            status,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
        if let Some(tx) = tx {
            resp.headers_mut().insert(TX_HEADER, HeaderValue::from(tx));
        }
        if let Some(secs) = retry_after {
            resp.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(secs));
        }
        resp.extensions_mut().insert(ErrorCodeExt(code));
        if let Some(storage) = storage {
            resp.extensions_mut().insert(storage);
        }
        resp
    }
}

/// The result type of handlers.
pub type ApiResult<T> = Result<T, ApiError>;

#[cfg(test)]
mod tests {
    use super::*;

    async fn render(e: ApiError) -> (Response, serde_json::Value) {
        let resp = e.into_response();
        let (parts, body) = resp.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        let v = serde_json::from_slice(&bytes).unwrap();
        (Response::from_parts(parts, axum::body::Body::empty()), v)
    }

    fn retry_after(r: &Response) -> Option<&str> {
        r.headers()
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
    }

    #[tokio::test]
    async fn storage_not_found_is_marked_for_the_request_log() {
        let empty = NormaError::new(ErrorCode::NotFound, "the manifest log is empty");
        let (r, v) = render(empty.into()).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert_eq!(v["error"]["message"], "the manifest log is empty");
        assert_eq!(
            r.extensions().get::<StorageNotFound>(),
            Some(&StorageNotFound("the manifest log is empty".to_owned()))
        );
        let fenced = NormaError::with_details(
            ErrorCode::NotFound,
            "writes are refused",
            vec![ErrorDetail::rule(WRITE_PERMIT_RULE, "writes are refused")],
        );
        assert!(StorageNotFound::of(&fenced).is_some());
        let (r, _) = render(ApiError::not_found("unknown batch")).await;
        assert!(r.extensions().get::<StorageNotFound>().is_none());
    }

    #[tokio::test]
    async fn retryable_refusals_carry_retry_after_and_rule_hints() {
        let full = NormaError::with_details(
            ErrorCode::Unavailable,
            "full",
            vec![ErrorDetail::rule(BACKPRESSURE_RULE, "full")],
        );
        let (r, v) = render(full.into()).await;
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(retry_after(&r), Some("2"));
        assert_eq!(v["error"]["rule"], BACKPRESSURE_RULE);
        assert!(v["error"]["hint"].is_string(), "{v}");

        let (r, v) = render(ApiError::new(ErrorCode::Unavailable, "later")).await;
        assert_eq!(retry_after(&r), Some("1"));
        assert!(v["error"].get("hint").is_none(), "{v}");

        for (e, rule) in [
            (no_commit("law"), NO_COMMIT_RULE),
            (
                NormaError::with_details(
                    ErrorCode::Unavailable,
                    "no role",
                    vec![ErrorDetail::rule(QUERY_ROLE_RULE, "no role")],
                ),
                QUERY_ROLE_RULE,
            ),
        ] {
            let (r, v) = render(e.into()).await;
            assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(retry_after(&r), None, "{rule} cannot clear by itself");
            assert_eq!(v["error"]["rule"], rule);
            assert!(v["error"]["hint"].is_string(), "{v}");
        }

        let permanent = |rule: &str| {
            NormaError::with_details(
                ErrorCode::Unavailable,
                "permanent",
                vec![ErrorDetail::rule(rule, "permanent")],
            )
        };
        for (rule, status) in [
            (UNSUPPORTED_STORE_RULE, StatusCode::NOT_IMPLEMENTED),
            (BLOCKING_RUNTIME_RULE, StatusCode::INTERNAL_SERVER_ERROR),
            (STALE_LEASE_RULE, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let (r, v) = render(permanent(rule).into()).await;
            assert_eq!(r.status(), status, "{rule}");
            assert_eq!(retry_after(&r), None, "{rule} cannot clear by itself");
            assert_eq!(v["error"]["code"], "unavailable", "{v}");
            assert_eq!(v["error"]["rule"], rule, "{v}");
            assert!(v["error"]["hint"].is_string(), "{v}");
        }

        let (r, v) = render(NormaError::invariant("K13", "note").into()).await;
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(retry_after(&r), None);
        assert_eq!(v["error"]["hint"], rule_hint("K13").unwrap());

        let own = NormaError::invariant("K13", "note").with_hint("mine");
        let (_, v) = render(own.into()).await;
        assert_eq!(v["error"]["hint"], "mine");
    }
}
