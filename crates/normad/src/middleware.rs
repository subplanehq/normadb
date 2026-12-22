//! The request middleware (spec 08 §1): a request ID and the commit served
//! on every response, a request timeout, panic isolation, a JSON error
//! envelope on every error response, metrics and an access log.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{MatchedPath, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use normadb_types::ErrorCode;

use crate::error::{ApiError, ErrorCodeExt, StaleSidecar, StorageNotFound};
use crate::state::{AppState, DbHandle};

/// The header naming the commit a response was served against.
pub const TX_HEADER: &str = "x-normadb-tx";
/// The header carrying the per-request ID.
pub const REQUEST_ID_HEADER: &str = "x-normadb-request-id";

/// The route label of requests that matched no route (keeps the metric
/// cardinality bounded whatever paths clients send).
const UNMATCHED_ROUTE: &str = "unmatched";

/// The route whose `DELETE` deletes a database after its fixed fence wait.
const DATABASE_ROUTE: &str = "/v1/databases/{db}";

/// A request extension the handler fills with the database that serves the
/// request ([`crate::extract::AuthHeaders::served_by`]).
pub(crate) type ServedDb = Arc<OnceLock<Arc<DbHandle>>>;

/// Finishes the error response of a request that `db` served: names the
/// last commit observed for it, and queues it for background maintenance
/// when the error says a stale derived sidecar needs rebuilding.
fn finish_error(resp: &mut Response, db: &DbHandle) {
    if resp.extensions().get::<ErrorCodeExt>().is_none() {
        return;
    }
    if resp.extensions().get::<StaleSidecar>().is_some() {
        db.note_stale_sidecar();
    }
    resp.headers_mut()
        .insert(TX_HEADER, HeaderValue::from(db.last_tx()));
}

/// Aborts the spawned handler task when the request future is dropped
/// (client gone, timeout), so abandoned work does not keep running.
struct AbortOnDrop(tokio::task::JoinHandle<Response>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs the handler on its own task so a panic becomes a `500` envelope
/// instead of a dropped connection, bounded by `timeout` (if any).
async fn run_guarded(mut req: Request, next: Next, timeout: Option<Duration>) -> Response {
    let served = ServedDb::default();
    req.extensions_mut().insert(Arc::clone(&served));
    let mut task = AbortOnDrop(tokio::spawn(async move {
        let mut resp = next.run(req).await;
        if let Some(db) = served.get() {
            finish_error(&mut resp, db);
        }
        resp
    }));
    let joined = match timeout {
        None => (&mut task.0).await,
        Some(limit) => match tokio::time::timeout(limit, &mut task.0).await {
            Ok(j) => j,
            Err(_) => {
                return ApiError::new(
                    ErrorCode::Unavailable,
                    format!("the request timed out after {} s", limit.as_secs_f64()),
                )
                .into_response();
            }
        },
    };
    match joined {
        Ok(resp) => resp,
        Err(e) if e.is_panic() => {
            tracing::error!("request handler panicked");
            ApiError::new(ErrorCode::Corrupt, "internal error").into_response()
        }
        Err(_) => {
            ApiError::new(ErrorCode::Unavailable, "the request was cancelled").into_response()
        }
    }
}

/// The envelope code used for an error response produced outside the
/// handlers (body-limit, routing and extractor rejections).
const fn code_for_status(status: StatusCode) -> ErrorCode {
    match status.as_u16() {
        401 => ErrorCode::Unauthenticated,
        403 => ErrorCode::Forbidden,
        404 => ErrorCode::NotFound,
        409 => ErrorCode::Conflict,
        408 | 429 | 502..=504 => ErrorCode::Unavailable,
        500..=599 => ErrorCode::Corrupt,
        _ => ErrorCode::InvalidRequest,
    }
}

#[cold]
#[inline(never)]
fn message_for_status(status: StatusCode, max_body: usize) -> String {
    match status {
        StatusCode::PAYLOAD_TOO_LARGE => {
            format!("the request body exceeds the limit of {max_body} bytes")
        }
        StatusCode::UNSUPPORTED_MEDIA_TYPE => "unsupported Content-Type".to_owned(),
        StatusCode::METHOD_NOT_ALLOWED => "method not allowed on this endpoint".to_owned(),
        s => format!(
            "request rejected: {}",
            s.canonical_reason().unwrap_or("error")
        ),
    }
}

fn is_json(resp: &Response) -> bool {
    resp.headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/json"))
}

/// Rewrites an error response that is not a JSON envelope (axum's plain
/// text rejections) into one, keeping its status.
fn ensure_envelope(resp: Response, max_body: usize) -> Response {
    let status = resp.status();
    if !(status.is_client_error() || status.is_server_error()) || is_json(&resp) {
        return resp;
    }
    let code = code_for_status(status);
    let mut fresh = ApiError::new(code, message_for_status(status, max_body)).into_response();
    *fresh.status_mut() = status;
    let (parts, _) = resp.into_parts();
    for (k, v) in &parts.headers {
        if k != header::CONTENT_TYPE && k != header::CONTENT_LENGTH {
            fresh.headers_mut().insert(k.clone(), v.clone());
        }
    }
    fresh
}

/// The per-request middleware: runs the handler under the request timeout
/// (extended by the fence wait for a database `DELETE`) and panic isolation; makes every error response an envelope; adds
/// `x-normadb-request-id` to every response, and `x-normadb-tx: 0` to
/// responses that served no commit (health probes, errors before a database
/// was resolved); records metrics; logs each request.
pub async fn response_headers(
    State(st): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let request_id = ulid::Ulid::new();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let route = req.extensions().get::<MatchedPath>().cloned();
    let started = Instant::now();
    let deletes_database = method == axum::http::Method::DELETE
        && route.as_ref().is_some_and(|r| r.as_str() == DATABASE_ROUTE);
    let timeout = st.config.request_timeout(deletes_database);
    let resp = {
        let _in_flight = st.metrics.track_in_flight();
        run_guarded(req, next, timeout).await
    };
    let mut resp = ensure_envelope(resp, st.config.max_body_bytes);
    let elapsed = started.elapsed();
    let status = resp.status().as_u16();
    let route = route.as_ref().map_or(UNMATCHED_ROUTE, MatchedPath::as_str);
    st.metrics
        .record_http(route, method.as_str(), status, elapsed);
    if let Some(ErrorCodeExt(code)) = resp.extensions().get::<ErrorCodeExt>() {
        st.metrics.record_error(code.as_str());
    }
    if let Some(StorageNotFound(reason)) = resp.extensions().get::<StorageNotFound>() {
        tracing::warn!(
            request_id = %request_id,
            route,
            %method,
            reason = reason.as_str(),
            "storage reported not_found"
        );
    }
    let headers = resp.headers_mut();
    let mut id_buf = [0u8; ulid::ULID_LEN];
    if let Ok(v) = HeaderValue::from_str(request_id.array_to_str(&mut id_buf)) {
        headers.insert(REQUEST_ID_HEADER, v);
    }
    if !headers.contains_key(TX_HEADER) {
        headers.insert(TX_HEADER, HeaderValue::from_static("0"));
    }
    tracing::info!(
        request_id = %request_id,
        %method,
        path = uri.path(),
        status,
        elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "request"
    );
    resp
}
