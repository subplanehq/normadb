//! Every `/v1` endpoint (spec 08 §4).
//!
//! * `reads`: `head`, `query`, `lookup`, `text`, `traverse`, `scan`,
//!   `replay`, `changes`, `manifests`, `views`;
//! * `writes`: `batches/*`, `rollback`;
//! * `reviews`: `reviews`, `erase`;
//! * `mutate`: `mutate`, `versions`, `versions/{id}/state`,
//!   `edges/{id}/state`, `versions/{id}/retract`, `edges/{id}/retract`;
//! * `sync`: `sync`, `sync/bulk`;
//! * `drafts`: `drafts`, `drafts/{id}`, `drafts/{id}/preview`,
//!   `drafts/{id}/submit`;
//! * `admin`: `healthz`, `readyz`, `databases` (create and list),
//!   `databases/{db}` (describe and delete), `databases/{db}/mount`,
//!   `databases/{db}/unmount`, `pins/*`, `pack`, `settings`, `compact`,
//!   `verify`;
//! * `dto`: request bodies.
//!
//! This module assembles the router and holds the shared helpers: the
//! [`Reply`] type and the [`StrictJson`] body extractor.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::{Bytes, HttpBody};
use axum::extract::{FromRequest, FromRequestParts, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::Router;
use normadb_types::{jcs, ErrorCode, Identity, Permission, Sha256, Tx};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::OwnedSemaphorePermit;

use crate::error::{ApiError, ApiResult};
use crate::extract::{parse_json, AuthHeaders};
use crate::middleware::TX_HEADER;
use crate::state::AppState;

mod admin;
mod delete;
mod drafts;
mod dto;
mod idempotency;
mod locate;
mod mutate;
mod reads;
mod reviews;
mod sync;
mod writes;

pub use idempotency::{IDEMPOTENCY_HEADER, MAX_IDEMPOTENCY_KEY};
pub use mutate::{MAX_INTERACTIVE_BYTES, MAX_INTERACTIVE_ROWS};

pub use admin::{apply_settings_patch, run_compaction, run_patch_repair};

type St = State<Arc<AppState>>;

/// A successful response: status, body and the commit served.
#[derive(Debug)]
pub struct Reply {
    status: StatusCode,
    /// `Bytes` so stored documents (manifests) are served without a copy.
    body: Bytes,
    content_type: Option<&'static str>,
    tx: Option<u64>,
}

impl Reply {
    fn json<T: Serialize>(status: StatusCode, value: &T, tx: Option<u64>) -> ApiResult<Self> {
        let body = serde_json::to_vec(value)
            .map_err(|e| ApiError::new(ErrorCode::Corrupt, format!("cannot encode: {e}")))?;
        Ok(Self {
            status,
            body: Bytes::from(body),
            content_type: Some("application/json"),
            tx,
        })
    }

    /// RFC 8785 canonical JSON.
    fn jcs<T: Serialize>(status: StatusCode, value: &T, tx: Option<u64>) -> ApiResult<Self> {
        Ok(Self {
            status,
            body: Bytes::from(jcs::to_jcs_bytes(value)?),
            content_type: Some("application/json"),
            tx,
        })
    }

    /// A canonical object as a `200 OK` body.
    fn canonical(body: &jcs::CanonicalObject, tx: Option<u64>) -> Self {
        Self::raw_json(Bytes::from(body.to_jcs_bytes()), tx)
    }

    fn raw_json(body: Bytes, tx: Option<u64>) -> Self {
        Self {
            status: StatusCode::OK,
            body,
            content_type: Some("application/json"),
            tx,
        }
    }

    fn no_content(tx: Option<u64>) -> Self {
        Self {
            status: StatusCode::NO_CONTENT,
            body: Bytes::new(),
            content_type: None,
            tx,
        }
    }
}

impl IntoResponse for Reply {
    fn into_response(self) -> Response {
        let mut resp = (self.status, self.body).into_response();
        let h = resp.headers_mut();
        if let Some(ct) = self.content_type {
            h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
        } else {
            h.remove(header::CONTENT_TYPE);
        }
        if let Some(tx) = self.tx.filter(|t| *t > 0) {
            h.insert(TX_HEADER, HeaderValue::from(tx));
        }
        resp
    }
}

/// The media type of `Content-Type`, without parameters, as sent.
fn mime_raw(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.split(';').next().unwrap_or_default().trim())
}

/// The media type of `Content-Type`, without parameters, lowercased.
fn mime(headers: &HeaderMap) -> Option<String> {
    mime_raw(headers).map(str::to_ascii_lowercase)
}

/// Whether the body is JSON (no `Content-Type` counts as JSON). Compares
/// case-insensitively without allocating.
fn is_json_mime(headers: &HeaderMap) -> bool {
    match mime_raw(headers) {
        None => true,
        Some(m) => {
            let b = m.as_bytes();
            b.eq_ignore_ascii_case(b"application/json")
                || b.get(b.len().saturating_sub(5)..)
                    .is_some_and(|tail| tail.eq_ignore_ascii_case(b"+json"))
        }
    }
}

/// A required strict JSON body.
fn body_json<T: serde::de::DeserializeOwned>(headers: &HeaderMap, body: &[u8]) -> ApiResult<T> {
    if !is_json_mime(headers) {
        return Err(ApiError::invalid("expected Content-Type: application/json"));
    }
    if body.iter().all(u8::is_ascii_whitespace) {
        return Err(ApiError::invalid("a JSON body is required"));
    }
    parse_json(body)
}

/// An optional strict JSON body (empty: `T::default()`).
fn body_json_opt<T: serde::de::DeserializeOwned + Default>(
    headers: &HeaderMap,
    body: &[u8],
) -> ApiResult<T> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    body_json(headers, body)
}

/// The `key=value` pairs of a raw query string, borrowed (no decoding).
fn query_params(raw: Option<&str>) -> impl Iterator<Item = (&str, &str)> {
    raw.unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| p.split_once('=').unwrap_or((p, "")))
}

fn parse_tx_path(s: &str) -> ApiResult<Tx> {
    s.parse::<u64>()
        .ok()
        .and_then(Tx::new)
        .ok_or_else(|| ApiError::not_found(format!("unknown commit {s:?}")))
}

fn sha_hex(s: &Sha256) -> Value {
    serde_json::to_value(s).unwrap_or(Value::Null)
}

fn pack_json(p: &normadb_store::PackRef) -> Value {
    json!({"id": p.id, "version": p.version, "sha256": sha_hex(&p.sha256)})
}

/// A request body, read only for an authenticated caller ([`AuthHeaders`])
/// and only within the process's body budget
/// ([`AppState::reserve_body`]), which it holds until dropped. It is kept
/// raw until the handler has authorized the caller, then parsed as strict
/// JSON (unknown fields are `invalid_request`, spec 08 §1), so
/// authentication and grants are checked before the body (spec 08 §3).
#[derive(Debug)]
pub struct StrictJson {
    headers: AuthHeaders,
    body: Bytes,
    _reserved: OwnedSemaphorePermit,
}

impl StrictJson {
    /// The request headers and the verified identity.
    #[must_use]
    pub fn headers(&self) -> &AuthHeaders {
        &self.headers
    }

    /// The raw body.
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.body
    }

    /// The body as `T`; a body is required.
    ///
    /// # Errors
    ///
    /// `invalid_request` on a non-JSON content type, an empty body or a body
    /// that does not parse as `T`.
    pub fn parse<T: serde::de::DeserializeOwned>(&self) -> ApiResult<T> {
        body_json(&self.headers, &self.body)
    }

    /// The body as `T`, or `T::default()` when empty.
    ///
    /// # Errors
    ///
    /// As [`StrictJson::parse`], except that an empty body is accepted.
    pub fn parse_opt<T: serde::de::DeserializeOwned + Default>(&self) -> ApiResult<T> {
        body_json_opt(&self.headers, &self.body)
    }
}

impl FromRequest<Arc<AppState>> for StrictJson {
    type Rejection = Response;

    async fn from_request(req: Request, state: &Arc<AppState>) -> Result<Self, Response> {
        let (mut parts, body) = req.into_parts();
        let headers = AuthHeaders::from_request_parts(&mut parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let reserved = state
            .reserve_body(body.size_hint().upper())
            .map_err(IntoResponse::into_response)?;
        let body = Bytes::from_request(Request::from_parts(parts, body), state)
            .await
            .map_err(IntoResponse::into_response)?;
        Ok(Self {
            headers,
            body,
            _reserved: reserved,
        })
    }
}

async fn not_found() -> ApiError {
    ApiError::not_found("no such endpoint")
}

/// `GET /metrics` (and `/v1/metrics`): the Prometheus text exposition.
/// Unauthenticated, like the health probes; `404` when disabled.
async fn metrics(State(st): St) -> Response {
    if !st.config.metrics_enabled {
        return ApiError::not_found("metrics are disabled").into_response();
    }
    let body = st.metrics.render(st.database_count());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, crate::metrics::CONTENT_TYPE)],
        body,
    )
        .into_response()
}

async fn bad_method() -> ApiError {
    ApiError::invalid("method not allowed on this endpoint")
}

/// The `/v1` router over `state`.
pub fn router(state: Arc<AppState>) -> Router {
    let max_body = state.config.max_body_bytes;
    let v1 = Router::new()
        .route("/healthz", get(admin::healthz))
        .route("/readyz", get(admin::readyz))
        .route("/metrics", get(metrics))
        .route("/databases", post(admin::create_db).get(admin::list_dbs))
        .route(
            "/databases/{db}",
            get(admin::get_db).delete(delete::delete_db),
        )
        .route("/databases/{db}/mount", post(admin::mount_db))
        .route("/databases/{db}/unmount", post(admin::unmount_db))
        .route("/db/{db}/head", get(reads::head))
        .route("/db/{db}/query", post(reads::query))
        .route("/db/{db}/lookup", post(reads::lookup))
        .route("/db/{db}/text", post(reads::text))
        .route("/db/{db}/traverse", post(reads::traverse))
        .route("/db/{db}/scan", post(reads::scan))
        .route("/db/{db}/replay", post(reads::replay))
        .route("/db/{db}/changes", get(reads::changes))
        .route("/db/{db}/manifests/{tx}", get(reads::manifest))
        .route("/db/{db}/views/{tx}", get(reads::view))
        .route("/db/{db}/batches", post(writes::open_batch))
        .route(
            "/db/{db}/batches/{id}",
            get(writes::get_batch).delete(writes::delete_batch),
        )
        .route(
            "/db/{db}/batches/{id}/records/{table}",
            put(writes::upload_records),
        )
        .route("/db/{db}/batches/{id}/commit", post(writes::commit_batch))
        .route("/db/{db}/batches/{id}/build", post(writes::build_batch))
        .route("/db/{db}/reviews", post(reviews::reviews))
        .route("/db/{db}/rollback", post(writes::rollback))
        .route("/db/{db}/erase", post(reviews::erase))
        .route("/db/{db}/mutate", post(mutate::mutate))
        .route("/db/{db}/versions", post(mutate::create_version))
        .route(
            "/db/{db}/versions/{id}/state",
            patch(mutate::patch_version_state),
        )
        .route("/db/{db}/edges/{id}/state", patch(mutate::patch_edge_state))
        .route(
            "/db/{db}/versions/{id}/retract",
            post(mutate::retract_version),
        )
        .route("/db/{db}/edges/{id}/retract", post(mutate::retract_edge))
        .route("/db/{db}/sync", post(sync::sync))
        .route("/db/{db}/sync/bulk", post(sync::sync_bulk))
        .route("/db/{db}/drafts", post(drafts::create).get(drafts::list))
        .route(
            "/db/{db}/drafts/{id}",
            get(drafts::get_draft)
                .put(drafts::save)
                .delete(drafts::delete_draft),
        )
        .route("/db/{db}/drafts/{id}/preview", post(drafts::preview))
        .route("/db/{db}/drafts/{id}/submit", post(drafts::submit))
        .route(
            "/db/{db}/pins",
            post(admin::create_pin_h).get(admin::list_pins_h),
        )
        .route("/db/{db}/pins/{id}", delete(admin::delete_pin_h))
        .route("/db/{db}/pack", put(admin::put_pack))
        .route("/db/{db}/settings", patch(admin::patch_settings))
        .route("/db/{db}/compact", post(admin::compact))
        .route("/db/{db}/verify", post(admin::verify_h))
        .method_not_allowed_fallback(bad_method);
    Router::new()
        .route("/metrics", get(metrics))
        .nest("/v1", v1)
        .fallback(not_found)
        .layer(axum::extract::DefaultBodyLimit::max(max_body))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            crate::middleware::response_headers,
        ))
        .with_state(state)
}

/// The identity a CLI subcommand acts as.
#[must_use]
pub fn cli_identity() -> Identity {
    Identity {
        principal: "normad-cli".to_owned(),
        principal_class: "automated".to_owned(),
        labels: BTreeSet::from(["public".to_owned()]),
        databases: BTreeSet::from(["*".to_owned()]),
        permissions: BTreeSet::from([
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Admin,
            Permission::Erase,
            Permission::Audit,
        ]),
        grants: Vec::new(),
    }
}
