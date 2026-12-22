//! Request handling helpers: strict JSON bodies (unknown fields are
//! `invalid_request`, spec 08 §1), the authenticated request headers and the
//! access checks every `/v1/db/{db}` endpoint performs.

use std::collections::BTreeSet;
use std::ops::Deref;
use std::sync::Arc;

use axum::extract::{FromRequestParts, RawPathParams};
use axum::http::request::Parts;
use axum::http::HeaderMap;
use normadb_types::{ErrorCode, ErrorDetail, Identity, NormaError, Permission};
use serde::de::DeserializeOwned;
use serde_json::error::Category;

use crate::auth::may_use_database;
use crate::config::Role;
use crate::error::{ApiError, QUERY_ROLE_RULE};
use crate::state::{AppState, DbHandle};

/// Parses a JSON body into `T`. Every request DTO denies unknown fields,
/// so an unknown field is `invalid_request`.
///
/// # Errors
///
/// `invalid_request` on malformed JSON, a type mismatch or an unknown field,
/// with `param` naming the field at fault when there is one.
pub fn parse_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let value = serde_path_to_error::deserialize(&mut de).map_err(|e| {
        let path = e.path().to_string();
        body_error(&path, &e.into_inner())
    })?;
    de.end().map_err(|e| body_error(".", &e))?;
    Ok(value)
}

#[cold]
#[inline(never)]
fn body_error(path: &str, inner: &serde_json::Error) -> ApiError {
    let message = inner.to_string();
    let hint = match inner.classify() {
        Category::Data if message.starts_with("unknown field") => {
            "remove the field: the endpoint does not accept it"
        }
        Category::Data if message.starts_with("missing field") => "add the missing required field",
        Category::Data => "give the field the type and format the API schema states",
        Category::Syntax | Category::Eof | Category::Io => "send one well-formed JSON object",
    };
    let error =
        NormaError::invalid_request(format!("invalid JSON body: {message}")).with_hint(hint);
    match path {
        "." | "" => error.into(),
        p => error.with_param(p).into(),
    }
}

/// Which role an endpoint needs.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Need {
    /// A read endpoint, served by `query`.
    Query,
    /// A write or admin endpoint, served by `committer`.
    Committer,
}

/// The headers of a request whose token was verified and whose caller may
/// use the database the path names, if it names one (`{db}`). Extracting
/// them reads no body and no store, and takes them out of the request.
#[derive(Debug)]
pub struct AuthHeaders {
    headers: HeaderMap,
    /// The verified identity.
    pub identity: Identity,
}

impl Deref for AuthHeaders {
    type Target = HeaderMap;

    fn deref(&self) -> &HeaderMap {
        &self.headers
    }
}

impl FromRequestParts<Arc<AppState>> for AuthHeaders {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, ApiError> {
        let identity = state.verifier.verify_headers(&parts.headers)?;
        let path = RawPathParams::from_request_parts(parts, state)
            .await
            .map_err(|e| ApiError::invalid(e.to_string()))?;
        if let Some((_, db)) = path.iter().find(|(name, _)| *name == "db") {
            if !may_use_database(&identity, db) {
                return Err(not_granted(&identity, db));
            }
        }
        Ok(Self {
            headers: std::mem::take(&mut parts.headers),
            identity,
        })
    }
}

/// An authenticated caller allowed to use one database.
#[derive(Debug)]
pub struct DbCtx {
    /// The verified identity scoped to the database: its `permissions` and
    /// `labels` are those it holds on this database
    /// ([`Identity::permissions_for`], [`Identity::labels_for`]).
    pub identity: Identity,
    /// The database.
    pub db: Arc<DbHandle>,
}

impl DbCtx {
    /// Wraps an error with the commit last observed for the database, and
    /// queues the database for background maintenance when the error says a
    /// stale derived sidecar needs rebuilding.
    #[must_use]
    pub fn err(&self, e: impl Into<ApiError>) -> ApiError {
        let e = e.into();
        if normadb_sidecar::is_stale_sidecar(&e.error) {
            self.db.note_stale_sidecar();
        }
        e.with_tx(self.db.last_tx())
    }
}

/// Checks the role a request needs.
///
/// # Errors
///
/// `not_committer` (421) for a write on a process without `committer`;
/// `unavailable` (503) for a read on a process without `query`.
pub fn check_role(state: &AppState, need: Need) -> Result<(), ApiError> {
    match need {
        Need::Query if !state.has_role(Role::Query) => {
            let message = "this process does not hold the query role";
            Err(NormaError::with_details(
                ErrorCode::Unavailable,
                message,
                vec![ErrorDetail::rule(QUERY_ROLE_RULE, message)],
            )
            .into())
        }
        Need::Committer if !state.has_role(Role::Committer) => Err(ApiError::new(
            ErrorCode::NotCommitter,
            "this process does not hold the committer role",
        )),
        _ => Ok(()),
    }
}

/// The `forbidden` error of a caller holding none of `perms`.
#[cold]
#[inline(never)]
pub(crate) fn lacks_permission(identity: &Identity, perms: &[Permission]) -> ApiError {
    let names: Vec<String> = perms
        .iter()
        .map(|p| {
            serde_json::to_value(p)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default()
        })
        .collect();
    ApiError::forbidden(format!(
        "{} lacks the {} permission",
        identity.principal,
        names.join(" or ")
    ))
}

/// The `forbidden` error of a caller without a grant on `db`.
#[cold]
#[inline(never)]
fn not_granted(identity: &Identity, db: &str) -> ApiError {
    ApiError::forbidden(format!(
        "{} may not use database {db:?}",
        identity.principal
    ))
}

/// Whether `held` contains any of `perms`.
#[must_use]
#[inline]
pub(crate) fn holds_any(held: &BTreeSet<Permission>, perms: &[Permission]) -> bool {
    perms.iter().any(|p| held.contains(p))
}

/// `identity` scoped to database `db`: its `permissions` become `held` (the
/// permissions it holds on `db`) and its `labels` the labels it holds on
/// `db`.
///
/// # Errors
///
/// `invalid_request` when the scoped labels exceed the label limit.
pub fn scope_identity(
    mut identity: Identity,
    db: &str,
    held: BTreeSet<Permission>,
) -> Result<Identity, ApiError> {
    identity.labels = identity.labels_for(db)?;
    identity.permissions = held;
    Ok(identity)
}

/// Resolves `db` for a caller granted it ([`AuthHeaders`], checked before
/// any store probe, so a caller without a grant never makes `normad` look a
/// database up), reopening an evicted handle or opening one under
/// `db_root`, and checks the permission held on `db` (any of `perms`) and
/// the role. The returned identity is scoped to `db`.
///
/// Order: `unauthenticated` → `forbidden` (database not granted) →
/// `not_found` (database not served) → `forbidden` (permission) → role.
///
/// # Errors
///
/// As above; store errors opening the database.
pub async fn authorize(
    state: &AppState,
    headers: &AuthHeaders,
    db: &str,
    perms: &[Permission],
    need: Need,
) -> Result<DbCtx, ApiError> {
    let identity = &headers.identity;
    let handle = state
        .open_database(db)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("unknown database {db:?}")))?;
    let held = identity.permissions_for(db);
    if !holds_any(&held, perms) {
        return Err(lacks_permission(identity, perms).with_tx(handle.last_tx()));
    }
    check_role(state, need).map_err(|e| e.with_tx(handle.last_tx()))?;
    if need == Need::Committer {
        state.make_room_for_committer(&handle);
    }
    let identity =
        scope_identity(identity.clone(), db, held).map_err(|e| e.with_tx(handle.last_tx()))?;
    Ok(DbCtx {
        identity,
        db: handle,
    })
}
