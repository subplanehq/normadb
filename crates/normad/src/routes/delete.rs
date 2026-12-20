//! `DELETE /v1/databases/{db}`: unmounting a database, or deleting it with
//! its data behind the write fence.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_store::{DatabaseStore, DeletingMarker, DRAFT_FORMAT};
use normadb_types::{Permission, TimestampUs};
use serde_json::json;

use super::admin::{commit_running, not_mounted};
use super::dto::DeleteDatabaseBody;
use super::{Reply, St, StrictJson};
use crate::config::{validate_db_name, DatabaseConfig};
use crate::error::{ApiError, ApiResult};
use crate::extract::{check_role, Need};
use crate::state::{erase_database, open_store_blocking, AppState, DbHandle, RootProbe, Unmount};

/// `DELETE /v1/databases/{db}` (`admin` and `erase` on `{db}`), body
/// `{"confirm_database", "delete_data"}`. Without `delete_data` it unmounts
/// the database. With it (a `db_root` with `allow_delete` is required) it
/// unmounts the database and releases its lease, writes `_deleting.json`,
/// revokes this process's write permit and retires the handle without
/// waiting for its holders, waits the fence horizon (the protocol's
/// permit plus the store's write bound and a margin) so that no write any
/// node issued can still land, then deletes every object, `_normadb.json`
/// and `_deleting.json` last. An interrupted deletion is resumed by sending it
/// again, which waits the horizon again; once it succeeded, the database
/// is unknown (`404`).
pub(super) async fn delete_db(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let identity = st.verifier.verify_headers(body.headers())?;
    let held = identity.permissions_for(&db);
    if !held.contains(&Permission::Admin) || !held.contains(&Permission::Erase) {
        return Err(ApiError::forbidden(format!(
            "{} may not delete database {db:?} (admin and erase are required)",
            identity.principal
        )));
    }
    validate_db_name(&db).map_err(ApiError::invalid)?;
    let req: DeleteDatabaseBody = body.parse()?;
    if req.confirm_database != db {
        return Err(ApiError::invalid(format!(
            "confirm_database must repeat the database name {db:?}"
        )));
    }
    if req.delete_data {
        if !st.config.db_root.as_ref().is_some_and(|r| r.allow_delete) {
            return Err(ApiError::forbidden(
                "deleting a database's data needs a db_root with allow_delete",
            ));
        }
        check_role(&st, Need::Committer)?;
    }
    let _guard = st.create_lock.lock().await;
    let _gate = st.db_root_gate(&db).await;
    let handle = if st.is_known(&db) {
        st.open_database(&db).await?
    } else {
        None
    };
    let store = match (&handle, req.delete_data) {
        (_, false) => None,
        (Some(h), true) => Some(Arc::clone(&h.store)),
        (None, true) => Some(root_store(&st, &db).await?),
    };
    let lease_released = match &handle {
        Some(h) => unmount_open(&st, &db, h)
            .await?
            .ok_or_else(|| commit_running(&db))?,
        None if store.is_none() => return Err(not_mounted(&db)),
        None => false,
    };
    let (fresh, objects_deleted) = match &store {
        Some(store) => {
            let marker = DeletingMarker {
                format: DRAFT_FORMAT,
                started_at: TimestampUs::now().0,
                principal: identity.principal.clone(),
            };
            let horizon = st.write_permits().timing().horizon();
            let erased = erase_database(store, handle, &marker, horizon).await?;
            st.remember_absent(&db);
            erased
        }
        None => (false, 0),
    };
    tracing::info!(db = %db, principal = %identity.principal, data_deleted = req.delete_data,
        resumed = req.delete_data && !fresh, objects_deleted, lease_released, "database deleted");
    Reply::json(
        StatusCode::OK,
        &json!({"database": db, "deleted": true, "data_deleted": req.delete_data,
                "lease_released": lease_released, "objects_deleted": objects_deleted,
                "resumed": req.delete_data && !fresh}),
        None,
    )
}

/// The store of database `db` under `db_root` when a database or a
/// deletion in progress is there.
async fn root_store(st: &AppState, db: &str) -> ApiResult<Arc<DatabaseStore>> {
    if st.probe_db_root(db).await? == RootProbe::Absent {
        return Err(ApiError::not_found(format!("unknown database {db:?}")));
    }
    let url = st
        .config
        .db_root_storage_url(db)
        .ok_or_else(|| ApiError::not_found(format!("unknown database {db:?}")))?;
    open_store_blocking(
        DatabaseConfig::new(url),
        Arc::clone(st.cache()),
        Arc::clone(st.manifest_cache()),
        Arc::clone(st.write_permits()),
    )
    .await
    .map_err(ApiError::from)
}

/// Unmounts the open database `db` once its staging changes are done and
/// releases its published lease. `None` when a batch commit runs on it;
/// otherwise whether a lease was released.
async fn unmount_open(st: &AppState, db: &str, handle: &DbHandle) -> ApiResult<Option<bool>> {
    let staging = handle.staging_lock.lock().await;
    let outcome = st.unmount(db);
    drop(staging);
    match outcome {
        Unmount::Busy => return Ok(None),
        Unmount::NotMounted | Unmount::Unmounted(_) => {}
    }
    let released = match handle.published_lease() {
        None => false,
        Some(lease) => match lease.release().await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(db = %db, error = %e, "cannot release the lease");
                false
            }
        },
    };
    Ok(Some(released))
}
