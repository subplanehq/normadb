//! Administrative endpoints: `healthz`, `readyz`, `databases` (create and
//! list), `databases/{db}` (describe and delete), `databases/{db}/mount`,
//! `databases/{db}/unmount`, `pins/*`, `pack`, `settings`, `compact` and
//! `verify`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use normadb_maint::{
    apply_pack_change, compact_all, compact_segments, create_pin, delete_pin, execute_compaction,
    list_pins, select_compaction_plan, verify, VerifyCheck,
};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, DeletingMarker, Manifest, ObjectStoreClient, DRAFT_FORMAT};
use normadb_types::{
    DbSettings, ErrorCode, Identity, Permission, SegmentId, Sha256, TimestampUs, Tx,
};
use normadb_write::build::{DatabaseSnapshot, SupersessionPolicy};
use normadb_write::commit::{create_database, is_wal_flush_required};
use serde_json::{json, Value};

use super::dto::{
    CompactRequest, CreateDatabaseRequest, CreatePinRequest, DeleteDatabaseBody, Empty, PackBody,
    VerifyBody,
};
use super::{mime, pack_json, query_params, sha_hex, Reply, St, StrictJson};
use crate::auth::may_use_database;
use crate::config::{redact_url, validate_db_name, DatabaseConfig, Role};
use crate::error::{ApiError, ApiResult};
use crate::extract::{
    authorize, check_role, holds_any, lacks_permission, not_granted, DbCtx, Need,
};
use crate::state::{
    delete_database_objects, open_store_blocking, AppState, DbHandle, RootProbe, Unmount,
};

/// Default page size of `GET /v1/databases`.
const LIST_DEFAULT_LIMIT: usize = 100;
/// Largest page size of `GET /v1/databases`.
const LIST_MAX_LIMIT: usize = 1000;

pub(super) async fn healthz() -> ApiResult<Reply> {
    Reply::json(StatusCode::OK, &json!({"status": "ok"}), None)
}

pub(super) async fn readyz(State(st): St) -> ApiResult<Reply> {
    let roles: Vec<&str> = st.roles.iter().map(|r| r.as_str()).collect();
    Reply::json(
        StatusCode::OK,
        &json!({"status": "ready", "roles": roles, "databases": st.database_names(),
                "version": crate::VERSION}),
        None,
    )
}

pub(super) async fn create_db(State(st): St, body: StrictJson) -> ApiResult<Reply> {
    let identity = st.verifier.verify_headers(body.headers())?;
    let req: CreateDatabaseRequest = body.parse()?;
    validate_db_name(&req.name).map_err(ApiError::invalid)?;
    if !identity
        .permissions_for(&req.name)
        .contains(&Permission::Admin)
    {
        return Err(ApiError::forbidden(format!(
            "{} may not create database {:?}",
            identity.principal, req.name
        )));
    }
    check_role(&st, Need::Committer)?;
    let root_url = match &req.storage_url {
        Some(_) => None,
        None => st.config.db_root_storage_url(&req.name),
    };
    if root_url.is_some() && !st.config.db_root.as_ref().is_some_and(|r| r.allow_create) {
        return Err(ApiError::forbidden(
            "db_root does not allow creating databases; name a storage_url",
        ));
    }
    let under_root = root_url.is_some();
    let pack = DomainPack::parse(&req.pack_toml)?;
    let settings = match &req.settings {
        None => None,
        Some(v) => Some(apply_settings_patch(&DbSettings::default(), v)?),
    };
    let _guard = st.create_lock.lock().await;
    let _gate = if under_root {
        st.db_root_gate(&req.name).await
    } else {
        None
    };
    if st.is_known(&req.name) {
        return Err(already_exists(&req.name));
    }
    let (client, storage) = match (&req.storage_url, root_url, &st.config.data_dir) {
        (Some(url), _, _) => (ObjectStoreClient::from_url(url)?, url.clone()),
        (None, Some(url), _) => {
            if st.probe_db_root(&req.name).await? != RootProbe::Absent {
                return Err(already_exists(&req.name));
            }
            (ObjectStoreClient::from_url(&url)?, url)
        }
        (None, None, Some(dir)) => {
            let path = dir.join(&req.name);
            (
                ObjectStoreClient::local_fs(&path)?,
                format!("file://{}", path.display()),
            )
        }
        (None, None, None) => {
            let url = format!("memory:///{}", req.name);
            tracing::warn!(db = %req.name, "no data_dir configured: creating an in-memory database");
            (ObjectStoreClient::from_url(&url)?, url)
        }
    };
    let store = st.shared_store(client);
    let (m, sha) = create_database(&store, &pack, settings, st.writer_id()).await?;
    let config = DatabaseConfig::new(storage.clone());
    let handle = Arc::new(
        st.new_handle(&req.name, Some(storage), store)?
            .with_configured(!under_root),
    );
    handle.observe_tx(m.tx);
    if !st.register_configured(Arc::clone(&handle), config) {
        return Err(already_exists(&req.name));
    }
    st.forget_absent(&req.name);
    let start_committer = req.start_committer.unwrap_or(!under_root);
    if start_committer && st.has_role(Role::Committer) {
        st.make_room_for_committer(&handle);
        if let Err(e) = handle.committer().await {
            tracing::warn!(db = %req.name, error = %e, "committer start deferred");
        }
    }
    tracing::info!(db = %req.name, db_id = %m.db_id, under_root, "database created");
    Reply::json(
        StatusCode::CREATED,
        &json!({"name": req.name, "db_id": m.db_id, "tx": m.tx, "manifest_sha256": sha_hex(&sha),
                "pack": pack_json(&m.pack), "configured": !under_root,
                "committer_active": handle.committer_started()}),
        Some(m.tx.get()),
    )
}

#[cold]
#[inline(never)]
fn already_exists(db: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Conflict,
        format!("database {db:?} already exists"),
    )
}

#[cold]
#[inline(never)]
fn commit_running(db: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Conflict,
        format!("a batch commit is running on database {db:?}"),
    )
}

/// `GET /v1/databases?prefix=&cursor=&limit=&scan_root=`: the databases
/// this process knows that the caller may use, sorted by name and paged
/// after `cursor`. With `scan_root=true` the databases under `db_root` the
/// caller administers are listed too (this lists every object under the
/// root).
pub(super) async fn list_dbs(
    State(st): St,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
) -> ApiResult<Reply> {
    let identity = st.verifier.verify_headers(&headers)?;
    let mut prefix = "";
    let mut cursor: Option<&str> = None;
    let mut limit = LIST_DEFAULT_LIMIT;
    let mut scan_root = false;
    for (k, v) in query_params(raw.as_deref()) {
        match k {
            "prefix" => {
                if !v
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                {
                    return Err(ApiError::invalid(format!("bad prefix {v:?}")));
                }
                prefix = v;
            }
            "cursor" => {
                validate_db_name(v).map_err(ApiError::invalid)?;
                cursor = Some(v);
            }
            "limit" => {
                limit = v
                    .parse()
                    .ok()
                    .filter(|n| (1..=LIST_MAX_LIMIT).contains(n))
                    .ok_or_else(|| {
                        ApiError::invalid(format!("limit must be 1 to {LIST_MAX_LIMIT}"))
                    })?;
            }
            "scan_root" => {
                scan_root = match v {
                    "true" | "1" => true,
                    "false" | "0" | "" => false,
                    other => {
                        return Err(ApiError::invalid(format!("bad scan_root {other:?}")));
                    }
                };
            }
            other => {
                return Err(ApiError::invalid(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    let wanted = |name: &str| name.starts_with(prefix) && cursor.is_none_or(|c| name > c);
    let mut rows: BTreeMap<String, Value> = BTreeMap::new();
    for e in st.database_entries() {
        if !wanted(e.name.as_str()) || !identity.may_access_database(&e.name) {
            continue;
        }
        let row = json!({"name": e.name, "open": e.open, "committer_active": e.committer_active,
                         "configured": e.configured, "known": true});
        rows.insert(e.name, row);
    }
    if scan_root {
        for name in st.list_db_root().await? {
            if rows.contains_key(&name)
                || st.is_known(&name)
                || !wanted(name.as_str())
                || !identity.permissions_for(&name).contains(&Permission::Admin)
            {
                continue;
            }
            let row = json!({"name": name, "open": false, "committer_active": false,
                             "configured": false, "known": false});
            rows.insert(name, row);
        }
    }
    let more = rows.len() > limit;
    let page: Vec<Value> = rows.into_values().take(limit).collect();
    let next_cursor = if more {
        page.last()
            .and_then(|row| row.get("name"))
            .and_then(Value::as_str)
            .map(str::to_owned)
    } else {
        None
    };
    Reply::json(
        StatusCode::OK,
        &json!({"databases": page, "next_cursor": next_cursor}),
        None,
    )
}

/// `GET /v1/databases/{db}` (`read` or `admin` on `{db}`): the database's
/// head and this process's state for it, opening it on demand.
pub(super) async fn get_db(
    State(st): St,
    Path(db): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Reply> {
    let identity = st.verifier.verify_headers(&headers)?;
    if !may_use_database(&identity, &db) {
        return Err(not_granted(&identity, &db));
    }
    let handle = st
        .open_database(&db)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("unknown database {db:?}")))?;
    let wanted = [Permission::Read, Permission::Admin];
    if !holds_any(&identity.permissions_for(&db), &wanted) {
        return Err(lacks_permission(&identity, &wanted).with_tx(handle.last_tx()));
    }
    let (m, sha) = handle
        .head()
        .await
        .map_err(|e| e.with_tx(handle.last_tx()))?;
    Reply::json(
        StatusCode::OK,
        &json!({"database": db, "db_id": m.db_id, "tx": m.tx, "manifest_sha256": sha_hex(&sha),
                "open": st.is_open(&db), "committer_active": handle.committer_started(),
                "configured": handle.is_configured(), "wal_entries": m.wal.len(),
                "segments": m.segments.len(), "pack": pack_json(&m.pack),
                "settings": m.settings}),
        Some(m.tx.get()),
    )
}

/// `DELETE /v1/databases/{db}` (`admin` and `erase` on `{db}`), body
/// `{"confirm_database", "delete_data"}`. Without `delete_data` it unmounts
/// the database. With it (a `db_root` with `allow_delete` is required) it
/// writes `_deleting.json` first, unmounts the database and releases its
/// lease, then deletes every object, `_normadb.json` and `_deleting.json`
/// last: an interrupted deletion is resumed by sending it again.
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
    if handle
        .as_ref()
        .is_some_and(|h| !h.running.lock().is_empty())
    {
        return Err(commit_running(&db));
    }
    let store = match (&handle, req.delete_data) {
        (_, false) => None,
        (Some(h), true) => Some(Arc::clone(&h.store)),
        (None, true) => Some(root_store(&st, &db).await?),
    };
    let fresh = match &store {
        Some(store) => {
            let marker = DeletingMarker {
                format: DRAFT_FORMAT,
                started_at: TimestampUs::now().0,
                principal: identity.principal.clone(),
            };
            store.write_deleting_marker(&marker).await?
        }
        None => false,
    };
    let lease_released = match handle {
        Some(h) => match unmount_open(&st, &db, h).await? {
            Some(released) => released,
            None => return Err(commit_running(&db)),
        },
        None if store.is_none() => return Err(not_mounted(&db)),
        None => false,
    };
    let objects_deleted = match &store {
        Some(store) => {
            let n = delete_database_objects(store).await?;
            st.remember_absent(&db);
            n
        }
        None => 0,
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
    )
    .await
    .map_err(ApiError::from)
}

/// Unmounts the open database `db` once its staging changes are done and
/// releases its published lease. `None` when a batch commit runs on it;
/// otherwise whether a lease was released.
async fn unmount_open(st: &AppState, db: &str, handle: Arc<DbHandle>) -> ApiResult<Option<bool>> {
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

/// Authenticates a `mount`/`unmount` caller: the `admin` permission and a
/// grant on `db`, as for `POST /v1/databases`; then checks the name.
fn mount_identity(st: &AppState, headers: &HeaderMap, db: &str) -> ApiResult<Identity> {
    let identity = st.verifier.verify_headers(headers)?;
    if !identity.permissions_for(db).contains(&Permission::Admin) {
        return Err(ApiError::forbidden(format!(
            "{} may not mount or unmount database {db:?}",
            identity.principal
        )));
    }
    validate_db_name(db).map_err(ApiError::invalid)?;
    Ok(identity)
}

fn mounted_reply(db: &str, m: &Manifest, sha: &Sha256, already_mounted: bool) -> ApiResult<Reply> {
    Reply::json(
        StatusCode::OK,
        &json!({"database": db, "mounted": true, "already_mounted": already_mounted,
                "db_id": m.db_id, "tx": m.tx, "manifest_sha256": sha_hex(sha)}),
        Some(m.tx.get()),
    )
}

#[cold]
#[inline(never)]
fn mounted_elsewhere(db: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Conflict,
        format!("database {db:?} is already mounted from another storage URL"),
    )
}

#[cold]
#[inline(never)]
fn not_mounted(db: &str) -> ApiError {
    ApiError::not_found(format!("database {db:?} is not mounted"))
}

/// `POST /v1/databases/{db}/mount`: serves an existing database prefix in
/// this process. Only the head is read: no commit, no lease.
pub(super) async fn mount_db(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let identity = mount_identity(&st, body.headers(), &db)?;
    let config: DatabaseConfig = body.parse()?;
    let _guard = st.create_lock.lock().await;
    if let Some(storage) = st.storage_of(&db) {
        if storage.as_deref() != Some(config.storage.as_str()) {
            return Err(mounted_elsewhere(&db));
        }
        let handle = st
            .open_database(&db)
            .await?
            .ok_or_else(|| not_mounted(&db))?;
        let (m, sha) = handle
            .head()
            .await
            .map_err(|e| e.with_tx(handle.last_tx()))?;
        return mounted_reply(&db, &m, &sha, true);
    }
    let store = open_store_blocking(
        config.clone(),
        Arc::clone(st.cache()),
        Arc::clone(st.manifest_cache()),
    )
    .await?;
    if store.find_head_tx(None).await?.is_none() {
        return Err(ApiError::not_found(format!(
            "no database {db:?} at the storage URL"
        )));
    }
    let (m, sha) = store.read_head(None).await?;
    let handle = Arc::new(st.new_handle_with(
        &db,
        Some(config.storage.clone()),
        store,
        config.max_cached_commits,
    )?);
    handle.observe_tx(m.tx);
    let storage = redact_url(&config.storage).into_owned();
    if !st.register_configured(Arc::clone(&handle), config) {
        return Err(mounted_elsewhere(&db));
    }
    st.mark_dirty(&db);
    tracing::info!(db = %db, db_id = %m.db_id, %storage, principal = %identity.principal,
        "database mounted");
    mounted_reply(&db, &m, &sha, false)
}

/// `POST /v1/databases/{db}/unmount`: stops serving a database in this
/// process; its data stays in the store.
pub(super) async fn unmount_db(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let identity = mount_identity(&st, body.headers(), &db)?;
    body.parse_opt::<Empty>()?;
    let _guard = st.create_lock.lock().await;
    let open = st.database(&db);
    let staging = match &open {
        Some(handle) => Some(handle.staging_lock.lock().await),
        None => None,
    };
    let outcome = st.unmount(&db);
    drop(staging);
    let handle = match outcome {
        Unmount::NotMounted => return Err(not_mounted(&db)),
        Unmount::Busy => return Err(commit_running(&db)),
        Unmount::Unmounted(handle) => handle,
    };
    let lease_released = match handle.as_ref().and_then(|h| h.published_lease()) {
        None => false,
        Some(lease) => match lease.release().await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(db = %db, error = %e, "cannot release the lease");
                false
            }
        },
    };
    tracing::info!(db = %db, principal = %identity.principal, lease_released,
        "database unmounted");
    Reply::json(
        StatusCode::OK,
        &json!({"database": db, "unmounted": true, "lease_released": lease_released}),
        handle.as_ref().map(|h| h.last_tx()),
    )
}

pub(super) async fn admin_ctx(st: &AppState, headers: &HeaderMap, db: &str) -> ApiResult<DbCtx> {
    authorize(st, headers, db, &[Permission::Admin], Need::Committer).await
}

pub(super) async fn create_pin_h(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, body.headers(), &db).await?;
    let req: CreatePinRequest = body.parse().map_err(|e| ctx.err(e))?;
    let tx = Tx::new(req.tx).ok_or_else(|| ctx.err(ApiError::invalid("tx must be at least 1")))?;
    let pin = create_pin(
        &ctx.db.store,
        &req.pin_id,
        tx,
        &ctx.identity.principal,
        &req.reason,
        req.expires_at.map(TimestampUs),
    )
    .await
    .map_err(|e| ctx.err(e))?;
    Reply::json(StatusCode::CREATED, &pin, Some(tx.get()))
}

pub(super) async fn list_pins_h(
    State(st): St,
    Path(db): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, &headers, &db).await?;
    let pins = list_pins(&ctx.db.store).await.map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::OK,
        &json!({ "pins": pins }),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn delete_pin_h(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, &headers, &db).await?;
    delete_pin(&ctx.db.store, &id)
        .await
        .map_err(|e| ctx.err(e))?;
    Ok(Reply::no_content(Some(ctx.db.last_tx())))
}

pub(super) async fn put_pack(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, body.headers(), &db).await?;
    let toml_text: Cow<'_, str> = match mime(body.headers()).as_deref() {
        Some("application/json") => {
            let b: PackBody = body.parse().map_err(|e| ctx.err(e))?;
            Cow::Owned(b.pack_toml)
        }
        None | Some("text/plain" | "application/toml" | "text/toml" | "text/x-toml") => {
            Cow::Borrowed(
                std::str::from_utf8(body.bytes())
                    .map_err(|_| ctx.err(ApiError::invalid("the pack must be UTF-8")))?,
            )
        }
        Some(other) => {
            return Err(ctx.err(ApiError::invalid(format!(
                "unsupported Content-Type {other:?} (expected application/toml, text/plain or application/json)"
            ))))
        }
    };
    let pack = DomainPack::parse(&toml_text).map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let c = ctx.db.committer().await.map_err(|e| ctx.err(e))?;
    let (m, sha) = match Box::pin(apply_pack_change(&c, &pack)).await {
        Err(e) if is_wal_flush_required(&e) => {
            ctx.db.flush_wal_now(&c).await.map_err(|e| ctx.err(e))?;
            Box::pin(apply_pack_change(&c, &pack)).await
        }
        r => r,
    }
    .map_err(|e| ctx.err(e))?;
    ctx.db.record_commit("pack", started);
    ctx.db.observe_tx(m.tx);
    Reply::json(
        StatusCode::OK,
        &json!({"tx": m.tx, "manifest_sha256": sha_hex(&sha), "layout_epoch": m.layout_epoch,
                "pack": pack_json(&m.pack)}),
        Some(m.tx.get()),
    )
}

const SETTINGS_KEYS: [&str; 6] = [
    "retention_secs",
    "grace_secs",
    "state_history",
    "hidden_context",
    "erase_deadline_secs",
    "compaction",
];
const COMPACTION_KEYS: [&str; 3] = ["fanout", "max_segment_passages", "max_patch_ratio_milli"];

/// Applies a partial settings document to `base`. Unknown keys are
/// `invalid_request`.
///
/// # Errors
///
/// `invalid_request` on an unknown key or a bad value.
pub fn apply_settings_patch(base: &DbSettings, patch: &Value) -> ApiResult<DbSettings> {
    let Value::Object(p) = patch else {
        return Err(ApiError::invalid("settings must be a JSON object"));
    };
    let corrupt =
        |what: &str| ApiError::new(ErrorCode::Corrupt, format!("{what} is not an object"));
    let mut cur =
        serde_json::to_value(base).map_err(|e| ApiError::new(ErrorCode::Corrupt, e.to_string()))?;
    let obj = cur.as_object_mut().ok_or_else(|| corrupt("settings"))?;
    for (k, v) in p {
        if !SETTINGS_KEYS.contains(&k.as_str()) {
            return Err(ApiError::invalid(format!("unknown setting {k:?}")));
        }
        if k == "compaction" {
            let Value::Object(cp) = v else {
                return Err(ApiError::invalid("compaction must be a JSON object"));
            };
            let compaction = obj
                .get_mut("compaction")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| corrupt("compaction"))?;
            for (ck, cv) in cp {
                if !COMPACTION_KEYS.contains(&ck.as_str()) {
                    return Err(ApiError::invalid(format!(
                        "unknown compaction setting {ck:?}"
                    )));
                }
                compaction.insert(ck.clone(), cv.clone());
            }
        } else {
            obj.insert(k.clone(), v.clone());
        }
    }
    serde_json::from_value(cur).map_err(|e| ApiError::invalid(format!("bad settings: {e}")))
}

pub(super) async fn patch_settings(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, body.headers(), &db).await?;
    let patch: Value = body.parse().map_err(|e| ctx.err(e))?;
    let (head, _) = ctx.db.head().await.map_err(|e| ctx.err(e))?;
    let settings = apply_settings_patch(&head.settings, &patch).map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let c = ctx.db.committer().await.map_err(|e| ctx.err(e))?;
    let (m, sha) = c.commit_settings(settings).await.map_err(|e| ctx.err(e))?;
    ctx.db.record_commit("settings", started);
    ctx.db.observe_tx(m.tx);
    Reply::json(
        StatusCode::OK,
        &json!({"tx": m.tx, "manifest_sha256": sha_hex(&sha), "settings": m.settings}),
        Some(m.tx.get()),
    )
}

pub(super) async fn compact(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, body.headers(), &db).await?;
    let req: CompactRequest = body.parse_opt().map_err(|e| ctx.err(e))?;
    let segment_ids = req
        .segment_ids
        .iter()
        .map(|s| SegmentId::from_hex(s))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| ctx.err(e))?;
    let report = run_compaction(&ctx.db, req.all, &segment_ids)
        .await
        .map_err(|e| ctx.err(e))?;
    let tx = report.get("tx").and_then(Value::as_u64);
    Reply::json(StatusCode::OK, &report, tx)
}

/// Plans and runs one compaction: every segment (`all`), the listed
/// segments, or the policy's choice. Returns the report.
///
/// # Errors
///
/// Store, planning and commit errors.
pub async fn run_compaction(
    db: &DbHandle,
    all: bool,
    segment_ids: &[SegmentId],
) -> ApiResult<Value> {
    let (mut head, _) = db.head().await?;
    if !head.wal.is_empty() {
        let c = db.committer().await?;
        db.flush_wal_now(&c).await?;
        head = db.head().await?.0;
    }
    let plan = if all {
        compact_all(&head)
    } else if !segment_ids.is_empty() {
        Some(compact_segments(&head, segment_ids)?)
    } else {
        let pack = db.store.read_pack(&head.pack).await?;
        let snap = DatabaseSnapshot::load_with_policy(
            &db.store,
            &head,
            SupersessionPolicy::from_pack(&pack),
        )
        .await?;
        select_compaction_plan(&head, &snap, TimestampUs::now())
    };
    let Some(plan) = plan else {
        return Ok(
            json!({"compacted": false, "tx": head.tx, "removed_segments": [],
                         "added_segments": []}),
        );
    };
    let started = Instant::now();
    let c = db.committer().await?;
    let o = execute_compaction(&c, &plan).await?;
    db.record_commit("compaction", started);
    db.observe_tx(o.tx);
    Ok(json!({
        "compacted": true,
        "tx": o.tx,
        "manifest_sha256": sha_hex(&o.manifest_sha256),
        "base_tx": o.base_tx,
        "reason": plan.reason,
        "removed_segments": o.removed,
        "added_segments": o.added.into_iter().chain(o.extra_outputs).collect::<Vec<_>>(),
        "rows": o.rows,
    }))
}

pub(super) async fn verify_h(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = admin_ctx(&st, body.headers(), &db).await?;
    let req: VerifyBody = body.parse_opt().map_err(|e| ctx.err(e))?;
    let checks = req.checks.unwrap_or_else(|| VerifyCheck::ALL.to_vec());
    if checks.is_empty() {
        return Err(ctx.err(ApiError::invalid("checks must not be empty")));
    }
    let report = verify(&ctx.db.store, &checks)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.observe_tx(report.tx);
    Reply::json(StatusCode::OK, &report, Some(report.tx.get()))
}
