//! Write endpoints: `batches/*` and `rollback`.

use std::time::Instant;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_store::layout;
use normadb_types::{BatchId, ErrorCode, NormaError, Permission};
use normadb_write::build::staging::{save_batch_meta, save_upload_part, BUILT_FILE};
use normadb_write::build::{BatchMetadata, InputTable};
use normadb_write::commit::is_wal_flush_required;
use serde_json::json;

use super::dto::{Empty, OpenBatchBody, RollbackRequest};
use super::{mime, sha_hex, Reply, St, StrictJson};
use crate::batches::{self, parse_batch_id, BatchState, BatchStatus};
use crate::error::{ApiError, ApiResult};
use crate::extract::{authorize, lacks_permission, AuthHeaders, DbCtx, Need};
use crate::state::AppState;

pub(super) async fn write_ctx(st: &AppState, headers: &AuthHeaders, db: &str) -> ApiResult<DbCtx> {
    authorize(st, headers, db, &[Permission::Write], Need::Committer).await
}

pub(super) fn status_tx(ctx: &DbCtx, s: &BatchStatus) -> Option<u64> {
    Some(s.tx.unwrap_or_else(|| ctx.db.last_tx()))
}

pub(super) async fn open_batch(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    let req: OpenBatchBody = body.parse().map_err(|e| ctx.err(e))?;
    if req.producer.trim().is_empty() {
        return Err(ctx.err(ApiError::invalid_with(
            "producer must not be empty",
            Some("producer"),
            "name the producing system",
        )));
    }
    if req.import && !ctx.identity.has_permission(Permission::Admin) {
        return Err(ctx.err(lacks_permission(&ctx.identity, &[Permission::Admin])));
    }
    let id = match &req.batch_id {
        Some(s) => BatchId::parse(s).map_err(|e| ctx.err(e.with_param("batch_id")))?,
        None => BatchId::generate(),
    };
    let meta = BatchMetadata {
        batch_id: id.clone(),
        producer: req.producer,
        producer_version: req.producer_version,
        note: req.note,
        created_by_principal: Some(ctx.identity.principal.clone()),
        created_by_class: Some(ctx.identity.principal_class.clone()),
        import: req.import,
    };
    let _guard = ctx.db.staging_lock.lock().await;
    if !save_batch_meta(&ctx.db.store, &meta)
        .await
        .map_err(|e| ctx.err(e))?
    {
        return Err(ctx.err(ApiError::from(
            NormaError::new(ErrorCode::Conflict, format!("batch {id} already exists"))
                .with_param("batch_id")
                .with_hint("use a new batch_id, or omit it to have one assigned"),
        )));
    }
    let status = BatchStatus::open(&id);
    batches::save_status(&ctx.db, &status)
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::CREATED,
        &json!({"batch_id": id, "state": "open"}),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn upload_records(
    State(st): St,
    Path((db, id, table)): Path<(String, String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    let id = parse_batch_id(&id).map_err(|e| ctx.err(e))?;
    let table: InputTable = table
        .parse()
        .map_err(|_| ctx.err(ApiError::invalid(format!("unknown table {table:?}"))))?;
    let ct = mime(body.headers())
        .ok_or_else(|| ctx.err(ApiError::invalid("a Content-Type header is required")))?;
    let db_h = &ctx.db;
    let _guard = db_h.staging_lock.lock().await;
    let mut status = batches::load_status(db_h, &id)
        .await
        .map_err(|e| ctx.err(e))?;
    if status.state != BatchState::Open {
        return Err(ctx.err(ApiError::new(
            ErrorCode::Conflict,
            format!("batch {id} is not open"),
        )));
    }
    let prefix = format!("{}/{}.", layout::staging_dir(&id), table.name());
    let mut part: u32 = 0;
    for m in db_h.store.list_staging(&id).await.map_err(|e| ctx.err(e))? {
        if let Some(rest) = m.path.strip_prefix(&prefix) {
            if let Some(n) = rest
                .strip_suffix(".ndjson")
                .and_then(|d| d.parse::<u32>().ok())
            {
                part = part.max(n.saturating_add(1));
            }
        }
    }
    let rows = save_upload_part(&db_h.store, &id, table, part, &ct, body.bytes())
        .await
        .map_err(|e| ctx.err(e))?;
    if status.overlay_ready {
        let path = layout::staging_path(&id, BUILT_FILE).map_err(|e| ctx.err(e))?;
        db_h.store
            .client()
            .delete(&path)
            .await
            .map_err(|e| ctx.err(e))?;
        status.overlay_ready = false;
        status.base_tx = None;
        batches::save_status(db_h, &status)
            .await
            .map_err(|e| ctx.err(e))?;
    }
    Reply::json(
        StatusCode::OK,
        &json!({"batch_id": id, "table": table.name(), "rows_added": rows}),
        Some(db_h.last_tx()),
    )
}

pub(super) async fn commit_batch(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    let _: Empty = body.parse_opt().map_err(|e| ctx.err(e))?;
    let id = parse_batch_id(&id).map_err(|e| ctx.err(e))?;
    let status = batches::start_commit(&ctx.db, &id, &ctx.identity)
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(StatusCode::ACCEPTED, &status, status_tx(&ctx, &status))
}

pub(super) async fn build_batch(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    let _: Empty = body.parse_opt().map_err(|e| ctx.err(e))?;
    let id = parse_batch_id(&id).map_err(|e| ctx.err(e))?;
    let status = batches::build_overlay(&ctx.db, &id, &ctx.identity)
        .await
        .map_err(|e| ctx.err(e))?;
    let tx = status.base_tx;
    Reply::json(StatusCode::OK, &status, tx)
}

pub(super) async fn get_batch(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, &headers, &db).await?;
    let id = parse_batch_id(&id).map_err(|e| ctx.err(e))?;
    let status = batches::load_status(&ctx.db, &id)
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(StatusCode::OK, &status, status_tx(&ctx, &status))
}

pub(super) async fn delete_batch(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, &headers, &db).await?;
    let id = parse_batch_id(&id).map_err(|e| ctx.err(e))?;
    batches::discard(&ctx.db, &id)
        .await
        .map_err(|e| ctx.err(e))?;
    Ok(Reply::no_content(Some(ctx.db.last_tx())))
}

pub(super) async fn rollback(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(
        &st,
        body.headers(),
        &db,
        &[Permission::Admin],
        Need::Committer,
    )
    .await?;
    let req: RollbackRequest = body.parse().map_err(|e| ctx.err(e))?;
    let ids: Vec<BatchId> = req
        .batch_ids
        .iter()
        .map(|s| BatchId::parse(s))
        .collect::<Result<_, _>>()
        .map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let c = ctx.db.committer().await.map_err(|e| ctx.err(e))?;
    let rollback = || c.commit_rollback(&ids, req.purge, &req.reason, &ctx.identity);
    let o = match Box::pin(rollback()).await {
        Err(e) if is_wal_flush_required(&e) => {
            ctx.db.flush_wal_now(&c).await.map_err(|e| ctx.err(e))?;
            Box::pin(rollback()).await
        }
        r => r,
    }
    .map_err(|e| ctx.err(e))?;
    ctx.db.record_commit("rollback", started);
    ctx.db.observe_tx(o.tx);
    Reply::json(
        StatusCode::OK,
        &json!({"tx": o.tx, "manifest_sha256": sha_hex(&o.manifest_sha256),
                "batch_id": o.batch_id, "triggered": o.triggered}),
        Some(o.tx.get()),
    )
}
