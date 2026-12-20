//! Declarative scoped sync (spec 08 §6.7, decision D47):
//! `POST /v1/db/{db}/sync` commits through the database's group committer
//! within the interactive limits, `POST /v1/db/{db}/sync/bulk` through the
//! staged segment path. Both take a [`SyncRequest`] and answer with its
//! [`SyncOutcome`] once the commit is durable.

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_types::Identity;
use normadb_write::commit::{
    execute_sync_bulk, execute_sync_wal, is_wal_flush_required, SyncOutcome, SyncRequest,
};

use super::idempotency::{header_key, resolve_key};
use super::mutate::{MAX_INTERACTIVE_BYTES, MAX_INTERACTIVE_ROWS};
use super::writes::write_ctx;
use super::{Reply, St, StrictJson};
use crate::error::{ApiError, ApiResult};
use crate::extract::DbCtx;
use crate::state::AppState;

#[cold]
#[inline(never)]
fn too_large(what: &str, limit: usize, param: Option<&str>) -> ApiError {
    ApiError::invalid_with(
        format!(
            "the sync exceeds the interactive limit of {limit} {what}; \
             submit it through POST /v1/db/{{db}}/sync/bulk"
        ),
        param,
        "split the sync or submit it through POST /v1/db/{db}/sync/bulk",
    )
}

/// Parses the body and merges the `Idempotency-Key` header into it. The
/// permissions the planned batch needs beyond `write` are the planner's to
/// check.
fn prepare(body: &StrictJson) -> ApiResult<SyncRequest> {
    let header = header_key(body.headers())?;
    let mut req: SyncRequest = body.parse()?;
    req.idempotency_key = resolve_key(header, req.idempotency_key.take(), None)?;
    Ok(req)
}

/// Whether the outcome holds a new commit.
fn committed(o: &SyncOutcome) -> bool {
    !o.dry_run && !o.idempotent_replay && o.batch_id.is_some() && o.tx.is_some()
}

fn respond(
    st: &AppState,
    ctx: &DbCtx,
    o: &SyncOutcome,
    kind: &str,
    started: Instant,
) -> ApiResult<Reply> {
    if let (Some(tx), false) = (o.tx, o.dry_run) {
        ctx.db.observe_tx(tx);
    }
    if committed(o) {
        ctx.db.record_commit(kind, started);
        st.mark_dirty(&ctx.db.name);
    }
    let tx = o.tx.map_or_else(|| ctx.db.last_tx(), |t| t.get());
    Reply::json(StatusCode::OK, o, Some(tx))
}

async fn run_wal(ctx: &DbCtx, req: &SyncRequest, identity: &Identity) -> ApiResult<SyncOutcome> {
    let group = ctx.db.group_committer().await?;
    let committer = Arc::clone(group.committer());
    let out = Box::pin(execute_sync_wal(&group, &committer, req, identity)).await;
    drop(group);
    Ok(out?)
}

async fn run_bulk(ctx: &DbCtx, req: &SyncRequest, identity: &Identity) -> ApiResult<SyncOutcome> {
    let committer = ctx.db.committer().await?;
    let turn = ctx.db.commit_queue.lock().await;
    let out = match Box::pin(execute_sync_bulk(&committer, req, identity)).await {
        Err(e) if is_wal_flush_required(&e) => match ctx.db.flush_wal_now(&committer).await {
            Ok(_) => Box::pin(execute_sync_bulk(&committer, req, identity))
                .await
                .map_err(ApiError::from),
            Err(e) => Err(e),
        },
        r => r.map_err(ApiError::from),
    };
    drop(turn);
    out
}

pub(super) async fn sync(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    if body.bytes().len() > MAX_INTERACTIVE_BYTES {
        return Err(ctx.err(too_large("bytes", MAX_INTERACTIVE_BYTES, None)));
    }
    let req = prepare(&body).map_err(|e| ctx.err(e))?;
    if req.items.len().saturating_add(req.edges.len()) > MAX_INTERACTIVE_ROWS {
        return Err(ctx.err(too_large(
            "items and edges",
            MAX_INTERACTIVE_ROWS,
            Some("items"),
        )));
    }
    let started = Instant::now();
    let out = run_wal(&ctx, &req, &ctx.identity)
        .await
        .map_err(|e| ctx.err(e))?;
    if committed(&out) {
        ctx.db.note_wal_written();
        if let Some(m) = ctx.db.metrics() {
            m.record_wal_commit(ctx.db.metrics_db_label(), started.elapsed());
        }
    }
    respond(&st, &ctx, &out, "sync", started)
}

pub(super) async fn sync_bulk(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = write_ctx(&st, body.headers(), &db).await?;
    let req = prepare(&body).map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let out = run_bulk(&ctx, &req, &ctx.identity)
        .await
        .map_err(|e| ctx.err(e))?;
    respond(&st, &ctx, &out, "sync_bulk", started)
}
