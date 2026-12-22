//! Ephemeral work-in-progress drafts (spec 08 §6.6): mutable
//! `drafts/<draft_id>.json` records outside the manifest log, saved with a
//! revision check, previewed as an overlay and submitted through the group
//! committer. Saving a draft writes no manifest, no WAL entry and allocates
//! no ID.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_query::QueryRequest;
use normadb_store::{layout, DraftRecord, DRAFT_FORMAT};
use normadb_types::{
    AclSet, BatchId, ErrorCode, ErrorDetail, Identity, NormaError, Permission, TimestampUs, Tx,
};
use normadb_write::build::staging::save_built;
use normadb_write::build::{CommitRequest, SegmentBuilder, SnapshotView};
use normadb_write::commit::{
    current_state_hash, estimate_ids, evaluate_overlay_on, is_wal_flush_required, pin_holds,
    Committer, GroupOp,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::idempotency::{header_key, resolve_key};
use super::mutate::{check_interactive_bytes, commit_op, outcome_json, MutateRequest};
use super::writes::write_ctx;
use super::{Reply, St, StrictJson};
use crate::error::{no_commit, ApiError, ApiResult};
use crate::extract::{lacks_permission, parse_json, AuthHeaders, DbCtx};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateDraftBody {
    #[serde(default)]
    acl: Option<AclSet>,
    payload: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SaveDraftBody {
    expect_rev: u64,
    #[serde(default)]
    acl: Option<AclSet>,
    payload: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreviewBody {
    #[serde(default)]
    query: Option<QueryRequest>,
}

/// The ACL of a draft created without one: nobody but its owner (and
/// `admin`) may see it.
fn owner_only() -> ApiResult<AclSet> {
    Ok(AclSet::new(
        [normadb_types::model::PUBLIC_LABEL],
        [normadb_types::model::PUBLIC_LABEL],
    )?)
}

/// Whether `identity` may see and change draft `d`: its owner, an `admin`,
/// or a caller satisfying the draft's ACL.
fn can_access(d: &DraftRecord, identity: &Identity) -> bool {
    d.owner_principal == identity.principal
        || identity.has_permission(Permission::Admin)
        || d.acl.satisfies(&identity.labels)
}

#[cold]
#[inline(never)]
fn unknown_draft(id: &str) -> ApiError {
    ApiError::not_found(format!("unknown draft {id:?}"))
}

/// `e` with its `param` moved under the draft's `payload` member; one that
/// names no field names the whole payload when `whole`.
fn in_payload(mut e: ApiError, whole: bool) -> ApiError {
    let param = match e.error.param() {
        Some(p) => format!("payload.{p}"),
        None if whole => "payload".to_owned(),
        None => return e,
    };
    e.error = e.error.with_param(param);
    e
}

/// Parses and checks a draft payload: a mutation request within the
/// interactive limits. An error names the payload field at fault.
fn check_payload(payload: &Value) -> ApiResult<MutateRequest> {
    let parse = || {
        let bytes = serde_json::to_vec(payload)
            .map_err(|e| ApiError::invalid(format!("invalid draft payload: {e}")))?;
        check_interactive_bytes(bytes.len())?;
        let req: MutateRequest = parse_json(&bytes)?;
        if req.row_count() > super::mutate::MAX_INTERACTIVE_ROWS {
            return Err(ApiError::invalid_with(
                format!(
                    "the draft exceeds the interactive limit of {} rows; \
                     submit it as a bulk batch through /batches",
                    super::mutate::MAX_INTERACTIVE_ROWS
                ),
                None,
                "split the draft or submit it as a bulk batch through /batches",
            ));
        }
        if let Some(k) = &req.idempotency_key {
            super::idempotency::check_idempotency_key(k)?;
        }
        Ok(req)
    };
    parse().map_err(|e| in_payload(e, true))
}

fn draft_json(d: &DraftRecord, payload: bool) -> Value {
    let mut v = json!({
        "draft_id": d.draft_id,
        "draft_rev": d.draft_rev,
        "owner_principal": d.owner_principal,
        "acl": d.acl,
        "updated_at": d.updated_at,
    });
    if let (true, Value::Object(o)) = (payload, &mut v) {
        o.insert("payload".to_owned(), d.payload.clone());
    }
    v
}

/// Reads draft `id` when `ctx`'s caller may see it; `not_found` otherwise,
/// so a draft's existence never leaks.
async fn load_accessible(ctx: &DbCtx, id: &str) -> ApiResult<DraftRecord> {
    layout::draft_path(id).map_err(|_| unknown_draft(id))?;
    match ctx.db.store.read_draft(id).await? {
        Some(d) if can_access(&d, &ctx.identity) => Ok(d),
        _ => Err(unknown_draft(id)),
    }
}

async fn draft_ctx(
    st: &crate::state::AppState,
    headers: &AuthHeaders,
    db: &str,
) -> ApiResult<DbCtx> {
    write_ctx(st, headers, db).await
}

pub(super) async fn create(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, body.headers(), &db).await?;
    check_interactive_bytes(body.bytes().len()).map_err(|e| ctx.err(e))?;
    let b: CreateDraftBody = body.parse().map_err(|e| ctx.err(e))?;
    check_payload(&b.payload).map_err(|e| ctx.err(e))?;
    let acl = match b.acl {
        Some(a) => a,
        None => owner_only().map_err(|e| ctx.err(e))?,
    };
    let d = DraftRecord {
        format: DRAFT_FORMAT,
        draft_id: BatchId::generate().as_str().to_owned(),
        draft_rev: 1,
        owner_principal: ctx.identity.principal.clone(),
        acl,
        updated_at: TimestampUs::now().0,
        payload: b.payload,
    };
    ctx.db
        .store
        .put_draft_if_rev(&d, None)
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::CREATED,
        &json!({"draft_id": d.draft_id, "draft_rev": d.draft_rev,
                "owner_principal": d.owner_principal, "updated_at": d.updated_at}),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn list(
    State(st): St,
    Path(db): Path<String>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, &headers, &db).await?;
    let keys = ctx.db.store.list_drafts().await.map_err(|e| ctx.err(e))?;
    let mut out = Vec::with_capacity(keys.len());
    for (id, _) in keys {
        match ctx.db.store.read_draft(&id).await {
            Ok(Some(d)) if can_access(&d, &ctx.identity) => out.push(draft_json(&d, false)),
            Ok(_) => {}
            Err(e) if e.code() == ErrorCode::Corrupt => {
                tracing::warn!(db = %ctx.db.name, draft = %id, error = %e, "skipping an unreadable draft");
            }
            Err(e) => return Err(ctx.err(e)),
        }
    }
    Reply::json(
        StatusCode::OK,
        &json!({"drafts": out}),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn get_draft(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, &headers, &db).await?;
    let d = load_accessible(&ctx, &id).await.map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::OK,
        &draft_json(&d, true),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn save(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, body.headers(), &db).await?;
    check_interactive_bytes(body.bytes().len()).map_err(|e| ctx.err(e))?;
    let b: SaveDraftBody = body.parse().map_err(|e| ctx.err(e))?;
    check_payload(&b.payload).map_err(|e| ctx.err(e))?;
    let current = load_accessible(&ctx, &id).await.map_err(|e| ctx.err(e))?;
    if current.draft_rev != b.expect_rev {
        return Err(ctx.err(ApiError::from(
            NormaError::with_details(
                ErrorCode::Conflict,
                format!(
                    "draft {id} is at revision {}, expected {}",
                    current.draft_rev, b.expect_rev
                ),
                vec![ErrorDetail::rule(
                    "expect_rev",
                    format!("current draft_rev is {}", current.draft_rev),
                )],
            )
            .with_param("expect_rev")
            .with_hint("read the draft again and save over its current draft_rev"),
        )));
    }
    let next = DraftRecord {
        format: DRAFT_FORMAT,
        draft_id: current.draft_id,
        draft_rev: current
            .draft_rev
            .checked_add(1)
            .ok_or_else(|| ctx.err(ApiError::invalid("draft revision overflow")))?,
        owner_principal: current.owner_principal,
        acl: b.acl.unwrap_or(current.acl),
        updated_at: TimestampUs::now().0,
        payload: b.payload,
    };
    ctx.db
        .store
        .put_draft_if_rev(&next, Some(b.expect_rev))
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::OK,
        &draft_json(&next, false),
        Some(ctx.db.last_tx()),
    )
}

pub(super) async fn delete_draft(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, &headers, &db).await?;
    let d = load_accessible(&ctx, &id).await.map_err(|e| ctx.err(e))?;
    ctx.db
        .store
        .delete_draft(&d.draft_id)
        .await
        .map_err(|e| ctx.err(e))?;
    Reply::json(
        StatusCode::OK,
        &json!({"draft_id": d.draft_id, "deleted": true}),
        Some(ctx.db.last_tx()),
    )
}

/// Whether a preview error is a finding about the draft (reported as a
/// violation) rather than a failure of the preview itself.
fn is_finding(e: &NormaError) -> bool {
    matches!(
        e.code(),
        ErrorCode::InvalidRequest
            | ErrorCode::InvariantViolation
            | ErrorCode::ReviewRequired
            | ErrorCode::Conflict
            | ErrorCode::Forbidden
            | ErrorCode::NotFound
    )
}

/// The precondition violations of `op` at the state `snap` (commit `tx`,
/// whose newest data-changing commit is `floor`): `expected_head_tx` and
/// every `expect_state_hash`.
fn precondition_violations(
    op: &GroupOp,
    snap: &dyn SnapshotView,
    tx: Tx,
    floor: Tx,
) -> Vec<ErrorDetail> {
    let mut out = Vec::new();
    if let Some(t) = op.expected_head_tx {
        if !pin_holds(tx, t, floor) {
            out.push(ErrorDetail::rule(
                "expected_head_tx",
                format!("the head is tx {tx}, expected {t}"),
            ));
        }
    }
    for h in &op.expect_state_hashes {
        let cur = current_state_hash(snap, h.target_type, h.target_id);
        if cur != Some(h.state_hash) {
            out.push(
                ErrorDetail::rule(
                    "expect_state_hash",
                    format!(
                        "state hash is {}, expected {}",
                        cur.map_or_else(|| "none".to_owned(), |c| c.to_string()),
                        h.state_hash
                    ),
                )
                .with_target(json!({"type": h.target_type, "id": h.target_id})),
            );
        }
    }
    out
}

/// What evaluating a draft as an overlay found.
enum Evaluated {
    /// The overlay is valid: its built request and the commit it is on.
    Valid {
        req: Box<CommitRequest>,
        base_tx: Tx,
        triggered: u64,
    },
    /// The draft would be rejected.
    Invalid(NormaError),
}

/// Builds `op` on the committer's head and evaluates it in memory as an
/// overlay (spec 03 §13), exactly as the committer would check it, writing
/// no manifest and no WAL entry.
async fn evaluate(
    ctx: &DbCtx,
    committer: &Committer,
    op: &GroupOp,
) -> Result<Evaluated, NormaError> {
    let reservation = committer.reserve_ids(estimate_ids(&op.batch)).await?;
    let snapshot = committer.snapshot().await?;
    let base_tx = snapshot.as_of().ok_or_else(|| no_commit(&ctx.db.name))?;
    let (manifest, sha) = ctx.db.store.read_manifest_arc(base_tx).await?;
    let floor = committer.pin_floor(&manifest).await?;
    let pre = precondition_violations(op, &*snapshot, base_tx, floor);
    if !pre.is_empty() {
        let e =
            NormaError::with_details(ErrorCode::Conflict, "a precondition no longer holds", pre);
        return Ok(Evaluated::Invalid(match e.rule() {
            Some("expected_head_tx") => e.with_param("expected_head_tx"),
            _ => e,
        }));
    }
    let target = base_tx
        .checked_next()
        .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
    let built = Box::pin(SegmentBuilder::new().build_batch_with_snapshot(
        &ctx.db.store,
        &op.batch,
        base_tx,
        target,
        reservation,
        &op.identity,
        &snapshot,
    ))
    .await;
    drop(snapshot);
    let req = match built {
        Ok(r) => r,
        Err(e) if is_finding(&e) => return Ok(Evaluated::Invalid(e)),
        Err(e) => return Err(e),
    };
    let base = ctx.db.engine.head_overlay_base(&manifest, sha).await?;
    match Box::pin(evaluate_overlay_on(&ctx.db.store, &base, &req)).await {
        Ok(ev) => Ok(Evaluated::Valid {
            req: Box::new(req),
            base_tx,
            triggered: ev.triggered,
        }),
        Err(e) if is_finding(&e) => Ok(Evaluated::Invalid(e)),
        Err(e) => Err(e),
    }
}

/// [`evaluate`], flushing the write-ahead log and trying once more when
/// the draft changes items of an unflushed WAL entry.
async fn evaluate_flushing(ctx: &DbCtx, op: &GroupOp) -> ApiResult<Evaluated> {
    let committer = ctx.db.committer().await?;
    match Box::pin(evaluate(ctx, &committer, op)).await {
        Err(e) if is_wal_flush_required(&e) => {
            ctx.db.flush_wal_now(&committer).await?;
            Ok(Box::pin(evaluate(ctx, &committer, op)).await?)
        }
        r => Ok(r?),
    }
}

pub(super) async fn preview(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, body.headers(), &db).await?;
    if !ctx.identity.has_permission(Permission::Read) {
        return Err(ctx.err(lacks_permission(&ctx.identity, &[Permission::Read])));
    }
    let b: PreviewBody = body.parse_opt().map_err(|e| ctx.err(e))?;
    let d = load_accessible(&ctx, &id).await.map_err(|e| ctx.err(e))?;
    let req = check_payload(&d.payload).map_err(|e| ctx.err(e))?;
    let loc = req.locator(None);
    let located = |e: ApiError| ctx.err(in_payload(loc.locate(e), false));
    let op = req.into_op(&ctx.identity, None).map_err(located)?;
    let evaluated = Box::pin(evaluate_flushing(&ctx, &op))
        .await
        .map_err(|e| ctx.err(e))?;
    let Some(query) = b.query else {
        let v = match evaluated {
            Evaluated::Valid {
                req,
                base_tx,
                triggered,
            } => json!({
                "draft_id": d.draft_id, "draft_rev": d.draft_rev, "valid": true,
                "violations": [], "triggered": triggered, "base_tx": base_tx,
                "assigned": req.assigned,
            }),
            Evaluated::Invalid(e) => json!({
                "draft_id": d.draft_id, "draft_rev": d.draft_rev, "valid": false,
                "code": e.code().as_str(), "message": e.message(),
                "violations": e.details(), "triggered": 0,
            }),
        };
        return Reply::json(StatusCode::OK, &v, Some(ctx.db.last_tx()));
    };
    let (req, base_tx) = match evaluated {
        Evaluated::Valid { req, base_tx, .. } => (req, base_tx),
        Evaluated::Invalid(e) => return Err(located(e.into())),
    };
    let batch_id = req.batch_id.clone();
    save_built(&ctx.db.store, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    let q = QueryRequest {
        tx: Some(base_tx),
        overlay: Some(batch_id.clone()),
        ..query
    };
    let started = std::time::Instant::now();
    let resp = ctx.db.engine.query(&ctx.identity, &q).await;
    if let Err(e) = ctx.db.store.delete_staging(&batch_id).await {
        tracing::warn!(db = %ctx.db.name, batch = %batch_id, error = %e,
            "cannot delete a draft preview's staging files");
    }
    let resp = resp.map_err(|e| ctx.err(e))?;
    ctx.db.record_query("draft_preview", started);
    let tx = resp.pack.context.tx;
    let v = serde_json::to_value(&resp.pack)
        .map_err(|e| ctx.err(ApiError::new(ErrorCode::Corrupt, e.to_string())))?;
    Reply::jcs(StatusCode::OK, &v, Some(tx.get()))
}

pub(super) async fn submit(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = draft_ctx(&st, body.headers(), &db).await?;
    let _: super::dto::Empty = body.parse_opt().map_err(|e| ctx.err(e))?;
    let header = header_key(body.headers()).map_err(|e| ctx.err(e))?;
    let d = load_accessible(&ctx, &id).await.map_err(|e| ctx.err(e))?;
    let req = check_payload(&d.payload).map_err(|e| ctx.err(e))?;
    let fallback = format!("draft:{}:{}", d.draft_id, d.draft_rev);
    let key =
        resolve_key(header, req.idempotency_key.clone(), Some(fallback)).map_err(|e| ctx.err(e))?;
    let loc = req.locator(None);
    let located = |e: ApiError| ctx.err(in_payload(loc.locate(e), false));
    let op = req
        .into_op(&ctx.identity, key.as_deref())
        .map_err(located)?;
    let out = commit_op(&st, &ctx, op, "draft_submit")
        .await
        .map_err(located)?;
    let deleted = match ctx.db.store.delete_draft(&d.draft_id).await {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(db = %ctx.db.name, draft = %d.draft_id, error = %e,
                "cannot delete a submitted draft");
            false
        }
    };
    let mut v = outcome_json(&out);
    if let Value::Object(o) = &mut v {
        o.insert("draft_id".to_owned(), json!(d.draft_id));
        o.insert("draft_deleted".to_owned(), json!(deleted));
    }
    Reply::json(StatusCode::OK, &v, Some(out.tx.get()))
}
