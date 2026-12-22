//! `POST /v1/db/{db}/reviews` and `POST /v1/db/{db}/erase` (spec 08 §6.3,
//! §6.4), each one staged batch committed through the database's group
//! committer.
//!
//! The commit itself decides a review request on the state it lands on:
//! with `apply` it moves every target whose review rules the reviews
//! satisfy to `verified` and every other target a `reject` refuses to
//! `rejected`. A plain request (no idempotency key, no precondition, no
//! `reject` to apply) is answered in a shorter form.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_maint::run_erasure_pipeline;
use normadb_types::{ErrorCode, Identity, Permission, TargetType, Tx, Verdict};
use normadb_write::build::{
    BatchMetadata, InputErasure, InputReview, ItemRef, SnapshotView, StagedBatch, TargetId,
    TargetRef,
};
use normadb_write::commit::{request_digest, Committer, GroupOp, ReviewMode};
use serde::Serialize;
use serde_json::{json, Value};

use super::dto::{EraseBody, ReviewsBody, TargetDto};
use super::idempotency::{batch_id_for, header_key, resolve_key};
use super::mutate::{check_interactive_bytes, commit_op, outcome_json, MAX_INTERACTIVE_ROWS};
use super::{sha_hex, Reply, St, StrictJson};
use crate::config::Role;
use crate::error::{ApiError, ApiResult};
use crate::extract::{authorize, DbCtx, Need};

/// The members of the answer to an extended request that a plain one does
/// not get.
const EXTENDED_MEMBERS: [&str; 4] = ["assigned", "kind", "rejected", "state_hashes"];

/// `e` with its `param` set to the review it is about, unless it names one:
/// the staged `reviews` row its first violated rule names, or else the
/// first review of the target it names.
fn locate_review(req: &ReviewsBody, mut e: ApiError) -> ApiError {
    if e.error.param().is_some() {
        return e;
    }
    let rule = e.error.rule();
    let row = |target: &Value| {
        if target.get("table").and_then(Value::as_str) == Some("reviews") {
            return usize::try_from(target.get("row")?.as_u64()?).ok();
        }
        let t: TargetType = target.get("type")?.as_str()?.parse().ok()?;
        let id = target.get("id")?.as_u64()?;
        req.reviews.iter().position(|r| {
            r.target.target_type == t
                && r.target.id == id
                && (rule != Some("expect_tx") || r.expect_tx.is_some())
                && (rule != Some("expect_state_hash") || r.expect_state_hash.is_some())
        })
    };
    let Some(i) = e
        .error
        .details()
        .iter()
        .filter(|d| rule.is_none() || d.rule.as_deref() == rule)
        .find_map(|d| row(d.target.as_ref()?))
    else {
        return e;
    };
    let field = match (e.error.code(), rule) {
        (ErrorCode::NotFound, _) => ".target",
        (_, Some("expect_tx")) => ".expect_tx",
        (_, Some("expect_state_hash")) => ".expect_state_hash",
        _ => "",
    };
    e.error = e.error.with_param(format!("reviews[{i}]{field}"));
    e
}

/// Whether `body` asks for the long form of the answer.
fn is_extended(body: &ReviewsBody, key: Option<&String>) -> bool {
    key.is_some()
        || body.expected_head_tx.is_some()
        || body
            .reviews
            .iter()
            .any(|r| r.expect_tx.is_some() || r.expect_state_hash.is_some())
        || (body.apply && body.reviews.iter().any(|r| r.verdict == Verdict::Reject))
}

pub(super) async fn reviews(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(
        &st,
        body.headers(),
        &db,
        &[Permission::Review],
        Need::Committer,
    )
    .await?;
    check_interactive_bytes(body.bytes().len())?;
    let header = header_key(body.headers())?;
    let req: ReviewsBody = body.parse()?;
    if req.reviews.len() > MAX_INTERACTIVE_ROWS {
        return Err(ApiError::invalid_with(
            format!("the request exceeds the interactive limit of {MAX_INTERACTIVE_ROWS} rows"),
            Some("reviews"),
            "split the reviews into several requests",
        ));
    }
    let key = resolve_key(header, req.idempotency_key.clone(), None)?;
    let op = review_op(&ctx.identity, &req, key.as_deref())?;
    let out = commit_op(&st, &ctx, op, "reviews")
        .await
        .map_err(|e| locate_review(&req, e))?;
    let mut v = outcome_json(&out);
    let reviewed = serde_json::to_value(&out.reviews)
        .map_err(|e| ApiError::new(ErrorCode::Corrupt, e.to_string()))?;
    if let (Value::Object(o), Value::Object(reviewed)) = (&mut v, reviewed) {
        o.extend(reviewed);
        if !is_extended(&req, key.as_ref()) {
            o.retain(|k, _| !EXTENDED_MEMBERS.contains(&k.as_str()));
        }
    }
    Reply::json(StatusCode::OK, &v, Some(out.tx.get()))
}

#[derive(Serialize)]
struct ReviewsDigest<'a> {
    apply: bool,
    meta: &'a BatchMetadata,
    reviews: &'a [InputReview],
}

fn review_op(identity: &Identity, req: &ReviewsBody, key: Option<&str>) -> ApiResult<GroupOp> {
    let mut batch = StagedBatch::new(BatchMetadata {
        batch_id: batch_id_for(&identity.principal, key)?,
        producer: identity.principal.clone(),
        producer_version: None,
        note: None,
        created_by_principal: Some(identity.principal.clone()),
        created_by_class: Some(identity.principal_class.clone()),
        import: false,
    });
    batch.reviews = req
        .reviews
        .iter()
        .map(|r| InputReview {
            target: TargetRef {
                target_type: r.target.target_type,
                item: ItemRef::Id(r.target.id),
            },
            verdict: r.verdict,
            tier: r.tier.clone(),
            note: r.note.clone(),
        })
        .collect();
    let digest = key
        .map(|_| {
            let body = ReviewsDigest {
                apply: req.apply,
                meta: &batch.meta,
                reviews: &batch.reviews,
            };
            request_digest("reviews", &body)
        })
        .transpose()?;
    let mut op = GroupOp::new(batch, identity.clone()).with_reviews(if req.apply {
        ReviewMode::Apply
    } else {
        ReviewMode::Record
    });
    op.request_digest = digest;
    if let Some(t) = req.expected_head_tx {
        op = op.with_expected_head_tx(Tx::new(t).ok_or_else(|| {
            ApiError::invalid_with(
                "expected_head_tx must be at least 1",
                Some("expected_head_tx"),
                "pass the tx GET /head returns, or omit the field",
            )
        })?);
    }
    for r in &req.reviews {
        let (t, id) = (r.target.target_type, r.target.id);
        if let Some(tx) = r.expect_tx {
            op = op.with_expect_tx(t, id, tx);
        }
        if let Some(h) = r.expect_state_hash {
            op = op.with_expect_state_hash(t, id, h);
        }
    }
    Ok(op)
}

/// Refuses an erasure of nothing, of an unknown item (`not_found`) or of
/// one already erased. Only an idempotency key tells a retry from such a
/// mistake, so a request with a key skips this.
fn check_erasable(snap: &dyn SnapshotView, targets: &[TargetDto]) -> ApiResult<()> {
    if targets.is_empty() {
        return Err(ApiError::invalid("nothing to erase"));
    }
    for t in targets {
        let (ty, id) = (t.target_type, t.id);
        if !snap.exists(ty, id) {
            return Err(ApiError::not_found(format!("{ty} {id} does not exist")));
        }
        if snap.is_erased(ty, id) {
            return Err(ApiError::invalid(format!("{ty} {id} is already erased")));
        }
    }
    Ok(())
}

pub(super) async fn erase(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(
        &st,
        body.headers(),
        &db,
        &[Permission::Erase],
        Need::Committer,
    )
    .await?;
    check_interactive_bytes(body.bytes().len())?;
    let header = header_key(body.headers())?;
    let req: EraseBody = body.parse()?;
    if req.targets.len() > MAX_INTERACTIVE_ROWS {
        return Err(ApiError::invalid(format!(
            "the request exceeds the interactive limit of {MAX_INTERACTIVE_ROWS} rows"
        )));
    }
    let key = resolve_key(header, req.idempotency_key.clone(), None)?;
    let mut batch = StagedBatch::new(BatchMetadata {
        batch_id: batch_id_for(&ctx.identity.principal, key.as_deref())?,
        producer: ctx.identity.principal.clone(),
        producer_version: None,
        note: None,
        created_by_principal: Some(ctx.identity.principal.clone()),
        created_by_class: Some(ctx.identity.principal_class.clone()),
        import: false,
    });
    batch.erasures = req
        .targets
        .iter()
        .map(|t| InputErasure {
            target: TargetId {
                target_type: t.target_type,
                id: t.id,
            },
            reason: req.reason.clone(),
            immediate: req.immediate,
        })
        .collect();
    let digest = if key.is_some() {
        Some(request_digest("erase", &batch)?)
    } else {
        let state = ctx.db.head_state().await?;
        check_erasable(state.snapshot(), &req.targets)?;
        None
    };
    let mut op = GroupOp::new(batch, ctx.identity.clone());
    op.request_digest = digest;
    let o = commit_op(&st, &ctx, op, "erase").await?;
    let mut out = serde_json::Map::with_capacity(6);
    out.insert("tx".to_owned(), json!(o.tx));
    out.insert("manifest_sha256".to_owned(), sha_hex(&o.manifest_sha256));
    out.insert("batch_id".to_owned(), json!(o.batch_id));
    out.insert("idempotent_replay".to_owned(), json!(o.idempotent_replay));
    if req.immediate && st.has_role(Role::Maintainer) {
        let c = ctx.db.committer().await?;
        erasure_gc(&ctx, &c, &mut out).await;
    }
    Reply::json(StatusCode::OK, &out, Some(o.tx.get()))
}

/// Runs the immediate erasure pipeline and records its report (or error)
/// in `out`.
async fn erasure_gc(ctx: &DbCtx, c: &Committer, out: &mut serde_json::Map<String, Value>) {
    match Box::pin(run_erasure_pipeline(c, true)).await {
        Ok(report) => {
            for comp in &report.compactions {
                ctx.db.observe_tx(comp.tx);
            }
            out.insert(
                "erasure_gc".to_owned(),
                serde_json::to_value(&report).unwrap_or(Value::Null),
            );
        }
        Err(e) => {
            tracing::warn!(db = %ctx.db.name, error = %e, "immediate erasure pipeline failed");
            out.insert(
                "erasure_gc_error".to_owned(),
                serde_json::to_value(e.into_envelope().error).unwrap_or(Value::Null),
            );
        }
    }
}
