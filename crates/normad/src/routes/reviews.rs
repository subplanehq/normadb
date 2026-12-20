//! `POST /v1/db/{db}/reviews` and `POST /v1/db/{db}/erase` (spec 08 §6.3,
//! §6.4), committed through the write-ahead log.
//!
//! A plain request (no idempotency key, no precondition, no `reject` to
//! apply) is committed by the committer's own review or erasure operation.
//! A request with any of those becomes a staged batch committed through the
//! group committer: its reviews, plus, with `apply`, a state change to
//! `verified` for every target whose review rules the reviews satisfy and
//! to `rejected` for every target a `reject` refuses; preconditions are
//! checked atomically with the commit.

use std::collections::BTreeSet;
use std::time::Instant;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use normadb_canonical::ReviewRow;
use normadb_maint::run_erasure_pipeline;
use normadb_pack::DomainPack;
use normadb_types::{
    EdgeId, ErrorCode, Identity, Lifecycle, MentionId, NormaError, Permission, TargetType, Tx,
    Verdict, VersionId,
};
use normadb_write::build::{
    BatchMetadata, InputErasure, InputReview, InputStateChange, InputStatePatchSet, ItemRef,
    SnapshotView, StagedBatch, TargetId, TargetRef,
};
use normadb_write::commit::{
    is_wal_flush_required, request_digest, Committer, GroupOp, ReviewSubmission,
    ReviewTargetOutcome, ReviewsRequest, BACKPRESSURE_RULE,
};
use serde::Serialize;
use serde_json::{json, Value};

use super::dto::{EraseBody, ReviewItem, ReviewsBody};
use super::idempotency::{batch_id_for, header_key, resolve_key};
use super::mutate::{check_interactive_bytes, commit_op, MAX_INTERACTIVE_ROWS};
use super::{sha_hex, Reply, St, StrictJson};
use crate::config::Role;
use crate::error::{ApiError, ApiResult};
use crate::extract::{authorize, DbCtx, Need};
use crate::state::AppState;

fn verdict_name(v: Verdict) -> &'static str {
    match v {
        Verdict::Approve => "approve",
        Verdict::Reject => "reject",
    }
}

fn is_backpressure(e: &NormaError) -> bool {
    e.code() == ErrorCode::Unavailable
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some(BACKPRESSURE_RULE))
}

/// Whether a committer error asks for the write-ahead log to be flushed
/// before the operation is retried.
fn needs_flush(e: &NormaError) -> bool {
    is_backpressure(e) || is_wal_flush_required(e)
}

/// The current lifecycle, tier, author, kind and state `tx` of a target.
/// The author is the committing principal, or `source.producer` for an item
/// written before format 3.
struct Item {
    lifecycle: Lifecycle,
    tier: String,
    author: String,
    kind: Option<String>,
    variant: Option<String>,
    state_tx: Tx,
}

fn item(snap: &dyn SnapshotView, t: TargetType, id: u64) -> Option<Item> {
    if snap.is_erased(t, id) {
        return None;
    }
    match t {
        TargetType::Version => {
            let vid = VersionId::new(id)?;
            if snap.version_withdrawn(vid) {
                return None;
            }
            let row = snap.version_content(vid)?;
            let s = snap.version_state(vid)?;
            let kind = snap.node_content(row.node_id).map(|n| n.kind.clone());
            Some(Item {
                lifecycle: s.lifecycle,
                tier: s.tier.clone(),
                author: row.author().to_owned(),
                kind,
                variant: Some(row.variant.clone()),
                state_tx: s.tx,
            })
        }
        TargetType::Edge => {
            let eid = EdgeId::new(id)?;
            let row = snap.edge_content(eid)?;
            let s = snap.edge_state(eid)?;
            Some(Item {
                lifecycle: s.lifecycle,
                tier: s.tier.clone(),
                author: row.author().to_owned(),
                kind: Some(row.kind.clone()),
                variant: None,
                state_tx: s.tx,
            })
        }
        TargetType::Mention => {
            let mid = MentionId::new(id)?;
            let row = snap.mention_content(mid)?;
            let s = snap.mention_state(mid)?;
            Some(Item {
                lifecycle: s.lifecycle,
                tier: String::new(),
                author: row.author().to_owned(),
                kind: row.expected_kind.clone(),
                variant: None,
                state_tx: s.tx,
            })
        }
        TargetType::Node | TargetType::NodeAttrs => None,
    }
}

/// One review as the rules read it.
struct Rv<'a> {
    verdict: &'a str,
    tier: Option<&'a str>,
    principal: &'a str,
    class: &'a str,
    tx: Tx,
}

impl<'a> From<&'a ReviewRow> for Rv<'a> {
    fn from(r: &'a ReviewRow) -> Self {
        Self {
            verdict: &r.verdict,
            tier: r.tier.as_deref(),
            principal: &r.principal,
            class: &r.principal_class,
            tx: r.tx,
        }
    }
}

/// The outcome of the review rules for one target.
struct Eval {
    satisfied: bool,
    blocked_by_reject: bool,
    remaining: u32,
}

/// The review rules of spec 05 §8 for granting `tier` to `item` given
/// `reviews` (every review of the target, the new ones included): every
/// matching rule (one approval by anyone when none matches) and no reject
/// after the last state change. The committer checks the same rules again
/// at commit time (K7), so a disagreement can only reject the commit.
fn evaluate(pack: &DomainPack, t: TargetType, item: &Item, tier: &str, reviews: &[Rv<'_>]) -> Eval {
    let blocked_by_reject = reviews
        .iter()
        .any(|r| r.verdict == "reject" && r.tx > item.state_tx);
    let rank = pack.tier_by_name(tier).unwrap_or(0);
    let approvals: Vec<&Rv<'_>> = reviews
        .iter()
        .filter(|r| r.verdict == "approve")
        .filter(|r| {
            r.tier
                .is_none_or(|x| pack.tier_by_name(x).unwrap_or(0) >= rank)
        })
        .collect();
    let mut remaining = 0u32;
    let mut failed = blocked_by_reject;
    let rules = pack.review_rules_for(t, item.kind.as_deref(), item.variant.as_deref(), tier);
    if rules.is_empty() {
        if approvals.is_empty() {
            remaining = 1;
            failed = true;
        }
    } else {
        for rule in rules {
            let counted = approvals
                .iter()
                .filter(|r| {
                    rule.allowed_classes
                        .as_ref()
                        .is_none_or(|c| c.iter().any(|x| x == r.class))
                })
                .filter(|r| !(rule.forbid_self_review && r.principal == item.author));
            let n = if rule.distinct_principals {
                counted.map(|r| r.principal).collect::<BTreeSet<_>>().len()
            } else {
                counted.count()
            };
            let n = u32::try_from(n).unwrap_or(u32::MAX);
            if n < rule.min_approvals {
                remaining = remaining.max(rule.min_approvals - n);
                failed = true;
            }
        }
    }
    Eval {
        satisfied: !failed,
        blocked_by_reject,
        remaining,
    }
}

fn tier_ok(pack: &DomainPack, have: &str, want: &str) -> bool {
    match (pack.tier_by_name(have), pack.tier_by_name(want)) {
        (Some(h), Some(w)) => h >= w,
        _ => have == want,
    }
}

/// `e` with its `param` set to the review it is about, unless it names one:
/// the staged `reviews` row its first violated rule names, or else the
/// first review of the target it names.
fn locate_review(req: &ReviewsBody, mut e: ApiError) -> ApiError {
    if e.error.param().is_some() {
        return e;
    }
    let rule = e.error.rule();
    let Some(target) = e
        .error
        .details()
        .iter()
        .filter(|d| rule.is_none() || d.rule.as_deref() == rule)
        .find_map(|d| d.target.as_ref())
    else {
        return e;
    };
    let row = target
        .get("row")
        .filter(|_| target.get("table").and_then(Value::as_str) == Some("reviews"))
        .and_then(Value::as_u64)
        .and_then(|r| usize::try_from(r).ok());
    let named = || {
        let t: TargetType = target.get("type")?.as_str()?.parse().ok()?;
        let id = target.get("id")?.as_u64()?;
        req.reviews
            .iter()
            .position(|r| r.target.target_type == t && r.target.id == id)
    };
    let Some(i) = row.or_else(named) else {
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

/// Whether `body` needs the group-commit path.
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
    check_interactive_bytes(body.bytes().len()).map_err(|e| ctx.err(e))?;
    let header = header_key(body.headers()).map_err(|e| ctx.err(e))?;
    let req: ReviewsBody = body.parse().map_err(|e| ctx.err(e))?;
    if req.reviews.len() > MAX_INTERACTIVE_ROWS {
        return Err(ctx.err(ApiError::invalid_with(
            format!("the request exceeds the interactive limit of {MAX_INTERACTIVE_ROWS} rows"),
            Some("reviews"),
            "split the reviews into several requests",
        )));
    }
    let key = resolve_key(header, req.idempotency_key.clone(), None).map_err(|e| ctx.err(e))?;
    if is_extended(&req, key.as_ref()) {
        Box::pin(grouped_reviews(&st, &ctx, req, key.as_deref())).await
    } else {
        Box::pin(plain_reviews(&st, &ctx, req)).await
    }
}

async fn plain_reviews(st: &AppState, ctx: &DbCtx, req: ReviewsBody) -> ApiResult<Reply> {
    let request = ReviewsRequest {
        reviews: req
            .reviews
            .iter()
            .map(|r| ReviewSubmission {
                target_type: r.target.target_type,
                target_id: r.target.id,
                verdict: verdict_name(r.verdict).to_owned(),
                tier: r.tier.clone(),
                note: r.note.clone(),
            })
            .collect(),
        apply: req.apply,
    };
    let started = Instant::now();
    let c = ctx.db.committer().await.map_err(|e| ctx.err(e))?;
    let out = match Box::pin(c.submit_reviews_wal(request.clone(), &ctx.identity)).await {
        Err(e) if needs_flush(&e) => {
            ctx.db.flush_wal_now(&c).await.map_err(|e| ctx.err(e))?;
            Box::pin(c.submit_reviews_wal(request, &ctx.identity)).await
        }
        r => r,
    }
    .map_err(|e| ctx.err(locate_review(&req, e.into())))?;
    ctx.db.note_wal_written();
    ctx.db.record_commit("reviews", started);
    st.mark_dirty(&ctx.db.name);
    ctx.db.observe_tx(out.tx);
    let mut v = serde_json::to_value(&out)
        .map_err(|e| ctx.err(ApiError::new(ErrorCode::Corrupt, e.to_string())))?;
    if let Value::Object(o) = &mut v {
        o.insert("idempotent_replay".to_owned(), Value::Bool(false));
    }
    Reply::json(StatusCode::OK, &v, Some(out.tx.get()))
}

#[derive(Serialize)]
struct ReviewsDigest<'a> {
    apply: bool,
    meta: &'a BatchMetadata,
    reviews: &'a [InputReview],
}

/// The plan of a grouped review request.
struct Plan {
    op: GroupOp,
    targets: Vec<(TargetType, u64, String, Eval)>,
}

fn plan_reviews(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    identity: &Identity,
    req: &ReviewsBody,
    key: Option<&str>,
) -> ApiResult<Plan> {
    if req.reviews.is_empty() {
        return Err(ApiError::invalid_with(
            "no reviews",
            Some("reviews"),
            "send at least one review",
        ));
    }
    let next_tx = snap
        .as_of()
        .and_then(Tx::checked_next)
        .ok_or_else(|| ApiError::invalid("tx overflow"))?;
    let mut order: Vec<(TargetType, u64)> = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, r) in req.reviews.iter().enumerate() {
        let (t, id) = (r.target.target_type, r.target.id);
        let Some(it) = item(snap, t, id) else {
            return Err(
                NormaError::new(ErrorCode::NotFound, format!("{t} {id} does not exist"))
                    .with_param(format!("reviews[{i}].target"))
                    .into(),
            );
        };
        if let Some(expect) = r.expect_tx {
            if it.state_tx.get() != expect {
                return Err(NormaError::with_details(
                    ErrorCode::Conflict,
                    "a precondition no longer holds",
                    vec![normadb_types::ErrorDetail::rule(
                        "expect_tx",
                        format!("state tx is {}, expected {expect}", it.state_tx),
                    )
                    .with_target(json!({"type": t, "id": id}))],
                )
                .with_param(format!("reviews[{i}].expect_tx"))
                .into());
            }
        }
        if seen.insert((t, id)) {
            order.push((t, id));
        }
    }
    let meta = BatchMetadata {
        batch_id: batch_id_for(&identity.principal, key)?,
        producer: identity.principal.clone(),
        producer_version: None,
        note: None,
        created_by_principal: Some(identity.principal.clone()),
        created_by_class: Some(identity.principal_class.clone()),
        import: false,
    };
    let mut batch = StagedBatch::new(meta);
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
    let mut targets = Vec::with_capacity(order.len());
    for (t, id) in order {
        let it = item(snap, t, id).ok_or_else(|| ApiError::not_found(format!("{t} {id}")))?;
        let mine: Vec<&ReviewItem> = req
            .reviews
            .iter()
            .filter(|r| r.target.target_type == t && r.target.id == id)
            .collect();
        let want = mine
            .iter()
            .filter(|r| r.verdict == Verdict::Approve)
            .find_map(|r| r.tier.clone())
            .unwrap_or_else(|| it.tier.clone());
        let existing = snap.reviews(t, id);
        let mut all: Vec<Rv<'_>> = existing.iter().map(Rv::from).collect();
        all.extend(mine.iter().map(|r| Rv {
            verdict: verdict_name(r.verdict),
            tier: r.tier.as_deref(),
            principal: &identity.principal,
            class: &identity.principal_class,
            tx: next_tx,
        }));
        let already = it.lifecycle == Lifecycle::Verified
            && (t == TargetType::Mention || tier_ok(pack, &it.tier, &want));
        let eval = if already {
            Eval {
                satisfied: true,
                blocked_by_reject: false,
                remaining: 0,
            }
        } else {
            evaluate(
                pack,
                t,
                &it,
                if t == TargetType::Mention { "" } else { &want },
                &all,
            )
        };
        let item_target = t == TargetType::Version || t == TargetType::Edge;
        if req.apply && item_target && !already {
            let rejects = mine.iter().any(|r| r.verdict == Verdict::Reject);
            let set = if eval.satisfied && it.lifecycle.can_transition_to(Lifecycle::Verified) {
                Some(InputStatePatchSet {
                    lifecycle: Some(Lifecycle::Verified),
                    tier: (want != it.tier).then(|| want.clone()),
                    ..InputStatePatchSet::default()
                })
            } else if rejects && it.lifecycle.can_transition_to(Lifecycle::Rejected) {
                Some(InputStatePatchSet {
                    lifecycle: Some(Lifecycle::Rejected),
                    ..InputStatePatchSet::default()
                })
            } else {
                None
            };
            if let Some(set) = set {
                batch.state_changes.push(InputStateChange {
                    target: TargetId { target_type: t, id },
                    set,
                    correction: None,
                    state_note: None,
                    expect_tx: Some(it.state_tx.get()),
                });
            }
        }
        targets.push((t, id, want, eval));
    }
    let mut op = GroupOp::new(batch, identity.clone());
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
        if let Some(h) = r.expect_state_hash {
            op = op.with_expect_state_hash(r.target.target_type, r.target.id, h);
        }
    }
    Ok(Plan { op, targets })
}

async fn grouped_reviews(
    st: &AppState,
    ctx: &DbCtx,
    req: ReviewsBody,
    key: Option<&str>,
) -> ApiResult<Reply> {
    let (head, _) = ctx.db.head().await.map_err(|e| ctx.err(e))?;
    let pack = ctx
        .db
        .store
        .read_pack(&head.pack)
        .await
        .map_err(|e| ctx.err(e))?;
    drop(head);
    let plan = {
        let state = ctx.db.head_state().await.map_err(|e| ctx.err(e))?;
        plan_reviews(&pack, state.snapshot(), &ctx.identity, &req, key).map_err(|e| ctx.err(e))?
    };
    let out = commit_op(st, ctx, plan.op, "reviews")
        .await
        .map_err(|e| ctx.err(locate_review(&req, e)))?;
    let state = ctx.db.head_state().await.map_err(|e| ctx.err(e))?;
    let snap = state.snapshot();
    let mut used = BTreeSet::new();
    let mut review_ids = Vec::with_capacity(req.reviews.len());
    for r in &req.reviews {
        let rows = snap.reviews(r.target.target_type, r.target.id);
        let found = rows.iter().find(|x| {
            x.tx == out.tx
                && x.principal == ctx.identity.principal
                && x.verdict == verdict_name(r.verdict)
                && !used.contains(&x.review_id)
        });
        if let Some(x) = found {
            used.insert(x.review_id);
            review_ids.push(x.review_id);
        }
    }
    let targets: Vec<ReviewTargetOutcome> = plan
        .targets
        .into_iter()
        .map(|(t, id, want, eval)| {
            let now = item(snap, t, id);
            let verified = now.as_ref().is_some_and(|i| {
                i.lifecycle == Lifecycle::Verified
                    && (t == TargetType::Mention || tier_ok(&pack, &i.tier, &want))
            });
            ReviewTargetOutcome {
                target_type: t,
                target_id: id,
                verified,
                remaining_approvals: if verified || eval.satisfied {
                    0
                } else {
                    eval.remaining.max(1)
                },
                blocked_by_reject: eval.blocked_by_reject,
            }
        })
        .collect();
    let rejected: Vec<Value> = targets
        .iter()
        .filter(|t| {
            item(snap, t.target_type, t.target_id)
                .is_some_and(|i| i.lifecycle == Lifecycle::Rejected)
        })
        .map(|t| json!({"type": t.target_type, "id": t.target_id}))
        .collect();
    let mut v = super::mutate::outcome_json(&out);
    if let Value::Object(o) = &mut v {
        o.insert("review_ids".to_owned(), json!(review_ids));
        o.insert("targets".to_owned(), json!(targets));
        o.insert("rejected".to_owned(), Value::Array(rejected));
    }
    Reply::json(StatusCode::OK, &v, Some(out.tx.get()))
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
    check_interactive_bytes(body.bytes().len()).map_err(|e| ctx.err(e))?;
    let header = header_key(body.headers()).map_err(|e| ctx.err(e))?;
    let req: EraseBody = body.parse().map_err(|e| ctx.err(e))?;
    if req.targets.len() > MAX_INTERACTIVE_ROWS {
        return Err(ctx.err(ApiError::invalid(format!(
            "the request exceeds the interactive limit of {MAX_INTERACTIVE_ROWS} rows"
        ))));
    }
    let key = resolve_key(header, req.idempotency_key.clone(), None).map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let c = ctx.db.committer().await.map_err(|e| ctx.err(e))?;
    let mut out = serde_json::Map::with_capacity(6);
    let tx = match key {
        None => {
            let targets: Vec<(TargetType, u64)> =
                req.targets.iter().map(|t| (t.target_type, t.id)).collect();
            let erase = || c.commit_erase_wal(&targets, &req.reason, req.immediate, &ctx.identity);
            let o = match Box::pin(erase()).await {
                Err(e) if needs_flush(&e) => {
                    ctx.db.flush_wal_now(&c).await.map_err(|e| ctx.err(e))?;
                    Box::pin(erase()).await
                }
                r => r,
            }
            .map_err(|e| ctx.err(e))?;
            ctx.db.note_wal_written();
            ctx.db.record_commit("erase", started);
            st.mark_dirty(&ctx.db.name);
            ctx.db.observe_tx(o.tx);
            out.insert("tx".to_owned(), json!(o.tx));
            out.insert("manifest_sha256".to_owned(), sha_hex(&o.manifest_sha256));
            out.insert("batch_id".to_owned(), json!(o.batch_id));
            out.insert("idempotent_replay".to_owned(), Value::Bool(false));
            o.tx
        }
        Some(k) => {
            let meta = BatchMetadata {
                batch_id: batch_id_for(&ctx.identity.principal, Some(&k))
                    .map_err(|e| ctx.err(e))?,
                producer: ctx.identity.principal.clone(),
                producer_version: None,
                note: None,
                created_by_principal: Some(ctx.identity.principal.clone()),
                created_by_class: Some(ctx.identity.principal_class.clone()),
                import: false,
            };
            let mut batch = StagedBatch::new(meta);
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
            let digest = request_digest("erase", &batch).map_err(|e| ctx.err(e))?;
            let op = GroupOp::new(batch, ctx.identity.clone()).with_request_digest(digest);
            let o = commit_op(&st, &ctx, op, "erase")
                .await
                .map_err(|e| ctx.err(e))?;
            out.insert("tx".to_owned(), json!(o.tx));
            out.insert("manifest_sha256".to_owned(), sha_hex(&o.manifest_sha256));
            out.insert("batch_id".to_owned(), json!(o.batch_id));
            out.insert(
                "idempotent_replay".to_owned(),
                Value::Bool(o.idempotent_replay),
            );
            o.tx
        }
    };
    if req.immediate && st.has_role(Role::Maintainer) {
        erasure_gc(&ctx, &c, &mut out).await;
    }
    Reply::json(StatusCode::OK, &out, Some(tx.get()))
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
