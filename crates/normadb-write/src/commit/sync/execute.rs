use std::collections::BTreeSet;
use std::sync::Arc;

use crate::build::{AssignedIds, BatchMetadata, CompactSnapshot, SnapshotView, StagedBatch};
use normadb_pack::DomainPack;
use normadb_store::Manifest;
use normadb_types::{
    BatchId, ErrorCode, ErrorDetail, Identity, NormaError, Result, Sha256, TargetType,
};

use crate::commit::committer::{CommitOutcome, Committer, StageOptions, MAX_BUILD_ATTEMPTS};
use crate::commit::group::{GroupCommitOutcome, GroupCommitter, GroupOp, StateHash};
use crate::commit::wal_commit::{current_state_hash, WalInput, MAX_WAL_ATTEMPTS};

use super::plan::plan_sync_as;
use super::types::{
    digest_of, sync_batch_id, StateHashMap, SyncCounts, SyncOutcome, SyncPlan, SyncRequest,
};

/// Runs a sync through the group committer `group`, whose committer is
/// `committer`: plans it on the head, then submits the batch pinned to that
/// head (re-planned on a newer head unless `expected_head_tx` is set). An
/// empty plan commits nothing and returns the head; a `dry_run` plans,
/// validates and runs triggers on a discarded tentative state and reports
/// violations instead of failing. With an idempotency key the
/// [`sync_request_digest`](crate::commit::sync::sync_request_digest) is recorded with the batch.
///
/// # Errors
///
/// The errors of [`plan_sync_as`]; `invalid_request` when `group` serves
/// another committer; `conflict` with rule `expected_head_tx` when the head
/// is not `expected_head_tx`, and with rule
/// [`IDEMPOTENCY_MISMATCH_RULE`](crate::commit::IDEMPOTENCY_MISMATCH_RULE) when the
/// key was committed with another request; and the commit's own errors
/// (invariant or review violations, `unavailable`, store errors).
pub async fn execute_sync_wal(
    group: &GroupCommitter,
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncOutcome> {
    if !std::ptr::eq(Arc::as_ptr(group.committer()), committer) {
        return Err(NormaError::invalid_request(
            "the group committer serves another committer",
        ));
    }
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    if req.dry_run {
        return Box::pin(dry_run(committer, req, identity, batch_id)).await;
    }
    let digest = digest_of(req, identity)?;
    let replay = |batch_id: BatchId| async move {
        let meta = BatchMetadata::new(batch_id, identity.principal.clone());
        let mut op = GroupOp::new(StagedBatch::new(meta), identity.clone());
        op.request_digest = digest;
        let o = Box::pin(group.submit(op)).await?;
        Ok(SyncOutcome::committed(o, SyncCounts::default()))
    };
    if keyed_commit_exists(committer, req, &batch_id).await? {
        return Box::pin(replay(batch_id)).await;
    }
    let mut last = None;
    for _ in 0..MAX_WAL_ATTEMPTS {
        let head = Box::pin(head_of(committer)).await?;
        committer
            .check_pin(&head.manifest, req.expected_head_tx)
            .await?;
        let plan = plan_sync_as(&head.pack, &*head.snap, req, identity, batch_id.clone())?;
        if plan.is_empty {
            if keyed_commit_exists(committer, req, &batch_id).await? {
                drop(head);
                return Box::pin(replay(batch_id)).await;
            }
            return Ok(SyncOutcome::unchanged(&head, plan.counts));
        }
        let pinned = req.expected_head_tx.unwrap_or(head.manifest.tx);
        drop(head);
        let locator = plan.locator();
        let mut op = GroupOp::new(plan.batch, identity.clone()).with_expected_head_tx(pinned);
        op.request_digest = digest;
        match Box::pin(group.submit(op)).await {
            Ok(o) => return Ok(SyncOutcome::committed(o, plan.counts)),
            Err(e) if req.expected_head_tx.is_none() && is_head_moved(&e) => last = Some(e),
            Err(e) => return Err(locator.locate(e)),
        }
    }
    Err(last.unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "sync attempts exhausted")))
}

/// Runs a sync through the staged segment path
/// ([`Committer::stage_build_and_commit_with`]), for syncs above the
/// interactive limits: plans it on the head, then commits the batch pinned
/// to that head, atomically with the commit. When the head moved in
/// between, the sync fails with `conflict` if `expected_head_tx` is set and
/// is otherwise planned again on the new head, up to
/// [`MAX_BUILD_ATTEMPTS`] times. With an idempotency key the
/// [`sync_request_digest`](crate::commit::sync::sync_request_digest) is recorded with the batch.
///
/// # Errors
///
/// The errors of [`plan_sync_as`]; `conflict` with rule `expected_head_tx`
/// when the head is not `expected_head_tx` (or still moves after the last
/// attempt), and with rule
/// [`IDEMPOTENCY_MISMATCH_RULE`](crate::commit::IDEMPOTENCY_MISMATCH_RULE) when the
/// key was committed with another request; and the errors of
/// [`Committer::stage_build_and_commit_with`].
pub async fn execute_sync_bulk(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncOutcome> {
    Box::pin(execute_sync_bulk_with(committer, req, identity, |_| {
        std::future::ready(Ok(()))
    }))
    .await
}

#[doc(hidden)]
/// [`execute_sync_bulk`], awaiting `before_commit(attempt)` after each
/// attempt is planned and before its batch is committed; an error it
/// returns ends the sync.
///
/// # Errors
///
/// As [`execute_sync_bulk`], and the errors of `before_commit`.
pub async fn execute_sync_bulk_with<F, Fut>(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
    mut before_commit: F,
) -> Result<SyncOutcome>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    if req.dry_run {
        return Box::pin(dry_run(committer, req, identity, batch_id)).await;
    }
    let digest = digest_of(req, identity)?;
    let base = StageOptions {
        expected_head_tx: None,
        request_digest: digest,
    };
    let replay = |batch_id: BatchId| async move {
        let batch = StagedBatch::new(BatchMetadata::new(batch_id, identity.principal.clone()));
        let o = Box::pin(committer.stage_build_and_commit_with(&batch, identity, base)).await?;
        Ok(SyncOutcome::bulk(o, SyncCounts::default(), Vec::new()))
    };
    if keyed_commit_exists(committer, req, &batch_id).await? {
        return Box::pin(replay(batch_id)).await;
    }
    let mut last = None;
    for attempt in 0..MAX_BUILD_ATTEMPTS {
        let head = Box::pin(head_of(committer)).await?;
        committer
            .check_pin(&head.manifest, req.expected_head_tx)
            .await?;
        let plan = plan_sync_as(&head.pack, &*head.snap, req, identity, batch_id.clone())?;
        if plan.is_empty {
            if keyed_commit_exists(committer, req, &batch_id).await? {
                drop(head);
                return Box::pin(replay(batch_id)).await;
            }
            return Ok(SyncOutcome::unchanged(&head, plan.counts));
        }
        let opts = base.with_expected_head_tx(req.expected_head_tx.unwrap_or(head.manifest.tx));
        drop(head);
        before_commit(attempt).await?;
        match Box::pin(committer.stage_build_and_commit_with(&plan.batch, identity, opts)).await {
            Ok(o) if o.idempotent_replay => {
                return Ok(SyncOutcome::bulk(o, SyncCounts::default(), Vec::new()));
            }
            Ok(o) => {
                let snap = Box::pin(committer.snapshot()).await?;
                let hashes = state_hashes_of(&*snap, &o.assigned, &plan.batch);
                drop(snap);
                return Ok(SyncOutcome::bulk(o, plan.counts, hashes));
            }
            Err(e) if req.expected_head_tx.is_none() && is_head_moved(&e) => last = Some(e),
            Err(e) => return Err(plan.locator().locate(e)),
        }
    }
    Err(last.unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "sync attempts exhausted")))
}

impl SyncOutcome {
    fn dry(plan: &SyncPlan) -> Self {
        Self {
            tx: None,
            manifest_sha256: None,
            batch_id: Some(plan.batch.meta.batch_id.clone()),
            dry_run: true,
            idempotent_replay: false,
            counts: plan.counts,
            assigned: AssignedIds::default(),
            state_hashes: Vec::new(),
            triggered: 0,
            violations: Vec::new(),
        }
    }

    fn unchanged(head: &Head, counts: SyncCounts) -> Self {
        Self {
            tx: Some(head.manifest.tx),
            manifest_sha256: Some(head.sha),
            batch_id: None,
            dry_run: false,
            idempotent_replay: false,
            counts,
            assigned: AssignedIds::default(),
            state_hashes: Vec::new(),
            triggered: 0,
            violations: Vec::new(),
        }
    }

    fn committed(o: GroupCommitOutcome, counts: SyncCounts) -> Self {
        Self {
            tx: Some(o.tx),
            manifest_sha256: Some(o.manifest_sha256),
            batch_id: Some(o.batch_id),
            dry_run: false,
            idempotent_replay: o.idempotent_replay,
            counts,
            assigned: o.assigned,
            state_hashes: o.state_hashes,
            triggered: o.triggered,
            violations: Vec::new(),
        }
    }

    fn bulk(o: CommitOutcome, counts: SyncCounts, hashes: StateHashMap) -> Self {
        Self {
            tx: Some(o.tx),
            manifest_sha256: Some(o.manifest_sha256),
            batch_id: Some(o.batch_id),
            dry_run: false,
            idempotent_replay: o.idempotent_replay,
            counts,
            assigned: o.assigned,
            state_hashes: hashes,
            triggered: o.triggered,
            violations: Vec::new(),
        }
    }
}

struct Head {
    manifest: Arc<Manifest>,
    sha: Sha256,
    pack: DomainPack,
    snap: Arc<CompactSnapshot>,
}

async fn head_of(committer: &Committer) -> Result<Head> {
    let mut st = committer.lock().await;
    let (manifest, sha) = committer.load_head(&mut st).await?;
    let snap = committer.head_snapshot(&mut st, &manifest, sha).await?;
    drop(st);
    let pack = committer.store().read_pack(&manifest.pack).await?;
    Ok(Head {
        manifest,
        sha,
        pack,
        snap,
    })
}

/// Whether a keyed `req` already committed under `batch_id`. Checked
/// before planning and again when a plan is empty, because a concurrent
/// request with the same key may commit in between and leave nothing to do.
async fn keyed_commit_exists(
    committer: &Committer,
    req: &SyncRequest,
    batch_id: &BatchId,
) -> Result<bool> {
    if req.idempotency_key.is_none() {
        return Ok(false);
    }
    Box::pin(already_committed(committer, batch_id)).await
}

async fn already_committed(committer: &Committer, batch_id: &BatchId) -> Result<bool> {
    let mut st = committer.lock().await;
    committer.load_head(&mut st).await?;
    let prior = committer.prior_commit(&mut st, batch_id.as_str()).await?;
    drop(st);
    Ok(prior.is_some())
}

fn is_head_moved(e: &NormaError) -> bool {
    e.code() == ErrorCode::Conflict
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some("expected_head_tx"))
}

fn state_hashes_of(
    snap: &dyn SnapshotView,
    assigned: &AssignedIds,
    batch: &StagedBatch,
) -> StateHashMap {
    let mut targets: BTreeSet<(TargetType, u64)> = BTreeSet::new();
    targets.extend(
        assigned
            .versions
            .values()
            .map(|v| (TargetType::Version, v.get())),
    );
    targets.extend(assigned.edges.values().map(|e| (TargetType::Edge, e.get())));
    targets.extend(
        batch
            .state_changes
            .iter()
            .map(|c| (c.target.target_type, c.target.id)),
    );
    targets
        .into_iter()
        .filter_map(|(target_type, target_id)| {
            current_state_hash(snap, target_type, target_id).map(|state_hash| StateHash {
                target_type,
                target_id,
                state_hash,
            })
        })
        .collect()
}

/// Plans and checks the sync as a group of one operation that is never
/// published, so it reports what committing it would.
async fn dry_run(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
    batch_id: BatchId,
) -> Result<SyncOutcome> {
    let mut st = committer.lock().await;
    let (head, sha) = committer.load_head(&mut st).await?;
    let pack = committer.store().read_pack(&head.pack).await?;
    let mut group = committer.open_group(&mut st, &head, sha, &pack).await?;
    drop(st);
    committer.check_pin(&head, req.expected_head_tx).await?;
    let plan = plan_sync_as(&pack, &*group.pre, req, identity, batch_id)?;
    let mut out = SyncOutcome::dry(&plan);
    if plan.is_empty {
        return Ok(out);
    }
    let locator = plan.locator();
    let op = GroupOp::new(plan.batch, identity.clone());
    let planned = group
        .plan(0, &WalInput::Staged(&op))
        .map_err(|e| locator.locate(e))?;
    out.assigned = planned.admitted.assigned.clone();
    match group.accept(planned).await {
        Ok(a) => out.triggered = a.triggered,
        Err(e) => out.violations = violations_of(e)?,
    }
    Ok(out)
}

fn violations_of(e: NormaError) -> Result<Vec<ErrorDetail>> {
    match e.code() {
        ErrorCode::InvariantViolation | ErrorCode::ReviewRequired | ErrorCode::TriggerTooLarge => {
            let mut details = e.details().to_vec();
            if details.is_empty() {
                details.push(ErrorDetail::new(e.message()));
            }
            Ok(details)
        }
        ErrorCode::InvalidRequest
        | ErrorCode::Unauthenticated
        | ErrorCode::Forbidden
        | ErrorCode::NotFound
        | ErrorCode::Conflict
        | ErrorCode::PackChangeForbidden
        | ErrorCode::ReplayUnavailable
        | ErrorCode::ReconstructionLimit
        | ErrorCode::NotCommitter
        | ErrorCode::Unavailable
        | ErrorCode::Corrupt => Err(e),
    }
}
