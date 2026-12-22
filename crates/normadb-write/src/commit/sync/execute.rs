use std::collections::BTreeSet;
use std::sync::Arc;

use crate::build::{
    plan_batch, AssignedIds, BatchMetadata, CompactSnapshot, IdRange, IdReservation,
    ReservationRequest, SegmentData, SnapshotView, StagedBatch,
};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, Manifest, NextIds};
use normadb_types::{
    BatchId, ErrorCode, ErrorDetail, Identity, NormaError, Result, SegmentId, Sha256, TargetType,
    VersionId,
};

use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::committer::{
    estimate_ids, head_adjacency, head_attrs, CommitOutcome, Committer, StageOptions,
    MAX_BUILD_ATTEMPTS,
};
use crate::commit::context::{load_older_texts, policy_of, Adjacency, AdjacencySpec};
use crate::commit::group::{GroupCommitOutcome, GroupCommitter, GroupOp, StateHash};
use crate::commit::triggers::run_triggers;
use crate::commit::validate::{validate, ValidationInput, ValidationMode};
use crate::commit::wal_commit::{current_state_hash, MAX_WAL_ATTEMPTS};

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
    pack: Arc<DomainPack>,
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

async fn dry_run(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
    batch_id: BatchId,
) -> Result<SyncOutcome> {
    let (head, pack, snap, adj, attrs, floor) = {
        let mut st = committer.lock().await;
        let (head, sha) = committer.load_head(&mut st).await?;
        let snap = committer.head_snapshot(&mut st, &head, sha).await?;
        let pack = committer.store().read_pack(&head.pack).await?;
        let adj = head_adjacency(&mut st, &snap, &AdjacencySpec::from_pack(&pack));
        let attrs = head_attrs(&mut st, &snap, &AttrIndexSpec::from_pack(&pack));
        let floor = st.wal_floor;
        drop(st);
        (head, pack, snap, adj, attrs, floor)
    };
    committer.check_pin(&head, req.expected_head_tx).await?;
    let plan = plan_sync_as(&pack, &*snap, req, identity, batch_id)?;
    let mut out = SyncOutcome::dry(&plan);
    if plan.is_empty {
        return Ok(out);
    }
    let probe = Probe {
        store: committer.store(),
        wal_id: SegmentId::try_new(head.next.segment_id.max(floor))?,
        head: &head,
        pack: &pack,
        snap: &snap,
        adj: &adj,
        attrs: &attrs,
    };
    let (assigned, triggered, violations) = Box::pin(probe.evaluate(&plan.batch, identity)).await?;
    out.assigned = assigned;
    out.triggered = triggered;
    out.violations = violations;
    Ok(out)
}

struct Probe<'a> {
    store: &'a DatabaseStore,
    wal_id: SegmentId,
    head: &'a Manifest,
    pack: &'a DomainPack,
    snap: &'a CompactSnapshot,
    adj: &'a Adjacency,
    attrs: &'a AttrIndex,
}

impl Probe<'_> {
    async fn evaluate(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
    ) -> Result<(AssignedIds, u64, Vec<ErrorDetail>)> {
        let (head, pack) = (self.head, self.pack);
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let wal_id = self.wal_id;
        let mut tent = CompactSnapshot::clone(self.snap);
        tent.set_supersession_policy(policy_of(pack));
        tent.advance_as_of(tx)?;
        let reservation = reservation_for(&head.next, &estimate_ids(batch), wal_id)?;
        let planned = plan_batch(batch, pack, &tent, tx, reservation, identity)?;
        let data = planned.data;
        let spans = foreign_spans(&data);
        let older = load_older_texts(self.store, &tent, &head.segments, &head.wal, &spans).await?;
        let existing = crate::commit::context::load_existing_passages(
            self.store,
            &head.segments,
            &head.wal,
            None,
            &data,
        )
        .await?;
        let mut post = tent.clone();
        post.apply_segment_data(wal_id, &data);
        let adj = self.adj.advanced(&tent, &post, &[&data]);
        let attrs = self.attrs.advanced(&tent, &post, &[&data]);
        let checked = validate(&ValidationInput {
            pack,
            pre: &tent,
            post: &post,
            adj: &adj,
            pre_attrs: self.attrs,
            attrs: &attrs,
            data: &data,
            tx,
            head_next: &head.next,
            reservation: None,
            segment_id: wal_id,
            older_texts: &older,
            existing: &existing,
            mode: ValidationMode::Full,
        });
        let (triggered, violations) = match checked {
            Ok(()) => match run_triggers(
                pack,
                &tent,
                &post,
                &adj,
                &data,
                tx,
                batch.meta.batch_id.as_str(),
            ) {
                Ok(t) => (t.triggered_count(), Vec::new()),
                Err(e) => (0, violations_of(e)?),
            },
            Err(e) => (0, violations_of(e)?),
        };
        Ok((planned.assigned, triggered, violations))
    }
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

fn reservation_for(
    next: &NextIds,
    est: &ReservationRequest,
    wal_id: SegmentId,
) -> Result<IdReservation> {
    let range = |start: u64, n: u64| -> Result<IdRange> {
        let end = start
            .checked_add(n)
            .ok_or_else(|| NormaError::invalid_request("ID mark overflow"))?;
        Ok(IdRange { start, end })
    };
    Ok(IdReservation {
        node_id: range(u64::from(next.node_id), est.node_id)?,
        version_id: range(next.version_id, est.version_id)?,
        edge_id: range(next.edge_id, est.edge_id)?,
        mention_id: range(next.mention_id, est.mention_id)?,
        review_id: range(next.review_id, est.review_id)?,
        acl_set_id: range(u64::from(next.acl_set_id), est.acl_set_id)?,
        segment_id: range(wal_id.get(), 1)?,
    })
}

fn foreign_spans(data: &SegmentData) -> BTreeSet<VersionId> {
    let own: BTreeSet<VersionId> = data.versions.iter().map(|v| v.version_id).collect();
    let mut spans: BTreeSet<VersionId> = BTreeSet::new();
    for v in &data.versions {
        spans.extend(v.evidence.iter().map(|s| s.version_id));
    }
    for e in &data.edges {
        spans.extend(
            e.evidence
                .iter()
                .chain(e.target_span.iter())
                .map(|s| s.version_id),
        );
    }
    spans.extend(data.mentions.iter().map(|m| m.span.version_id));
    spans.retain(|v| !own.contains(v));
    spans
}
