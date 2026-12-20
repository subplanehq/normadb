use std::collections::BTreeMap;

use crate::build::{CommitRequest, SegmentBuilder, StagedBatch};
use normadb_types::{ErrorCode, Identity, NormaError, Result};

use crate::commit::conflict::{check_conflicts, is_retryable_conflict};
use crate::commit::idempotency::record_digests;
use crate::commit::locate::name_new_targets;
use crate::commit::validate::ValidationMode;
use crate::commit::wal_commit::is_wal_flush_required;

use super::planning::{estimate_ids, CommitOutcome, StageOptions, MAX_BUILD_ATTEMPTS};
use super::replay::{cached_replay, AssignedSource};
use super::{Committer, FactCommit, MainSegment};

impl Committer {
    /// Commits a builder's request (spec 03 §7). A `batch_id` that is
    /// already committed (by this committer or, before a restart, by an
    /// earlier one) returns its original outcome without a new commit.
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, `conflict` (see
    /// [`is_retryable_conflict`]) when the request conflicts with the head,
    /// `invariant_violation` when validation fails, and store errors.
    pub async fn commit_request(&self, req: CommitRequest) -> Result<CommitOutcome> {
        Box::pin(self.commit_request_with(req, StageOptions::default())).await
    }

    async fn commit_request_with(
        &self,
        req: CommitRequest,
        opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let digest = opts.request_digest.as_ref();
        let mut st = self.state.lock().await;
        if let Some(o) = cached_replay(&mut st, req.batch_id.as_str(), digest)? {
            return Ok(o);
        }
        let (head, sha) = self.load_head(&mut st).await?;
        let source = AssignedSource::Request {
            assigned: &req.assigned,
            segment: &req.segment,
        };
        if let Some(o) = self
            .committed_outcome(&mut st, &req.batch_id, source, digest)
            .await?
        {
            return Ok(o);
        }
        self.check_pin(&head, opts.expected_head_tx).await?;
        let pack = self.store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(&mut st, &head, sha).await?;
        check_conflicts(&self.store, &req, &head, &*pre, &pack).await?;
        drop(pre);
        let mut extra_summary = BTreeMap::new();
        if !req.immediate_erasures.is_empty() {
            extra_summary.insert(
                "immediate_erasures".to_owned(),
                serde_json::json!(req
                    .immediate_erasures
                    .iter()
                    .map(
                        |(t, id)| serde_json::json!({"type": crate::commit::target_type_name(*t), "id": id})
                    )
                    .collect::<Vec<_>>()),
            );
        }
        record_digests(
            &mut extra_summary,
            digest.map(|d| (req.batch_id.as_str(), d)),
        );
        let mode = if req.import {
            ValidationMode::Import
        } else {
            ValidationMode::Full
        };
        let fc = FactCommit {
            kind: req.kind,
            batch_id: req.batch_id.as_str().to_owned(),
            batches: vec![req.batch_id.clone()],
            main: MainSegment::Built {
                entry: req.segment,
                lexical: req.lexical_stats_delta,
            },
            mode,
            reservation: Some(req.reservation),
            added_counts: req.added_counts,
            state_change_count: req.state_change_count,
            extra_summary,
            cause: "request",
            extra_changes: Vec::new(),
            run_triggers: true,
            wal: false,
        };
        let r = Box::pin(self.commit_facts(&mut st, &head, sha, fc))
            .await
            .map_err(|e| name_new_targets(e, &req.assigned))?;
        let key = req.batch_id.as_str().to_owned();
        let outcome = CommitOutcome {
            batch_id: req.batch_id,
            tx: r.manifest.tx,
            manifest_sha256: r.sha,
            kind: r.manifest.kind,
            idempotent_replay: false,
            assigned: req.assigned,
            triggered: r.triggered,
            segments: r.segments,
        };
        st.outcomes
            .insert(key, outcome.clone(), opts.request_digest);
        drop(st);
        Ok(outcome)
    }

    /// Reserves IDs, builds `batch` on the head and commits it, rebuilding
    /// on the new head after a retryable conflict (up to
    /// [`MAX_BUILD_ATTEMPTS`] times). Each attempt uses a fresh reservation;
    /// unused IDs of a failed attempt are lost, never reused. The build uses
    /// the committer's head snapshot, so no canonical table is scanned.
    ///
    /// A batch that is already committed (also before a restart) returns
    /// its original outcome, with the assigned IDs recovered from `batch`
    /// and the committed segment.
    ///
    /// # Errors
    ///
    /// The errors of [`reserve_ids`](Self::reserve_ids), of the build and of
    /// [`commit_request`](Self::commit_request); the last retryable
    /// `conflict` once [`MAX_BUILD_ATTEMPTS`] attempts are exhausted.
    pub async fn stage_build_and_commit(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
    ) -> Result<CommitOutcome> {
        Box::pin(self.stage_build_and_commit_with(batch, identity, StageOptions::default())).await
    }

    /// [`stage_build_and_commit`](Self::stage_build_and_commit) under
    /// `opts`: with `expected_head_tx`, every attempt builds on that head
    /// and the commit is refused once a commit after that head changed
    /// data, atomically with the commit (data-neutral commits on top, such
    /// as a `reserve` commit written for the build's own IDs, keep the pin);
    /// a `request_digest` is recorded with the batch, and a
    /// replay of an already committed batch whose recorded digest differs
    /// is refused.
    ///
    /// # Errors
    ///
    /// The errors of [`stage_build_and_commit`](Self::stage_build_and_commit);
    /// `conflict` with rule `expected_head_tx` when the head is not
    /// `expected_head_tx`, and with rule
    /// [`IDEMPOTENCY_MISMATCH_RULE`](crate::commit::IDEMPOTENCY_MISMATCH_RULE) when
    /// the batch was committed with another request digest.
    pub async fn stage_build_and_commit_with(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
        opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let digest = opts.request_digest.as_ref();
        {
            let mut st = self.state.lock().await;
            if let Some(o) = cached_replay(&mut st, batch.meta.batch_id.as_str(), digest)? {
                return Ok(o);
            }
            self.load_head(&mut st).await?;
            let source = AssignedSource::Batch(batch);
            if let Some(o) = self
                .committed_outcome(&mut st, &batch.meta.batch_id, source, digest)
                .await?
            {
                return Ok(o);
            }
            drop(st);
        }
        let mut last = None;
        for attempt in 0..MAX_BUILD_ATTEMPTS {
            let wal_head = {
                let mut st = self.state.lock().await;
                let (head, _) = self.load_head(&mut st).await?;
                drop(st);
                !head.wal.is_empty()
            };
            if wal_head {
                return self.stage_through_wal(batch, identity, opts).await;
            }
            let reservation = self
                .reserve_ids_pinned(estimate_ids(batch), opts.expected_head_tx)
                .await?;
            let (head, snapshot) = {
                let mut st = self.state.lock().await;
                let (head, sha) = self.load_head(&mut st).await?;
                let snap = self.head_snapshot(&mut st, &head, sha).await?;
                drop(st);
                (head, snap)
            };
            self.check_pin(&head, opts.expected_head_tx).await?;
            let target = head
                .tx
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
            let req = Box::pin(SegmentBuilder::new().build_batch_with_snapshot(
                &self.store,
                batch,
                head.tx,
                target,
                reservation,
                identity,
                &snapshot,
            ))
            .await?;
            drop(snapshot);
            match Box::pin(self.commit_request_with(req, opts)).await {
                Ok(o) => return Ok(o),
                Err(e) if is_wal_flush_required(&e) => {
                    return self.stage_through_wal(batch, identity, opts).await;
                }
                Err(e) if is_retryable_conflict(&e) => {
                    tracing::debug!(attempt, error = %e, "rebuilding after a conflict");
                    last = Some(e);
                }
                Err(e) => return Err(e),
            }
        }
        Err(last
            .unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "commit attempts exhausted")))
    }

    async fn stage_through_wal(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
        opts: StageOptions,
    ) -> Result<CommitOutcome> {
        let mut op = crate::commit::group::GroupOp::new(batch.clone(), identity.clone());
        op.expected_head_tx = opts.expected_head_tx;
        op.request_digest = opts.request_digest;
        let o = Box::pin(self.commit_wal_batch(op)).await?;
        Ok(CommitOutcome {
            batch_id: o.batch_id,
            tx: o.tx,
            manifest_sha256: o.manifest_sha256,
            kind: o.kind,
            idempotent_replay: o.idempotent_replay,
            assigned: o.assigned,
            triggered: o.triggered,
            segments: Vec::new(),
        })
    }
}
