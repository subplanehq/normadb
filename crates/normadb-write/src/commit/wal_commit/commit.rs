use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::build::segment::load_wal_data;
use crate::build::{load_segment_data, AssignedIds, LoadScope, PackAnalyzers, SegmentData};
use normadb_pack::DomainPack;
use normadb_store::{layout, Head};
use normadb_types::{ErrorCode, NormaError, Result, Tx};

use crate::commit::changelog::{
    derive_changes_from_wal, encode_change_rows, put_change_log_best_effort, put_view_bytes,
};
use crate::commit::committer::{Committer, State};
use crate::commit::conflict::stale_base;
use crate::commit::group::{GroupCommitOutcome, GroupOp};
use crate::commit::idempotency::check_replay;
use crate::commit::reviews::{decide, recorded_ids, ReviewMode, ReviewsOutcome};

use super::planning::{group_conflict, AttemptEnd, WalInput, MAX_WAL_ATTEMPTS};
use super::state::{append_rows, batch_state_hashes, recover_assigned_wal};

/// A write-ahead log commit whose manifest is published, though its
/// directory entry may not be durable yet, with the records derived from
/// it that are written once it is (`change_log`: unless it was written
/// before the manifest).
pub(crate) struct Published {
    pub(super) tx: Tx,
    pub(super) view: Option<bytes::Bytes>,
    pub(super) change_log: Option<bytes::Bytes>,
}

impl Committer {
    /// The coalescing wait of the head the committer last committed on
    /// (`wal.group_coalesce_ms`).
    #[must_use]
    pub fn group_coalesce_ms(&self) -> u32 {
        self.coalesce_ms.load(Ordering::Relaxed)
    }

    /// Commits a group of operations as one write-ahead log commit (spec 03
    /// §7.3) and returns once every successful outcome is durable. Each
    /// operation gets its own result, in order: an operation
    /// that is already committed returns its original outcome with
    /// `idempotent_replay`; one that fails (a violation, a precondition, a
    /// conflict with an earlier operation of the group) fails alone, and
    /// the others still commit together.
    ///
    /// The fast path assumes the head is the commit this committer last
    /// made and creates `tx + 1` directly; a lost create re-plans on the new
    /// head the operations it does not already hold (an earlier create of
    /// theirs may have landed late).
    ///
    /// # Errors
    ///
    /// Per operation: its validation or precondition errors, `conflict`
    /// with rule [`crate::commit::GROUP_CONFLICT_RULE`] when it touches what an earlier
    /// operation of the group touches (retry it) or with rule `stale_base`
    /// when other writers won every attempt, `unavailable` with rule
    /// [`crate::commit::BACKPRESSURE_RULE`] when the write-ahead log is full,
    /// `not_committer` when fenced out, and store errors, among them
    /// `unavailable` when the commit could not be made durable (it may
    /// still be committed).
    pub async fn commit_wal_group(&self, ops: &[GroupOp]) -> Vec<Result<GroupCommitOutcome>> {
        let (mut results, published) = Box::pin(self.publish_wal_group(ops)).await;
        self.acknowledge(&mut results, published).await;
        results
    }

    /// Commits a group as [`commit_wal_group`](Self::commit_wal_group)
    /// does, but returns as soon as the manifest is published and the
    /// commit lock is released, so the next group can be planned and
    /// written while this one's last directory sync runs. Its outcomes
    /// must pass through [`acknowledge`](Self::acknowledge) before any
    /// caller sees them.
    pub(crate) async fn publish_wal_group(
        &self,
        ops: &[GroupOp],
    ) -> (Vec<Result<GroupCommitOutcome>>, Option<Published>) {
        let mut st = self.lock().await;
        let mut published = None;
        let inputs: Vec<WalInput<'_>> = ops.iter().map(WalInput::Staged).collect();
        let mut results: Vec<Option<Result<GroupCommitOutcome>>> =
            (0..ops.len()).map(|_| None).collect();
        let mut pending = Vec::with_capacity(ops.len());
        let mut seen = BTreeSet::new();
        for (i, op) in ops.iter().enumerate() {
            if !seen.insert(op.batch_id().as_str()) {
                results[i] = Some(Err(group_conflict(format!(
                    "batch {} appears twice in its group",
                    op.batch_id()
                ))));
                continue;
            }
            pending.push(i);
        }
        if !pending.is_empty() {
            let mut fast = true;
            let mut done = false;
            for _ in 0..MAX_WAL_ATTEMPTS {
                let mut uncommitted = Vec::with_capacity(pending.len());
                for i in pending {
                    match Box::pin(self.wal_replay(&mut st, &ops[i])).await {
                        Ok(Some(o)) => {
                            results[i] = Some(Box::pin(self.replayed(&mut st, &ops[i], o)).await);
                        }
                        Ok(None) => uncommitted.push(i),
                        Err(e) => results[i] = Some(Err(e)),
                    }
                }
                pending = uncommitted;
                if pending.is_empty() {
                    break;
                }
                let head = match self.wal_head(&mut st, fast).await {
                    Ok(h) => h,
                    Err(e) => {
                        for &i in &pending {
                            results[i] = Some(Err(e.clone()));
                        }
                        done = true;
                        break;
                    }
                };
                fast = false;
                match Box::pin(self.wal_attempt(&mut st, &head.0, head.1, &inputs, &pending)).await
                {
                    Ok(AttemptEnd::Done { outs, published: p }) => {
                        for (i, r) in outs {
                            results[i] = Some(r);
                        }
                        published = p;
                        done = true;
                        break;
                    }
                    Ok(AttemptEnd::Retry { .. }) => {}
                    Err(e) => {
                        for &i in &pending {
                            results[i] = Some(Err(e.clone()));
                        }
                        done = true;
                        break;
                    }
                }
            }
            if !done {
                for &i in &pending {
                    results[i] = Some(Err(stale_base("write-ahead log commit attempts exhausted")));
                }
            }
        }
        drop(st);
        let results = results
            .into_iter()
            .map(|r| {
                r.unwrap_or_else(|| {
                    Err(NormaError::new(
                        ErrorCode::Unavailable,
                        "the operation was not processed",
                    ))
                })
            })
            .collect();
        (results, published)
    }

    /// Waits until every successful outcome of `results` is durable: the
    /// published commit, and the earlier commit an idempotent replay names.
    /// One shared directory sync covers both, since a commit is published
    /// only after its predecessor is durable. Then writes the published
    /// commit's head hint, change log and view. When the sync fails, every
    /// successful outcome becomes that `unavailable` error: the commit is
    /// not acknowledged, though it may survive.
    pub(crate) async fn acknowledge(
        &self,
        results: &mut [Result<GroupCommitOutcome>],
        published: Option<Published>,
    ) {
        if published.is_none() && !results.iter().any(Result::is_ok) {
            return;
        }
        if let Err(e) = self.make_durable(published).await {
            for r in results.iter_mut().filter(|r| r.is_ok()) {
                *r = Err(e.clone());
            }
        }
    }

    pub(super) async fn make_durable(&self, published: Option<Published>) -> Result<()> {
        let store = &**self.store();
        let Some(p) = published else {
            return store.client().sync_published().await;
        };
        store.sync_published(p.tx).await?;
        let tx = p.tx;
        let change_log = async {
            if let Some(bytes) = p.change_log {
                if let Err(e) = put_change_log_best_effort(store, tx, bytes).await {
                    tracing::warn!(tx = %tx, error = %e, "change log write failed (recoverable from the WAL)");
                }
            }
        };
        let view = async {
            match p.view {
                Some(bytes) => {
                    if let Err(e) = put_view_bytes(store, tx, bytes).await {
                        tracing::warn!(tx = %tx, error = %e, "view write failed (commit is durable)");
                    }
                }
                None => tracing::warn!(tx = %tx, "view not encoded (commit is durable)"),
            }
        };
        futures::join!(change_log, view);
        Ok(())
    }

    /// Commits a staged batch through the write-ahead log alone.
    ///
    /// # Errors
    ///
    /// The errors of [`commit_wal_group`](Self::commit_wal_group).
    pub async fn commit_wal_batch(&self, op: GroupOp) -> Result<GroupCommitOutcome> {
        let mut out = Box::pin(self.commit_wal_group(std::slice::from_ref(&op))).await;
        out.pop()
            .unwrap_or_else(|| Err(NormaError::new(ErrorCode::Unavailable, "no outcome")))
    }

    async fn wal_head(&self, st: &mut State, fast: bool) -> Result<Head> {
        if fast && !self.is_fenced() {
            if let (Some(last), Some(c), Some(known)) = (
                st.last_head,
                st.cached_snapshot.as_ref(),
                self.store().known_head(),
            ) {
                if (c.tx, c.sha) == last && (known.0.tx, known.1) == last {
                    return Ok(known);
                }
            }
        }
        self.load_head(st).await
    }

    pub(super) fn analyzers_for(st: &mut State, pack: &DomainPack) -> Result<Arc<PackAnalyzers>> {
        let hash = pack.hash();
        if let Some((h, a)) = &st.analyzers {
            if *h == hash {
                return Ok(Arc::clone(a));
            }
        }
        let a = Arc::new(PackAnalyzers::compile(pack)?);
        st.analyzers = Some((hash, Arc::clone(&a)));
        Ok(a)
    }

    /// `o`, the outcome a replay of `op` found, with the targets of a
    /// review request as they are at the head.
    async fn replayed(
        &self,
        st: &mut State,
        op: &GroupOp,
        mut o: GroupCommitOutcome,
    ) -> Result<GroupCommitOutcome> {
        if op.reviews.is_some() {
            let (head, sha) = self.load_head(st).await?;
            let pack = self.store().read_pack(&head.pack).await?;
            let snap = self.head_snapshot(st, &head, sha).await?;
            let next = head
                .tx
                .checked_next()
                .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
            let d = decide(&pack, &*snap, op, next, ReviewMode::Record)?;
            o.reviews = Some(ReviewsOutcome {
                review_ids: recorded_ids(&*snap, op, o.tx),
                targets: d.targets,
                rejected: d.rejected,
            });
        }
        Ok(o)
    }

    /// The original outcome of an already committed batch, if it is.
    async fn wal_replay(&self, st: &mut State, op: &GroupOp) -> Result<Option<GroupCommitOutcome>> {
        let bid = op.batch_id();
        let given = op.request_digest.as_ref();
        if let Some((mut o, recorded)) = st.wal_outcomes.get(bid.as_str()) {
            check_replay(bid.as_str(), recorded.as_ref(), given)?;
            o.idempotent_replay = true;
            return Ok(Some(o));
        }
        if st.last_head.is_none() {
            self.load_head(st).await?;
        }
        let Some(p) = self.prior_commit(st, bid.as_str()).await? else {
            return Ok(None);
        };
        let recorded = p.request_digest;
        check_replay(bid.as_str(), recorded.as_ref(), given)?;
        let store = &**self.store();
        let (assigned, state_hashes, wal_id) = match &p.wal {
            Some(w) => {
                let data = load_wal_data(store, w).await?;
                self.recover_change_log(st, p.tx, &data).await;
                (
                    recover_assigned_wal(&op.batch, &data),
                    batch_state_hashes(&data, bid.as_str()),
                    Some(w.id),
                )
            }
            None => {
                let mut hashes = Vec::new();
                let mut assigned = AssignedIds::default();
                if let Some(main) = p.segments.first() {
                    assigned =
                        crate::commit::committer::recover_assigned(store, &op.batch, main).await;
                    let mut all = SegmentData::default();
                    for s in &p.segments {
                        append_rows(
                            &mut all,
                            load_segment_data(store, s, LoadScope::Metadata).await?,
                        );
                    }
                    all.version_state.sort_by_key(|s| (s.version_id, s.tx));
                    all.edge_state.sort_by_key(|s| (s.edge_id, s.tx));
                    hashes = batch_state_hashes(&all, bid.as_str());
                }
                (assigned, hashes, None)
            }
        };
        let triggered = match &p.wal {
            Some(_) => p.triggered_by_batch.get(bid.as_str()).copied().unwrap_or(0),
            None => p.triggered,
        };
        let o = GroupCommitOutcome {
            batch_id: bid.clone(),
            tx: p.tx,
            manifest_sha256: p.sha,
            kind: p.kind,
            idempotent_replay: true,
            assigned,
            state_hashes,
            triggered,
            wal_id,
            reviews: None,
        };
        st.wal_outcomes
            .insert(bid.as_str().to_owned(), o.clone(), recorded);
        Ok(Some(o))
    }

    /// Writes the change log of the WAL commit `tx` when it is missing
    /// (lost between the manifest create and the change-log write),
    /// derived from the entry's rows. Best effort.
    async fn recover_change_log(&self, st: &mut State, tx: Tx, data: &SegmentData) {
        let store = &**self.store();
        let path = layout::change_path(tx);
        match store.client().get_opt(&path).await {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(tx = %tx, error = %e, "change log not checked");
                return;
            }
        }
        let recovered: Result<()> = async {
            let (m, _) = store.read_manifest_arc(tx).await?;
            let (head, sha) = self.load_head(st).await?;
            let snap = self.head_snapshot(st, &head, sha).await?;
            let rows = derive_changes_from_wal(&m, data, &*snap);
            let bytes = encode_change_rows(m.db_id, &rows)?;
            put_change_log_best_effort(store, tx, bytes).await
        }
        .await;
        match recovered {
            Ok(()) => tracing::info!(tx = %tx, "change log recovered from the write-ahead log"),
            Err(e) => tracing::warn!(tx = %tx, error = %e, "change log not recovered"),
        }
    }
}
