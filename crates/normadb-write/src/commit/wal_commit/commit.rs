use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::build::segment::load_wal_data;
use crate::build::{load_segment_data, AssignedIds, LoadScope, PackAnalyzers, SegmentData};
use normadb_pack::DomainPack;
use normadb_store::{layout, Manifest};
use normadb_types::{ErrorCode, NormaError, Result, Sha256, Tx};

use crate::commit::changelog::{
    derive_changes_from_wal, encode_change_rows, put_change_log_best_effort,
};
use crate::commit::committer::{Committer, State};
use crate::commit::group::{GroupCommitOutcome, GroupOp};
use crate::commit::idempotency::check_replay;

use super::planning::{group_conflict, AttemptEnd, WalInput, MAX_WAL_ATTEMPTS};
use super::state::{append_rows, batch_state_hashes, recover_assigned_wal};

impl Committer {
    /// The coalescing wait of the head the committer last committed on
    /// (`wal.group_coalesce_ms`).
    #[must_use]
    pub fn group_coalesce_ms(&self) -> u32 {
        self.coalesce_ms.load(Ordering::Relaxed)
    }

    /// Commits a group of operations as one write-ahead log commit (spec 03
    /// §7.3). Each operation gets its own result, in order: an operation
    /// that is already committed returns its original outcome with
    /// `idempotent_replay`; one that fails (a violation, a precondition, a
    /// conflict with an earlier operation of the group) fails alone, and
    /// the others still commit together.
    ///
    /// The fast path assumes the head is the commit this committer last
    /// made and creates `tx + 1` directly; a lost create re-plans the group
    /// on the new head.
    ///
    /// # Errors
    ///
    /// Per operation: its validation or precondition errors, `conflict`
    /// with rule [`crate::commit::GROUP_CONFLICT_RULE`] when it touches what an earlier
    /// operation of the group touches (retry it), `unavailable` with rule
    /// [`crate::commit::BACKPRESSURE_RULE`] when the write-ahead log is full,
    /// `not_committer` when fenced out, and store errors.
    pub async fn commit_wal_group(&self, ops: &[GroupOp]) -> Vec<Result<GroupCommitOutcome>> {
        let mut st = self.lock().await;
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
            match Box::pin(self.wal_replay(&mut st, op)).await {
                Ok(Some(o)) => results[i] = Some(Ok(o)),
                Ok(None) => pending.push(i),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        if !pending.is_empty() {
            let mut fast = true;
            let mut done = false;
            for _ in 0..MAX_WAL_ATTEMPTS {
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
                    Ok(AttemptEnd::Done(outs)) => {
                        for (i, r) in outs {
                            results[i] = Some(r);
                        }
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
                    results[i] = Some(Err(NormaError::new(
                        ErrorCode::Conflict,
                        "write-ahead log commit attempts exhausted",
                    )));
                }
            }
        }
        drop(st);
        results
            .into_iter()
            .map(|r| {
                r.unwrap_or_else(|| {
                    Err(NormaError::new(
                        ErrorCode::Unavailable,
                        "the operation was not processed",
                    ))
                })
            })
            .collect()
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

    async fn wal_head(&self, st: &mut State, fast: bool) -> Result<(Manifest, Sha256)> {
        if fast && !self.is_fenced() {
            if let (Some((tx, sha)), Some(c)) = (st.last_head, st.cached_snapshot.as_ref()) {
                if c.tx == tx && c.sha == sha {
                    let (m, h) = self.store().read_manifest_arc(tx).await?;
                    if h == sha {
                        return Ok(((*m).clone(), sha));
                    }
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
            let rows = derive_changes_from_wal(tx, data, &*snap, m.settings.changelog_uris);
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
