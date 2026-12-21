use std::collections::BTreeMap;

use crate::build::{
    load_segment_data, segment::load_wal_data, AssignedIds, LoadScope, SegmentData, StagedBatch,
};
use bytes::Bytes;
use normadb_store::{is_missing_object, layout, DatabaseStore, SegmentEntry};
use normadb_types::{BatchId, CommitKind, NormaError, Result, Sha256, Tx};

use crate::commit::idempotency::check_replay;

use super::planning::CommitOutcome;
use super::{
    BatchHistory, BatchIndexCheckpoint, BatchShard, BatchShardIndex, Committer, PriorCommit, State,
    BATCH_INDEX_CHECKPOINT_EVERY, BATCH_INDEX_FORMAT, BATCH_SHARD_FORMAT,
};

impl Committer {
    /// The commit of `batch_id` in the manifest log up to the current head,
    /// if any. The index starts from the verified checkpoint, catches up
    /// with the commits since the last look and is checkpointed again
    /// after its first catch-up and every
    /// [`BATCH_INDEX_CHECKPOINT_EVERY`] newly indexed commits.
    pub(crate) async fn prior_commit(
        &self,
        st: &mut State,
        batch_id: &str,
    ) -> Result<Option<PriorCommit>> {
        let (head_tx, _) = match st.last_head {
            Some(h) => h,
            None => {
                let (m, sha) = self.store.read_head(None).await?;
                (m.tx, sha)
            }
        };
        self.catch_up_batches(&mut st.history, head_tx).await?;
        let h = &st.history;
        if h.scanned > h.saved
            && (h.saved == 0 || h.scanned - h.saved >= BATCH_INDEX_CHECKPOINT_EVERY)
        {
            self.save_batch_index(&mut st.history).await;
        }
        let Some(tx) = st.history.batches.get(batch_id).copied() else {
            return Ok(None);
        };
        let (m, sha) = self.store.read_manifest_arc(tx).await?;
        if !m.batches.iter().any(|b| b.as_str() == batch_id) {
            return Err(NormaError::corrupt(format!(
                "the batch index places {batch_id} at tx {tx}, whose manifest does not list it"
            )));
        }
        Ok(Some(crate::commit::wal_commit::prior_from_manifest(
            &m, sha, batch_id,
        )))
    }

    /// Indexes the manifest log up to `head_tx`: from the checkpoint on the
    /// first call when it verifies, then from where the last call stopped.
    /// `scanned` and `loaded` move only past what was read, so a call that
    /// fails or is dropped leaves no commit out. Manifests are read from
    /// their roots alone, which outlive their segment lists.
    pub(super) async fn catch_up_batches(&self, h: &mut BatchHistory, head_tx: Tx) -> Result<()> {
        let store = &*self.store;
        if !h.loaded {
            if let Some((scanned, shards, batches)) = self.load_batch_shards(head_tx).await? {
                h.scanned = scanned;
                h.saved = scanned;
                h.shards = shards;
                h.batches = batches;
            } else if let Some(cp) = self.load_batch_index(head_tx).await? {
                h.scanned = cp.scanned;
                h.batches = cp.batches;
                h.dirty = h.batches.keys().map(|b| layout::batch_shard(b)).collect();
            }
            h.loaded = true;
        }
        while h.scanned < head_tx.get() {
            let tx = Tx::try_new(h.scanned + 1)?;
            h.reads += 1;
            match store.read_manifest_header(tx).await {
                Ok((m, _))
                    if matches!(
                        m.kind,
                        CommitKind::Ingest
                            | CommitKind::State
                            | CommitKind::Erase
                            | CommitKind::Rollback
                    ) =>
                {
                    for b in &m.batches {
                        if !h.batches.contains_key(b.as_str()) {
                            h.batches.insert(b.as_str().to_owned(), tx);
                            h.dirty.insert(layout::batch_shard(b.as_str()));
                        }
                    }
                }
                Ok(_) => {}
                Err(e) if is_missing_object(&e) => {}
                Err(e) => return Err(e),
            }
            h.scanned = tx.get();
        }
        tracing::debug!(
            scanned = h.scanned,
            reads = h.reads,
            "batch index caught up"
        );
        Ok(())
    }

    /// The sharded checkpoint of the batch index (its `scanned`, shards and
    /// entries), when its root is readable and verifies against the log at
    /// or below `head_tx` and every shard it lists has the hash it records.
    /// A shard may hold entries above `scanned` (written before a root that
    /// was never written): they are true, since manifests never change.
    async fn load_batch_shards(
        &self,
        head_tx: Tx,
    ) -> Result<Option<(u64, BTreeMap<String, Sha256>, BTreeMap<String, Tx>)>> {
        let root = layout::batch_shard_path(layout::BATCH_SHARD_INDEX)?;
        let Some(bytes) = self.store.client().get_opt(&root).await? else {
            return Ok(None);
        };
        let ix: BatchShardIndex = match serde_json::from_slice(&bytes) {
            Ok(ix) => ix,
            Err(e) => {
                tracing::warn!(error = %e, "ignoring an unreadable batch index root");
                return Ok(None);
            }
        };
        if ix.format != BATCH_SHARD_FORMAT || ix.scanned > head_tx.get() {
            return Ok(None);
        }
        let Some(tx) = Tx::new(ix.scanned) else {
            return Ok(None);
        };
        match self.store.read_manifest_header(tx).await {
            Ok((_, sha)) if sha == ix.sha256 => {}
            Ok(_) => return Ok(None),
            Err(e) if is_missing_object(&e) => return Ok(None),
            Err(e) => return Err(e),
        }
        let mut batches = BTreeMap::new();
        for (shard, sha256) in &ix.shards {
            let path = layout::batch_shard_path(shard)?;
            let bytes = self.store.client().get_opt(&path).await?;
            let s = bytes
                .filter(|b| Sha256::digest(b) == *sha256)
                .and_then(|b| serde_json::from_slice::<BatchShard>(&b).ok());
            let Some(s) = s else {
                tracing::warn!(shard = %shard, "ignoring a batch index with a missing or stale shard");
                return Ok(None);
            };
            batches.extend(s.batches);
        }
        Ok(Some((ix.scanned, ix.shards, batches)))
    }

    /// The legacy checkpoint `_batches.json`, when it is readable and
    /// verifies against the log at or below `head_tx`.
    async fn load_batch_index(&self, head_tx: Tx) -> Result<Option<BatchIndexCheckpoint>> {
        let Some(bytes) = self.store.client().get_opt(layout::BATCH_INDEX).await? else {
            return Ok(None);
        };
        let cp: BatchIndexCheckpoint = match serde_json::from_slice(&bytes) {
            Ok(cp) => cp,
            Err(e) => {
                tracing::warn!(error = %e, "ignoring an unreadable batch index checkpoint");
                return Ok(None);
            }
        };
        if cp.format != BATCH_INDEX_FORMAT || cp.scanned > head_tx.get() {
            return Ok(None);
        }
        let Some(tx) = Tx::new(cp.scanned) else {
            return Ok(None);
        };
        match self.store.read_manifest_header(tx).await {
            Ok((_, sha)) if sha == cp.sha256 => Ok(Some(cp)),
            Ok(_) => Ok(None),
            Err(e) if is_missing_object(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Writes the checkpoint of `h`, best-effort: a failure only costs a
    /// later committer more reads. Only the shards that gained entries since
    /// the last checkpoint are rewritten, then the root with every shard's
    /// hash: nothing is synced, since a reader drops a checkpoint whose
    /// shards do not match their hashes.
    pub(super) async fn save_batch_index(&self, h: &mut BatchHistory) {
        let Some(tx) = Tx::new(h.scanned) else {
            return;
        };
        let mut shards = h.shards.clone();
        let written: Result<()> = async {
            let (_, sha256) = self.store.read_manifest_header(tx).await?;
            let mut by_shard: BTreeMap<String, BTreeMap<String, Tx>> = h
                .dirty
                .iter()
                .map(|s| (s.clone(), BTreeMap::new()))
                .collect();
            for (b, t) in &h.batches {
                if let Some(m) = by_shard.get_mut(&layout::batch_shard(b)) {
                    m.insert(b.clone(), *t);
                }
            }
            for (shard, batches) in by_shard {
                let record = BatchShard {
                    format: BATCH_SHARD_FORMAT,
                    shard,
                    batches,
                };
                let bytes = serde_json::to_vec(&record).map_err(|e| {
                    NormaError::invalid_request(format!("encoding a batch index shard: {e}"))
                })?;
                shards.insert(record.shard.clone(), Sha256::digest(&bytes));
                self.store
                    .client()
                    .put_overwrite_best_effort(
                        &layout::batch_shard_path(&record.shard)?,
                        Bytes::from(bytes),
                    )
                    .await?;
            }
            let root = BatchShardIndex {
                format: BATCH_SHARD_FORMAT,
                scanned: h.scanned,
                sha256,
                shards: shards.clone(),
            };
            let bytes = serde_json::to_vec(&root).map_err(|e| {
                NormaError::invalid_request(format!("encoding the batch index root: {e}"))
            })?;
            self.store
                .client()
                .put_overwrite_best_effort(
                    &layout::batch_shard_path(layout::BATCH_SHARD_INDEX)?,
                    Bytes::from(bytes),
                )
                .await
        }
        .await;
        match written {
            Ok(()) => {
                h.saved = h.scanned;
                h.dirty.clear();
                h.shards = shards;
            }
            Err(e) => tracing::warn!(error = %e, "batch index checkpoint not written"),
        }
    }

    /// The outcome of a batch that is already committed, if it is: from
    /// this committer's own record, or reconstructed from the manifest log.
    /// The assigned IDs are recovered from `source` and the committed main
    /// segment.
    pub(super) async fn committed_outcome(
        &self,
        st: &mut State,
        batch_id: &BatchId,
        source: AssignedSource<'_>,
        digest: Option<&Sha256>,
    ) -> Result<Option<CommitOutcome>> {
        if let Some(o) = cached_replay(st, batch_id.as_str(), digest)? {
            return Ok(Some(o));
        }
        let Some(p) = self.prior_commit(st, batch_id.as_str()).await? else {
            return Ok(None);
        };
        let recorded = p.request_digest;
        check_replay(batch_id.as_str(), recorded.as_ref(), digest)?;
        let wal_data = match &p.wal {
            Some(w) => Some(load_wal_data(&self.store, w).await?),
            None => None,
        };
        let assigned = match (source, p.segments.first()) {
            (AssignedSource::Batch(b), _) if wal_data.is_some() => wal_data
                .as_ref()
                .map(|d| crate::commit::wal_commit::recover_assigned_wal(b, d))
                .unwrap_or_default(),
            (AssignedSource::Request { assigned, .. }, _) if wal_data.is_some() => assigned.clone(),
            (AssignedSource::Request { assigned, segment }, Some(main)) => {
                remap_assigned(&self.store, assigned, segment, main).await
            }
            (AssignedSource::Batch(b), Some(main)) => recover_assigned(&self.store, b, main).await,
            (AssignedSource::Request { assigned, .. }, None) => assigned.clone(),
            (AssignedSource::Batch(_), None) => AssignedIds::default(),
        };
        let mut outcome = CommitOutcome {
            batch_id: batch_id.clone(),
            tx: p.tx,
            manifest_sha256: p.sha,
            kind: p.kind,
            idempotent_replay: false,
            assigned,
            triggered: match &p.wal {
                Some(_) => p
                    .triggered_by_batch
                    .get(batch_id.as_str())
                    .copied()
                    .unwrap_or(0),
                None => p.triggered,
            },
            segments: p.segments.iter().map(|s| s.id).collect(),
        };
        tracing::debug!(batch = %batch_id, tx = %p.tx, "batch already committed");
        st.outcomes
            .insert(batch_id.as_str().to_owned(), outcome.clone(), recorded);
        outcome.idempotent_replay = true;
        Ok(Some(outcome))
    }
}

/// The original outcome of `batch_id` from this committer's own record,
/// marked as a replay, when it has one.
///
/// # Errors
///
/// `conflict` when `digest` differs from the recorded request digest.
pub(super) fn cached_replay(
    st: &mut State,
    batch_id: &str,
    digest: Option<&Sha256>,
) -> Result<Option<CommitOutcome>> {
    let Some((mut o, recorded)) = st.outcomes.get(batch_id) else {
        return Ok(None);
    };
    check_replay(batch_id, recorded.as_ref(), digest)?;
    o.idempotent_replay = true;
    Ok(Some(o))
}

/// Where the assigned IDs of an already committed batch are recovered from.
#[derive(Clone, Copy)]
pub(super) enum AssignedSource<'a> {
    /// A commit request: its IDs, from its own build of the batch.
    Request {
        assigned: &'a AssignedIds,
        segment: &'a SegmentEntry,
    },
    /// The staged batch.
    Batch(&'a StagedBatch),
}

/// Sorted IDs of the rows of `d`.
fn sorted_ids(d: &SegmentData) -> (Vec<u64>, Vec<u64>, Vec<u64>) {
    let mut v: Vec<u64> = d.versions.iter().map(|x| x.version_id.get()).collect();
    let mut e: Vec<u64> = d.edges.iter().map(|x| x.edge_id.get()).collect();
    let mut m: Vec<u64> = d.mentions.iter().map(|x| x.mention_id.get()).collect();
    v.sort_unstable();
    e.sort_unstable();
    m.sort_unstable();
    (v, e, m)
}

/// The IDs `assigned` (from a build of the batch whose segment is `built`)
/// translated to the committed main segment `committed` of the same batch:
/// both builds drew IDs in batch row order, so a row's rank among its
/// segment's IDs is the same in both. The request's own IDs when it is the
/// committed build, or when the segments cannot be matched.
async fn remap_assigned(
    store: &DatabaseStore,
    assigned: &AssignedIds,
    built: &SegmentEntry,
    committed: &SegmentEntry,
) -> AssignedIds {
    if built.id == committed.id {
        return assigned.clone();
    }
    let (Ok(b), Ok(c)) = futures::join!(
        load_segment_data(store, built, LoadScope::Metadata),
        load_segment_data(store, committed, LoadScope::Metadata),
    ) else {
        tracing::warn!(segment = %committed.id, "cannot remap assigned IDs");
        return assigned.clone();
    };
    let (bv, be, bm) = sorted_ids(&b);
    let (cv, ce, cm) = sorted_ids(&c);
    if bv.len() != cv.len() || be.len() != ce.len() || bm.len() != cm.len() {
        tracing::warn!(segment = %committed.id, "committed segment does not match the request");
        return assigned.clone();
    }
    let rank = |ids: &[u64], id: u64| ids.binary_search(&id).ok();
    let mut out = AssignedIds::default();
    for n in &c.nodes {
        out.nodes.insert(n.uri.clone(), n.node_id);
    }
    for (r, id) in &assigned.versions {
        if let Some(v) = rank(&bv, id.get()).and_then(|i| normadb_types::VersionId::new(cv[i])) {
            out.versions.insert(r.clone(), v);
        }
    }
    for (r, id) in &assigned.edges {
        if let Some(e) = rank(&be, id.get()).and_then(|i| normadb_types::EdgeId::new(ce[i])) {
            out.edges.insert(r.clone(), e);
        }
    }
    for (r, id) in &assigned.mentions {
        if let Some(m) = rank(&bm, id.get()).and_then(|i| normadb_types::MentionId::new(cm[i])) {
            out.mentions.insert(r.clone(), m);
        }
    }
    out
}

/// The IDs a committed batch was assigned, recovered from the batch and its
/// committed main segment: IDs are drawn in batch row order from contiguous
/// reservation ranges, so the i-th version (edge, mention) of the batch has
/// the i-th smallest version (edge, mention) ID of the segment, and new
/// nodes are named by their URIs. Empty when the segment cannot be read or
/// does not match the batch.
pub(crate) async fn recover_assigned(
    store: &DatabaseStore,
    batch: &StagedBatch,
    main: &SegmentEntry,
) -> AssignedIds {
    let data = match load_segment_data(store, main, LoadScope::Metadata).await {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(segment = %main.id, error = %e, "cannot recover assigned IDs");
            return AssignedIds::default();
        }
    };
    let mut a = AssignedIds::default();
    for n in &data.nodes {
        a.nodes.insert(n.uri.clone(), n.node_id);
    }
    let mut versions: Vec<_> = data.versions.iter().map(|v| v.version_id).collect();
    let mut edges: Vec<_> = data.edges.iter().map(|e| e.edge_id).collect();
    let mut mentions: Vec<_> = data.mentions.iter().map(|m| m.mention_id).collect();
    versions.sort_unstable();
    edges.sort_unstable();
    mentions.sort_unstable();
    if versions.len() != batch.versions.len()
        || edges.len() != batch.edges.len()
        || mentions.len() != batch.mentions.len()
    {
        tracing::warn!(segment = %main.id, "committed segment does not match the batch");
        return AssignedIds::default();
    }
    for (row, id) in batch.versions.iter().zip(versions) {
        if let Some(r) = &row.ref_ {
            a.versions.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.edges.iter().zip(edges) {
        if let Some(r) = &row.ref_ {
            a.edges.insert(r.clone(), id);
        }
    }
    for (row, id) in batch.mentions.iter().zip(mentions) {
        if let Some(r) = &row.ref_ {
            a.mentions.insert(r.clone(), id);
        }
    }
    a
}
