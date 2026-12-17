use std::collections::BTreeSet;
use std::sync::Arc;

use crate::build::{
    load_segment_data, load_warm_snapshot, read_watermark, save_watermark, segment::load_wal_data,
    ChunkSpillStore, CompactSnapshot, LoadScope, SegmentData, SpillConfig, Watermark,
};
use normadb_store::{DatabaseStore, Manifest, SegmentEntry};
use normadb_types::{CommitKind, ErrorCode, NormaError, Result, SegmentId, Sha256, Tx};

use crate::commit::context::policy_of;

use super::planning::MAX_SNAPSHOT_CATCH_UP;
use super::{
    take_spill_fault, CachedSnapshot, Committer, CompactedHead, SpillRuntime, State, FOLD_DELTA_CAP,
};

async fn load_metadata(
    store: &DatabaseStore,
    entries: &[SegmentEntry],
) -> Result<Vec<(SegmentId, SegmentData)>> {
    let mut out = Vec::with_capacity(entries.len());
    for e in entries {
        out.push((
            e.id,
            load_segment_data(store, e, LoadScope::Metadata).await?,
        ));
    }
    Ok(out)
}

impl Committer {
    /// Spills the sealed chunks of the cached head snapshot to `cfg.dir`
    /// once they exceed `cfg.ram_budget_bytes`, keeps a warm-restart
    /// watermark there, and tries a warm load on the first head load. Any
    /// mismatch or damage falls back to a load from the store.
    #[must_use]
    pub fn with_spill(mut self, cfg: SpillConfig) -> Self {
        self.state.get_mut().spill = Some(SpillRuntime::new(cfg));
        self
    }

    /// Saves the warm-restart watermark of the cached head snapshot now.
    /// Returns whether one was saved: `false` without a spill directory or
    /// a cached head.
    ///
    /// # Errors
    ///
    /// `unavailable` when the spill directory cannot be written.
    pub async fn save_spill_watermark(&self) -> Result<bool> {
        let mut st = self.state.lock().await;
        let State {
            spill,
            cached_snapshot,
            ..
        } = &mut *st;
        let (Some(rt), Some(c)) = (spill.as_mut(), cached_snapshot.as_mut()) else {
            return Ok(false);
        };
        let (Some(store), Some(db_id)) = (rt.store.clone(), rt.db_id) else {
            return Ok(false);
        };
        let mark = Watermark {
            db_id,
            tx: c.tx,
            manifest_sha256: c.sha,
        };
        let snap = Arc::clone(&c.snap);
        let (work, saved) = tokio::task::spawn_blocking(move || {
            let mut work = CompactSnapshot::clone(&snap);
            drop(snap);
            let saved = work
                .spill_all_chunks(&store)
                .and_then(|_| save_watermark(&store, &mark, &work));
            store.collect_garbage();
            (work, saved)
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the watermark task failed: {e}"),
            )
        })?;
        c.snap = Arc::new(work);
        saved?;
        rt.since_watermark = 0;
        drop(st);
        Ok(true)
    }

    pub(crate) async fn settle_snapshot(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        snap: Arc<CompactSnapshot>,
    ) -> Arc<CompactSnapshot> {
        self.settle(st, tx, sha, snap).await
    }

    /// The state at the current head, from the committer's snapshot cache
    /// (no canonical table is scanned when it is current).
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, and store errors reading the head,
    /// the pack or segments.
    pub async fn snapshot(&self) -> Result<Arc<CompactSnapshot>> {
        let mut st = self.state.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let snap = self.head_snapshot(&mut st, &head, sha).await;
        drop(st);
        snap
    }

    /// Returns the head, its hash and the committer's cached snapshot at
    /// that head, advancing or loading the snapshot only when needed.
    ///
    /// # Errors
    ///
    /// `not_committer` when fenced out, and store errors reading the head,
    /// the pack or segments.
    pub async fn head_and_snapshot(&self) -> Result<(Manifest, Sha256, Arc<CompactSnapshot>)> {
        let mut st = self.state.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let snap = self.head_snapshot(&mut st, &head, sha).await?;
        drop(st);
        Ok((head, sha, snap))
    }

    /// The state at `head` (with hash `sha`), from the cached snapshot when
    /// possible: reused as-is when it is at `head`, advanced in place with
    /// the segments the intervening commits added when it is a few commits
    /// behind, and otherwise loaded from the store. The caller
    /// holds the lock and has loaded `head`.
    pub(crate) async fn head_snapshot(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
    ) -> Result<Arc<CompactSnapshot>> {
        let pack = self.store.read_pack(&head.pack).await?;
        let policy = policy_of(&pack);
        if let Some(e) = take_spill_fault(st) {
            tracing::warn!(error = %e, "a spilled chunk failed to read; the head snapshot is rebuilt");
            st.cached_snapshot = None;
        }
        if st.cached_snapshot.is_none() {
            Box::pin(self.warm_start(st, head)).await;
        }
        if let Some(c) = &mut st.cached_snapshot {
            if c.tx == head.tx && c.sha == sha {
                if c.snap.supersession_policy() != &policy {
                    Arc::make_mut(&mut c.snap).set_supersession_policy(policy);
                }
                return Ok(Arc::clone(&c.snap));
            }
        }
        if let Some(c) = st.cached_snapshot.take() {
            if c.tx < head.tx && head.tx.get() - c.tx.get() <= MAX_SNAPSHOT_CATCH_UP {
                if let Some(mut c) = self.advance_snapshot(c, head, sha).await? {
                    if c.snap.supersession_policy() != &policy {
                        Arc::make_mut(&mut c.snap).set_supersession_policy(policy);
                    }
                    c.snap = Box::pin(self.settle(st, c.tx, c.sha, c.snap)).await;
                    let snap = Arc::clone(&c.snap);
                    st.cached_snapshot = Some(c);
                    return Ok(snap);
                }
            }
        }
        let snap = Arc::new(CompactSnapshot::load_with_policy(&self.store, head, policy).await?);
        let snap = Box::pin(self.settle(st, head.tx, sha, snap)).await;
        st.cached_snapshot = Some(CachedSnapshot {
            tx: head.tx,
            sha,
            snap: Arc::clone(&snap),
            adj: None,
            attrs: None,
        });
        tracing::debug!(tx = %head.tx, "head snapshot rebuilt");
        Ok(snap)
    }

    /// Opens the spill directory and installs the snapshot of its
    /// watermark as the cached head when it belongs to this database and
    /// to a commit of the log, then removes every chunk file it does not
    /// reference. Runs once; every failure leaves the cache empty.
    async fn warm_start(&self, st: &mut State, head: &Manifest) {
        let Some(rt) = st.spill.as_mut() else {
            return;
        };
        rt.db_id = Some(head.db_id);
        if rt.warm_tried {
            return;
        }
        rt.warm_tried = true;
        let cfg = rt.cfg.clone();
        let opened = tokio::task::spawn_blocking(move || {
            ChunkSpillStore::open(&cfg).map(|store| {
                let mark = read_watermark(store.dir());
                (store, mark)
            })
        })
        .await;
        let (store, mark) = match opened {
            Ok(Ok(found)) => found,
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "spill directory unavailable; the head snapshot stays in RAM");
                return;
            }
            Err(e) => {
                tracing::warn!(error = %e, "the spill directory task failed");
                return;
            }
        };
        rt.store = Some(Arc::clone(&store));
        let mut warm = None;
        if let Some(mark) = mark.filter(|m| m.db_id == head.db_id && m.tx <= head.tx) {
            match self.store.read_manifest_arc(mark.tx).await {
                Ok((_, sha)) if sha == mark.manifest_sha256 => {
                    let loader = Arc::clone(&store);
                    match tokio::task::spawn_blocking(move || load_warm_snapshot(&loader, &mark))
                        .await
                    {
                        Ok(Ok(Some(snap))) => warm = Some((mark, snap)),
                        Ok(Ok(None)) => {}
                        Ok(Err(e)) => {
                            tracing::warn!(error = %e, "warm restart watermark unreadable");
                        }
                        Err(e) => tracing::warn!(error = %e, "the warm restart task failed"),
                    }
                }
                Ok(_) => tracing::debug!(tx = %mark.tx, "warm restart watermark is not on the log"),
                Err(e) => tracing::debug!(error = %e, "warm restart manifest unreadable"),
            }
        }
        let sweeper = Arc::clone(&store);
        match tokio::task::spawn_blocking(move || sweeper.sweep()).await {
            Ok(Ok(removed)) => tracing::debug!(removed, "stale spill files removed"),
            Ok(Err(e)) => tracing::warn!(error = %e, "stale spill files not removed"),
            Err(e) => tracing::warn!(error = %e, "the spill sweep task failed"),
        }
        if let Some((mark, snap)) = warm {
            rt.warm_loads += 1;
            rt.since_watermark = 0;
            st.cached_snapshot = Some(CachedSnapshot {
                tx: mark.tx,
                sha: mark.manifest_sha256,
                snap: Arc::new(snap),
                adj: None,
                attrs: None,
            });
            tracing::info!(tx = %mark.tx, "head snapshot warm-loaded from the spill directory");
        }
    }

    /// `snap` (the state at `tx`, hash `sha`) with its sealed chunks
    /// spilled past the RAM budget, saving the watermark when one is due.
    /// Spill failures keep chunks in RAM; `snap` itself is returned when
    /// no spill directory is open or the spill task fails.
    pub(super) async fn settle(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        snap: Arc<CompactSnapshot>,
    ) -> Arc<CompactSnapshot> {
        let Some(rt) = st.spill.as_mut() else {
            return snap;
        };
        let Some(store) = rt.store.clone() else {
            return snap;
        };
        let save = rt
            .db_id
            .filter(|_| rt.since_watermark >= rt.cfg.watermark_every)
            .map(|db_id| Watermark {
                db_id,
                tx,
                manifest_sha256: sha,
            });
        let shared = Arc::clone(&snap);
        let task = tokio::task::spawn_blocking(move || {
            let mut work = CompactSnapshot::clone(&shared);
            drop(shared);
            let spilled = match save {
                Some(_) => work.spill_all_chunks(&store),
                None => work.spill_sealed_chunks(&store),
            };
            let saved = save
                .filter(|_| spilled.is_ok())
                .map(|mark| save_watermark(&store, &mark, &work));
            store.collect_garbage();
            (work, spilled, saved)
        });
        match task.await {
            Ok((work, spilled, saved)) => {
                if let Err(e) = spilled {
                    tracing::warn!(error = %e, "sealed chunks not spilled");
                }
                match saved {
                    Some(Ok(_)) => rt.since_watermark = 0,
                    Some(Err(e)) => tracing::warn!(error = %e, "warm restart watermark not saved"),
                    None => {}
                }
                Arc::new(work)
            }
            Err(e) => {
                tracing::warn!(error = %e, "the spill task failed; the head snapshot stays in RAM");
                snap
            }
        }
    }

    /// Advances `c` to `head` across the commits in between, applying the
    /// segments each one added and remapping the segments a compaction
    /// replaced ([`CompactSnapshot::remap_compacted_segments`], from the
    /// output's rows only). `None` when that is not exact: a broken hash
    /// chain, a segment removed by anything but a compaction, or another
    /// writer epoch.
    async fn advance_snapshot(
        &self,
        mut c: CachedSnapshot,
        head: &Manifest,
        sha: Sha256,
    ) -> Result<Option<CachedSnapshot>> {
        let store = &*self.store;
        let (base, base_sha) = store.read_manifest_arc(c.tx).await?;
        if base_sha != c.sha {
            return Ok(None);
        }
        let mut live: BTreeSet<SegmentId> = base
            .segments
            .iter()
            .map(|s| s.id)
            .chain(base.wal.iter().map(|w| w.id))
            .collect();
        let mut prev_sha = c.sha;
        let snap = Arc::make_mut(&mut c.snap);
        for t in c.tx.get() + 1..=head.tx.get() {
            let tx = Tx::try_new(t)?;
            let (m, m_sha) = store.read_manifest_arc(tx).await?;
            if m.prev_sha256 != Some(prev_sha) || m.writer.epoch != self.epoch {
                return Ok(None);
            }
            let now: BTreeSet<SegmentId> = m
                .segments
                .iter()
                .map(|s| s.id)
                .chain(m.wal.iter().map(|w| w.id))
                .collect();
            let compaction = m.kind == CommitKind::Compaction;
            if !compaction && !live.is_subset(&now) {
                return Ok(None);
            }
            snap.advance_as_of(tx)?;
            let added: Vec<SegmentEntry> = m
                .segments
                .iter()
                .filter(|s| !live.contains(&s.id))
                .cloned()
                .collect();
            if compaction {
                let removed: BTreeSet<SegmentId> = live.difference(&now).copied().collect();
                let data = load_metadata(store, &added).await?;
                let rows: Vec<(SegmentId, &SegmentData)> =
                    data.iter().map(|(id, d)| (*id, d)).collect();
                snap.remap_compacted_segments(&removed, &rows);
            } else {
                for entry in &added {
                    snap.apply_segment_from_store(store, entry).await?;
                }
            }
            for w in m.wal.iter().filter(|w| !live.contains(&w.id)) {
                let data = load_wal_data(store, w).await?;
                snap.apply_segment_data(w.id, &data);
            }
            live = now;
            prev_sha = m_sha;
        }
        if prev_sha != sha {
            return Ok(None);
        }
        c.tx = head.tx;
        c.sha = sha;
        c.adj = None;
        c.attrs = None;
        tracing::debug!(tx = %head.tx, "head snapshot advanced");
        Ok(Some(c))
    }

    pub(crate) async fn compacted_head(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        tx: Tx,
        removed: &BTreeSet<SegmentId>,
        added: &[SegmentEntry],
    ) -> Result<CompactedHead> {
        let pre = self.head_snapshot(st, head, sha).await?;
        let data = load_metadata(&self.store, added).await?;
        let rows: Vec<(SegmentId, &SegmentData)> = data.iter().map(|(id, d)| (*id, d)).collect();
        let mut snap = CompactSnapshot::clone(&pre);
        snap.advance_as_of(tx)?;
        snap.remap_compacted_segments(removed, &rows);
        let (adj, attrs) = match st
            .cached_snapshot
            .as_ref()
            .filter(|c| Arc::ptr_eq(&c.snap, &pre))
        {
            Some(c) => {
                let segs: Vec<&SegmentData> = data.iter().map(|(_, d)| d).collect();
                let attrs = c.attrs.as_ref().map(|a| a.advanced(&*pre, &snap, &segs));
                (c.adj.clone(), attrs)
            }
            None => (None, None),
        };
        drop(pre);
        Ok(CompactedHead { snap, adj, attrs })
    }

    pub(crate) async fn install_compacted(
        &self,
        st: &mut State,
        tx: Tx,
        sha: Sha256,
        head: CompactedHead,
    ) {
        let CompactedHead {
            mut snap,
            adj,
            attrs,
        } = head;
        snap.fold_if_unshared(FOLD_DELTA_CAP);
        let snap = Box::pin(self.settle(st, tx, sha, Arc::new(snap))).await;
        let attrs = attrs.map(|mut a| {
            a.fold_if_unshared(FOLD_DELTA_CAP);
            Arc::new(a)
        });
        st.cached_snapshot = Some(CachedSnapshot {
            tx,
            sha,
            snap,
            adj,
            attrs,
        });
        tracing::debug!(tx = %tx, "head snapshot remapped across a compaction");
    }
}
