use std::collections::BTreeSet;
use std::sync::Arc;

use crate::build::{load_segment_data, CompactSnapshot, LoadScope, SegmentData};
use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, Manifest, SegmentEntry};
use normadb_types::{Result, SegmentId, Sha256, Tx};

use crate::commit::advance::{live_ids, step_commit};
use crate::commit::context::policy_of;

use super::planning::MAX_SNAPSHOT_CATCH_UP;
use super::{CachedSnapshot, Committer, CompactedHead, State, FOLD_DELTA_CAP};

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
    pub async fn head_and_snapshot(&self) -> Result<(Arc<Manifest>, Sha256, Arc<CompactSnapshot>)> {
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
                    let snap = Arc::clone(&c.snap);
                    st.cached_snapshot = Some(c);
                    return Ok(snap);
                }
            }
        }
        let snap = Arc::new(CompactSnapshot::load_with_policy(&self.store, head, policy).await?);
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
        let mut live = live_ids(&base);
        let mut prev_sha = c.sha;
        let snap = Arc::make_mut(&mut c.snap);
        for t in c.tx.get() + 1..=head.tx.get() {
            let tx = Tx::try_new(t)?;
            let Some(step) = step_commit(store, snap, tx, prev_sha, &live, self.epoch).await?
            else {
                return Ok(None);
            };
            live = step.live;
            prev_sha = step.sha;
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
        in_place(|| snap.remap_compacted_segments(removed, &rows));
        let (adj, attrs) = match st
            .cached_snapshot
            .as_ref()
            .filter(|c| Arc::ptr_eq(&c.snap, &pre))
        {
            Some(c) => {
                let segs: Vec<&SegmentData> = data.iter().map(|(_, d)| d).collect();
                let attrs = c
                    .attrs
                    .as_ref()
                    .map(|a| in_place(|| a.advanced(&*pre, &snap, &segs)));
                (c.adj.clone(), attrs)
            }
            None => (None, None),
        };
        drop(pre);
        Ok(CompactedHead { snap, adj, attrs })
    }
}

impl CompactedHead {
    /// Makes this the cached head, at the compaction's commit.
    pub(crate) fn install(self, st: &mut State, tx: Tx, sha: Sha256) {
        let Self {
            mut snap,
            adj,
            attrs,
        } = self;
        in_place(|| snap.fold_if_unshared(FOLD_DELTA_CAP));
        let attrs = attrs.map(|mut a| {
            in_place(|| a.fold_if_unshared(FOLD_DELTA_CAP));
            Arc::new(a)
        });
        st.cached_snapshot = Some(CachedSnapshot {
            tx,
            sha,
            snap: Arc::new(snap),
            adj,
            attrs,
        });
        tracing::debug!(tx = %tx, "head snapshot remapped across a compaction");
    }
}
