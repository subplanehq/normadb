use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use normadb_canonical::{EdgeRow, MentionStateRow, NodeRow};
use normadb_sidecar::{DeltaPatchSidecar, PatchOverride, PatchSidecar};
use normadb_store::{FileRef, WalEntry};
use normadb_types::{BatchId, EdgeId, ErrorCode, MentionId, NodeId, NormaError, Result, Tx};
use normadb_write::build::segment::load_wal_data;
use normadb_write::commit::{
    build_wal_segment, wal_needed_edges, wal_needed_mentions, wal_needed_nodes, EvaluatedOverlay,
    WalBuildContext,
};
use tokio::sync::OnceCell;

use crate::acl::AclIndex;

use super::commit::LoadedCommit;
use super::load::{load_segment, memory_segment, scan_table, FetchLimit};
use super::resolve::EffectivePatch;
use super::segment::{Layering, LoadedSegment};

impl LoadedCommit {
    async fn wal_edge_row(&self, eid: EdgeId) -> Result<Option<EdgeRow>> {
        let limit = FetchLimit::default();
        for (i, s) in self.segments.iter().enumerate() {
            if !s.may_hold_edge_row(eid.get()) {
                continue;
            }
            let rows = self
                .search(i, "rows", &limit, |k, g| {
                    s.rows.find_canonical_edge_rows(&[eid], k, g)
                })
                .await?;
            if let Some(row) = rows.into_iter().flatten().next() {
                let rows: Vec<Arc<EdgeRow>> = self.take_rows(i, "edges", &[u64::from(row)]).await?;
                return Ok(rows.into_iter().next().map(Arc::unwrap_or_clone));
            }
        }
        Ok(None)
    }

    async fn wal_node_rows(&self, ids: &BTreeSet<NodeId>) -> Result<BTreeMap<NodeId, NodeRow>> {
        let mut out = BTreeMap::new();
        for (i, s) in self.segments.iter().enumerate() {
            let Some([lo, hi]) = s.entry.ids.node else {
                continue;
            };
            let want: Vec<NodeId> = ids
                .iter()
                .copied()
                .filter(|n| !out.contains_key(n) && lo <= n.get() && n.get() <= hi)
                .collect();
            if want.is_empty() {
                continue;
            }
            for (k, v) in self.read_nodes(i, &want).await? {
                out.entry(k).or_insert(v);
            }
        }
        Ok(out)
    }

    async fn wal_mention_states(
        &self,
        ids: &BTreeSet<MentionId>,
        below: Tx,
    ) -> Result<BTreeMap<MentionId, MentionStateRow>> {
        let mut out: BTreeMap<MentionId, MentionStateRow> = BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        for s in &self.segments {
            for r in scan_table::<MentionStateRow>(&self.store, s, "mention_state").await? {
                if r.tx >= below || !ids.contains(&r.mention_id) {
                    continue;
                }
                match out.get(&r.mention_id) {
                    Some(cur) if cur.tx > r.tx => {}
                    _ => {
                        out.insert(r.mention_id, r);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Builds the write-ahead log entry `w` in memory: its rows from
    /// `wal/<id>.parquet` (verified), its sidecars against the standalone
    /// context read from the segments already adopted.
    pub(super) async fn adopt_wal(&self, w: &WalEntry) -> Result<LoadedSegment> {
        let data = load_wal_data(&self.store, w).await?;
        let mut ctx = WalBuildContext::default();
        for e in wal_needed_edges(&data) {
            if let Some(row) = self.wal_edge_row(e).await? {
                ctx.edges.insert(e, row);
            }
        }
        let mentions = wal_needed_mentions(&data, &ctx.edges);
        ctx.mention_states = self.wal_mention_states(&mentions, w.tx).await?;
        let nodes = wal_needed_nodes(&data, &ctx.edges, &ctx.mention_states);
        ctx.nodes = self.wal_node_rows(&nodes).await?;
        let pack = Arc::clone(&self.pack);
        let analyzers = Arc::clone(&self.analyzers);
        let epoch = self.manifest.layout_epoch;
        let id = w.id;
        let built = tokio::task::spawn_blocking(move || {
            build_wal_segment(&pack, &analyzers, epoch, id, data, &ctx)
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the WAL build task failed: {e}"),
            )
        })??;
        if built.sidecars.zone != w.zone {
            tracing::warn!(wal = %w.id, "the zone map built for a WAL entry differs from its manifest entry");
        }
        let mut seg = memory_segment(&self.pack, epoch, w.tx, w.id, built.data, &built.sidecars)?;
        seg.entry.zone = w.zone.clone();
        seg.wal_sha = Some(w.data.sha256);
        Ok(seg)
    }

    /// Layers the delta patch of every write-ahead log entry, in log
    /// order, onto the segments it targets (spec 04 §12): a target that
    /// is no longer live is skipped, and so is a stored segment whose own
    /// cumulative patch is at or after the entry's commit. A tombstone of
    /// an edge that the target holds a state row of but does not index
    /// (its state was already superseded when the target was built) hides
    /// nothing.
    pub(super) async fn layer_wal_patches(&mut self) -> Result<()> {
        let manifest = Arc::clone(&self.manifest);
        let limit = FetchLimit::default();
        for w in &manifest.wal {
            let Some(p) = &w.delta_patch else {
                continue;
            };
            let bytes = self
                .store
                .read_file(&FileRef::new(p.path.clone(), p.size, p.sha256))
                .await?;
            let parsed = DeltaPatchSidecar::parse(bytes, self.pack.hash())?;
            if parsed.tx() != w.tx || parsed.wal_id() != w.id {
                return Err(NormaError::corrupt(format!(
                    "the delta patch of WAL entry {} belongs to entry {} at tx {}",
                    w.id,
                    parsed.wal_id(),
                    parsed.tx()
                )));
            }
            for target in parsed.touched_segments() {
                let Ok(i) = self.segments.binary_search_by_key(&target, |s| s.entry.id) else {
                    continue;
                };
                let s = Arc::clone(&self.segments[i]);
                if !s.is_wal() && s.patch.tx.is_some_and(|t| t >= w.tx) {
                    continue;
                }
                let mut c = LoadedSegment::clone(&s);
                c.layering
                    .get_or_insert_with(|| Layering {
                        base: Arc::clone(&s),
                        patches: Vec::new(),
                    })
                    .patches
                    .push(p.sha256);
                for o in parsed.overrides_for_segment(target) {
                    let ord = c.rows.find_version_ord(o.version_id).ok_or_else(|| {
                        NormaError::corrupt(format!(
                            "delta patch of WAL entry {} names version {} absent from segment {target}",
                            w.id, o.version_id
                        ))
                    })?;
                    c.patch.vords.insert(ord.get());
                    c.patch.overrides.insert(
                        ord.get(),
                        PatchOverride {
                            ord,
                            state: o.state,
                            shadows: o.shadows.clone(),
                        },
                    );
                }
                let tombs = parsed.tombstones_for_segment(target);
                if !tombs.is_empty() {
                    let eids: Vec<EdgeId> = tombs.iter().map(|t| t.edge_id).collect();
                    let rows = &c.rows;
                    let ords = self
                        .search(i, "rows", &limit, |k, g| rows.find_edge_ords(&eids, k, g))
                        .await?;
                    for ord in ords.into_iter().flatten() {
                        c.patch.tombstones.insert(ord.get());
                    }
                }
                self.segments[i] = Arc::new(c);
            }
        }
        Ok(())
    }

    /// The view of this commit with a built batch applied as an overlay
    /// (spec 03 §13), from its in-memory evaluation: older segments with
    /// the overlay's state patches (cloned wrappers; this commit is never
    /// changed), the batch's main segment (rebuilt in memory when mention
    /// re-indexing changed it, else read from the store) and the trigger
    /// segment built in memory, with the overlay's lexical statistics.
    pub(crate) async fn with_overlay(&self, ov: &EvaluatedOverlay, batch: BatchId) -> Result<Self> {
        let epoch = self.manifest.layout_epoch;
        let mut segments = Vec::with_capacity(self.segments.len() + 2);
        for s in &self.segments {
            let id = s.entry.id;
            if let Some(bytes) = ov.patches.get(&id) {
                let mut c = (**s).clone();
                c.patch =
                    EffectivePatch::from_sidecar(&PatchSidecar::open(Bytes::from(bytes.clone()))?);
                segments.push(Arc::new(c));
            } else if ov.cleared_patches.contains(&id) {
                let mut c = (**s).clone();
                c.patch = EffectivePatch::default();
                segments.push(Arc::new(c));
            } else {
                segments.push(Arc::clone(s));
            }
        }
        match &ov.rebuilt_main {
            Some((id, data, sc)) => segments.push(Arc::new(memory_segment(
                &self.pack,
                epoch,
                ov.tx,
                *id,
                data.clone(),
                sc,
            )?)),
            None => segments.push(Arc::new(
                load_segment(
                    &self.store,
                    &self.pack,
                    self.manifest_sha256,
                    epoch,
                    &ov.main_segment,
                )
                .await?,
            )),
        }
        if let Some((id, data, sc)) = &ov.trigger_segment_data {
            segments.push(Arc::new(memory_segment(
                &self.pack,
                epoch,
                ov.tx,
                *id,
                data.clone(),
                sc,
            )?));
        }
        let carrier_spaces = Arc::new(super::carriers::empty_cells(&self.pack));
        let mut commit = Self {
            segments,
            carrier_spaces,
            lexical_stats: ov.lexical_stats.clone(),
            overlay: Some(batch),
            mentions: Arc::new(OnceCell::new()),
            mention_catalog: Arc::new(OnceCell::new()),
            removals: Arc::new(OnceCell::new()),
            node_aliases: Arc::new(OnceCell::new()),
            ..self.clone()
        };
        commit.acl_sets = commit.merge_acl_sets()?;
        commit.acl_index = Arc::new(AclIndex::new(&commit.acl_sets));
        commit.redirects = Arc::new(commit.merge_redirects());
        Ok(commit)
    }
}
