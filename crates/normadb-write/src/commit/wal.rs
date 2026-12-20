//! The standalone build of a write-ahead log entry (spec 03 §7.3,
//! spec 06 §2.4).
//!
//! A WAL entry has no sidecar files: every reader builds them in memory from
//! `wal/<id>.parquet`. The build context is *standalone*: it holds only the
//! immutable rows the entry's own rows point at (node rows, the content rows
//! of edges whose state the entry changes) and the latest mention states
//! below the entry's commit, and no resolution-set member outside the
//! entry. The committer derives the same context from its head snapshot, so
//! the zone map and lexical statistics it records equal what readers build,
//! and it writes a self-override in the entry's delta patch for every own
//! version whose true shadows differ from the standalone ones.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::build::{
    build_all_sidecars_with, sort_segment_data, wal_entry_metadata, BuiltSidecars, ContextSource,
    KeyVersion, PackAnalyzers, SegmentData, SidecarBuildContext,
};
use normadb_canonical::{EdgeRow, EdgeStateRow, MentionStateRow, NodeRow, VersionStateRow};
use normadb_pack::DomainPack;
use normadb_store::{LexicalFieldStats, SegmentZoneMap};
use normadb_types::{
    EdgeId, LayoutEpoch, MentionId, NodeId, Result, SegmentId, Tx, VersionId, VersionKey,
};

/// The rows outside a WAL entry that its standalone build reads.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WalBuildContext {
    /// Node rows the entry's rows reference.
    pub nodes: BTreeMap<NodeId, NodeRow>,
    /// Content rows of older edges whose state the entry changes.
    pub edges: BTreeMap<EdgeId, EdgeRow>,
    /// The latest state below the entry's commit of each older mention an
    /// indexed edge of the entry points to.
    pub mention_states: BTreeMap<MentionId, MentionStateRow>,
}

impl ContextSource for WalBuildContext {
    fn node_row(&self, id: NodeId) -> Option<Cow<'_, NodeRow>> {
        self.nodes.get(&id).map(Cow::Borrowed)
    }
    fn latest_version_state(&self, _: VersionId) -> Option<Cow<'_, VersionStateRow>> {
        None
    }
    fn edge_row(&self, id: EdgeId) -> Option<Cow<'_, EdgeRow>> {
        self.edges.get(&id).map(Cow::Borrowed)
    }
    fn latest_edge_state(&self, _: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
        None
    }
    fn latest_mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        self.mention_states.get(&id).map(Cow::Borrowed)
    }
    fn key_versions(&self, _: &VersionKey) -> Vec<KeyVersion<'_>> {
        Vec::new()
    }
    fn batch_withdrawn(&self, _: &str) -> bool {
        false
    }
}

/// Edges whose state rows the entry holds without their content row.
#[must_use]
pub fn wal_needed_edges(data: &SegmentData) -> BTreeSet<EdgeId> {
    let own: BTreeSet<EdgeId> = data.edges.iter().map(|e| e.edge_id).collect();
    data.edge_state
        .iter()
        .map(|s| s.edge_id)
        .filter(|e| !own.contains(e))
        .collect()
}

/// Mentions that indexed edges of the entry (own content rows plus `edges`)
/// point to and whose state the entry does not hold.
#[must_use]
pub fn wal_needed_mentions(
    data: &SegmentData,
    edges: &BTreeMap<EdgeId, EdgeRow>,
) -> BTreeSet<MentionId> {
    let own_states: BTreeSet<MentionId> = data.mention_state.iter().map(|s| s.mention_id).collect();
    let own_edges: BTreeMap<EdgeId, &EdgeRow> = data.edges.iter().map(|e| (e.edge_id, e)).collect();
    let mut out = BTreeSet::new();
    for s in &data.edge_state {
        let row = own_edges
            .get(&s.edge_id)
            .copied()
            .or_else(|| edges.get(&s.edge_id));
        if let Some(m) = row.and_then(|r| r.dst_mention) {
            if !own_states.contains(&m) {
                out.insert(m);
            }
        }
    }
    out
}

/// Nodes the standalone build reads that the entry does not hold: nodes of
/// its versions, endpoints of its indexed edges and resolved targets of the
/// mentions those edges point to.
#[must_use]
pub fn wal_needed_nodes(
    data: &SegmentData,
    edges: &BTreeMap<EdgeId, EdgeRow>,
    mention_states: &BTreeMap<MentionId, MentionStateRow>,
) -> BTreeSet<NodeId> {
    let own: BTreeSet<NodeId> = data.nodes.iter().map(|n| n.node_id).collect();
    let own_edges: BTreeMap<EdgeId, &EdgeRow> = data.edges.iter().map(|e| (e.edge_id, e)).collect();
    let mut latest_own: BTreeMap<MentionId, (Tx, Option<NodeId>)> = BTreeMap::new();
    for s in &data.mention_state {
        let slot = latest_own.entry(s.mention_id).or_insert((s.tx, s.node_id));
        if s.tx >= slot.0 {
            *slot = (s.tx, s.node_id);
        }
    }
    let mut wanted: BTreeSet<NodeId> = data.versions.iter().map(|v| v.node_id).collect();
    for s in &data.edge_state {
        let row = own_edges
            .get(&s.edge_id)
            .copied()
            .or_else(|| edges.get(&s.edge_id));
        let Some(row) = row else { continue };
        wanted.insert(row.src_node);
        wanted.extend(row.dst_node);
        if let Some(m) = row.dst_mention {
            let target = match latest_own.get(&m) {
                Some((_, n)) => *n,
                None => mention_states.get(&m).and_then(|s| s.node_id),
            };
            wanted.extend(target);
        }
    }
    wanted.retain(|n| !own.contains(n));
    wanted
}

impl WalBuildContext {
    /// The context of `data` read from `source`, the state just below the
    /// entry's commit (or at it: the entry's own rows win either way).
    #[must_use]
    pub fn from_source(data: &SegmentData, source: &dyn ContextSource) -> Self {
        let mut ctx = Self::default();
        for e in wal_needed_edges(data) {
            if let Some(row) = source.edge_row(e) {
                ctx.edges.insert(e, row.into_owned());
            }
        }
        for m in wal_needed_mentions(data, &ctx.edges) {
            if let Some(row) = source.latest_mention_state(m) {
                ctx.mention_states.insert(m, row.into_owned());
            }
        }
        for n in wal_needed_nodes(data, &ctx.edges, &ctx.mention_states) {
            if let Some(row) = source.node_row(n) {
                ctx.nodes.insert(n, row.into_owned());
            }
        }
        ctx
    }
}

/// A WAL entry built in memory: its rows in canonical order, its sidecars
/// and the standalone build context they were derived from.
#[derive(Clone, Debug)]
pub struct WalSegment {
    /// The rows, sorted (spec 02 §4.1).
    pub data: SegmentData,
    /// Every sidecar.
    pub sidecars: BuiltSidecars,
    /// The derived build context.
    pub context: SidecarBuildContext,
}

/// A WAL entry as the committer records it: its sorted rows, the zone map
/// and the lexical statistics the manifest keeps. The entry's sidecars are
/// built in memory by readers from these rows, so the committer does not
/// encode them.
#[derive(Clone, Debug)]
pub(crate) struct WalEntryBuild {
    /// The rows, sorted.
    pub data: SegmentData,
    /// The zone map over the entry's versions.
    pub zone: SegmentZoneMap,
    /// Per lexical field: passages and total token length in the entry.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
}

/// Sorts `data` and computes the manifest metadata of a WAL entry against
/// the standalone `ctx`.
///
/// # Errors
///
/// `corrupt` when a row references a node or edge `ctx` does not hold, or a
/// version has no state row; build errors otherwise.
pub(crate) fn build_wal_entry(
    analyzers: &PackAnalyzers,
    mut data: SegmentData,
    ctx: &WalBuildContext,
) -> Result<WalEntryBuild> {
    let context = SidecarBuildContext::derive(&data, ctx)?;
    sort_segment_data(&mut data, &context.valid_from_map())?;
    let (zone, lexical_stats) = wal_entry_metadata(analyzers, &data, &context)?;
    Ok(WalEntryBuild {
        data,
        zone,
        lexical_stats,
    })
}

/// Sorts `data` and builds its sidecars against the standalone `ctx`.
///
/// # Errors
///
/// `corrupt` when a row references a node or edge `ctx` does not hold, or a
/// version has no state row; build errors otherwise.
pub fn build_wal_segment(
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    wal_id: SegmentId,
    mut data: SegmentData,
    ctx: &WalBuildContext,
) -> Result<WalSegment> {
    let context = SidecarBuildContext::derive(&data, ctx)?;
    sort_segment_data(&mut data, &context.valid_from_map())?;
    let sidecars = build_all_sidecars_with(&data, &context, pack, analyzers, layout_epoch, wal_id)?;
    Ok(WalSegment {
        data,
        sidecars,
        context,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::build::{
        plan_batch, sidecar_jobs_run, DatabaseSnapshot, IdRange, IdReservation, StagedBatch,
    };
    use normadb_types::{BatchId, Identity, Permission};

    fn sample_plan() -> (DomainPack, PackAnalyzers, SegmentData, WalBuildContext) {
        let pack = DomainPack::parse(include_str!("../../tests/common/kt.pack.toml"))
            .expect("test pack parses");
        let analyzers = PackAnalyzers::compile(&pack).expect("test pack analyzers compile");
        let batch: StagedBatch = serde_json::from_value(serde_json::json!({
            "meta": {"batch_id": BatchId::generate(), "producer": "test-extractor"},
            "nodes": [{"uri": "/s/1", "kind": "section", "scope": "x", "attrs": {}}],
            "versions": [{
                "ref": "v", "node": "/s/1", "variant": "en", "text": "Section one.",
                "source": {"uri": "https://example.org/s/1", "producer": "test-extractor",
                           "producer_version": "1.0"},
                "state": {"valid_from": "2000-01-01", "tier": "machine"}
            }],
            "passages": [{"version": {"ref": "v"}, "seq": 0, "byte_start": 0, "byte_len": 12}]
        }))
        .expect("sample batch parses");
        let identity = Identity::new(
            "tests",
            "human",
            std::iter::empty::<String>(),
            ["db"],
            [Permission::Read, Permission::Write],
        )
        .expect("identity");
        let reservation = IdReservation {
            node_id: IdRange::new(1, 2).expect("node range"),
            version_id: IdRange::new(1, 2).expect("version range"),
            edge_id: IdRange::new(1, 2).expect("edge range"),
            mention_id: IdRange::new(1, 2).expect("mention range"),
            review_id: IdRange::new(1, 2).expect("review range"),
            acl_set_id: IdRange::new(1, 2).expect("acl range"),
            segment_id: IdRange::new(1, 2).expect("segment range"),
        };
        let snap = DatabaseSnapshot::empty(Some(Tx::try_new(1).expect("tx")));
        let tx = Tx::try_new(2).expect("tx");
        let plan = plan_batch(&batch, &pack, &snap, tx, reservation, &identity).expect("plan");
        let ctx = WalBuildContext::from_source(&plan.data, &snap);
        (pack, analyzers, plan.data, ctx)
    }

    #[test]
    fn wal_entry_build_skips_sidecar_jobs_and_matches_full_build() {
        let (pack, analyzers, data, ctx) = sample_plan();
        let before = sidecar_jobs_run();
        let entry = build_wal_entry(&analyzers, data.clone(), &ctx).expect("entry build");
        assert_eq!(sidecar_jobs_run(), before, "entry build encoded sidecars");
        let full = build_wal_segment(
            &pack,
            &analyzers,
            LayoutEpoch::MIN,
            SegmentId::try_new(1).expect("segment id"),
            data,
            &ctx,
        )
        .expect("full build");
        assert!(
            sidecar_jobs_run() > before,
            "full build encoded no sidecars"
        );
        assert_eq!(entry.data, full.data);
        assert_eq!(entry.zone, full.sidecars.zone);
        assert_eq!(entry.lexical_stats, full.sidecars.lexical_stats);
    }

    #[test]
    fn sidecar_job_count_ignores_builds_on_other_threads() {
        let (pack, analyzers, data, ctx) = sample_plan();
        let before = sidecar_jobs_run();
        let other = std::thread::spawn(move || {
            build_wal_segment(
                &pack,
                &analyzers,
                LayoutEpoch::MIN,
                SegmentId::try_new(1).expect("segment id"),
                data,
                &ctx,
            )
            .map(|_| sidecar_jobs_run())
        })
        .join()
        .expect("build thread joins")
        .expect("full build");
        assert!(other > 0, "full build encoded no sidecars");
        assert_eq!(
            sidecar_jobs_run(),
            before,
            "another thread's jobs counted here"
        );
    }
}
