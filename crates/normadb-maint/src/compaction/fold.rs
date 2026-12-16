use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::VectorRow;
use normadb_store::{LexicalFieldStats, Manifest, SegmentEntry};
use normadb_types::{EdgeId, MentionId, NodeId, SegmentId, Tx, VersionId, VersionKey};
use normadb_write::build::segment::SegmentData;
use normadb_write::build::SnapshotView;

/// Every commit number a segment's rows carry.
pub(super) fn row_txs(d: &SegmentData) -> BTreeSet<Tx> {
    let mut s = BTreeSet::new();
    s.extend(d.nodes.iter().map(|r| r.created_tx));
    s.extend(d.uri_aliases.iter().map(|r| r.created_tx));
    s.extend(d.node_state.iter().map(|r| r.tx));
    s.extend(d.versions.iter().map(|r| r.created_tx));
    s.extend(d.version_state.iter().map(|r| r.tx));
    s.extend(d.edges.iter().map(|r| r.created_tx));
    s.extend(d.edge_state.iter().map(|r| r.tx));
    s.extend(d.mentions.iter().map(|r| r.created_tx));
    s.extend(d.mention_state.iter().map(|r| r.tx));
    s.extend(d.reviews.iter().map(|r| r.tx));
    s.extend(d.acl_sets.iter().map(|r| r.created_tx));
    s.extend(d.erasures.iter().map(|r| r.tx));
    s.extend(d.withdrawals.iter().map(|r| r.tx));
    s
}

/// Items with any row in a segment outside the inputs, and the version keys
/// of which any version has a version row or a version state row there.
#[derive(Debug, Default)]
pub(super) struct Protected {
    pub(super) nodes: BTreeSet<NodeId>,
    pub(super) versions: BTreeSet<VersionId>,
    pub(super) edges: BTreeSet<EdgeId>,
    pub(super) mentions: BTreeSet<MentionId>,
    pub(super) keys: BTreeSet<VersionKey>,
}

impl Protected {
    /// Whether every state row of version `v` must be kept: it, or any
    /// version of its key, has a row outside the inputs.
    pub(super) fn version(&self, snap: &dyn SnapshotView, v: VersionId) -> bool {
        self.versions.contains(&v) || snap.version_key(v).is_some_and(|k| self.keys.contains(&*k))
    }

    pub(super) fn add(&mut self, d: &SegmentData, snap: &dyn SnapshotView) {
        self.keys.extend(
            d.versions
                .iter()
                .map(|r| VersionKey::new(r.node_id, r.variant.clone())),
        );
        self.keys.extend(
            d.version_state
                .iter()
                .filter_map(|r| snap.version_key(r.version_id).map(Cow::into_owned)),
        );
        self.nodes.extend(d.node_state.iter().map(|r| r.node_id));
        self.versions
            .extend(d.versions.iter().map(|r| r.version_id));
        self.versions
            .extend(d.version_state.iter().map(|r| r.version_id));
        self.edges.extend(d.edges.iter().map(|r| r.edge_id));
        self.edges.extend(d.edge_state.iter().map(|r| r.edge_id));
        self.mentions
            .extend(d.mentions.iter().map(|r| r.mention_id));
        self.mentions
            .extend(d.mention_state.iter().map(|r| r.mention_id));
        self.mentions
            .extend(d.edges.iter().filter_map(|e| e.dst_mention));
    }
}

pub(super) fn add_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    from: &BTreeMap<String, LexicalFieldStats>,
) {
    for (f, s) in from {
        let e = into.entry(f.clone()).or_default();
        e.docs = e.docs.saturating_add(s.docs);
        e.total_len = e.total_len.saturating_add(s.total_len);
    }
}

pub(super) fn sub_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    from: &BTreeMap<String, LexicalFieldStats>,
) {
    for (f, s) in from {
        if let Some(e) = into.get_mut(f) {
            e.docs = e.docs.saturating_sub(s.docs);
            e.total_len = e.total_len.saturating_sub(s.total_len);
        }
    }
}

/// Moves every vector row one input holds for a passage of another input
/// into that input; returns how many rows moved.
pub(super) fn rehome_vectors(data: &mut BTreeMap<SegmentId, SegmentData>) -> u64 {
    let wanted: BTreeSet<VersionId> = data
        .values()
        .flat_map(SegmentData::added_vector_versions)
        .collect();
    if wanted.is_empty() {
        return 0;
    }
    let owner: BTreeMap<VersionId, SegmentId> = data
        .iter()
        .flat_map(|(id, d)| {
            d.versions
                .iter()
                .filter(|v| wanted.contains(&v.version_id))
                .map(move |v| (v.version_id, *id))
        })
        .collect();
    let mut moving: BTreeMap<SegmentId, BTreeMap<String, Vec<VectorRow>>> = BTreeMap::new();
    let mut moved = 0usize;
    for (id, d) in &mut *data {
        for (space, rows) in &mut d.vectors {
            let mut kept = Vec::with_capacity(rows.len());
            let mut out: BTreeMap<SegmentId, Vec<VectorRow>> = BTreeMap::new();
            for r in rows.drain(..) {
                match owner.get(&r.version_id) {
                    Some(to) if to != id => out.entry(*to).or_default().push(r),
                    _ => kept.push(r),
                }
            }
            *rows = kept;
            for (to, rows) in out {
                moved += rows.len();
                moving
                    .entry(to)
                    .or_default()
                    .entry(space.clone())
                    .or_default()
                    .extend(rows);
            }
        }
        d.vectors.retain(|_, rows| !rows.is_empty());
    }
    for (to, spaces) in moving {
        if let Some(d) = data.get_mut(&to) {
            for (space, rows) in spaces {
                d.vectors.entry(space).or_default().extend(rows);
            }
        }
    }
    u64::try_from(moved).unwrap_or(u64::MAX)
}

/// The live segments holding the passages of vectors `data` holds for
/// passages of other segments, outside `inputs`, ascending, as many as fit
/// with `inputs` within `cap` passages.
pub(super) fn further_homes(
    base: &Manifest,
    snap: &dyn SnapshotView,
    data: &BTreeMap<SegmentId, SegmentData>,
    inputs: &BTreeSet<SegmentId>,
    cap: u64,
) -> Vec<SegmentEntry> {
    let homes: BTreeSet<SegmentId> = data
        .values()
        .flat_map(SegmentData::added_vector_versions)
        .filter_map(|v| snap.version(v)?.segment())
        .filter(|id| !inputs.contains(id))
        .collect();
    let mut passages: u64 = inputs
        .iter()
        .filter_map(|id| base.segment(*id))
        .map(|s| u64::from(s.rows.passages))
        .sum();
    let mut out = Vec::new();
    for entry in homes.iter().filter_map(|id| base.segment(*id)) {
        passages = passages.saturating_add(u64::from(entry.rows.passages));
        if passages > cap {
            break;
        }
        out.push(entry.clone());
    }
    out
}
