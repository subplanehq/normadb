use std::collections::{BTreeMap, BTreeSet};

use crate::build::{AssignedIds, SegmentData, SnapshotView, StagedBatch};
use normadb_canonical::{EdgeStateRow, VersionStateRow};
use normadb_store::{LexicalFieldStats, Manifest};
use normadb_types::{
    edge_state_hash, version_state_hash, EdgeId, Sha256, StateHashInput, TargetType, VersionId,
};
use serde_json::Value;

use crate::commit::committer::{add_stats, PriorCommit};
use crate::commit::group::StateHash;

fn state_input(s: &VersionStateRow) -> StateHashInput<'_> {
    StateHashInput {
        tx: s.tx,
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        lifecycle: s.lifecycle,
        tier: &s.tier,
        flags: s.flags,
        acl_set_id: s.acl_set_id,
    }
}

fn edge_input(s: &EdgeStateRow) -> StateHashInput<'_> {
    StateHashInput {
        tx: s.tx,
        valid_from: s.valid_from,
        valid_to: s.valid_to,
        asserted_at: s.asserted_at,
        lifecycle: s.lifecycle,
        tier: &s.tier,
        flags: s.flags,
        acl_set_id: s.acl_set_id,
    }
}

/// The state hash of a version state row.
#[must_use]
pub fn version_row_hash(s: &VersionStateRow) -> Sha256 {
    version_state_hash(&state_input(s))
}

/// The state hash of an edge state row.
#[must_use]
pub fn edge_row_hash(s: &EdgeStateRow) -> Sha256 {
    edge_state_hash(&edge_input(s), s.end_asserted_at)
}

/// The current state hash of an item of `snap`, if it has a state.
#[must_use]
pub fn current_state_hash(snap: &dyn SnapshotView, t: TargetType, id: u64) -> Option<Sha256> {
    match t {
        TargetType::Version => {
            let v = VersionId::new(id)?;
            snap.version_state(v).map(|s| version_row_hash(&s))
        }
        TargetType::Edge => {
            let e = EdgeId::new(id)?;
            snap.edge_state(e).map(|s| edge_row_hash(&s))
        }
        TargetType::Mention | TargetType::Node | TargetType::NodeAttrs => None,
    }
}

/// Every batch's state hashes in `data`, ascending by type and ID within
/// each batch, in one pass over the state rows.
#[must_use]
pub(super) fn batch_state_hashes_by_batch(data: &SegmentData) -> BTreeMap<String, Vec<StateHash>> {
    let mut versions: BTreeMap<u64, &VersionStateRow> = BTreeMap::new();
    for s in &data.version_state {
        versions.insert(s.version_id.get(), s);
    }
    let mut edges: BTreeMap<u64, &EdgeStateRow> = BTreeMap::new();
    for s in &data.edge_state {
        edges.insert(s.edge_id.get(), s);
    }
    let mut out: BTreeMap<String, Vec<StateHash>> = BTreeMap::new();
    for (id, s) in versions {
        out.entry(s.batch_id.clone()).or_default().push(StateHash {
            target_type: TargetType::Version,
            target_id: id,
            state_hash: version_row_hash(s),
        });
    }
    for (id, s) in edges {
        out.entry(s.batch_id.clone()).or_default().push(StateHash {
            target_type: TargetType::Edge,
            target_id: id,
            state_hash: edge_row_hash(s),
        });
    }
    out
}

/// The state hash of every version and edge whose last state row in
/// `data` (sorted rows) carries `batch_id`, ascending by type and ID.
#[must_use]
pub fn batch_state_hashes(data: &SegmentData, batch_id: &str) -> Vec<StateHash> {
    let mut versions: BTreeMap<u64, &VersionStateRow> = BTreeMap::new();
    for s in &data.version_state {
        versions.insert(s.version_id.get(), s);
    }
    let mut edges: BTreeMap<u64, &EdgeStateRow> = BTreeMap::new();
    for s in &data.edge_state {
        edges.insert(s.edge_id.get(), s);
    }
    let mut out = Vec::new();
    for (id, s) in versions {
        if s.batch_id == batch_id {
            out.push(StateHash {
                target_type: TargetType::Version,
                target_id: id,
                state_hash: version_row_hash(s),
            });
        }
    }
    for (id, s) in edges {
        if s.batch_id == batch_id {
            out.push(StateHash {
                target_type: TargetType::Edge,
                target_id: id,
                state_hash: edge_row_hash(s),
            });
        }
    }
    out
}

/// The IDs a batch committed through the write-ahead log was assigned,
/// recovered from the entry's rows: the creator of an item is the batch of
/// its first state row in the entry, IDs are drawn in batch row order, and
/// new nodes are named by their URIs.
#[must_use]
pub fn recover_assigned_wal(batch: &StagedBatch, data: &SegmentData) -> AssignedIds {
    let bid = batch.meta.batch_id.as_str();
    let mut vcreator: BTreeMap<VersionId, &str> = BTreeMap::new();
    for s in &data.version_state {
        vcreator.entry(s.version_id).or_insert(&s.batch_id);
    }
    let mut ecreator: BTreeMap<EdgeId, &str> = BTreeMap::new();
    for s in &data.edge_state {
        ecreator.entry(s.edge_id).or_insert(&s.batch_id);
    }
    let mut mcreator: BTreeMap<normadb_types::MentionId, &str> = BTreeMap::new();
    for s in &data.mention_state {
        mcreator.entry(s.mention_id).or_insert(&s.batch_id);
    }
    let uris: BTreeSet<&str> = batch.nodes.iter().map(|n| n.uri.as_str()).collect();
    let mut a = AssignedIds::default();
    for n in &data.nodes {
        if uris.contains(n.uri.as_str()) {
            a.nodes.insert(n.uri.clone(), n.node_id);
        }
    }
    let mut versions: Vec<VersionId> = data
        .versions
        .iter()
        .map(|v| v.version_id)
        .filter(|v| vcreator.get(v) == Some(&bid))
        .collect();
    let mut edges: Vec<EdgeId> = data
        .edges
        .iter()
        .map(|e| e.edge_id)
        .filter(|e| ecreator.get(e) == Some(&bid))
        .collect();
    let mut mentions: Vec<normadb_types::MentionId> = data
        .mentions
        .iter()
        .map(|m| m.mention_id)
        .filter(|m| mcreator.get(m) == Some(&bid))
        .collect();
    versions.sort_unstable();
    edges.sort_unstable();
    mentions.sort_unstable();
    if versions.len() != batch.versions.len()
        || edges.len() != batch.edges.len()
        || mentions.len() != batch.mentions.len()
    {
        tracing::warn!(batch = %bid, "the WAL entry does not match the batch");
        return a;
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

pub(super) fn added_counts(d: &SegmentData) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for (name, n) in [
        ("nodes", d.nodes.len()),
        ("versions", d.versions.len()),
        ("passages", d.passages.len()),
        ("edges", d.edges.len()),
        ("mentions", d.mentions.len()),
        ("reviews", d.reviews.len()),
    ] {
        if n > 0 {
            m.insert(name.to_owned(), u64::try_from(n).unwrap_or(u64::MAX));
        }
    }
    m
}

/// Appends every row of `src` to `dst`.
pub(crate) fn append_rows(dst: &mut SegmentData, src: SegmentData) {
    dst.nodes.extend(src.nodes);
    dst.uri_aliases.extend(src.uri_aliases);
    dst.node_state.extend(src.node_state);
    dst.versions.extend(src.versions);
    dst.text_blocks.extend(src.text_blocks);
    dst.version_state.extend(src.version_state);
    dst.passages.extend(src.passages);
    for (k, v) in src.vectors {
        dst.vectors.entry(k).or_default().extend(v);
    }
    dst.edges.extend(src.edges);
    dst.edge_state.extend(src.edge_state);
    dst.mentions.extend(src.mentions);
    dst.mention_state.extend(src.mention_state);
    dst.reviews.extend(src.reviews);
    dst.acl_sets.extend(src.acl_sets);
    dst.erasures.extend(src.erasures);
    dst.withdrawals.extend(src.withdrawals);
}

/// What a write-ahead log flush or a compaction removes from and adds to
/// the head's `lexical_stats`: the contributions of the replaced rows and
/// of their replacement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LexicalStatsDelta {
    /// Statistics the replaced entries or segments contributed.
    pub removed: BTreeMap<String, LexicalFieldStats>,
    /// Statistics of the new segments.
    pub added: BTreeMap<String, LexicalFieldStats>,
}

impl LexicalStatsDelta {
    /// Applies the change to the totals of the head it commits on.
    pub(crate) fn apply(&self, totals: &mut BTreeMap<String, LexicalFieldStats>) {
        sub_stats(totals, &self.removed);
        add_stats(totals, &self.added);
    }
}

fn sub_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    delta: &BTreeMap<String, LexicalFieldStats>,
) {
    for (k, v) in delta {
        if let Some(e) = into.get_mut(k) {
            e.docs = e.docs.saturating_sub(v.docs);
            e.total_len = e.total_len.saturating_sub(v.total_len);
        }
    }
}

pub(crate) fn prior_from_manifest(m: &Manifest, sha: Sha256, batch_id: &str) -> PriorCommit {
    let tx = m.tx;
    let triggered_by_batch = m
        .summary
        .extra
        .get("triggered_by_batch")
        .and_then(Value::as_object)
        .map(|o| {
            o.iter()
                .filter_map(|(k, v)| v.as_u64().map(|n| (k.clone(), n)))
                .collect()
        })
        .unwrap_or_default();
    PriorCommit {
        tx,
        sha,
        kind: m.kind,
        segments: m
            .segments
            .iter()
            .filter(|s| s.tx_min == tx && s.tx_max == tx)
            .cloned()
            .collect(),
        triggered: m.summary.triggered,
        wal: m.wal.iter().find(|w| w.tx == tx).cloned(),
        triggered_by_batch,
        request_digest: crate::commit::idempotency::recorded_digest(&m.summary.extra, batch_id),
    }
}
