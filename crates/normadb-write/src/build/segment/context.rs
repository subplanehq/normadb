//! Build context derivation for segment sidecars.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    EdgeRow, EdgeStateRow, MentionStateRow, NodeRow, VersionRow, VersionStateRow,
};
use normadb_types::{
    compute_member_shadows, compute_shadows, Day, EdgeId, MentionId, NodeId, ResolutionMember,
    Result, ShadowRecord, TargetType, Tx, VersionId, VersionKey,
};

use crate::build::erasure::erasure_node;
use crate::build::resolution::{is_resolution_member, resolution_member, SupersessionPolicy};
use crate::build::snapshot::parse_target_type;

use super::data::corrupt;
use super::SegmentData;

/// A version of a version key known outside the segment, with the facts
/// its resolution-set membership depends on.
#[derive(Clone, Debug)]
pub struct KeyVersion<'a> {
    /// The content row.
    pub row: Cow<'a, VersionRow>,
    /// The latest state row.
    pub state: Cow<'a, VersionStateRow>,
    /// The batch that created it (`batch_id` of its state row at
    /// `created_tx`), if known.
    pub created_batch: Option<Cow<'a, str>>,
}

/// Rows of the database outside the segment, as of the segment's build
/// commit. Implemented by every [`Snapshot`](crate::build::snapshot::Snapshot).
pub trait ContextSource {
    /// A node row.
    fn node_row(&self, id: NodeId) -> Option<Cow<'_, NodeRow>>;
    /// The latest version state row.
    fn latest_version_state(&self, id: VersionId) -> Option<Cow<'_, VersionStateRow>>;
    /// An edge row.
    fn edge_row(&self, id: EdgeId) -> Option<Cow<'_, EdgeRow>>;
    /// The latest edge state row.
    fn latest_edge_state(&self, id: EdgeId) -> Option<Cow<'_, EdgeStateRow>>;
    /// The latest mention state row.
    fn latest_mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>>;
    /// Every version of `key` with a content row and a state row, by
    /// `version_id`.
    fn key_versions(&self, key: &VersionKey) -> Vec<KeyVersion<'_>>;
    /// Whether a batch is withdrawn.
    fn batch_withdrawn(&self, batch_id: &str) -> bool;
}

/// A [`ContextSource`] with no rows (a database with no other segment).
#[derive(Copy, Clone, Debug, Default)]
pub struct EmptyContext;

impl ContextSource for EmptyContext {
    fn node_row(&self, _: NodeId) -> Option<Cow<'_, NodeRow>> {
        None
    }
    fn latest_version_state(&self, _: VersionId) -> Option<Cow<'_, VersionStateRow>> {
        None
    }
    fn edge_row(&self, _: EdgeId) -> Option<Cow<'_, EdgeRow>> {
        None
    }
    fn latest_edge_state(&self, _: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
        None
    }
    fn latest_mention_state(&self, _: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        None
    }
    fn key_versions(&self, _: &VersionKey) -> Vec<KeyVersion<'_>> {
        Vec::new()
    }
    fn batch_withdrawn(&self, _: &str) -> bool {
        false
    }
}

/// The immutable attributes of a node that sidecars read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeMeta {
    /// Node kind.
    pub kind: String,
    /// Scope.
    pub scope: String,
    /// Attributes (node facets).
    pub attrs: BTreeMap<String, String>,
}

/// An edge the segment indexes, with the state it is indexed at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedEdge {
    /// The edge's content row (from this or an older segment).
    pub edge: EdgeRow,
    /// Its latest state row, which is in this segment.
    pub state: EdgeStateRow,
}

/// Everything outside the segment's own content rows that its sidecars read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SidecarBuildContext {
    /// Every node referenced by the segment's versions and indexed edges.
    pub nodes: BTreeMap<NodeId, NodeMeta>,
    /// The build-time state of every version of the segment.
    pub version_states: BTreeMap<VersionId, VersionStateRow>,
    /// The edges the segment indexes (spec 04 §6), by `edge_id`.
    pub indexed_edges: Vec<IndexedEdge>,
    /// Resolved targets of the mentions that indexed edges point to.
    pub mention_targets: BTreeMap<MentionId, NodeId>,
    /// The version key of every version of the segment.
    pub version_keys: BTreeMap<VersionId, VersionKey>,
    /// For every key of a version of the segment, the members it would
    /// have in a resolution set at the build commit (`verified` and not
    /// withdrawn, erased included), from the other segments **and** the
    /// segment's own rows, by `version_id`. Whether the key actually has a
    /// resolution set depends on its node kind's `supersession`
    /// ([`SidecarBuildContext::shadows`]).
    pub resolution_sets: BTreeMap<VersionKey, Vec<ResolutionMember>>,
}

fn latest_by<T, K: Ord + Copy>(rows: &[T], key: impl Fn(&T) -> (K, Tx)) -> BTreeMap<K, &T> {
    let mut out: BTreeMap<K, &T> = BTreeMap::new();
    for r in rows {
        let (k, tx) = key(r);
        match out.get(&k) {
            Some(cur) if key(cur).1 >= tx => {}
            _ => {
                out.insert(k, r);
            }
        }
    }
    out
}

/// The keys of the segment's versions and, per key, its resolution-set
/// members at the build commit: versions of the key in `others`, overlaid
/// with the segment's own state rows and withdrawals, plus the segment's own
/// versions at their build-time state.
fn derive_resolution_sets(
    data: &SegmentData,
    others: &dyn ContextSource,
    own_vs: &BTreeMap<VersionId, &VersionStateRow>,
    version_states: &BTreeMap<VersionId, VersionStateRow>,
) -> (
    BTreeMap<VersionId, VersionKey>,
    BTreeMap<VersionKey, Vec<ResolutionMember>>,
) {
    let own_withdrawn: BTreeSet<&str> = data
        .withdrawals
        .iter()
        .map(|w| w.batch_id.as_str())
        .collect();
    let withdrawn =
        |b: Option<&str>| b.is_some_and(|b| own_withdrawn.contains(b) || others.batch_withdrawn(b));
    let own_batches: BTreeMap<(VersionId, Tx), &str> = data
        .version_state
        .iter()
        .map(|s| ((s.version_id, s.tx), s.batch_id.as_str()))
        .collect();

    let version_keys: BTreeMap<VersionId, VersionKey> = data
        .versions
        .iter()
        .map(|v| (v.version_id, VersionKey::new(v.node_id, v.variant.clone())))
        .collect();
    let keys: BTreeSet<&VersionKey> = version_keys.values().collect();
    let mut resolution_sets = BTreeMap::new();
    for key in keys {
        let mut members: BTreeMap<VersionId, ResolutionMember> = BTreeMap::new();
        for kv in others.key_versions(key) {
            let id = kv.row.version_id;
            let state: &VersionStateRow = match own_vs.get(&id) {
                Some(own) if own.tx > kv.state.tx => own,
                _ => &kv.state,
            };
            let created = kv
                .created_batch
                .as_deref()
                .or_else(|| own_batches.get(&(id, kv.row.created_tx)).copied());
            if is_resolution_member(state, withdrawn(created)) {
                members.insert(id, resolution_member(&kv.row, state));
            }
        }
        for v in data
            .versions
            .iter()
            .filter(|v| v.node_id == key.node_id && v.variant == key.variant)
        {
            let Some(state) = version_states.get(&v.version_id) else {
                continue;
            };
            let created = own_batches.get(&(v.version_id, v.created_tx)).copied();
            if is_resolution_member(state, withdrawn(created)) {
                members.insert(v.version_id, resolution_member(v, state));
            }
        }
        resolution_sets.insert(key.clone(), members.into_values().collect());
    }
    (version_keys, resolution_sets)
}

impl SidecarBuildContext {
    /// Derives the context of `data` from its own rows and `others`, the
    /// rows of other segments as of the build commit.
    ///
    /// * A version's state is its latest state row in either.
    /// * An edge is indexed when it has a state row in `data` and no later
    ///   state row in `others`; it is indexed at its latest state in `data`.
    /// * A mention target is the `node_id` of the mention's latest state.
    /// * A node has no attributes once they, or the node, are erased, by an
    ///   erasure in either.
    /// * The resolution set of each key of the segment's versions holds the
    ///   `verified`, non-withdrawn versions of the key in either, at their
    ///   latest state (so the segment's own state changes and withdrawals
    ///   count: intra-batch supersession is baked in).
    ///
    /// # Errors
    ///
    /// `corrupt` if a version has no state row, an indexed edge has no
    /// content row, or a referenced node is unknown.
    pub fn derive(data: &SegmentData, others: &dyn ContextSource) -> Result<Self> {
        let own_vs = latest_by(&data.version_state, |s| (s.version_id, s.tx));
        let mut version_states = BTreeMap::new();
        for v in &data.versions {
            let own = own_vs.get(&v.version_id).copied();
            let other = others.latest_version_state(v.version_id);
            let state = match (own, other) {
                (Some(a), Some(b)) => {
                    if b.tx > a.tx {
                        b.into_owned()
                    } else {
                        a.clone()
                    }
                }
                (Some(a), None) => a.clone(),
                (None, Some(b)) => b.into_owned(),
                (None, None) => {
                    return Err(corrupt(format!(
                        "version {} has no state row at build time",
                        v.version_id
                    )))
                }
            };
            version_states.insert(v.version_id, state);
        }

        let own_edges: BTreeMap<EdgeId, &EdgeRow> =
            data.edges.iter().map(|e| (e.edge_id, e)).collect();
        let own_es = latest_by(&data.edge_state, |s| (s.edge_id, s.tx));
        let mut indexed_edges = Vec::new();
        for (&id, &state) in &own_es {
            if others
                .latest_edge_state(id)
                .is_some_and(|o| o.tx > state.tx)
            {
                continue;
            }
            let edge = match own_edges.get(&id) {
                Some(e) => (*e).clone(),
                None => others
                    .edge_row(id)
                    .ok_or_else(|| corrupt(format!("edge {id} has state but no content row")))?
                    .into_owned(),
            };
            indexed_edges.push(IndexedEdge {
                edge,
                state: state.clone(),
            });
        }

        let own_ms = latest_by(&data.mention_state, |s| (s.mention_id, s.tx));
        let mut mention_targets = BTreeMap::new();
        for e in &indexed_edges {
            let Some(m) = e.edge.dst_mention else {
                continue;
            };
            let own = own_ms.get(&m).copied();
            let other = others.latest_mention_state(m);
            let node = match (own, other.as_deref()) {
                (Some(a), Some(b)) => (if b.tx > a.tx { b } else { a }).node_id,
                (a, b) => a.or(b).and_then(|s| s.node_id),
            };
            if let Some(n) = node {
                mention_targets.insert(m, n);
            }
        }

        let own_nodes: BTreeMap<NodeId, &NodeRow> =
            data.nodes.iter().map(|n| (n.node_id, n)).collect();
        let mut wanted: BTreeSet<NodeId> = own_nodes.keys().copied().collect();
        wanted.extend(data.versions.iter().map(|v| v.node_id));
        for e in &indexed_edges {
            wanted.insert(e.edge.src_node);
            wanted.extend(e.edge.dst_node);
        }
        wanted.extend(mention_targets.values().copied());
        let erased: BTreeSet<NodeId> = data
            .erasures
            .iter()
            .filter(|e| parse_target_type(&e.target_type).is_some_and(TargetType::is_node))
            .filter_map(|e| erasure_node(e.target_id))
            .collect();
        let mut nodes = BTreeMap::new();
        for id in wanted {
            let row = match own_nodes.get(&id) {
                Some(r) => Cow::Borrowed(*r),
                None => others
                    .node_row(id)
                    .ok_or_else(|| corrupt(format!("node {id} is referenced but unknown")))?,
            };
            nodes.insert(
                id,
                NodeMeta {
                    kind: row.kind.clone(),
                    scope: row.scope.clone(),
                    attrs: if erased.contains(&id) {
                        BTreeMap::new()
                    } else {
                        row.attrs.clone()
                    },
                },
            );
        }
        let (version_keys, resolution_sets) =
            derive_resolution_sets(data, others, &own_vs, &version_states);
        Ok(Self {
            nodes,
            version_states,
            indexed_edges,
            mention_targets,
            version_keys,
            resolution_sets,
        })
    }

    /// The shadow records at the build commit of every version of the
    /// segment that has any (spec 09 §3.1): members of a resolution set of
    /// a kind with `supersession = true`. Versions outside every resolution
    /// set (not verified, withdrawn, or of an exempt kind) have none.
    ///
    /// # Errors
    ///
    /// `corrupt` if a version's node is missing from the context.
    pub fn shadows(
        &self,
        policy: &SupersessionPolicy,
    ) -> Result<BTreeMap<VersionId, Vec<ShadowRecord>>> {
        let mut by_key: BTreeMap<&VersionKey, Vec<VersionId>> = BTreeMap::new();
        for (vid, key) in &self.version_keys {
            by_key.entry(key).or_default().push(*vid);
        }
        let mut out = BTreeMap::new();
        for (key, vids) in by_key {
            let kind = &self
                .nodes
                .get(&key.node_id)
                .ok_or_else(|| {
                    corrupt(format!(
                        "node {} missing from the build context",
                        key.node_id
                    ))
                })?
                .kind;
            if !policy.applies(kind) {
                continue;
            }
            let Some(members) = self.resolution_sets.get(key) else {
                continue;
            };
            if let [vid] = vids.as_slice() {
                let Some(me) = members.iter().find(|m| m.version_id == *vid) else {
                    continue;
                };
                let sh = compute_member_shadows(me, members);
                if !sh.is_empty() {
                    out.insert(*vid, sh);
                }
            } else {
                let mine: BTreeSet<VersionId> = vids.into_iter().collect();
                for (id, sh) in compute_shadows(members) {
                    if !sh.is_empty() && mine.contains(&id) {
                        out.insert(id, sh);
                    }
                }
            }
        }
        Ok(out)
    }

    /// `valid_from` at build time for every version, for
    /// [`sort_segment_data`](crate::build::segment::sort_segment_data).
    #[must_use]
    pub fn valid_from_map(&self) -> BTreeMap<VersionId, Day> {
        self.version_states
            .iter()
            .map(|(id, s)| (*id, s.valid_from))
            .collect()
    }
}
