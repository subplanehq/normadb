//! Pure segment assembly: canonical row order (spec 02 §4.1), every
//! segment sidecar (spec 04 §3–§10), canonical and sidecar file writing
//! (spec 02 §3, §4.2) and sidecar rebuilds from canonical files
//! (G-REBUILD, spec 09 §1).
//!
//! # What a sidecar is a function of
//!
//! A sidecar's bytes depend only on
//!
//! 1. the segment's own logical rows ([`SegmentData`]),
//! 2. the **build context** ([`SidecarBuildContext`]): the state the rows had
//!    at the segment's build commit, taken from the segment itself and from
//!    the rows of *other* live segments with `tx` strictly below the
//!    segment's `tx_max`,
//! 3. the Domain Pack and the layout epoch.
//!
//! Rows written by other segments of the same commit (the committer's
//! trigger segment) are excluded from the context on purpose: the builder
//! cannot see them, and the committer supersedes the affected entries with
//! state patches and tombstones instead (spec 03 §7, spec 04 §11).
//!
//! Every sidecar is built independently from shared read-only inputs and
//! collected by name, so the result is identical for any number of threads.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use normadb_canonical::{
    batch_to_vector_rows, batches_to_rows, reassemble_text, rows_to_batch, vector_rows_to_batch,
    AclSetRow, CanonicalFormat, CanonicalRow, EdgeRow, EdgeStateRow, ErasureRow, FileWriteMeta,
    FormatRegistry, MentionRow, MentionStateRow, NodeRow, NodeStateRow, ParquetFormat, PassageRow,
    ReviewRow, TableKind, TextBlockRow, UriAliasRow, VectorRow, VersionRow, VersionStateRow,
    WalTables, WithdrawalRow, FORMAT_PARQUET,
};
use normadb_pack::model::{FacetTarget, LexicalSource, VectorMetric as PackMetric};
use normadb_pack::DomainPack;
use normadb_sidecar::{
    build_bitmaps, build_graph_direction, build_hints, build_lexical, build_rows, build_temporal,
    build_uri, build_vector, build_vector_streaming, ContainerParams, GraphDirection,
    GraphEdgeInput, RedirectRow, RowsInput, RowsSidecar, RowsVersion, StreamedFile,
    StreamedFileWriter, TempLocation, TemporalVersion, VectorCodeSource, VectorMetric,
    VectorSpaceParams, VersionAttrs,
};
use normadb_store::{
    layout, CanonicalFileRef, DatabaseStore, FileRef, IndexFileRef, LexicalFieldStats, Manifest,
    SegmentEntry, SegmentIdRanges, SegmentRowCounts, SegmentZoneMap, WalEntry,
};
use normadb_types::{
    compute_member_shadows, compute_shadows, Day, DbId, EdgeId, ErrorCode, LayoutEpoch, MentionId,
    NodeClass, NodeId, NormaError, PassageOrd, ResolutionMember, Result, SegmentId, ShadowRecord,
    Tx, VersionId, VersionKey,
};
use rayon::prelude::*;

use crate::analyzers::PackAnalyzers;
use crate::concurrent::OrderedTasks;
use crate::resolution::{is_resolution_member, resolution_member, SupersessionPolicy};
use crate::snapshot::DatabaseSnapshot;

/// The logical rows of one segment, one vector per canonical table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SegmentData {
    /// `nodes`.
    pub nodes: Vec<NodeRow>,
    /// `uri_aliases`.
    pub uri_aliases: Vec<UriAliasRow>,
    /// `node_state`.
    pub node_state: Vec<NodeStateRow>,
    /// `versions`.
    pub versions: Vec<VersionRow>,
    /// `text_blocks`.
    pub text_blocks: Vec<TextBlockRow>,
    /// `version_state`.
    pub version_state: Vec<VersionStateRow>,
    /// `passages`.
    pub passages: Vec<PassageRow>,
    /// `vectors.<space>`, by space name.
    pub vectors: BTreeMap<String, Vec<VectorRow>>,
    /// `edges`.
    pub edges: Vec<EdgeRow>,
    /// `edge_state`.
    pub edge_state: Vec<EdgeStateRow>,
    /// `mentions`.
    pub mentions: Vec<MentionRow>,
    /// `mention_state`.
    pub mention_state: Vec<MentionStateRow>,
    /// `reviews`.
    pub reviews: Vec<ReviewRow>,
    /// `acl_sets`.
    pub acl_sets: Vec<AclSetRow>,
    /// `erasures`.
    pub erasures: Vec<ErasureRow>,
    /// `withdrawals`.
    pub withdrawals: Vec<WithdrawalRow>,
}

impl SegmentData {
    /// The rows as the tables of a write-ahead log entry.
    #[must_use]
    pub fn to_wal_tables(&self) -> WalTables {
        self.clone().into_wal_tables()
    }

    /// The rows as the tables of a write-ahead log entry, moved.
    #[must_use]
    pub fn into_wal_tables(self) -> WalTables {
        WalTables {
            nodes: self.nodes,
            uri_aliases: self.uri_aliases,
            node_state: self.node_state,
            versions: self.versions,
            text_blocks: self.text_blocks,
            version_state: self.version_state,
            passages: self.passages,
            vectors: self.vectors,
            edges: self.edges,
            edge_state: self.edge_state,
            mentions: self.mentions,
            mention_state: self.mention_state,
            reviews: self.reviews,
            acl_sets: self.acl_sets,
            erasures: self.erasures,
            withdrawals: self.withdrawals,
        }
    }

    /// The rows of a decoded write-ahead log entry.
    #[must_use]
    pub fn from_wal_tables(t: WalTables) -> Self {
        Self {
            nodes: t.nodes,
            uri_aliases: t.uri_aliases,
            node_state: t.node_state,
            versions: t.versions,
            text_blocks: t.text_blocks,
            version_state: t.version_state,
            passages: t.passages,
            vectors: t.vectors,
            edges: t.edges,
            edge_state: t.edge_state,
            mentions: t.mentions,
            mention_state: t.mention_state,
            reviews: t.reviews,
            acl_sets: t.acl_sets,
            erasures: t.erasures,
            withdrawals: t.withdrawals,
        }
    }

    /// Whether the segment has no rows at all.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
            && self.uri_aliases.is_empty()
            && self.node_state.is_empty()
            && self.versions.is_empty()
            && self.text_blocks.is_empty()
            && self.version_state.is_empty()
            && self.passages.is_empty()
            && self.vectors.values().all(Vec::is_empty)
            && self.edges.is_empty()
            && self.edge_state.is_empty()
            && self.mentions.is_empty()
            && self.mention_state.is_empty()
            && self.reviews.is_empty()
            && self.acl_sets.is_empty()
            && self.erasures.is_empty()
            && self.withdrawals.is_empty()
    }

    /// The version IDs of the segment's vector rows for passages of
    /// earlier segments: every vector row whose version the segment does
    /// not hold (format 3).
    #[must_use]
    pub fn added_vector_versions(&self) -> BTreeSet<VersionId> {
        let own = self.own_version_ids();
        self.vectors
            .values()
            .flatten()
            .map(|r| r.version_id)
            .filter(|v| !own.contains(v))
            .collect()
    }

    /// The inclusive range of [`Self::added_vector_versions`], as recorded
    /// in the manifest's `ids.added_vectors`.
    #[must_use]
    pub fn added_vector_range(&self) -> Option<[u64; 2]> {
        let added = self.added_vector_versions();
        Some([added.first()?.get(), added.last()?.get()])
    }

    /// The version IDs whose content the segment holds.
    #[must_use]
    pub fn own_version_ids(&self) -> HashSet<VersionId> {
        self.versions.iter().map(|v| v.version_id).collect()
    }

    /// The text of every version of the segment, reassembled from its
    /// blocks. Versions without blocks have empty text.
    ///
    /// # Errors
    ///
    /// `corrupt` if the blocks of a version do not reassemble (a gap, a
    /// duplicate block or invalid UTF-8).
    pub fn version_texts(&self) -> Result<HashMap<VersionId, String>> {
        let mut out = HashMap::with_capacity(self.versions.len());
        match contiguous_block_runs(&self.text_blocks) {
            Some(runs) => {
                for v in &self.versions {
                    let text = match runs.get(&v.version_id) {
                        Some(blocks) => reassemble_text(blocks)?,
                        None => String::new(),
                    };
                    out.insert(v.version_id, text);
                }
            }
            None => {
                let mut by_version: BTreeMap<VersionId, Vec<TextBlockRow>> = BTreeMap::new();
                for b in &self.text_blocks {
                    by_version.entry(b.version_id).or_default().push(b.clone());
                }
                for v in &self.versions {
                    let text = match by_version.get_mut(&v.version_id) {
                        Some(blocks) => {
                            blocks.sort_by_key(|b| b.block_no);
                            reassemble_text(blocks)?
                        }
                        None => String::new(),
                    };
                    out.insert(v.version_id, text);
                }
            }
        }
        Ok(out)
    }
}

/// The blocks of each version as one sub-slice, when every version's blocks
/// are adjacent and ascending by `block_no` (what `sort_segment_data`
/// produces); `None` otherwise. Lets [`SegmentData::version_texts`]
/// reassemble without cloning any block.
fn contiguous_block_runs(blocks: &[TextBlockRow]) -> Option<HashMap<VersionId, &[TextBlockRow]>> {
    let mut runs: HashMap<VersionId, &[TextBlockRow]> = HashMap::new();
    let mut rest = blocks;
    while let Some(first) = rest.first() {
        let len = rest
            .iter()
            .position(|b| b.version_id != first.version_id)
            .unwrap_or(rest.len());
        let (run, tail) = rest.split_at(len);
        if !run
            .windows(2)
            .all(|w| matches!(w, [a, b] if a.block_no < b.block_no))
            || runs.insert(first.version_id, run).is_some()
        {
            return None;
        }
        rest = tail;
    }
    Some(runs)
}

fn corrupt(msg: impl Into<String>) -> NormaError {
    NormaError::corrupt(msg.into())
}

/// Sorts every table into the row order of spec 02 §4.1.
///
/// `version_valid_from` gives the `valid_from` of every version of the
/// segment at build time (see [`SidecarBuildContext::valid_from_map`]).
/// Tables the spec leaves unordered use a total order on their key:
/// `uri_aliases` by URI, `erasures` by `(target_type, target_id, tx)`,
/// `withdrawals` by `(batch_id, tx)`.
///
/// # Errors
///
/// `corrupt` if a version has no entry in `version_valid_from`, two
/// versions share a `version_id`, two passages or two vectors of one space
/// share `(version_id, seq)`, or a text block or passage names a version
/// the segment does not hold. Vectors of versions the segment does not hold
/// (passages of earlier segments, format 3) follow the others, by
/// `(version_id, seq)`.
pub fn sort_segment_data(
    data: &mut SegmentData,
    version_valid_from: &HashMap<VersionId, Day>,
) -> Result<()> {
    let mut keyed: Vec<(Day, NodeId, VersionId, VersionRow)> =
        Vec::with_capacity(data.versions.len());
    for v in data.versions.drain(..) {
        let vf = *version_valid_from.get(&v.version_id).ok_or_else(|| {
            corrupt(format!(
                "no build-time valid_from for version {}",
                v.version_id
            ))
        })?;
        keyed.push((vf, v.node_id, v.version_id, v));
    }
    keyed.sort_by_key(|a| (a.0, a.1, a.2));
    if keyed.windows(2).any(|w| matches!(w, [a, b] if a.2 == b.2)) {
        return Err(corrupt("duplicate version_id in segment"));
    }
    data.versions = keyed.into_iter().map(|k| k.3).collect();
    let ord: HashMap<VersionId, u32> = data
        .versions
        .iter()
        .zip(0u32..)
        .map(|(v, i)| (v.version_id, i))
        .collect();
    let vord = |vid: VersionId, what: &str| -> Result<u32> {
        ord.get(&vid).copied().ok_or_else(|| {
            corrupt(format!(
                "{what} row of version {vid}, which the segment does not hold"
            ))
        })
    };

    let mut blocks = Vec::with_capacity(data.text_blocks.len());
    for b in data.text_blocks.drain(..) {
        blocks.push(((vord(b.version_id, "text_blocks")?, b.block_no), b));
    }
    blocks.sort_by_key(|x| x.0);
    data.text_blocks = blocks.into_iter().map(|x| x.1).collect();

    let mut passages = Vec::with_capacity(data.passages.len());
    for p in data.passages.drain(..) {
        passages.push(((vord(p.version_id, "passages")?, p.seq), p));
    }
    passages.sort_by_key(|x| x.0);
    if passages
        .windows(2)
        .any(|w| matches!(w, [a, b] if a.0 == b.0))
    {
        return Err(corrupt("duplicate (version_id, seq) passage"));
    }
    data.passages = passages.into_iter().map(|x| x.1).collect();

    for (space, rows) in &mut data.vectors {
        let mut keyed = Vec::with_capacity(rows.len());
        for r in rows.drain(..) {
            let key = match ord.get(&r.version_id) {
                Some(o) => (false, u64::from(*o), r.seq),
                None => (true, r.version_id.get(), r.seq),
            };
            keyed.push((key, r));
        }
        keyed.sort_by_key(|x| x.0);
        if keyed.windows(2).any(|w| matches!(w, [a, b] if a.0 == b.0)) {
            return Err(corrupt(format!(
                "vectors.{space}: two vectors for one passage"
            )));
        }
        *rows = keyed.into_iter().map(|x| x.1).collect();
    }
    data.vectors.retain(|_, rows| !rows.is_empty());

    data.nodes.sort_by_key(|n| n.node_id);
    data.uri_aliases.sort_by(|a, b| a.uri.cmp(&b.uri));
    data.node_state.sort_by_key(|s| (s.node_id, s.tx));
    data.version_state.sort_by_key(|s| (s.version_id, s.tx));
    data.edges.sort_by_key(|e| e.edge_id);
    data.edge_state.sort_by_key(|s| (s.edge_id, s.tx));
    data.mentions.sort_by_key(|m| m.mention_id);
    data.mention_state.sort_by_key(|s| (s.mention_id, s.tx));
    data.reviews.sort_by_key(|r| r.review_id);
    data.acl_sets.sort_by_key(|a| a.acl_set_id);
    data.erasures.sort_by(|a, b| {
        (&a.target_type, a.target_id, a.tx).cmp(&(&b.target_type, b.target_id, b.tx))
    });
    data.withdrawals
        .sort_by(|a, b| (&a.batch_id, a.tx).cmp(&(&b.batch_id, b.tx)));
    Ok(())
}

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
/// commit. Implemented by every [`Snapshot`](crate::snapshot::Snapshot).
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
                    attrs: row.attrs.clone(),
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
    /// [`sort_segment_data`].
    #[must_use]
    pub fn valid_from_map(&self) -> HashMap<VersionId, Day> {
        self.version_states
            .iter()
            .map(|(id, s)| (*id, s.valid_from))
            .collect()
    }
}

/// Every sidecar of one segment, with the statistics the manifest records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuiltSidecars {
    /// Sidecar bytes by name (`rows`, `temporal`, `bitmaps`, `graph.out`,
    /// `graph.in`, `hints`, `vector.<space>`, `lexical.<field>`, `uri`).
    pub files: BTreeMap<String, Vec<u8>>,
    /// Per lexical field: passages and total token length in this segment.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The zone map over the segment's versions at build time.
    pub zone: SegmentZoneMap,
}

impl BuiltSidecars {
    /// SHA-256 of every sidecar, by name.
    #[must_use]
    pub fn hashes(&self) -> BTreeMap<String, normadb_types::Sha256> {
        self.files
            .iter()
            .map(|(k, v)| (k.clone(), normadb_types::Sha256::digest(v)))
            .collect()
    }
}

/// One built sidecar: in memory, or in a temporary file.
#[derive(Debug)]
pub enum SidecarFile {
    /// The bytes.
    Memory(Vec<u8>),
    /// A temporary file with its size and SHA-256.
    Streamed(StreamedFile),
}

impl SidecarFile {
    /// The size in bytes.
    #[must_use]
    pub fn size(&self) -> u64 {
        match self {
            Self::Memory(b) => u64::try_from(b.len()).unwrap_or(u64::MAX),
            Self::Streamed(f) => f.size(),
        }
    }

    /// The SHA-256 of the file.
    #[must_use]
    pub fn sha256(&self) -> normadb_types::Sha256 {
        match self {
            Self::Memory(b) => normadb_types::Sha256::digest(b),
            Self::Streamed(f) => f.sha256(),
        }
    }

    /// The bytes, read into memory when streamed.
    ///
    /// # Errors
    ///
    /// The errors of [`StreamedFile::read_to_vec`].
    pub fn into_bytes(self) -> Result<Vec<u8>> {
        match self {
            Self::Memory(b) => Ok(b),
            Self::Streamed(f) => f.read_to_vec(),
        }
    }
}

/// Every sidecar of one segment, the large ones possibly as temporary
/// files: the output of [`build_all_sidecars_streamed`].
#[derive(Debug, Default)]
pub struct StreamedSidecars {
    /// Sidecars by name, as in [`BuiltSidecars::files`].
    pub files: BTreeMap<String, SidecarFile>,
    /// Per lexical field: passages and total token length in this segment.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// The zone map over the segment's versions at build time.
    pub zone: SegmentZoneMap,
}

impl StreamedSidecars {
    /// SHA-256 of every sidecar, by name.
    #[must_use]
    pub fn hashes(&self) -> BTreeMap<String, normadb_types::Sha256> {
        self.files
            .iter()
            .map(|(k, v)| (k.clone(), v.sha256()))
            .collect()
    }

    /// Every sidecar in memory.
    ///
    /// # Errors
    ///
    /// The errors of [`SidecarFile::into_bytes`].
    pub fn into_built(self) -> Result<BuiltSidecars> {
        let mut files = BTreeMap::new();
        for (name, file) in self.files {
            files.insert(name, file.into_bytes()?);
        }
        Ok(BuiltSidecars {
            files,
            lexical_stats: self.lexical_stats,
            zone: self.zone,
        })
    }
}

fn class_name(c: NodeClass) -> &'static str {
    match c {
        NodeClass::Authority => "authority",
        NodeClass::Claim => "claim",
        NodeClass::Entity => "entity",
        NodeClass::Container => "container",
    }
}

enum Job {
    Rows,
    Temporal,
    Bitmaps,
    Graph(GraphDirection),
    Hints,
    Vector(String),
    Lexical(usize),
    Uri,
}

struct Shared<'a> {
    data: &'a SegmentData,
    ctx: &'a SidecarBuildContext,
    pack: &'a DomainPack,
    analyzers: &'a PackAnalyzers,
    params: ContainerParams,
    texts: HashMap<VersionId, String>,
    graph: Vec<GraphEdgeInput>,
    variants: HashMap<VersionId, (&'a str, Option<&'a str>)>,
    shadows: BTreeMap<VersionId, Vec<ShadowRecord>>,
    vector_location: Option<&'a TempLocation>,
}

/// Builds every sidecar of a segment (spec 04 §3–§10). See
/// [`build_all_sidecars_with`].
///
/// # Errors
///
/// As [`build_all_sidecars_with`], and an error if the pack's analyzers do
/// not compile.
pub fn build_all_sidecars(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
) -> Result<BuiltSidecars> {
    let analyzers = PackAnalyzers::compile(pack)?;
    build_all_sidecars_with(data, ctx, pack, &analyzers, layout_epoch, segment_id)
}

/// Builds every sidecar of a segment with precompiled analyzers.
///
/// `data` must be in the row order of [`sort_segment_data`]. Sidecars are
/// built in parallel on the current rayon pool; the bytes do not depend on
/// the number of threads.
///
/// # Errors
///
/// `invalid_request` if `data` is not in row order, names a vector space,
/// node kind or edge kind the pack does not declare, or yields a duplicate
/// sidecar name; `corrupt` if `data` and `ctx` disagree (a version, node or
/// passage missing from one of them); any error of a sidecar encoder.
pub fn build_all_sidecars_with(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
) -> Result<BuiltSidecars> {
    build_sidecar_files(data, ctx, pack, analyzers, layout_epoch, segment_id, None)?.into_built()
}

/// Builds every sidecar of a segment as [`build_all_sidecars_with`] does,
/// byte for byte, except that vector sidecars are built out of core
/// ([`build_vector_streaming`]) into temporary files under `location`
/// instead of in memory.
///
/// # Errors
///
/// As [`build_all_sidecars_with`], and `unavailable` when a temporary file
/// fails.
pub fn build_all_sidecars_streamed(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
    location: &TempLocation,
) -> Result<StreamedSidecars> {
    build_sidecar_files(
        data,
        ctx,
        pack,
        analyzers,
        layout_epoch,
        segment_id,
        Some(location),
    )
}

fn build_sidecar_files(
    data: &SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    layout_epoch: LayoutEpoch,
    segment_id: SegmentId,
    vector_location: Option<&TempLocation>,
) -> Result<StreamedSidecars> {
    let key = |v: &VersionRow| {
        ctx.version_states
            .get(&v.version_id)
            .map(|s| (s.valid_from, v.node_id, v.version_id))
    };
    for w in data.versions.windows(2) {
        let [a, b] = w else { continue };
        if key(a) >= key(b) {
            return Err(NormaError::invalid_request(
                "segment versions are not in (valid_from, node_id, version_id) order",
            ));
        }
    }
    for space in data.vectors.keys() {
        if pack.vector_space_by_name(space).is_none() {
            return Err(NormaError::invalid_request(format!(
                "vectors for space {space:?}, which the pack does not declare"
            )));
        }
    }
    let params = ContainerParams::new(layout_epoch, segment_id, pack.hash());
    let policy = SupersessionPolicy::from_pack(pack);
    let (texts, (graph, shadows)) = rayon::join(
        || data.version_texts(),
        || (graph_inputs(ctx, pack), ctx.shadows(&policy)),
    );
    let graph = graph?;
    let shadows = shadows?;
    let texts = texts?;
    let variants = data
        .versions
        .iter()
        .map(|v| (v.version_id, (v.variant.as_str(), v.title.as_deref())))
        .collect();
    let shared = Shared {
        data,
        ctx,
        pack,
        analyzers,
        params,
        texts,
        graph,
        variants,
        shadows,
        vector_location,
    };

    let mut jobs = vec![
        Job::Rows,
        Job::Temporal,
        Job::Bitmaps,
        Job::Graph(GraphDirection::Out),
        Job::Graph(GraphDirection::In),
        Job::Hints,
    ];
    jobs.extend(
        pack.definition()
            .vector_space
            .iter()
            .map(|s| Job::Vector(s.name.clone())),
    );
    jobs.extend((0..analyzers.fields().len()).map(Job::Lexical));
    jobs.push(Job::Uri);

    let built: Vec<(String, SidecarFile, Option<LexicalFieldStats>)> = jobs
        .par_iter()
        .map(|j| run_job(j, &shared))
        .collect::<Result<_>>()?;

    let mut out = StreamedSidecars {
        zone: zone_map(data, ctx),
        ..Default::default()
    };
    for (name, bytes, stats) in built {
        if let Some(s) = stats {
            let field = name.strip_prefix("lexical.").unwrap_or(&name);
            out.lexical_stats.insert(field.to_owned(), s);
        }
        match out.files.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(bytes);
            }
            Entry::Occupied(slot) => {
                return Err(NormaError::invalid_request(format!(
                    "duplicate sidecar name {}",
                    slot.key()
                )));
            }
        }
    }
    Ok(out)
}

fn zone_map(data: &SegmentData, ctx: &SidecarBuildContext) -> SegmentZoneMap {
    let states = data
        .versions
        .iter()
        .filter_map(|v| ctx.version_states.get(&v.version_id));
    let mut min_from: Option<Day> = None;
    let mut max_to: Option<Day> = None;
    let mut min_asserted: Option<Day> = None;
    let mut has_undated = false;
    let mut assertion = |a: normadb_types::Assertion| match a.as_day() {
        Some(d) => min_asserted = Some(min_asserted.map_or(d, |m| m.min(d))),
        None => has_undated = true,
    };
    for s in states {
        min_from = Some(min_from.map_or(s.valid_from, |d| d.min(s.valid_from)));
        max_to = Some(max_to.map_or(s.valid_to, |d| d.max(s.valid_to)));
        assertion(s.asserted_at);
    }
    for e in &ctx.indexed_edges {
        assertion(e.state.asserted_at);
    }
    let mut scopes = BTreeSet::new();
    let node_ids = data
        .versions
        .iter()
        .map(|v| v.node_id)
        .chain(data.nodes.iter().map(|n| n.node_id));
    for n in node_ids {
        if let Some(m) = ctx.nodes.get(&n) {
            scopes.insert(m.scope.split('/').next().unwrap_or("").to_owned());
        }
    }
    SegmentZoneMap {
        min_valid_from: min_from,
        max_valid_to: max_to,
        min_asserted_at: min_asserted,
        has_undated,
        scopes: scopes.into_iter().collect(),
    }
}

/// The build-time state of a version of the segment.
#[inline]
fn build_state(ctx: &SidecarBuildContext, id: VersionId) -> Result<&VersionStateRow> {
    ctx.version_states
        .get(&id)
        .ok_or_else(|| corrupt(format!("version {id} has no build-time state")))
}

fn node_authority(pack: &DomainPack, ctx: &SidecarBuildContext, id: NodeId) -> Result<u16> {
    let meta = ctx
        .nodes
        .get(&id)
        .ok_or_else(|| corrupt(format!("node {id} missing from the build context")))?;
    pack.node_kind_by_name(&meta.kind)
        .map(|k| k.authority)
        .ok_or_else(|| {
            NormaError::invalid_request(format!(
                "node {id} has kind {:?}, which the pack does not declare",
                meta.kind
            ))
        })
}

fn graph_inputs(ctx: &SidecarBuildContext, pack: &DomainPack) -> Result<Vec<GraphEdgeInput>> {
    let mut out = Vec::with_capacity(ctx.indexed_edges.len());
    for ie in &ctx.indexed_edges {
        let e = &ie.edge;
        let kind = pack.edge_kind_by_name(&e.kind).ok_or_else(|| {
            NormaError::invalid_request(format!(
                "edge {} has kind {:?}, which the pack does not declare",
                e.edge_id, e.kind
            ))
        })?;
        let dst = e.dst_node.or_else(|| {
            e.dst_mention
                .and_then(|m| ctx.mention_targets.get(&m).copied())
        });
        out.push(GraphEdgeInput {
            edge_id: e.edge_id,
            src: e.src_node,
            dst,
            mention_id: e.dst_mention,
            valid_from: ie.state.valid_from,
            valid_to: ie.state.valid_to,
            asserted_at: ie.state.asserted_at,
            end_asserted_at: ie.state.end_asserted_at,
            acl_set_id: ie.state.acl_set_id.get(),
            flags: ie.state.flags.bits(),
            kind: kind.id,
            severity: e.severity,
            lifecycle: ie.state.lifecycle,
            tier_rank: pack.tier_by_name(&ie.state.tier).unwrap_or(0),
            src_authority: node_authority(pack, ctx, e.src_node)?,
            dst_authority: match dst {
                Some(d) => node_authority(pack, ctx, d)?,
                None => 0,
            },
        });
    }
    out.sort_by_key(|g| g.edge_id);
    Ok(out)
}

fn run_job(job: &Job, s: &Shared<'_>) -> Result<(String, SidecarFile, Option<LexicalFieldStats>)> {
    if let Job::Vector(space) = job {
        return Ok((format!("vector.{space}"), vector_sidecar(s, space)?, None));
    }
    let (name, bytes, stats) = run_memory_job(job, s)?;
    Ok((name, SidecarFile::Memory(bytes), stats))
}

fn run_memory_job(
    job: &Job,
    s: &Shared<'_>,
) -> Result<(String, Vec<u8>, Option<LexicalFieldStats>)> {
    Ok(match job {
        Job::Rows => ("rows".to_owned(), rows_sidecar(s)?, None),
        Job::Temporal => {
            let versions: Vec<TemporalVersion> = s
                .data
                .versions
                .iter()
                .map(|v| {
                    let st = build_state(s.ctx, v.version_id)?;
                    Ok(
                        TemporalVersion::new(st.valid_from, st.valid_to, st.asserted_at)
                            .with_shadows(
                                s.shadows.get(&v.version_id).cloned().unwrap_or_default(),
                            ),
                    )
                })
                .collect::<Result<_>>()?;
            (
                "temporal".to_owned(),
                build_temporal(s.params, &versions)?,
                None,
            )
        }
        Job::Bitmaps => ("bitmaps".to_owned(), bitmaps_sidecar(s)?, None),
        Job::Graph(dir) => {
            let name = match dir {
                GraphDirection::Out => "graph.out",
                GraphDirection::In => "graph.in",
            };
            let bytes = build_graph_direction(s.pack, s.params, &s.graph, *dir)?;
            (name.to_owned(), bytes, None)
        }
        Job::Hints => (
            "hints".to_owned(),
            build_hints(s.pack, s.params, &s.graph)?,
            None,
        ),
        Job::Vector(space) => (
            format!("vector.{space}"),
            vector_sidecar_in_memory(s, space)?,
            None,
        ),
        Job::Lexical(i) => {
            let (name, bytes, stats) = lexical_sidecar(s, *i)?;
            (format!("lexical.{name}"), bytes, Some(stats))
        }
        Job::Uri => {
            let mut uris: Vec<(String, NodeId)> =
                Vec::with_capacity(s.data.nodes.len() + s.data.uri_aliases.len());
            uris.extend(s.data.nodes.iter().map(|n| (n.uri.clone(), n.node_id)));
            uris.extend(
                s.data
                    .uri_aliases
                    .iter()
                    .map(|a| (a.uri.clone(), a.node_id)),
            );
            ("uri".to_owned(), build_uri(s.params, &uris)?, None)
        }
    })
}

fn rows_sidecar(s: &Shared<'_>) -> Result<Vec<u8>> {
    let mut lookup_only_passage_counts: HashMap<VersionId, u32> =
        HashMap::with_capacity(s.data.versions.len());
    for p in &s.data.passages {
        let n = lookup_only_passage_counts.entry(p.version_id).or_insert(0);
        *n = n.saturating_add(1);
    }
    let mut lookup_only_block_counts: HashMap<VersionId, u32> =
        HashMap::with_capacity(s.data.versions.len());
    for b in &s.data.text_blocks {
        let n = lookup_only_block_counts.entry(b.version_id).or_insert(0);
        *n = n.saturating_add(1);
    }
    let input = RowsInput {
        versions: s
            .data
            .versions
            .iter()
            .map(|v| RowsVersion {
                version_id: v.version_id,
                node_id: v.node_id,
                passage_count: lookup_only_passage_counts
                    .get(&v.version_id)
                    .copied()
                    .unwrap_or(0),
                block_count: lookup_only_block_counts
                    .get(&v.version_id)
                    .copied()
                    .unwrap_or(0),
            })
            .collect(),
        indexed_edges: s.ctx.indexed_edges.iter().map(|e| e.edge.edge_id).collect(),
        canonical_edges: s.data.edges.iter().map(|e| e.edge_id).collect(),
        redirects: s
            .data
            .node_state
            .iter()
            .map(|r| RedirectRow {
                node_id: r.node_id,
                redirect_to: r.redirect_to,
                tx: r.tx,
            })
            .collect(),
    };
    build_rows(s.params, &input)
}

fn bitmaps_sidecar(s: &Shared<'_>) -> Result<Vec<u8>> {
    let facets = &s.pack.definition().facet;
    let mut attrs = Vec::with_capacity(s.data.versions.len());
    for v in &s.data.versions {
        let st = build_state(s.ctx, v.version_id)?;
        let node =
            s.ctx.nodes.get(&v.node_id).ok_or_else(|| {
                corrupt(format!("node {} missing from the build context", v.node_id))
            })?;
        let kind = s.pack.node_kind_by_name(&node.kind).ok_or_else(|| {
            NormaError::invalid_request(format!(
                "node {} has kind {:?}, which the pack does not declare",
                v.node_id, node.kind
            ))
        })?;
        let flags = (0u8..32)
            .filter(|b| st.flags.bits() & (1u32 << b) != 0)
            .filter_map(|b| s.pack.flag_name_by_bit(b).map(str::to_owned))
            .collect();
        let facet_values = facets
            .iter()
            .filter_map(|f| {
                let src = match f.on {
                    FacetTarget::Node => &node.attrs,
                    FacetTarget::Version => &v.attrs,
                };
                src.get(&f.key).map(|val| (f.name.clone(), val.clone()))
            })
            .collect();
        attrs.push(VersionAttrs {
            node_kind: node.kind.clone(),
            node_class: class_name(kind.class).to_owned(),
            scope: node.scope.clone(),
            variant: (!v.variant.is_empty()).then(|| v.variant.clone()),
            lifecycle: st.lifecycle,
            tier: (!st.tier.is_empty()).then(|| st.tier.clone()),
            acl_set_id: st.acl_set_id.get(),
            flags,
            authority: kind.authority,
            facets: facet_values,
            void: v.void,
            asserted_at: st.asserted_at,
        });
    }
    build_bitmaps(s.params, &attrs)
}

fn vector_space_params(s: &Shared<'_>, space: &str) -> Result<VectorSpaceParams> {
    let def = s
        .pack
        .vector_space_by_name(space)
        .ok_or_else(|| NormaError::invalid_request(format!("unknown vector space {space:?}")))?;
    Ok(VectorSpaceParams {
        dim: def.dim,
        clip: def.resolved_clip(),
        metric: match def.metric {
            PackMetric::Cosine => VectorMetric::Cosine,
            PackMetric::Dot => VectorMetric::Dot,
        },
    })
}

fn passage_ords(data: &SegmentData) -> HashMap<(VersionId, u32), u32> {
    data.passages
        .iter()
        .zip(0u32..)
        .map(|(p, i)| ((p.version_id, p.seq), i))
        .collect()
}

#[cold]
#[inline(never)]
fn vector_without_passage(r: &VectorRow) -> NormaError {
    corrupt(format!(
        "vector of version {} seq {} has no passage",
        r.version_id, r.seq
    ))
}

fn segment_passage_count(data: &SegmentData) -> Result<u32> {
    u32::try_from(data.passages.len())
        .map_err(|_| NormaError::invalid_request("passage count exceeds u32"))
}

/// The vector rows of `space` for the segment's own versions: those of
/// passages of earlier segments are canonical only and get no sidecar
/// entry.
fn own_vector_rows<'d>(data: &'d SegmentData, space: &str) -> Vec<&'d VectorRow> {
    let rows = data.vectors.get(space).map_or(&[][..], Vec::as_slice);
    let added = data.added_vector_versions();
    rows.iter()
        .filter(|r| !added.contains(&r.version_id))
        .collect()
}

fn vector_sidecar_in_memory(s: &Shared<'_>, space: &str) -> Result<Vec<u8>> {
    let params = vector_space_params(s, space)?;
    let pord = passage_ords(s.data);
    let rows = own_vector_rows(s.data, space);
    let mut codes = Vec::with_capacity(rows.len());
    for r in rows {
        let ord = pord
            .get(&(r.version_id, r.seq))
            .ok_or_else(|| vector_without_passage(r))?;
        codes.push((PassageOrd::new(*ord), params.quantize(&r.vector)?));
    }
    let p = segment_passage_count(s.data)?;
    build_vector(s.params, params, p, &codes)
}

struct SegmentVectorCodes<'a> {
    rows: &'a [VectorRow],
    ords: &'a [u32],
    space: VectorSpaceParams,
}

impl VectorCodeSource for SegmentVectorCodes<'_> {
    fn len(&self) -> usize {
        self.rows.len()
    }

    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
        for (r, &ord) in self.rows.iter().zip(self.ords) {
            let code = self.space.quantize(&r.vector)?;
            visit(PassageOrd::new(ord), code.as_slice())?;
        }
        Ok(())
    }
}

fn vector_sidecar(s: &Shared<'_>, space: &str) -> Result<SidecarFile> {
    let Some(location) = s.vector_location else {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    };
    let params = vector_space_params(s, space)?;
    let all = s.data.vectors.get(space).map_or(&[][..], Vec::as_slice);
    let own = s.data.own_version_ids();
    let own_len = all
        .iter()
        .position(|r| !own.contains(&r.version_id))
        .unwrap_or(all.len());
    let (rows, added) = all.split_at(own_len);
    if added.iter().any(|r| own.contains(&r.version_id)) {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    }
    drop(own);
    let pord = passage_ords(s.data);
    let mut ords = Vec::with_capacity(rows.len());
    for r in rows {
        let ord = pord
            .get(&(r.version_id, r.seq))
            .ok_or_else(|| vector_without_passage(r))?;
        ords.push(*ord);
    }
    drop(pord);
    if !ords.windows(2).all(|w| matches!(w, [a, b] if a < b)) {
        return Ok(SidecarFile::Memory(vector_sidecar_in_memory(s, space)?));
    }
    let source = SegmentVectorCodes {
        rows,
        ords: &ords,
        space: params,
    };
    let p = segment_passage_count(s.data)?;
    Ok(SidecarFile::Streamed(build_vector_streaming(
        s.params, params, p, &source, location,
    )?))
}

fn lexical_sidecar(s: &Shared<'_>, field: usize) -> Result<(String, Vec<u8>, LexicalFieldStats)> {
    let f = s
        .analyzers
        .fields()
        .get(field)
        .ok_or_else(|| corrupt(format!("lexical field #{field} is not compiled")))?;
    let mut tokens: Vec<Vec<String>> = Vec::with_capacity(s.data.passages.len());
    for p in &s.data.passages {
        let (variant, title) = s
            .variants
            .get(&p.version_id)
            .copied()
            .ok_or_else(|| corrupt(format!("passage of unknown version {}", p.version_id)))?;
        let analyzer = f.analyzer_for(variant);
        let toks = match f.source {
            LexicalSource::Passage => {
                let text = s
                    .texts
                    .get(&p.version_id)
                    .ok_or_else(|| corrupt(format!("no text for version {}", p.version_id)))?;
                let start = usize::try_from(p.byte_start).unwrap_or(usize::MAX);
                let end = start.saturating_add(usize::try_from(p.byte_len).unwrap_or(usize::MAX));
                let slice = text.get(start..end).ok_or_else(|| {
                    corrupt(format!(
                        "passage {}:{} [{start}, {end}) is not a valid span of the version text",
                        p.version_id, p.seq
                    ))
                })?;
                analyzer.analyze(slice)
            }
            LexicalSource::Title => title.map(|t| analyzer.analyze(t)).unwrap_or_default(),
        };
        tokens.push(toks);
    }
    let stats = LexicalFieldStats {
        docs: u64::try_from(tokens.len()).unwrap_or(u64::MAX),
        total_len: tokens
            .iter()
            .map(|t| {
                u64::try_from(
                    t.iter()
                        .filter(|x| x.len() <= normadb_analyzers::MAX_TOKEN_BYTES)
                        .count(),
                )
                .unwrap_or(u64::MAX)
            })
            .sum(),
    };
    Ok((f.name.clone(), build_lexical(s.params, &tokens)?, stats))
}

/// Which tables [`load_segment_data`] reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LoadScope {
    /// Every table.
    All,
    /// Every table except `text_blocks`, `passages` and `vectors.*` (what a
    /// [`DatabaseSnapshot`] needs).
    Metadata,
}

/// The most passages one built or merged segment may hold until streaming
/// builds land: a build and a compaction merge hold the whole segment in
/// memory.
pub const DEFAULT_MAX_SEGMENT_PASSAGES: u64 = 4_000_000;

/// Checks that a segment of `passages` passages stays within `max`.
///
/// # Errors
///
/// `invalid_request` when `passages` exceeds `max`.
pub fn check_segment_passages(passages: usize, max: u64) -> Result<()> {
    let n = u64::try_from(passages).unwrap_or(u64::MAX);
    if n > max {
        return Err(NormaError::invalid_request(format!(
            "a segment of {n} passages exceeds the cap of {max} passages per segment; \
             split the batch"
        )));
    }
    Ok(())
}

/// How many canonical files of one segment are read and decoded at once.
const READ_CONCURRENCY: usize = 8;
/// How many segment files are uploaded at once.
const WRITE_CONCURRENCY: usize = 8;

fn file_ref(f: &CanonicalFileRef) -> FileRef {
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

/// Whether a table holds content (left out of [`LoadScope::Metadata`]).
const fn is_content_table(table: &TableKind) -> bool {
    matches!(
        table,
        TableKind::TextBlocks | TableKind::Passages | TableKind::Vectors(_)
    )
}

/// Reads the rows of a write-ahead log entry from `wal/<id>.parquet`,
/// verified against its manifest size and hash.
///
/// # Errors
///
/// `corrupt` if the file fails verification, declares another table or
/// does not decode as a WAL entry; any object-store error.
pub async fn load_wal_data(store: &DatabaseStore, entry: &WalEntry) -> Result<SegmentData> {
    if entry.data.table != TableKind::Wal.name() {
        return Err(corrupt(format!(
            "wal entry {} names a {} file",
            entry.id, entry.data.table
        )));
    }
    let file = file_ref(&entry.data);
    let bytes = store.read_file(&file).await?;
    let tables = tokio::task::spawn_blocking(move || normadb_canonical::decode_wal_parquet(bytes))
        .await
        .map_err(|e| corrupt(format!("decoding wal entry: {e}")))??;
    Ok(SegmentData::from_wal_tables(tables))
}

/// Reads the logical rows of a segment from its canonical files.
///
/// Files are fetched and decoded concurrently (at most
/// `READ_CONCURRENCY` at once) and folded in manifest order, so the rows
/// equal those of a sequential scan.
///
/// # Errors
///
/// `corrupt` if a file fails verification or lists a change-log table; any
/// object-store or decoding error.
pub async fn load_segment_data(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    scope: LoadScope,
) -> Result<SegmentData> {
    let formats = FormatRegistry::default();
    let segment = entry.id;
    let mut reads = Vec::with_capacity(entry.canonical.len());
    for f in &entry.canonical {
        let parsed = TableKind::parse(&f.table);
        if scope == LoadScope::Metadata && parsed.as_ref().is_ok_and(is_content_table) {
            continue;
        }
        let store = store.clone();
        let file = file_ref(f);
        let format = formats.get(&f.format);
        reads.push(async move {
            let table = parsed?;
            if table == TableKind::Changes {
                return Err(corrupt(format!(
                    "segment {segment} lists a change-log file"
                )));
            }
            let bytes = store.read_file(&file).await?;
            let batches = format?.scan(&bytes, None, None)?;
            Ok((table, batches))
        });
    }
    let mut tasks = OrderedTasks::new(reads, READ_CONCURRENCY);
    let mut d = SegmentData::default();
    while let Some(read) = tasks.next().await {
        let (table, b) = read?;
        append_table(&mut d, table, &b, segment)?;
    }
    Ok(d)
}

/// The texts of `versions` held by segment `entry`, read with point reads:
/// the segment's `rows` sidecar locates each version's text blocks, and
/// only those `text_blocks` rows are decoded (Parquet page pruning). The
/// result equals [`SegmentData::version_texts`] over a full load of the
/// segment, restricted to `versions`; a version the segment does not hold
/// is left out. A segment without a `rows` sidecar is loaded whole.
///
/// # Errors
///
/// Object-store, verification and decoding errors, and `corrupt` when a
/// version's blocks do not reassemble.
pub async fn load_version_texts(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    versions: &[VersionId],
) -> Result<HashMap<VersionId, String>> {
    let mut out = HashMap::with_capacity(versions.len());
    if versions.is_empty() {
        return Ok(out);
    }
    let Some(rows_file) = entry.index.iter().find(|f| f.name == ROWS_SIDECAR) else {
        return load_version_texts_whole(store, entry, versions).await;
    };
    let rows_bytes = store
        .read_file(&FileRef::new(
            rows_file.path.clone(),
            rows_file.size,
            rows_file.sha256,
        ))
        .await?;
    let sidecar = RowsSidecar::open(rows_bytes)?;
    let wanted: BTreeSet<VersionId> = versions.iter().copied().collect();
    let mut ranges: Vec<(VersionId, std::ops::Range<u32>)> = Vec::with_capacity(wanted.len());
    for v in wanted {
        let Some(vord) = sidecar.find_version_ord(v) else {
            return load_version_texts_whole(store, entry, versions).await;
        };
        ranges.push((v, sidecar.block_range(vord)));
    }
    let positions: Vec<u64> = ranges
        .iter()
        .flat_map(|(_, r)| r.clone().map(u64::from))
        .collect();
    let mut blocks: BTreeMap<VersionId, Vec<TextBlockRow>> = BTreeMap::new();
    if !positions.is_empty() {
        let text_file = entry
            .canonical
            .iter()
            .find(|f| TableKind::parse(&f.table).is_ok_and(|t| t == TableKind::TextBlocks))
            .ok_or_else(|| {
                corrupt(format!(
                    "segment {} has text block ordinals but no text_blocks file",
                    entry.id
                ))
            })?;
        let rows: Vec<TextBlockRow> = take_canonical_rows(store, text_file, &positions).await?;
        if rows.len() != positions.len() {
            return Err(corrupt(format!(
                "segment {}: asked for {} text blocks, read {}",
                entry.id,
                positions.len(),
                rows.len()
            )));
        }
        for b in rows {
            blocks.entry(b.version_id).or_default().push(b);
        }
    }
    for (v, _) in ranges {
        let mut own = blocks.remove(&v).unwrap_or_default();
        own.sort_by_key(|b| b.block_no);
        out.insert(v, reassemble_text(&own)?);
    }
    Ok(out)
}

/// The `(version_id, seq)` keys of the rows of a `passages` or
/// `vectors.<space>` file whose `version_id` is in `versions`, read with
/// only those two columns and row groups pruned by the `version_id`
/// statistics.
///
/// # Errors
///
/// Object-store, verification and decoding errors, and `corrupt` when the
/// two leading columns are not `version_id: uint64` and `seq: uint32`.
pub async fn load_passage_keys(
    store: &DatabaseStore,
    file: &CanonicalFileRef,
    versions: &BTreeSet<VersionId>,
) -> Result<BTreeSet<(VersionId, u32)>> {
    let mut out = BTreeSet::new();
    let (Some(lo), Some(hi)) = (versions.first(), versions.last()) else {
        return Ok(out);
    };
    let format = FormatRegistry::default().get(&file.format)?;
    let predicate = normadb_canonical::ScanPredicate::new().range(
        "version_id",
        Some(lo.get()),
        Some(hi.get()),
    )?;
    let projection = [0usize, 1];
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes = store.read_file(&file_ref(file)).await?;
        format.scan(&bytes, Some(&projection), Some(&predicate))?
    } else {
        let reader = store.reader(file_ref(file));
        format.scan(&reader, Some(&projection), Some(&predicate))?
    };
    for b in &batches {
        let (Some(vid), Some(seq)) = (
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>(),
            b.column(1)
                .as_any()
                .downcast_ref::<arrow::array::UInt32Array>(),
        ) else {
            return Err(corrupt(format!(
                "{}: version_id and seq are not the leading columns",
                file.path
            )));
        };
        for i in 0..b.num_rows() {
            let Some(v) = VersionId::new(vid.value(i)) else {
                return Err(corrupt(format!("{}: zero version_id", file.path)));
            };
            if versions.contains(&v) {
                out.insert((v, seq.value(i)));
            }
        }
    }
    Ok(out)
}

/// The name of the `rows` sidecar in a segment's index files.
const ROWS_SIDECAR: &str = "rows";

/// [`load_version_texts`] by loading the whole segment.
async fn load_version_texts_whole(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    versions: &[VersionId],
) -> Result<HashMap<VersionId, String>> {
    let data = load_segment_data(store, entry, LoadScope::All).await?;
    let mut texts = data.version_texts()?;
    Ok(versions
        .iter()
        .filter_map(|v| texts.remove(v).map(|t| (*v, t)))
        .collect())
}

/// The rows at `positions` of one canonical file. Inside a current-thread
/// runtime, where blocking range reads would deadlock, the verified file is
/// read whole first and only the requested rows are decoded.
async fn take_canonical_rows<R: CanonicalRow>(
    store: &DatabaseStore,
    file: &CanonicalFileRef,
    positions: &[u64],
) -> Result<Vec<R>> {
    let format = FormatRegistry::default().get(&file.format)?;
    let current_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread);
    let batches = if current_thread {
        let bytes = store.read_file(&file_ref(file)).await?;
        format.take(&bytes, positions, None)?
    } else {
        let reader = store.reader(file_ref(file));
        format.take(&reader, positions, None)?
    };
    Ok(batches_to_rows(&batches)?)
}

/// Appends the rows of one decoded canonical file to `d`.
fn append_table(
    d: &mut SegmentData,
    table: TableKind,
    b: &[RecordBatch],
    segment: SegmentId,
) -> Result<()> {
    match table {
        TableKind::Nodes => d.nodes.extend(batches_to_rows::<NodeRow>(b)?),
        TableKind::UriAliases => d.uri_aliases.extend(batches_to_rows::<UriAliasRow>(b)?),
        TableKind::NodeState => d.node_state.extend(batches_to_rows::<NodeStateRow>(b)?),
        TableKind::Versions => d.versions.extend(batches_to_rows::<VersionRow>(b)?),
        TableKind::TextBlocks => d.text_blocks.extend(batches_to_rows::<TextBlockRow>(b)?),
        TableKind::VersionState => {
            d.version_state
                .extend(batches_to_rows::<VersionStateRow>(b)?);
        }
        TableKind::Passages => d.passages.extend(batches_to_rows::<PassageRow>(b)?),
        TableKind::Vectors(space) => {
            let rows = d.vectors.entry(space).or_default();
            for batch in b {
                rows.extend(batch_to_vector_rows(batch)?);
            }
        }
        TableKind::Edges => d.edges.extend(batches_to_rows::<EdgeRow>(b)?),
        TableKind::EdgeState => d.edge_state.extend(batches_to_rows::<EdgeStateRow>(b)?),
        TableKind::Mentions => d.mentions.extend(batches_to_rows::<MentionRow>(b)?),
        TableKind::MentionState => {
            d.mention_state
                .extend(batches_to_rows::<MentionStateRow>(b)?);
        }
        TableKind::Reviews => d.reviews.extend(batches_to_rows::<ReviewRow>(b)?),
        TableKind::AclSets => d.acl_sets.extend(batches_to_rows::<AclSetRow>(b)?),
        TableKind::Erasures => d.erasures.extend(batches_to_rows::<ErasureRow>(b)?),
        TableKind::Withdrawals => d.withdrawals.extend(batches_to_rows::<WithdrawalRow>(b)?),
        TableKind::Changes => {
            return Err(corrupt(format!(
                "segment {segment} lists a change-log file"
            )))
        }
        TableKind::Wal => return Err(corrupt(format!("segment {segment} lists a WAL file"))),
    }
    Ok(())
}

/// Converts a non-empty table to one record batch, in canonical order.
fn push_table<R: CanonicalRow>(out: &mut Vec<(TableKind, RecordBatch)>, rows: &[R]) -> Result<()> {
    if !rows.is_empty() {
        out.push((R::table(), rows_to_batch(rows)?));
    }
    Ok(())
}

/// Uploads one immutable segment file; returns its path and reference.
async fn upload(store: DatabaseStore, path: String, bytes: Bytes) -> Result<(String, FileRef)> {
    let file = store.put_segment_file(&path, bytes).await?;
    Ok((path, file))
}

fn u32_count(n: usize, what: &str) -> Result<u32> {
    u32::try_from(n).map_err(|_| NormaError::invalid_request(format!("{what} count exceeds u32")))
}

/// Writes every non-empty canonical table of `data` as Parquet and every
/// sidecar of `sidecars` under `segments/<segment_id>/`, and returns the
/// segment's manifest entry (spec 02 §4.2, spec 03 §2).
///
/// Files are written with create-if-absent, or by multipart upload above the
/// store's multipart threshold (spec 02 §2.1); rewriting identical bytes is
/// idempotent. Lexical statistics are in `sidecars.lexical_stats`.
///
/// Parquet files are encoded in parallel on the current rayon pool and all
/// files are uploaded concurrently; every file's bytes, and the order of
/// the returned file references, are those of a sequential write.
///
/// # Errors
///
/// `invalid_request` if `data` has vectors of a space the pack does not
/// declare or a row count exceeds `u32`; any encoding or object-store
/// error, including a different object already stored at a path.
#[expect(
    clippy::too_many_arguments,
    reason = "public API mirrors the manifest entry's fields"
)]
pub async fn write_segment_to_store(
    store: &DatabaseStore,
    db_id: DbId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
    segment_id: SegmentId,
    layout_epoch: LayoutEpoch,
    data: &SegmentData,
    sidecars: &BuiltSidecars,
    pack: &DomainPack,
) -> Result<SegmentEntry> {
    let mut tables_in_canonical_order: Vec<(TableKind, RecordBatch)> =
        Vec::with_capacity(16 + data.vectors.len());
    push_table(&mut tables_in_canonical_order, &data.nodes)?;
    push_table(&mut tables_in_canonical_order, &data.uri_aliases)?;
    push_table(&mut tables_in_canonical_order, &data.node_state)?;
    push_table(&mut tables_in_canonical_order, &data.versions)?;
    push_table(&mut tables_in_canonical_order, &data.text_blocks)?;
    push_table(&mut tables_in_canonical_order, &data.version_state)?;
    push_table(&mut tables_in_canonical_order, &data.passages)?;
    for (space, rows) in &data.vectors {
        if rows.is_empty() {
            continue;
        }
        let Some(def) = pack.vector_space_by_name(space) else {
            return Err(NormaError::invalid_request(format!(
                "vectors for undeclared space {space:?}"
            )));
        };
        let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
        let batch = vector_rows_to_batch(rows, dim)?;
        tables_in_canonical_order.push((TableKind::vectors(space.clone())?, batch));
    }
    push_table(&mut tables_in_canonical_order, &data.edges)?;
    push_table(&mut tables_in_canonical_order, &data.edge_state)?;
    push_table(&mut tables_in_canonical_order, &data.mentions)?;
    push_table(&mut tables_in_canonical_order, &data.mention_state)?;
    push_table(&mut tables_in_canonical_order, &data.reviews)?;
    push_table(&mut tables_in_canonical_order, &data.acl_sets)?;
    push_table(&mut tables_in_canonical_order, &data.erasures)?;
    push_table(&mut tables_in_canonical_order, &data.withdrawals)?;

    let format = ParquetFormat::new();
    let encoded_in_table_order: Vec<(TableKind, u64, Bytes)> = tables_in_canonical_order
        .into_par_iter()
        .map(|(table, batch)| {
            let rows = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
            let meta = FileWriteMeta::segment(table.clone(), segment_id, db_id);
            let bytes = format.write_table(&meta, batch.schema(), &[batch])?;
            Ok((table, rows, bytes))
        })
        .collect::<Result<_>>()?;

    let mut uploads = Vec::with_capacity(encoded_in_table_order.len() + sidecars.files.len());
    let mut canonical_meta = Vec::with_capacity(encoded_in_table_order.len());
    for (table, rows, bytes) in encoded_in_table_order {
        let name = table.name();
        let path = layout::canonical_path(segment_id, &name)?;
        canonical_meta.push((name.into_owned(), rows));
        uploads.push(upload(store.clone(), path, bytes));
    }
    for (name, bytes) in &sidecars.files {
        let path = layout::index_path(segment_id, layout_epoch, name)?;
        uploads.push(upload(store.clone(), path, Bytes::copy_from_slice(bytes)));
    }
    let stored = OrderedTasks::new(uploads, WRITE_CONCURRENCY)
        .collect()
        .await?;
    let index_names: Vec<String> = sidecars.files.keys().cloned().collect();
    let (canonical, index) = stored_refs(canonical_meta, index_names, stored);
    segment_entry(
        SegmentHead {
            id: segment_id,
            level,
            tx_min,
            tx_max,
        },
        data,
        sidecars.zone.clone(),
        canonical,
        index,
    )
}

#[derive(Copy, Clone, Debug)]
struct SegmentHead {
    id: SegmentId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
}

fn stored_refs(
    canonical_meta: Vec<(String, u64)>,
    index_names: Vec<String>,
    stored: Vec<(String, FileRef)>,
) -> (Vec<CanonicalFileRef>, Vec<IndexFileRef>) {
    let mut stored = stored.into_iter();
    let canonical: Vec<CanonicalFileRef> = canonical_meta
        .into_iter()
        .zip(stored.by_ref())
        .map(|((table, rows), (path, file))| CanonicalFileRef {
            table,
            format: FORMAT_PARQUET.to_owned(),
            path,
            rows,
            size: file.size,
            sha256: file.sha256,
        })
        .collect();
    let index: Vec<IndexFileRef> = index_names
        .into_iter()
        .zip(stored)
        .map(|(name, (path, file))| IndexFileRef {
            name,
            path,
            size: file.size,
            sha256: file.sha256,
        })
        .collect();
    (canonical, index)
}

fn segment_entry(
    head: SegmentHead,
    data: &SegmentData,
    zone: SegmentZoneMap,
    canonical: Vec<CanonicalFileRef>,
    index: Vec<IndexFileRef>,
) -> Result<SegmentEntry> {
    let range32 = |it: &mut dyn Iterator<Item = u32>| {
        it.fold(None, |acc: Option<[u32; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    let range64 = |it: &mut dyn Iterator<Item = u64>| {
        it.fold(None, |acc: Option<[u64; 2]>, x| {
            Some(acc.map_or([x, x], |[a, b]| [a.min(x), b.max(x)]))
        })
    };
    Ok(SegmentEntry {
        id: head.id,
        level: head.level,
        tx_min: head.tx_min,
        tx_max: head.tx_max,
        rows: SegmentRowCounts {
            nodes: u32_count(data.nodes.len(), "node")?,
            versions: u32_count(data.versions.len(), "version")?,
            passages: u32_count(data.passages.len(), "passage")?,
            edges: u32_count(data.edges.len(), "edge")?,
        },
        ids: SegmentIdRanges {
            node: range32(&mut data.nodes.iter().map(|n| n.node_id.get())),
            version: range64(&mut data.versions.iter().map(|v| v.version_id.get())),
            edge: range64(&mut data.edges.iter().map(|e| e.edge_id.get())),
            added_vectors: data.added_vector_range(),
        },
        zone,
        canonical,
        index,
        patch: None,
    })
}

/// Rows per record batch of a streamed canonical file. Fixed, so a streamed
/// file's bytes depend only on its rows.
pub const STREAM_BATCH_ROWS: usize = 8192;

/// One canonical table written to a temporary file.
#[derive(Debug)]
pub struct StreamedTable {
    /// The table.
    pub table: TableKind,
    /// Rows written.
    pub rows: u64,
    /// The file, with its size and SHA-256.
    pub file: StreamedFile,
}

/// Writes one canonical file to a temporary file under `location`, one
/// record batch at a time: `batches` is pulled lazily, so only one batch
/// (and the backend's open row group) is in memory at once. The file is
/// hashed with SHA-256 as it is written.
///
/// # Errors
///
/// The first error of `batches`, of [`CanonicalFormat::writer`] or of the
/// table writer, and `unavailable` when the temporary file fails.
pub fn write_canonical_table_streamed<I>(
    format: &dyn CanonicalFormat,
    meta: &FileWriteMeta,
    schema: SchemaRef,
    batches: I,
    location: &TempLocation,
) -> Result<StreamedTable>
where
    I: IntoIterator<Item = Result<RecordBatch>>,
{
    let mut sink = StreamedFileWriter::create(location)?;
    let written = {
        let mut writer = format.writer(meta, schema, Box::new(&mut sink))?;
        for batch in batches {
            writer.write(&batch?)?;
        }
        writer.finish()?
    };
    Ok(StreamedTable {
        table: meta.table.clone(),
        rows: written.rows,
        file: sink.finish()?,
    })
}

type TableJob<'a> = Box<dyn FnOnce() -> Result<StreamedTable> + Send + 'a>;

#[derive(Copy, Clone)]
struct StreamTarget<'a> {
    segment_id: SegmentId,
    db_id: DbId,
    location: &'a TempLocation,
}

fn push_streamed_table<'a, R: CanonicalRow + Sync>(
    jobs: &mut Vec<TableJob<'a>>,
    target: StreamTarget<'a>,
    rows: &'a [R],
) {
    if rows.is_empty() {
        return;
    }
    jobs.push(Box::new(move || {
        let meta = FileWriteMeta::segment(R::table(), target.segment_id, target.db_id);
        write_canonical_table_streamed(
            &ParquetFormat::new(),
            &meta,
            R::schema(),
            rows.chunks(STREAM_BATCH_ROWS)
                .map(|c| rows_to_batch(c).map_err(NormaError::from)),
            target.location,
        )
    }));
}

/// Writes every non-empty canonical table of `data` to temporary files, in
/// the table order of [`write_segment_to_store`], encoding tables in
/// parallel on the current rayon pool.
///
/// # Errors
///
/// `invalid_request` if `data` has vectors of a space the pack does not
/// declare; any encoding or temporary-file error.
pub fn write_canonical_tables_streamed(
    data: &SegmentData,
    pack: &DomainPack,
    segment_id: SegmentId,
    db_id: DbId,
    location: &TempLocation,
) -> Result<Vec<StreamedTable>> {
    let target = StreamTarget {
        segment_id,
        db_id,
        location,
    };
    let mut jobs: Vec<TableJob<'_>> = Vec::with_capacity(16 + data.vectors.len());
    push_streamed_table(&mut jobs, target, &data.nodes);
    push_streamed_table(&mut jobs, target, &data.uri_aliases);
    push_streamed_table(&mut jobs, target, &data.node_state);
    push_streamed_table(&mut jobs, target, &data.versions);
    push_streamed_table(&mut jobs, target, &data.text_blocks);
    push_streamed_table(&mut jobs, target, &data.version_state);
    push_streamed_table(&mut jobs, target, &data.passages);
    for (space, rows) in &data.vectors {
        if rows.is_empty() {
            continue;
        }
        let Some(def) = pack.vector_space_by_name(space) else {
            return Err(NormaError::invalid_request(format!(
                "vectors for undeclared space {space:?}"
            )));
        };
        let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
        let table = TableKind::vectors(space.clone())?;
        let schema = normadb_canonical::schema::vectors_schema(dim)?;
        let rows = rows.as_slice();
        jobs.push(Box::new(move || {
            let meta = FileWriteMeta::segment(table, target.segment_id, target.db_id);
            write_canonical_table_streamed(
                &ParquetFormat::new(),
                &meta,
                schema,
                rows.chunks(STREAM_BATCH_ROWS)
                    .map(move |c| vector_rows_to_batch(c, dim).map_err(NormaError::from)),
                target.location,
            )
        }));
    }
    push_streamed_table(&mut jobs, target, &data.edges);
    push_streamed_table(&mut jobs, target, &data.edge_state);
    push_streamed_table(&mut jobs, target, &data.mentions);
    push_streamed_table(&mut jobs, target, &data.mention_state);
    push_streamed_table(&mut jobs, target, &data.reviews);
    push_streamed_table(&mut jobs, target, &data.acl_sets);
    push_streamed_table(&mut jobs, target, &data.erasures);
    push_streamed_table(&mut jobs, target, &data.withdrawals);
    jobs.into_par_iter().map(|job| job()).collect()
}

async fn upload_file(
    store: DatabaseStore,
    path: String,
    file: SidecarFile,
) -> Result<(String, FileRef)> {
    let stored = match file {
        SidecarFile::Memory(bytes) => store.put_segment_file(&path, Bytes::from(bytes)).await?,
        SidecarFile::Streamed(f) => {
            let (file, size, sha256) = f.into_parts();
            store
                .put_segment_file_from_file(&path, Arc::new(file), size, sha256)
                .await?
        }
    };
    Ok((path, stored))
}

/// [`write_segment_to_store`] for out-of-core builds: canonical tables are
/// written one record batch at a time to temporary files under `location`
/// ([`write_canonical_tables_streamed`]), and every file held in a
/// temporary file (those tables and the streamed sidecars of `sidecars`)
/// is uploaded part by part from disk
/// ([`DatabaseStore::put_segment_file_from_file`]).
///
/// The sidecars are those of [`write_segment_to_store`]; a streamed
/// canonical file holds the same rows, encoded in batches of
/// [`STREAM_BATCH_ROWS`], so its bytes depend only on its rows.
///
/// # Errors
///
/// As [`write_segment_to_store`], and `unavailable` when a temporary file
/// fails.
#[expect(
    clippy::too_many_arguments,
    reason = "public API mirrors write_segment_to_store plus the temporary location"
)]
pub async fn write_segment_to_store_streamed(
    store: &DatabaseStore,
    db_id: DbId,
    level: u32,
    tx_min: Tx,
    tx_max: Tx,
    segment_id: SegmentId,
    layout_epoch: LayoutEpoch,
    data: &SegmentData,
    sidecars: StreamedSidecars,
    pack: &DomainPack,
    location: &TempLocation,
) -> Result<SegmentEntry> {
    let tables = write_canonical_tables_streamed(data, pack, segment_id, db_id, location)?;
    let StreamedSidecars {
        files,
        lexical_stats: _,
        zone,
    } = sidecars;
    let mut uploads = Vec::with_capacity(tables.len() + files.len());
    let mut canonical_meta = Vec::with_capacity(tables.len());
    for t in tables {
        let name = t.table.name().into_owned();
        let path = layout::canonical_path(segment_id, &name)?;
        canonical_meta.push((name, t.rows));
        uploads.push(upload_file(
            store.clone(),
            path,
            SidecarFile::Streamed(t.file),
        ));
    }
    let mut index_names = Vec::with_capacity(files.len());
    for (name, file) in files {
        let path = layout::index_path(segment_id, layout_epoch, &name)?;
        index_names.push(name);
        uploads.push(upload_file(store.clone(), path, file));
    }
    let stored = OrderedTasks::new(uploads, WRITE_CONCURRENCY)
        .collect()
        .await?;
    let (canonical, index) = stored_refs(canonical_meta, index_names, stored);
    segment_entry(
        SegmentHead {
            id: segment_id,
            level,
            tx_min,
            tx_max,
        },
        data,
        zone,
        canonical,
        index,
    )
}

/// Rebuilds every sidecar of a live segment from canonical files alone
/// (G-REBUILD).
///
/// The segment's rows are read from its canonical files; the build context
/// is derived from the other live segments of `manifest`, restricted to
/// rows with `tx` below the segment's `tx_max`. With `target_layout_epoch`
/// equal to the epoch the segment was built under, every sidecar equals the
/// original byte for byte.
///
/// # Errors
///
/// `not_found` if the segment is not live in `manifest`; any error of
/// [`load_segment_data`], [`SidecarBuildContext::derive`],
/// [`sort_segment_data`] or [`build_all_sidecars`].
pub async fn rebuild_segment_sidecars_from_canonical(
    store: &DatabaseStore,
    manifest: &Manifest,
    pack: &DomainPack,
    segment_id: SegmentId,
    target_layout_epoch: LayoutEpoch,
) -> Result<BuiltSidecars> {
    let entry = manifest.segment(segment_id).ok_or_else(|| {
        NormaError::new(
            ErrorCode::NotFound,
            format!("segment {segment_id} is not live at tx {}", manifest.tx),
        )
    })?;
    let mut data = load_segment_data(store, entry, LoadScope::All).await?;
    let others = DatabaseSnapshot::load_for_segment_without_shadows(store, manifest, entry).await?;
    let ctx = SidecarBuildContext::derive(&data, &others)?;
    sort_segment_data(&mut data, &ctx.valid_from_map())?;
    build_all_sidecars(&data, &ctx, pack, target_layout_epoch, segment_id)
}
