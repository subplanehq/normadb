//! Which content is physically removable (spec 01 §11, spec 03 §10,
//! spec 07 §2.3) and how it is removed from canonical rows.
//!
//! An item's content is removed when the item is erased, or was created by
//! a batch withdrawn with `purge = true`. Removal keeps every permanent ID
//! and every reference:
//!
//! * a version keeps its `versions` row (`version_id`, `node_id`, variant,
//!   provenance, `created_tx`) with title, text, attributes and evidence
//!   blanked; its `text_blocks`, `passages` and vectors are dropped. The
//!   blanked row is self-consistent (`text_len = 0`, `text_sha256` of the
//!   empty text), so K4 keeps holding;
//! * an edge keeps its `edges` row with attributes and spans blanked
//!   (spec 01 §11: "erasing an edge removes its attributes and spans");
//! * an erased mention's row is dropped (its erasure record remains); a
//!   purged mention, or one anchored in a removed version, keeps its row
//!   with the surface text blanked, so the batch that created it stays
//!   derivable.
//!
//! Erasure (W9) goes further than purging: an erased version, edge or
//! mention also loses its `source.{uri,locator,sha256}`, the `correction`
//! and `state_note` of its state rows and the principal and note of its
//! reviews; an erased node keeps its row with the URI replaced by
//! `urn:normadb:erased:<id>` and empty attributes, and loses its aliases;
//! an erased `node_attrs` empties the attributes only.
//!
//! ACL sets, erasure and withdrawal records are never touched here.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_canonical::{
    EdgeRow, EdgeStateRow, MentionRow, MentionStateRow, NodeRow, ReviewRow, TableKind, VersionRow,
};
use normadb_pack::DomainPack;
use normadb_sidecar::RowsSidecar;
use normadb_store::{layout, DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry};
use normadb_types::{
    erased_node_uri, EdgeId, MentionId, NodeId, NormaError, Result, SegmentId, Sha256, TargetType,
    Tx, VersionId,
};
use normadb_write::build::segment::{load_segment_data, load_wal_data, LoadScope};
use normadb_write::build::snapshot::{parse_target_type, ItemEntry};
use normadb_write::build::{
    blank_edge, blank_mention, blank_review, blank_source, blank_version, erasure_node,
    load_passage_keys, review_is_blank, source_is_blank, DatabaseSnapshot, SegmentData,
    SnapshotView, SupersessionPolicy,
};

use crate::fanout::{try_join_ordered, IO_CONCURRENCY};

/// Adds the statistics `from` to `into`.
pub(crate) fn add_stats(
    into: &mut BTreeMap<String, LexicalFieldStats>,
    from: &BTreeMap<String, LexicalFieldStats>,
) {
    for (f, s) in from {
        let e = into.entry(f.clone()).or_default();
        e.docs = e.docs.saturating_add(s.docs);
        e.total_len = e.total_len.saturating_add(s.total_len);
    }
}

/// Appends the rows `d` to `into`, table by table.
pub(crate) fn merge_into(into: &mut SegmentData, d: SegmentData) {
    into.nodes.extend(d.nodes);
    into.uri_aliases.extend(d.uri_aliases);
    into.node_state.extend(d.node_state);
    into.versions.extend(d.versions);
    into.text_blocks.extend(d.text_blocks);
    into.version_state.extend(d.version_state);
    into.passages.extend(d.passages);
    for (space, rows) in d.vectors {
        into.vectors.entry(space).or_default().extend(rows);
    }
    into.edges.extend(d.edges);
    into.edge_state.extend(d.edge_state);
    into.mentions.extend(d.mentions);
    into.mention_state.extend(d.mention_state);
    into.reviews.extend(d.reviews);
    into.acl_sets.extend(d.acl_sets);
    into.erasures.extend(d.erasures);
    into.withdrawals.extend(d.withdrawals);
}

/// Loads `scope` of every segment concurrently (bounded), in input order.
/// On failure, returns the ID and error of the earliest failing segment in
/// input order: exactly what a sequential loop reports.
pub(crate) async fn load_segments_ordered(
    store: &DatabaseStore,
    segments: &[SegmentEntry],
    scope: LoadScope,
) -> std::result::Result<Vec<(SegmentId, SegmentData)>, (SegmentId, NormaError)> {
    let loads: Vec<_> = segments
        .iter()
        .map(|s| async move {
            load_segment_data(store, s, scope)
                .await
                .map(|d| (s.id, d))
                .map_err(|e| (s.id, e))
        })
        .collect();
    try_join_ordered(loads, IO_CONCURRENCY).await
}

/// [`load_segments_ordered`] over the live segments of `head` followed by
/// its write-ahead log entries, merged in ascending ID order (the order in
/// which a snapshot applies them).
pub(crate) async fn load_live_ordered(
    store: &DatabaseStore,
    head: &Manifest,
    scope: LoadScope,
) -> std::result::Result<Vec<(SegmentId, SegmentData)>, (SegmentId, NormaError)> {
    let mut out = load_segments_ordered(store, &head.segments, scope).await?;
    for w in &head.wal {
        let d = load_wal_data(store, w).await.map_err(|e| (w.id, e))?;
        out.push((w.id, d));
    }
    out.sort_by_key(|(id, _)| *id);
    Ok(out)
}

/// [`load_segments_ordered`], keyed by segment ID, dropping the failing ID.
pub(crate) async fn load_segment_map(
    store: &DatabaseStore,
    segments: &[SegmentEntry],
    scope: LoadScope,
) -> Result<BTreeMap<SegmentId, SegmentData>> {
    load_segments_ordered(store, segments, scope)
        .await
        .map(|v| v.into_iter().collect())
        .map_err(|(_, e)| e)
}

/// As [`load_live_ordered`], by ID; a failure returns the error alone.
pub(crate) async fn load_live_map(
    store: &DatabaseStore,
    head: &Manifest,
    scope: LoadScope,
) -> Result<BTreeMap<SegmentId, SegmentData>> {
    load_live_ordered(store, head, scope)
        .await
        .map(|v| v.into_iter().collect())
        .map_err(|(_, e)| e)
}

/// A snapshot of in-memory segments (in manifest order) under the
/// supersession policy of `pack`, so resolution sets and shadow records
/// follow the pack's `supersession` flags (spec 01 §5.6). Every snapshot
/// this crate builds goes through here or sets the policy explicitly.
pub(crate) fn snapshot_of<'a>(
    pack: &DomainPack,
    as_of: Option<Tx>,
    segments: impl IntoIterator<Item = (SegmentId, &'a SegmentData)>,
) -> DatabaseSnapshot {
    let mut snap = DatabaseSnapshot::empty_with_policy(as_of, SupersessionPolicy::from_pack(pack));
    for (id, data) in segments {
        snap.apply_segment_data(id, data);
    }
    snap
}

/// The batch that created an item: the `batch_id` of its state row written
/// at its `created_tx` (the committer's rule, spec 03 §10).
pub(crate) fn created_batch<C, S>(
    entry: &ItemEntry<C, S>,
    created_tx: impl Fn(&C) -> Tx,
    row_tx: impl Fn(&S) -> Tx,
    row_batch: impl Fn(&S) -> &str,
) -> Option<String> {
    let c = entry.row()?;
    let ctx = created_tx(c);
    entry
        .states
        .iter()
        .find(|s| row_tx(&s.row) == ctx)
        .map(|s| row_batch(&s.row).to_owned())
}

/// The items whose content must be physically removed at one commit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Removal {
    /// Erased or purged versions.
    pub(crate) versions: BTreeSet<VersionId>,
    /// Erased or purged edges.
    pub(crate) edges: BTreeSet<EdgeId>,
    /// Erased mentions (rows dropped).
    pub(crate) mentions_erased: BTreeSet<MentionId>,
    /// Purged mentions that are not erased (rows blanked).
    pub(crate) mentions_purged: BTreeSet<MentionId>,
    /// Batches withdrawn with `purge = true`.
    pub(crate) purged_batches: BTreeSet<String>,
    /// Erased versions (sources, corrections and reviews blanked).
    pub(crate) versions_erased: BTreeSet<VersionId>,
    /// Erased edges (sources, corrections and reviews blanked).
    pub(crate) edges_erased: BTreeSet<EdgeId>,
    /// Erased nodes (URI rewritten, aliases dropped, attributes emptied),
    /// with the commit of the erasure.
    pub(crate) nodes_erased: BTreeMap<NodeId, Tx>,
    /// Nodes whose attributes are erased, with the commit of the erasure.
    pub(crate) node_attrs_erased: BTreeMap<NodeId, Tx>,
}

impl Removal {
    /// The removal facts that can touch rows of a flushed segment, read
    /// from `snap` by point lookup of the rows' IDs and creating batches
    /// only: no whole-snapshot scan.
    pub(crate) fn for_rows(data: &SegmentData, snap: &dyn SnapshotView) -> Self {
        let mut r = Self::default();
        let mut versions: BTreeSet<VersionId> = BTreeSet::new();
        versions.extend(data.versions.iter().map(|v| v.version_id));
        versions.extend(data.version_state.iter().map(|s| s.version_id));
        versions.extend(data.text_blocks.iter().map(|b| b.version_id));
        versions.extend(data.passages.iter().map(|p| p.version_id));
        for rows in data.vectors.values() {
            versions.extend(rows.iter().map(|v| v.version_id));
        }
        versions.extend(data.mentions.iter().map(|m| m.span.version_id));
        for review in &data.reviews {
            if parse_target_type(&review.target_type) == Some(TargetType::Version) {
                versions.extend(VersionId::new(review.target_id));
            }
        }
        for v in versions {
            if snap.erasure(TargetType::Version, v.get()).is_some() {
                r.versions.insert(v);
                r.versions_erased.insert(v);
            }
            if snap
                .version_created_batch(v)
                .and_then(|b| snap.withdrawal(&b))
                .is_some_and(|w| w.purge)
            {
                r.versions.insert(v);
            }
        }
        let mut edges: BTreeSet<EdgeId> = data
            .edges
            .iter()
            .map(|e| e.edge_id)
            .chain(data.edge_state.iter().map(|s| s.edge_id))
            .collect();
        for review in &data.reviews {
            if parse_target_type(&review.target_type) == Some(TargetType::Edge) {
                edges.extend(EdgeId::new(review.target_id));
            }
        }
        for e in edges {
            if snap.erasure(TargetType::Edge, e.get()).is_some() {
                r.edges.insert(e);
                r.edges_erased.insert(e);
            }
            if snap
                .edge(e)
                .and_then(|entry| {
                    created_batch(
                        entry.as_ref(),
                        |c| c.created_tx,
                        |s| s.tx,
                        |s: &EdgeStateRow| &s.batch_id,
                    )
                })
                .and_then(|b| snap.withdrawal(&b))
                .is_some_and(|w| w.purge)
            {
                r.edges.insert(e);
            }
        }
        let mut mentions: BTreeSet<MentionId> = data
            .mentions
            .iter()
            .map(|m| m.mention_id)
            .chain(data.mention_state.iter().map(|s| s.mention_id))
            .collect();
        for review in &data.reviews {
            if parse_target_type(&review.target_type) == Some(TargetType::Mention) {
                mentions.extend(MentionId::new(review.target_id));
            }
        }
        for m in mentions {
            if snap.erasure(TargetType::Mention, m.get()).is_some() {
                r.mentions_erased.insert(m);
                continue;
            }
            if snap
                .mention(m)
                .and_then(|entry| {
                    created_batch(
                        entry.as_ref(),
                        |c| c.created_tx,
                        |s| s.tx,
                        |s: &MentionStateRow| &s.batch_id,
                    )
                })
                .and_then(|b| snap.withdrawal(&b))
                .is_some_and(|w| w.purge)
            {
                r.mentions_purged.insert(m);
            }
        }
        let nodes: BTreeSet<NodeId> = data
            .nodes
            .iter()
            .map(|n| n.node_id)
            .chain(data.uri_aliases.iter().map(|a| a.node_id))
            .collect();
        for n in nodes {
            let key = u64::from(n.get());
            if let Some(e) = snap.erasure(TargetType::Node, key) {
                r.nodes_erased.insert(n, e.tx);
            }
            if let Some(e) = snap.erasure(TargetType::NodeAttrs, key) {
                r.node_attrs_erased.insert(n, e.tx);
            }
        }
        r
    }

    /// The removal set of `snap`. `mention_ids` lists the mentions to
    /// consider for purging (the snapshot cannot enumerate mentions);
    /// erased mentions come from the erasure records.
    pub(crate) fn from_snapshot(
        snap: &dyn SnapshotView,
        mention_ids: impl IntoIterator<Item = MentionId>,
    ) -> Self {
        let purged_batches: BTreeSet<String> = snap
            .withdrawals()
            .filter(|w| w.purge)
            .map(|w| w.batch_id.clone())
            .collect();
        let mut r = Self {
            purged_batches,
            ..Self::default()
        };
        for e in snap.erasures() {
            match parse_target_type(&e.target_type) {
                Some(TargetType::Version) => {
                    r.versions.extend(VersionId::new(e.target_id));
                    r.versions_erased.extend(VersionId::new(e.target_id));
                }
                Some(TargetType::Edge) => {
                    r.edges.extend(EdgeId::new(e.target_id));
                    r.edges_erased.extend(EdgeId::new(e.target_id));
                }
                Some(TargetType::Mention) => r.mentions_erased.extend(MentionId::new(e.target_id)),
                Some(TargetType::Node) => r
                    .nodes_erased
                    .extend(erasure_node(e.target_id).map(|n| (n, e.tx))),
                Some(TargetType::NodeAttrs) => r
                    .node_attrs_erased
                    .extend(erasure_node(e.target_id).map(|n| (n, e.tx))),
                None => {}
            }
        }
        if !r.purged_batches.is_empty() {
            for (v, entry) in snap.versions() {
                if created_batch(&entry, |c| c.created_tx, |s| s.tx, |s| &s.batch_id)
                    .is_some_and(|b| r.purged_batches.contains(&b))
                {
                    r.versions.insert(v);
                }
            }
            for (e, entry) in snap.edges() {
                if created_batch(&entry, |c| c.created_tx, |s| s.tx, |s| &s.batch_id)
                    .is_some_and(|b| r.purged_batches.contains(&b))
                {
                    r.edges.insert(e);
                }
            }
            for m in mention_ids {
                if r.mentions_erased.contains(&m) {
                    continue;
                }
                let purged = snap.mention(m).is_some_and(|entry| {
                    created_batch(&entry, |c| c.created_tx, |s| s.tx, |s| &s.batch_id)
                        .is_some_and(|b| r.purged_batches.contains(&b))
                });
                if purged {
                    r.mentions_purged.insert(m);
                }
            }
        }
        r
    }

    /// Whether nothing is removable.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.versions.is_empty()
            && self.edges.is_empty()
            && self.mentions_erased.is_empty()
            && self.mentions_purged.is_empty()
            && self.nodes_erased.is_empty()
            && self.node_attrs_erased.is_empty()
    }

    /// Whether a mention row lies in an erased version (its source is
    /// blanked with its surface).
    fn mention_source_erased(&self, m: &MentionRow) -> bool {
        self.versions_erased.contains(&m.span.version_id)
    }

    /// Whether the reviews and state notes of an item are erased.
    fn item_erased(&self, t: TargetType, id: u64) -> bool {
        match t {
            TargetType::Version => {
                VersionId::new(id).is_some_and(|v| self.versions_erased.contains(&v))
            }
            TargetType::Edge => EdgeId::new(id).is_some_and(|e| self.edges_erased.contains(&e)),
            TargetType::Mention => {
                MentionId::new(id).is_some_and(|m| self.mentions_erased.contains(&m))
            }
            TargetType::Node | TargetType::NodeAttrs => false,
        }
    }

    /// Whether a review row's target is erased.
    fn review_erased(&self, r: &ReviewRow) -> bool {
        parse_target_type(&r.target_type).is_some_and(|t| self.item_erased(t, r.target_id))
    }

    /// Whether a node row still carries what its erasure removes.
    fn node_needs_strip(&self, n: &NodeRow) -> bool {
        if self.nodes_erased.contains_key(&n.node_id) {
            return n.uri != erased_node_uri(n.node_id) || !n.attrs.is_empty();
        }
        self.node_attrs_erased.contains_key(&n.node_id) && !n.attrs.is_empty()
    }

    /// Whether a mention row must be dropped.
    pub(crate) fn mention_dropped(&self, m: &MentionRow) -> bool {
        self.mentions_erased.contains(&m.mention_id)
    }

    /// Whether a mention row must be blanked (when not dropped).
    pub(crate) fn mention_blanked(&self, m: &MentionRow) -> bool {
        self.mentions_purged.contains(&m.mention_id) || self.versions.contains(&m.span.version_id)
    }
}

/// Whether a version row still carries removable content.
pub(crate) fn version_has_content(v: &VersionRow) -> bool {
    v.title.is_some() || v.text_len > 0 || !v.attrs.is_empty() || !v.evidence.is_empty()
}

/// Whether an edge row still carries removable content.
pub(crate) fn edge_has_content(e: &EdgeRow) -> bool {
    e.evidence.is_some() || e.target_span.is_some() || !e.attrs.is_empty()
}

/// Whether a mention row still carries removable content.
pub(crate) fn mention_has_content(m: &MentionRow) -> bool {
    !m.surface.is_empty() || m.expected_kind.is_some()
}

/// Whether a version row still carries what `removal` removes.
fn version_needs_strip(v: &VersionRow, removal: &Removal) -> bool {
    removal.versions.contains(&v.version_id)
        && (version_has_content(v)
            || (removal.versions_erased.contains(&v.version_id) && !source_is_blank(&v.source)))
}

/// Whether an edge row still carries what `removal` removes.
fn edge_needs_strip(e: &EdgeRow, removal: &Removal) -> bool {
    removal.edges.contains(&e.edge_id)
        && (edge_has_content(e)
            || (removal.edges_erased.contains(&e.edge_id) && !source_is_blank(&e.source)))
}

/// Whether a kept mention row still carries what `removal` removes.
fn mention_needs_strip(m: &MentionRow, removal: &Removal) -> bool {
    removal.mention_blanked(m)
        && (mention_has_content(m)
            || (removal.mention_source_erased(m) && !source_is_blank(&m.source)))
}

/// Whether a segment's rows hold content that `removal` requires removed.
/// With metadata-only rows, the text tables are simply empty, which is
/// fine: a blanked version row implies its text rows were dropped.
pub(crate) fn segment_holds_removed_content(d: &SegmentData, removal: &Removal) -> bool {
    if removal.is_empty() {
        return false;
    }
    d.versions.iter().any(|v| version_needs_strip(v, removal))
        || d.text_blocks
            .iter()
            .any(|b| removal.versions.contains(&b.version_id))
        || d.passages
            .iter()
            .any(|p| removal.versions.contains(&p.version_id))
        || d.vectors
            .values()
            .flatten()
            .any(|r| removal.versions.contains(&r.version_id))
        || d.edges.iter().any(|e| edge_needs_strip(e, removal))
        || d.mentions
            .iter()
            .any(|m| removal.mention_dropped(m) || mention_needs_strip(m, removal))
        || d.version_state.iter().any(|s| {
            removal.versions_erased.contains(&s.version_id)
                && (s.correction.is_some() || s.state_note.is_some())
        })
        || d.edge_state.iter().any(|s| {
            removal.edges_erased.contains(&s.edge_id)
                && (s.correction.is_some() || s.state_note.is_some())
        })
        || d.reviews
            .iter()
            .any(|r| removal.review_erased(r) && !review_is_blank(r))
        || d.nodes.iter().any(|n| removal.node_needs_strip(n))
        || d.uri_aliases
            .iter()
            .any(|a| removal.nodes_erased.contains_key(&a.node_id))
}

/// Whether the files of `entry` may still hold content removed at commit
/// `removed`. Every build that ends after a removal leaves the content out
/// of the rows and of what sidecars derive from the rows of other segments,
/// so only a segment that ends at or before it can.
#[inline]
pub(crate) fn may_hold_removed_at(entry: &SegmentEntry, removed: Tx) -> bool {
    entry.tx_max <= removed
}

/// Whether the bitmaps sidecar of `entry`, whose rows are `d`, may index
/// the erased attributes of a node: it holds the node facets of every
/// version of the segment, whichever segment holds the node.
pub(crate) fn may_index_erased_nodes(
    entry: &SegmentEntry,
    d: &SegmentData,
    removal: &Removal,
) -> bool {
    d.versions.iter().any(|v| {
        [&removal.nodes_erased, &removal.node_attrs_erased]
            .into_iter()
            .filter_map(|erased| erased.get(&v.node_id))
            .any(|tx| may_hold_removed_at(entry, *tx))
    })
}

/// Whether segment `entry` holds a vector of a removed version among the
/// vectors it holds for passages of other segments (`ids.added_vectors`),
/// which a [`LoadScope::Metadata`] load leaves out. Reads only the
/// `version_id` and `seq` columns of its vector files, and nothing when no
/// removed version lies in that range.
pub(crate) async fn holds_removed_vectors(
    store: &DatabaseStore,
    entry: &SegmentEntry,
    removal: &Removal,
) -> Result<bool> {
    let Some([lo, hi]) = entry.ids.added_vectors else {
        return Ok(false);
    };
    let wanted: BTreeSet<VersionId> = removal
        .versions
        .iter()
        .copied()
        .filter(|v| lo <= v.get() && v.get() <= hi)
        .collect();
    if wanted.is_empty() {
        return Ok(false);
    }
    for f in &entry.canonical {
        if matches!(TableKind::parse(&f.table), Ok(TableKind::Vectors(_)))
            && !load_passage_keys(store, f, &wanted).await?.is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Counts of what `strip_removed_content` removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemovedContent {
    /// Version rows blanked.
    pub versions: u64,
    /// Text blocks, passages and vector rows dropped.
    pub text_rows: u64,
    /// Edge rows blanked.
    pub edges: u64,
    /// Mention rows dropped or blanked.
    pub mentions: u64,
    /// Node rows rewritten and URI aliases dropped (W9).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub nodes: u64,
    /// State rows and reviews whose notes were blanked (W9).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub notes: u64,
}

impl RemovedContent {
    /// Adds the counts of `other`.
    pub(crate) fn absorb(&mut self, other: Self) {
        self.versions = self.versions.saturating_add(other.versions);
        self.text_rows = self.text_rows.saturating_add(other.text_rows);
        self.edges = self.edges.saturating_add(other.edges);
        self.mentions = self.mentions.saturating_add(other.mentions);
        self.nodes = self.nodes.saturating_add(other.nodes);
        self.notes = self.notes.saturating_add(other.notes);
    }
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[inline]
fn count(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Removes the content `removal` names from `d` in place.
pub(crate) fn strip_removed_content(d: &mut SegmentData, removal: &Removal) -> RemovedContent {
    let mut out = RemovedContent::default();
    if removal.is_empty() {
        return out;
    }
    for v in &mut d.versions {
        if version_needs_strip(v, removal) {
            blank_version(v);
            if removal.versions_erased.contains(&v.version_id) {
                blank_source(&mut v.source);
            }
            out.versions += 1;
        }
    }
    let before = d.text_blocks.len() + d.passages.len();
    d.text_blocks
        .retain(|b| !removal.versions.contains(&b.version_id));
    d.passages
        .retain(|p| !removal.versions.contains(&p.version_id));
    out.text_rows += count(before - d.text_blocks.len() - d.passages.len());
    for rows in d.vectors.values_mut() {
        let before = rows.len();
        rows.retain(|r| !removal.versions.contains(&r.version_id));
        out.text_rows += count(before - rows.len());
    }
    d.vectors.retain(|_, rows| !rows.is_empty());
    for e in &mut d.edges {
        if edge_needs_strip(e, removal) {
            blank_edge(e);
            if removal.edges_erased.contains(&e.edge_id) {
                blank_source(&mut e.source);
            }
            out.edges += 1;
        }
    }
    let before = d.mentions.len();
    d.mentions.retain(|m| !removal.mention_dropped(m));
    out.mentions += count(before - d.mentions.len());
    for m in &mut d.mentions {
        if mention_needs_strip(m, removal) {
            blank_mention(m);
            if removal.mention_source_erased(m) {
                blank_source(&mut m.source);
            }
            out.mentions += 1;
        }
    }
    for s in &mut d.version_state {
        if removal.versions_erased.contains(&s.version_id)
            && (s.correction.is_some() || s.state_note.is_some())
        {
            s.correction = None;
            s.state_note = None;
            out.notes += 1;
        }
    }
    for s in &mut d.edge_state {
        if removal.edges_erased.contains(&s.edge_id)
            && (s.correction.is_some() || s.state_note.is_some())
        {
            s.correction = None;
            s.state_note = None;
            out.notes += 1;
        }
    }
    for r in &mut d.reviews {
        if removal.review_erased(r) && !review_is_blank(r) {
            blank_review(r);
            out.notes += 1;
        }
    }
    for n in &mut d.nodes {
        if removal.node_needs_strip(n) {
            if removal.nodes_erased.contains_key(&n.node_id) {
                n.uri = erased_node_uri(n.node_id);
            }
            n.attrs.clear();
            out.nodes += 1;
        }
    }
    let before = d.uri_aliases.len();
    d.uri_aliases
        .retain(|a| !removal.nodes_erased.contains_key(&a.node_id));
    out.nodes += count(before - d.uri_aliases.len());
    out
}

/// Reads `packs/<sha>.toml` and checks that it hashes to `sha`.
pub(crate) async fn read_pack_by_hash(
    store: &DatabaseStore,
    sha: Sha256,
) -> Result<Arc<DomainPack>> {
    let path = layout::pack_path(&sha);
    let bytes = store.client().get(&path).await?;
    let text =
        std::str::from_utf8(&bytes).map_err(|e| NormaError::corrupt(format!("{path}: {e}")))?;
    let pack = DomainPack::parse(text)?;
    if pack.hash() != sha {
        return Err(NormaError::corrupt(format!(
            "{path} does not hash to {sha}"
        )));
    }
    Ok(Arc::new(pack))
}

/// The pack named by `sha`, read once.
pub(crate) async fn pack_for<'a>(
    store: &DatabaseStore,
    packs: &'a mut BTreeMap<Sha256, Arc<DomainPack>>,
    sha: Sha256,
) -> Result<&'a Arc<DomainPack>> {
    if let std::collections::btree_map::Entry::Vacant(slot) = packs.entry(sha) {
        slot.insert(read_pack_by_hash(store, sha).await?);
    }
    Ok(&packs[&sha])
}

/// The `rows` sidecar of a segment, read straight from the store.
pub(crate) async fn rows_of(store: &DatabaseStore, seg: &SegmentEntry) -> Result<RowsSidecar> {
    let f =
        seg.index.iter().find(|f| f.name == "rows").ok_or_else(|| {
            NormaError::corrupt(format!("segment {} has no rows sidecar", seg.id))
        })?;
    RowsSidecar::open(store.client().get(&f.path).await?)
}
