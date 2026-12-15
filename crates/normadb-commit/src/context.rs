//! Shared commit context: an adjacency index over a head state, small
//! helpers over a [`SnapshotView`] (eligibility, edge targets, kinds) and
//! point reads of older versions' texts.
//!
//! The committer keeps no copy of segment rows besides its head state:
//! segments are read when a commit needs them and dropped after.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use futures::{StreamExt as _, TryStreamExt as _};
use normadb_build::compact::KeyCodec;
use normadb_build::resolution::{is_resolution_member, resolution_member};
use normadb_build::snapshot::ItemEntry;
use normadb_build::{
    load_passage_keys, load_version_texts, row_of, slice_of, CompactMap, SegmentData, SnapshotView,
    SupersessionPolicy,
};
use normadb_canonical::{EdgeRow, EdgeStateRow, MentionStateRow};
use normadb_pack::model::{Direction, InvariantDef};
use normadb_pack::DomainPack;
use normadb_store::{CanonicalFileRef, DatabaseStore, NextIds, SegmentEntry, WalEntry};
use normadb_types::{
    compute_member_shadows, effective_intervals, Day, EdgeId, Lifecycle, MentionId, NodeClass,
    NodeId, ResolutionMember, Result, SegmentId, ShadowRecord, TargetType, Tx, VersionId,
    VersionKey,
};

/// The batch that created an item: the `batch_id` of its state row written
/// at its `created_tx`.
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

/// The batch that created an edge.
pub(crate) fn edge_created_batch(snap: &dyn SnapshotView, id: EdgeId) -> Option<String> {
    snap.edge(id).and_then(|e| {
        created_batch(
            &e,
            |c| c.created_tx,
            |s| s.tx,
            |s: &EdgeStateRow| &s.batch_id,
        )
    })
}

/// The batch that created a mention.
pub(crate) fn mention_created_batch(snap: &dyn SnapshotView, id: MentionId) -> Option<String> {
    snap.mention(id).and_then(|e| {
        created_batch(
            &e,
            |c| c.created_tx,
            |s| s.tx,
            |s: &MentionStateRow| &s.batch_id,
        )
    })
}

/// Whether a version is neither erased nor withdrawn.
pub(crate) fn version_alive(snap: &dyn SnapshotView, id: VersionId) -> bool {
    !snap.is_erased(TargetType::Version, id.get()) && !snap.version_withdrawn(id)
}

/// Whether an edge is neither erased nor withdrawn.
pub(crate) fn edge_alive(snap: &dyn SnapshotView, id: EdgeId) -> bool {
    !snap.is_erased(TargetType::Edge, id.get())
        && !edge_created_batch(snap, id).is_some_and(|b| snap.is_withdrawn(&b))
}

/// The resolved target node of an edge: `dst_node`, or its mention's
/// current resolution.
pub(crate) fn edge_dst(snap: &dyn SnapshotView, e: &EdgeRow) -> Option<NodeId> {
    e.dst_node
        .or_else(|| e.dst_mention.and_then(|m| snap.mention_target(m)))
}

/// The kind of a node.
pub(crate) fn node_kind(snap: &dyn SnapshotView, id: NodeId) -> Option<Cow<'_, str>> {
    snap.node(id).map(|n| match n {
        Cow::Borrowed(n) => Cow::Borrowed(n.row.kind.as_str()),
        Cow::Owned(n) => Cow::Owned(n.row.kind),
    })
}

/// The class of a node, by its kind in `pack`.
pub(crate) fn node_class(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    id: NodeId,
) -> Option<NodeClass> {
    node_kind(snap, id)
        .and_then(|k| pack.node_kind_by_name(&k))
        .map(|k| k.class)
}

/// An edge that counts as "verified" for pack invariants: its latest state
/// is `verified` and it is neither erased nor withdrawn.
pub(crate) fn edge_verified(snap: &dyn SnapshotView, id: EdgeId) -> bool {
    snap.edge_state(id)
        .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
        && edge_alive(snap, id)
}

/// An edge that is live for structure checks: `proposed` or `verified`,
/// neither erased nor withdrawn.
pub(crate) fn edge_open(snap: &dyn SnapshotView, id: EdgeId) -> bool {
    snap.edge_state(id)
        .is_some_and(|s| !s.lifecycle.is_terminal())
        && edge_alive(snap, id)
}

/// A version that counts as "verified": latest state `verified`, neither
/// erased nor withdrawn.
pub(crate) fn version_verified(snap: &dyn SnapshotView, id: VersionId) -> bool {
    snap.version_state(id)
        .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
        && version_alive(snap, id)
}

/// The supersession policy of `pack`, for head states.
pub(crate) fn policy_of(pack: &DomainPack) -> SupersessionPolicy {
    SupersessionPolicy::from_pack(pack)
}

/// Whether node kind `kind` uses supersession under `pack`. A kind the pack
/// does not declare uses it (the pack default, as in
/// [`SupersessionPolicy::applies`]).
pub(crate) fn kind_supersedes(pack: &DomainPack, kind: &str) -> bool {
    pack.supersession(kind).unwrap_or(true)
}

/// Whether the versions of `key` have a resolution set under `pack`.
pub(crate) fn key_supersedes(pack: &DomainPack, snap: &dyn SnapshotView, key: &VersionKey) -> bool {
    node_kind(snap, key.node_id).is_none_or(|k| kind_supersedes(pack, &k))
}

/// Whether a version would belong to its key's resolution set if its kind
/// used supersession: latest state `verified` and creating batch not
/// withdrawn. Erased versions are included (spec 01 §11); this is what
/// distinguishes it from [`version_verified`], which excludes them.
pub(crate) fn version_in_resolution_set(snap: &dyn SnapshotView, id: VersionId) -> bool {
    snap.version_state(id)
        .is_some_and(|s| is_resolution_member(&s, snap.version_withdrawn(id)))
}

/// The resolution set of `key` under `pack`, by `version_id`: empty for a
/// kind without supersession. Computed from the primary rows, so it does
/// not depend on the snapshot's own policy.
pub(crate) fn resolution_members(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    key: &VersionKey,
) -> Vec<ResolutionMember> {
    if !key_supersedes(pack, snap, key) {
        return Vec::new();
    }
    snap.versions_of_key(key)
        .filter(|v| version_in_resolution_set(snap, *v))
        .filter_map(|v| {
            let e = snap.version(v)?;
            Some(resolution_member(e.row()?, e.state()?))
        })
        .collect()
}

/// Whether the shadow records `snap` maintains are those of `pack`: it
/// derives resolution sets and does so under the policy of `pack`. Then
/// [`SnapshotView::shadows_for`] equals [`version_shadows_computed`].
pub(crate) fn snapshot_shadows_apply(pack: &DomainPack, snap: &dyn SnapshotView) -> bool {
    snap.derives_resolution() && *snap.supersession_policy() == policy_of(pack)
}

/// The current shadow records of version `id` under `pack` (empty outside
/// every resolution set), recomputed from the primary rows whatever the
/// snapshot's own policy. When [`snapshot_shadows_apply`] holds,
/// [`SnapshotView::shadows_for`] gives the same records in O(1).
pub(crate) fn version_shadows_computed(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    id: VersionId,
) -> Vec<ShadowRecord> {
    let Some(key) = snap.version_key(id) else {
        return Vec::new();
    };
    let members = resolution_members(pack, snap, &key);
    members
        .iter()
        .find(|m| m.version_id == id)
        .map_or_else(Vec::new, |me| compute_member_shadows(me, &members))
}

/// The intervals on which version `id` is effective at unbounded cutoff
/// under its current state and shadow records (empty without state).
pub(crate) fn effective_unbounded(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    id: VersionId,
) -> Vec<(Day, Day)> {
    let Some(s) = snap.version_state(id) else {
        return Vec::new();
    };
    if snapshot_shadows_apply(pack, snap) {
        return effective_intervals(
            s.valid_from,
            s.valid_to,
            s.asserted_at,
            &snap.shadows_for(id),
            None,
        );
    }
    let shadows = version_shadows_computed(pack, snap, id);
    effective_intervals(s.valid_from, s.valid_to, s.asserted_at, &shadows, None)
}

/// Whether a version is void (`false` without a content row).
pub(crate) fn version_void(snap: &dyn SnapshotView, id: VersionId) -> bool {
    snap.version_content(id).is_some_and(|r| r.void)
}

/// Whether `note` is a non-empty correction note (spec 01 §5.9): present
/// and not blank.
pub(crate) fn has_correction(note: Option<&str>) -> bool {
    note.is_some_and(|n| !n.trim().is_empty())
}

/// The `(edge kind, direction)` pairs an [`Adjacency`] indexes by node.
///
/// Pack invariants and commit triggers read node adjacency only for the
/// kinds they name (`acyclic` edge kinds outward, `cardinality`,
/// `required_edge` and trigger selections in their direction,
/// `edge_valid_within` both ways) and always filter by kind, so an
/// adjacency restricted to those pairs answers every rule
/// exactly. Mention adjacency (re-indexing, retargeting) is always full.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AdjacencySpec {
    every_kind: bool,
    out: BTreeSet<String>,
    inn: BTreeSet<String>,
}

impl AdjacencySpec {
    /// Every kind in both directions.
    #[cfg(test)]
    pub(crate) fn full() -> Self {
        Self {
            every_kind: true,
            ..Self::default()
        }
    }

    /// The pairs the invariants and commit triggers of `pack` read.
    pub(crate) fn from_pack(pack: &DomainPack) -> Self {
        let mut spec = Self::default();
        for k in pack.definition().edge_kind.iter().filter(|k| k.acyclic) {
            spec.out.insert(k.name.clone());
        }
        for inv in &pack.definition().invariant {
            match inv {
                InvariantDef::Acyclic { edge_kinds, .. } => {
                    spec.out.extend(edge_kinds.iter().cloned());
                }
                InvariantDef::Cardinality {
                    edge_kind,
                    direction,
                    ..
                }
                | InvariantDef::RequiredEdge {
                    edge_kind,
                    direction,
                    ..
                } => {
                    spec.side_mut(*direction).insert(edge_kind.clone());
                }
                InvariantDef::EdgeValidWithin { edge_kind, .. } => {
                    spec.out.insert(edge_kind.clone());
                    spec.inn.insert(edge_kind.clone());
                }
                InvariantDef::AuthorityOrder { .. }
                | InvariantDef::RequiredAttr { .. }
                | InvariantDef::UniqueAttr { .. } => {}
            }
        }
        for t in &pack.definition().trigger {
            spec.side_mut(t.select.direction)
                .insert(t.select.edge_kind.clone());
        }
        spec
    }

    fn side_mut(&mut self, direction: Direction) -> &mut BTreeSet<String> {
        match direction {
            Direction::Out => &mut self.out,
            Direction::In => &mut self.inn,
        }
    }

    /// Whether edges of `kind` are indexed in `direction`.
    pub(crate) fn indexes(&self, kind: &str, direction: Direction) -> bool {
        self.every_kind
            || match direction {
                Direction::Out => self.out.contains(kind),
                Direction::In => self.inn.contains(kind),
            }
    }
}

/// Edges by endpoint over one snapshot, in `edge_id` order, for the pairs
/// of its [`AdjacencySpec`].
///
/// Its maps are [`CompactMap`]s: delta-encoded edge lists in 64k-node
/// chunks, so the adjacency of a batch's post-state is the head's
/// adjacency cloned (sharing every chunk) and [advanced](Self::advanced)
/// by the batch, in O(batch), and always equals [`Adjacency::build`] over
/// the post-state with the same spec.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Adjacency {
    spec: AdjacencySpec,
    out: CompactMap<NodeId, Vec<EdgeId>>,
    inn: CompactMap<NodeId, Vec<EdgeId>>,
    by_mention: CompactMap<MentionId, Vec<EdgeId>>,
}

/// Adds `id` to the sorted list of `key`.
fn link<K: KeyCodec>(map: &mut CompactMap<K, Vec<EdgeId>>, key: K, id: EdgeId) {
    let list = map.get_or_default(key);
    if let Err(i) = list.binary_search(&id) {
        list.insert(i, id);
    }
}

/// Removes `id` from the sorted list of `key`, dropping an emptied list.
fn unlink<K: KeyCodec>(map: &mut CompactMap<K, Vec<EdgeId>>, key: &K, id: EdgeId) {
    let emptied = match map.get_mut(key) {
        Some(list) => {
            if let Ok(i) = list.binary_search(&id) {
                list.remove(i);
            }
            list.is_empty()
        }
        None => false,
    };
    if emptied {
        map.remove(key);
    }
}

fn compact_of<K: KeyCodec>(lists: BTreeMap<K, Vec<EdgeId>>) -> CompactMap<K, Vec<EdgeId>> {
    let mut map = CompactMap::default();
    for (k, v) in lists {
        map.insert(k, v);
    }
    map.fold();
    map
}

impl Adjacency {
    /// Indexes every edge with a content row in `snap` for the pairs of
    /// `spec` (O(database)).
    pub(crate) fn build(snap: &dyn SnapshotView, spec: AdjacencySpec) -> Self {
        let mut out: BTreeMap<NodeId, Vec<EdgeId>> = BTreeMap::new();
        let mut inn: BTreeMap<NodeId, Vec<EdgeId>> = BTreeMap::new();
        let mut by_mention: BTreeMap<MentionId, Vec<EdgeId>> = BTreeMap::new();
        for (id, entry) in snap.edges() {
            let Some(e) = row_of(entry) else { continue };
            if spec.indexes(&e.kind, Direction::Out) {
                out.entry(e.src_node).or_default().push(id);
            }
            if spec.indexes(&e.kind, Direction::In) {
                if let Some(d) = edge_dst(snap, &e) {
                    inn.entry(d).or_default().push(id);
                }
            }
            if let Some(m) = e.dst_mention {
                by_mention.entry(m).or_default().push(id);
            }
        }
        Self {
            spec,
            out: compact_of(out),
            inn: compact_of(inn),
            by_mention: compact_of(by_mention),
        }
    }

    /// The pairs indexed.
    pub(crate) fn spec(&self) -> &AdjacencySpec {
        &self.spec
    }

    /// The adjacency of `post`, where `self` is the adjacency of `pre` and
    /// `post` is `pre` with `segments` applied. Costs O(edges and mention
    /// states of `segments`, and edges through those mentions); equals
    /// [`Adjacency::build`]`(post)` with the same spec.
    pub(crate) fn advanced(
        &self,
        pre: &dyn SnapshotView,
        post: &dyn SnapshotView,
        segments: &[&SegmentData],
    ) -> Self {
        let mut a = self.clone();
        a.apply(pre, post, segments);
        a
    }

    /// [`advanced`](Self::advanced) in place.
    pub(crate) fn apply(
        &mut self,
        pre: &dyn SnapshotView,
        post: &dyn SnapshotView,
        segments: &[&SegmentData],
    ) {
        let mut moved: BTreeSet<EdgeId> = BTreeSet::new();
        for d in segments {
            moved.extend(d.edges.iter().map(|e| e.edge_id));
            for m in &d.mention_state {
                moved.extend(self.by_mention(m.mention_id).iter().copied());
            }
        }
        for id in moved {
            if let Some(e) = pre.edge_content(id) {
                if self.spec.indexes(&e.kind, Direction::Out) {
                    unlink(&mut self.out, &e.src_node, id);
                }
                if self.spec.indexes(&e.kind, Direction::In) {
                    if let Some(d) = edge_dst(pre, &e) {
                        unlink(&mut self.inn, &d, id);
                    }
                }
                if let Some(m) = e.dst_mention {
                    unlink(&mut self.by_mention, &m, id);
                }
            }
            if let Some(e) = post.edge_content(id) {
                if self.spec.indexes(&e.kind, Direction::Out) {
                    link(&mut self.out, e.src_node, id);
                }
                if self.spec.indexes(&e.kind, Direction::In) {
                    if let Some(d) = edge_dst(post, &e) {
                        link(&mut self.inn, d, id);
                    }
                }
                if let Some(m) = e.dst_mention {
                    link(&mut self.by_mention, m, id);
                }
            }
        }
    }

    /// Encodes the pending lists into the shared chunks (see
    /// [`CompactMap::fold`]).
    pub(crate) fn fold(&mut self) {
        self.out.fold();
        self.inn.fold();
        self.by_mention.fold();
    }

    /// Estimated heap bytes of the index.
    #[cfg(test)]
    pub(crate) fn heap_bytes(&self) -> usize {
        self.out.heap_bytes() + self.inn.heap_bytes() + self.by_mention.heap_bytes()
    }

    /// Indexed edges leaving `n`.
    pub(crate) fn out(&self, n: NodeId) -> Cow<'_, [EdgeId]> {
        slice_of(self.out.get(&n))
    }

    /// Indexed edges arriving at `n`.
    pub(crate) fn inn(&self, n: NodeId) -> Cow<'_, [EdgeId]> {
        slice_of(self.inn.get(&n))
    }

    /// Indexed edges in `direction` relative to `n`.
    pub(crate) fn at(&self, n: NodeId, direction: Direction) -> Cow<'_, [EdgeId]> {
        match direction {
            Direction::Out => self.out(n),
            Direction::In => self.inn(n),
        }
    }

    /// Edges whose target is mention `m`.
    pub(crate) fn by_mention(&self, m: MentionId) -> Cow<'_, [EdgeId]> {
        slice_of(self.by_mention.get(&m))
    }
}

/// Allocates IDs the committer itself uses inside one commit (segment IDs
/// of trigger and rebuilt segments, review IDs of `POST /reviews`), above
/// the head's marks. The commit's manifest raises the marks past them, so
/// they become durable atomically with the commit that uses them and never
/// overlap a block handed out to builders (which lies below the head's
/// marks).
#[derive(Clone, Debug)]
pub(crate) struct IdCursor {
    pub(crate) next: NextIds,
}

impl IdCursor {
    pub(crate) fn new(head_next: NextIds) -> Self {
        Self { next: head_next }
    }

    pub(crate) fn segment(&mut self) -> Result<SegmentId> {
        let id = SegmentId::try_new(self.next.segment_id)?;
        self.next.segment_id += 1;
        Ok(id)
    }
}

/// The marks of `a` raised to at least those of `b`.
pub(crate) fn max_next(a: &NextIds, b: &NextIds) -> NextIds {
    NextIds {
        node_id: a.node_id.max(b.node_id),
        version_id: a.version_id.max(b.version_id),
        edge_id: a.edge_id.max(b.edge_id),
        mention_id: a.mention_id.max(b.mention_id),
        review_id: a.review_id.max(b.review_id),
        acl_set_id: a.acl_set_id.max(b.acl_set_id),
        segment_id: a.segment_id.max(b.segment_id),
    }
}

/// The smallest marks above every ID held by `d` (and `segment`).
pub(crate) fn marks_above(d: &SegmentData, segment: SegmentId) -> NextIds {
    let mut n = NextIds::default();
    let up32 = |cur: &mut u32, id: u32| *cur = (*cur).max(id.saturating_add(1));
    let up64 = |cur: &mut u64, id: u64| *cur = (*cur).max(id.saturating_add(1));
    for r in &d.nodes {
        up32(&mut n.node_id, r.node_id.get());
    }
    for r in &d.versions {
        up64(&mut n.version_id, r.version_id.get());
    }
    for r in &d.edges {
        up64(&mut n.edge_id, r.edge_id.get());
    }
    for r in &d.mentions {
        up64(&mut n.mention_id, r.mention_id.get());
    }
    for r in &d.reviews {
        up64(&mut n.review_id, r.review_id.get());
    }
    for r in &d.acl_sets {
        up32(&mut n.acl_set_id, r.acl_set_id.get());
    }
    up64(&mut n.segment_id, segment.get());
    n
}

/// Texts of `versions` that live in older segments, read point-wise from
/// their canonical `text_blocks` (see [`load_version_texts`]): only the
/// blocks of the requested versions are decoded. Versions without a live
/// content row are skipped.
pub(crate) async fn load_older_texts(
    store: &DatabaseStore,
    snap: &dyn SnapshotView,
    segments: &[SegmentEntry],
    wal: &[WalEntry],
    versions: &BTreeSet<VersionId>,
) -> Result<HashMap<VersionId, String>> {
    let mut by_segment: BTreeMap<SegmentId, Vec<VersionId>> = BTreeMap::new();
    for v in versions {
        if let Some(seg) = snap.version(*v).and_then(|e| e.segment()) {
            by_segment.entry(seg).or_default().push(*v);
        }
    }
    let mut out = HashMap::with_capacity(versions.len());
    for (seg, vids) in by_segment {
        if let Some(entry) = segments.iter().find(|s| s.id == seg) {
            out.extend(load_version_texts(store, entry, &vids).await?);
        } else if let Some(entry) = wal.iter().find(|w| w.id == seg) {
            let mut texts = normadb_build::segment::load_wal_data(store, entry)
                .await?
                .version_texts()?;
            for v in vids {
                if let Some(t) = texts.remove(&v) {
                    out.insert(v, t);
                }
            }
        }
    }
    Ok(out)
}

/// What the head already holds for the passages that a commit adds vectors
/// to (vectors for passages of earlier segments, format 3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ExistingPassages {
    /// `(version_id, seq)` of every passage of the targeted versions.
    pub(crate) passages: BTreeSet<(VersionId, u32)>,
    /// Per space the commit writes, `(version_id, seq)` of every vector
    /// already stored for those passages.
    vectors: BTreeMap<String, BTreeSet<(VersionId, u32)>>,
}

impl ExistingPassages {
    /// Whether passage `key` already has a vector in `space`.
    #[must_use]
    pub(crate) fn has_vector(&self, space: &str, key: (VersionId, u32)) -> bool {
        self.vectors.get(space).is_some_and(|k| k.contains(&key))
    }

    fn add_rows(&mut self, d: &SegmentData, targets: &BTreeSet<VersionId>) {
        self.passages.extend(
            d.passages
                .iter()
                .map(|p| (p.version_id, p.seq))
                .filter(|(v, _)| targets.contains(v)),
        );
        for (space, keys) in &mut self.vectors {
            if let Some(rows) = d.vectors.get(space) {
                keys.extend(
                    rows.iter()
                        .filter(|r| targets.contains(&r.version_id))
                        .map(|r| (r.version_id, r.seq)),
                );
            }
        }
    }
}

/// The members of `targets` within the manifest ID range `range`.
fn targets_in(targets: &BTreeSet<VersionId>, range: Option<[u64; 2]>) -> BTreeSet<VersionId> {
    let bounds = range.and_then(|[lo, hi]| Some((VersionId::new(lo.max(1))?, VersionId::new(hi)?)));
    match bounds {
        Some((lo, hi)) if lo <= hi => targets.range(lo..=hi).copied().collect(),
        _ => BTreeSet::new(),
    }
}

async fn keys_of(
    store: &DatabaseStore,
    space: Option<String>,
    file: &CanonicalFileRef,
    versions: &BTreeSet<VersionId>,
) -> Result<(Option<String>, BTreeSet<(VersionId, u32)>)> {
    Ok((space, load_passage_keys(store, file, versions).await?))
}

/// Files read at once by [`load_existing_passages`].
const EXISTING_READ_CONCURRENCY: usize = 8;

/// The passages and vectors of the head (`segments` and `wal`, plus the
/// rows of earlier operations of the same group commit in `pending`) for
/// the versions that `data` adds vectors to without holding them. Reads
/// nothing when `data` adds no such vector. A segment is read only for the
/// targeted versions inside its `ids.version` (its `passages` and vector
/// files) or `ids.added_vectors` range (its vector files), and only the
/// `version_id` and `seq` columns of the vector spaces `data` writes, with
/// row groups pruned by `version_id`; the files are read concurrently.
pub(crate) async fn load_existing_passages(
    store: &DatabaseStore,
    segments: &[SegmentEntry],
    wal: &[WalEntry],
    pending: Option<&SegmentData>,
    data: &SegmentData,
) -> Result<ExistingPassages> {
    let mut out = ExistingPassages::default();
    let targets = data.added_vector_versions();
    if targets.is_empty() {
        return Ok(out);
    }
    out.vectors = data
        .vectors
        .keys()
        .map(|space| (space.clone(), BTreeSet::new()))
        .collect();
    let mut wanted: Vec<(&SegmentEntry, BTreeSet<VersionId>, BTreeSet<VersionId>)> = Vec::new();
    for s in segments {
        let home = targets_in(&targets, s.ids.version);
        let mut any = targets_in(&targets, s.ids.added_vectors);
        if home.is_empty() && any.is_empty() {
            continue;
        }
        any.extend(home.iter().copied());
        wanted.push((s, home, any));
    }
    let mut reads = Vec::new();
    for (s, home, any) in &wanted {
        for f in &s.canonical {
            match normadb_canonical::TableKind::parse(&f.table) {
                Ok(normadb_canonical::TableKind::Passages) if !home.is_empty() => {
                    reads.push(keys_of(store, None, f, home));
                }
                Ok(normadb_canonical::TableKind::Vectors(space))
                    if out.vectors.contains_key(&space) =>
                {
                    reads.push(keys_of(store, Some(space), f, any));
                }
                _ => {}
            }
        }
    }
    let keys: Vec<_> = futures::stream::iter(reads)
        .buffer_unordered(EXISTING_READ_CONCURRENCY)
        .try_collect()
        .await?;
    for (space, k) in keys {
        match space {
            Some(space) => out.vectors.entry(space).or_default().extend(k),
            None => out.passages.extend(k),
        }
    }
    for w in wal {
        if !targets_in(&targets, w.ids.version).is_empty()
            || !targets_in(&targets, w.ids.added_vectors).is_empty()
        {
            let d = normadb_build::segment::load_wal_data(store, w).await?;
            out.add_rows(&d, &targets);
        }
    }
    if let Some(d) = pending {
        out.add_rows(d, &targets);
    }
    Ok(out)
}

#[cfg(test)]
#[path = "../../normadb-build/tests/support/random_history.rs"]
pub(crate) mod random_history;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use normadb_build::{CompactSnapshot, DatabaseSnapshot, MapFamily, SegmentData, Snapshot};
    use normadb_pack::model::Direction;
    use normadb_types::{SegmentId, Tx};
    use proptest::prelude::*;

    use super::random_history::random_history;
    use super::{Adjacency, AdjacencySpec, SnapshotView};

    fn tx(n: usize) -> Tx {
        Tx::try_new(u64::try_from(n).unwrap()).unwrap()
    }

    fn specs() -> [AdjacencySpec; 3] {
        let only = |out: &[&str], inn: &[&str]| AdjacencySpec {
            every_kind: false,
            out: out.iter().map(|k| (*k).to_owned()).collect(),
            inn: inn.iter().map(|k| (*k).to_owned()).collect(),
        };
        [
            AdjacencySpec::full(),
            only(&["cites"], &["amends"]),
            only(&[], &[]),
        ]
    }

    /// Every edge list of `selective` is the list of `full` restricted to
    /// the kinds `selective` indexes, and mention lists are equal.
    fn restricts(selective: &Adjacency, full: &Adjacency, snap: &dyn SnapshotView) {
        let nodes: BTreeSet<_> = snap.nodes().map(|n| n.row.node_id).collect();
        let kind = |e| snap.edge_content(e).map(|r| r.kind.clone());
        for n in nodes {
            for d in [Direction::Out, Direction::In] {
                let want: Vec<_> = full
                    .at(n, d)
                    .iter()
                    .copied()
                    .filter(|e| kind(*e).is_some_and(|k| selective.spec().indexes(&k, d)))
                    .collect();
                assert_eq!(selective.at(n, d).to_vec(), want, "node {n} {d:?}");
            }
        }
        for (m, _) in snap.mentions() {
            assert_eq!(selective.by_mention(m), full.by_mention(m));
        }
    }

    /// Advances a snapshot and its adjacency `step` commits at a time (one
    /// commit, or a main and a trigger segment together), checking the
    /// incremental adjacency against a full build each time, and that the
    /// base's adjacency is left as it was.
    fn check<M: MapFamily>(seed: u64, commits: u64, step: usize, spec: &AdjacencySpec) {
        let history: Vec<(SegmentId, SegmentData)> = random_history(seed, commits).unwrap();
        let mut pre = Snapshot::<M>::empty(Some(tx(1)));
        let mut adj = Adjacency::build(&pre, spec.clone());
        for (k, chunk) in history.chunks(step).enumerate() {
            let mut post = pre.clone();
            post.advance_as_of(tx(k * step + chunk.len())).unwrap();
            for (id, rows) in chunk {
                post.apply_segment_data(*id, rows);
            }
            let rows: Vec<&SegmentData> = chunk.iter().map(|(_, d)| d).collect();
            let mut next = adj.advanced(&pre, &post, &rows);
            assert_eq!(
                next,
                Adjacency::build(&post, spec.clone()),
                "seed {seed} step {k}"
            );
            assert_eq!(
                adj,
                Adjacency::build(&pre, spec.clone()),
                "the base is unchanged"
            );
            restricts(
                &next,
                &Adjacency::build(&post, AdjacencySpec::full()),
                &post,
            );
            drop((pre, adj));
            post.fold();
            next.fold();
            assert_eq!(next, Adjacency::build(&post, spec.clone()));
            pre = post;
            adj = next;
        }
    }

    fn check_all(seed: u64, commits: u64, step: usize) {
        for spec in specs() {
            check::<normadb_build::Layered>(seed, commits, step, &spec);
            check::<normadb_build::Compact>(seed, commits, step, &spec);
        }
    }

    #[test]
    fn a_fixed_history_keeps_adjacency_exact() {
        check_all(3, 40, 1);
        check_all(3, 40, 2);
    }

    #[test]
    fn both_storages_index_the_same_edges() {
        let history = random_history(5, 30).unwrap();
        let db =
            DatabaseSnapshot::from_segments(Some(tx(30)), history.iter().map(|(i, d)| (*i, d)));
        let compact =
            CompactSnapshot::from_segments(Some(tx(30)), history.iter().map(|(i, d)| (*i, d)));
        for spec in specs() {
            assert_eq!(
                Adjacency::build(&db, spec.clone()),
                Adjacency::build(&compact, spec)
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn incremental_adjacency_equals_a_full_build(
            seed in any::<u64>(),
            commits in 1u64..24,
            step in 1usize..3,
        ) {
            check_all(seed, commits, step);
        }
    }
}
