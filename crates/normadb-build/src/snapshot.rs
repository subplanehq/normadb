//! A read-only view of the head state of a database at one commit, built
//! from the canonical tables of its live segments.
//!
//! The builder uses it to resolve URIs and IDs and to complete state rows
//! (spec 03 §6 steps 2 and 4); the committer and maintenance reuse it to
//! validate a request against the head and to compute patches. Every map is
//! ordered, so iteration is deterministic.
//!
//! Only metadata tables are read: `text_blocks`, `passages` and vectors are
//! left on storage.
//!
//! # Resolution sets and shadow records
//!
//! The snapshot also keeps, for every version key of a kind that uses
//! supersession (per its [`SupersessionPolicy`]), the key's resolution set
//! (`verified && !withdrawn`, erased versions included) and the shadow
//! records of each member (spec 01 §5.6, spec 09 §3.1). They are derived
//! data: [`DatabaseSnapshot::apply_segment_data`] recomputes exactly the
//! keys a segment touches (a member created, a new state row, a withdrawal,
//! the node row arriving), and the result always equals a from-scratch
//! [`DatabaseSnapshot::recompute_derived`]. Erasure touches nothing here.

use std::borrow::Cow;
use std::collections::BTreeSet;

use normadb_canonical::{
    EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ReviewRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_store::{DatabaseStore, Manifest, SegmentEntry, WalEntry};
use normadb_types::{
    compute_shadows, erased_node_uri, AclSet, AclSetId, EdgeId, MentionId, NodeId, NormaError,
    ResolutionMember, Result, SegmentId, ShadowRecord, TargetType, Tx, VersionId, VersionKey,
};

use crate::compact::spill::{MapVisitor, MapVisitorMut};
use crate::compact::Probe;
use crate::concurrent::OrderedTasks;
use crate::family::{Compact, Layered, MapFamily, MapStore, Stored, StoredKey};
use crate::layered::LayeredMap;
use crate::resolution::{is_resolution_member, resolution_member, SupersessionPolicy};
use crate::segment::{
    load_segment_data, load_wal_data, ContextSource, KeyVersion, LoadScope, SegmentData,
};
use crate::view::{ids_of, slice_of, SnapshotView, ViewIter};

/// How many segments a load fetches and decodes ahead of the one being
/// applied.
const SEGMENT_PREFETCH: usize = 4;

static NO_VERSIONS: BTreeSet<VersionId> = BTreeSet::new();
static NO_EDGES: BTreeSet<EdgeId> = BTreeSet::new();

/// The canonical name of a target type in `reviews` and `erasures`.
#[must_use]
pub fn target_type_name(t: TargetType) -> &'static str {
    t.as_str()
}

/// Parses a target type name; `None` for an unknown name, which callers
/// must refuse rather than skip.
#[must_use]
pub fn parse_target_type(s: &str) -> Option<TargetType> {
    TargetType::ALL.into_iter().find(|t| t.as_str() == s)
}

/// A row and the segment that holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct Located<T> {
    /// The row.
    pub row: T,
    /// The segment holding it.
    pub segment: SegmentId,
}

/// A content item with its state history (ascending `tx`).
#[derive(Clone, Debug, PartialEq)]
pub struct ItemEntry<C, S> {
    /// The content row, if its segment is live (`None` when only state rows
    /// are known).
    pub content: Option<Located<C>>,
    /// Every state row with `tx` at or below the snapshot's `as_of`.
    pub states: Vec<Located<S>>,
}

impl<C, S> Default for ItemEntry<C, S> {
    fn default() -> Self {
        Self {
            content: None,
            states: Vec::new(),
        }
    }
}

impl<C, S> ItemEntry<C, S> {
    /// The content row.
    pub fn row(&self) -> Option<&C> {
        self.content.as_ref().map(|c| &c.row)
    }

    /// The segment holding the content row.
    pub fn segment(&self) -> Option<SegmentId> {
        self.content.as_ref().map(|c| c.segment)
    }

    /// The latest state row.
    pub fn state(&self) -> Option<&S> {
        self.states.last().map(|s| &s.row)
    }

    /// The segment holding the latest state row.
    pub fn state_segment(&self) -> Option<SegmentId> {
        self.states.last().map(|s| s.segment)
    }
}

/// A version with its state history.
pub type VersionEntry = ItemEntry<VersionRow, VersionStateRow>;
/// An edge with its state history.
pub type EdgeEntry = ItemEntry<EdgeRow, EdgeStateRow>;
/// A mention with its state history.
pub type MentionEntry = ItemEntry<MentionRow, MentionStateRow>;

/// A node with its aliases and redirect history.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeEntry {
    /// The node row.
    pub row: NodeRow,
    /// The segment holding it.
    pub segment: SegmentId,
    /// Alias URIs, sorted.
    pub aliases: Vec<String>,
    /// `node_state` rows, ascending `tx`.
    pub states: Vec<Located<NodeStateRow>>,
}

/// The head state of a database at one commit, over the map storage `M`
/// (see [`crate::family`]).
///
/// A snapshot is a pure function of the metadata rows of its segments, taken
/// in order, and of `as_of`. [`Snapshot::apply_segment_data`] adds one
/// segment in place; [`Snapshot::load`] is exactly an empty snapshot with
/// every live segment applied in manifest order, so a snapshot advanced
/// commit by commit equals a freshly loaded one. Both storages run this one
/// algorithm, so a [`DatabaseSnapshot`] and a [`CompactSnapshot`] given the
/// same segments hold the same content.
///
/// `clone` is shallow: every map shares its base, and a clone advanced by
/// one segment keeps its changes in private deltas, so `pre.clone()` plus
/// one batch costs O(batch), not O(database). Reads check the delta first,
/// then the base; equality compares content. [`Snapshot::fold`] merges the
/// deltas back.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Snapshot<M: MapFamily> {
    as_of: Option<Tx>,
    uris: M::Map<String, NodeId>,
    uris_by_node: M::Map<NodeId, BTreeSet<String>>,
    nodes: M::Map<NodeId, NodeEntry>,
    orphan_node_states: M::Map<NodeId, Vec<Located<NodeStateRow>>>,
    versions: M::Map<VersionId, VersionEntry>,
    versions_by_node: M::Map<NodeId, BTreeSet<VersionId>>,
    edges: M::Map<EdgeId, EdgeEntry>,
    mentions: M::Map<MentionId, MentionEntry>,
    acl_sets: M::Map<AclSetId, AclSet>,
    acl_ids: M::Map<AclSet, AclSetId>,
    erasures: M::Map<(TargetType, u64), ErasureRow>,
    withdrawals: M::Map<String, WithdrawalRow>,
    reviews: M::Map<(TargetType, u64), Vec<ReviewRow>>,
    segment_versions: M::Map<SegmentId, BTreeSet<VersionId>>,
    segment_edges: M::Map<SegmentId, BTreeSet<EdgeId>>,
    policy: SupersessionPolicy,
    skip_resolution: bool,
    created_batches: M::Map<VersionId, String>,
    versions_by_batch: M::Map<String, BTreeSet<VersionId>>,
    version_keys: M::Map<VersionId, VersionKey>,
    key_versions: M::Map<VersionKey, BTreeSet<VersionId>>,
    resolution_sets: M::Map<VersionKey, BTreeSet<VersionId>>,
    shadows: M::Map<VersionId, Vec<ShadowRecord>>,
}

/// The reference snapshot: every map holds owned rows in a [`LayeredMap`].
pub type DatabaseSnapshot = Snapshot<Layered>;

/// The committer's compact snapshot: every map holds encoded rows in a
/// [`CompactMap`](crate::compact::CompactMap) of 64k-row chunks.
pub type CompactSnapshot = Snapshot<Compact>;

/// A live entry of a manifest: a segment or a write-ahead log entry. Both
/// share the segment ID space and are applied in ascending ID order.
#[derive(Copy, Clone)]
enum LiveEntry<'a> {
    Segment(&'a SegmentEntry),
    Wal(&'a WalEntry),
}

impl LiveEntry<'_> {
    fn id(&self) -> SegmentId {
        match self {
            Self::Segment(e) => e.id,
            Self::Wal(e) => e.id,
        }
    }

    fn owned(self) -> OwnedLiveEntry {
        match self {
            Self::Segment(e) => OwnedLiveEntry::Segment(e.clone()),
            Self::Wal(e) => OwnedLiveEntry::Wal(e.clone()),
        }
    }
}

enum OwnedLiveEntry {
    Segment(SegmentEntry),
    Wal(WalEntry),
}

impl OwnedLiveEntry {
    fn id(&self) -> SegmentId {
        match self {
            Self::Segment(e) => e.id,
            Self::Wal(e) => e.id,
        }
    }
}

/// Keeps the row with the smallest `tx` under `key` (the effective erasure
/// or withdrawal); a tie keeps the row already there.
fn keep_earliest<K: Probe + Clone, V: Clone, S: MapStore<K, V>>(
    map: &mut S,
    key: K,
    row: V,
    tx: impl Fn(&V) -> Tx,
) {
    if map.get(&key).is_none_or(|old| tx(&row) < tx(&old)) {
        map.insert(key, row);
    }
}

/// Clones the metadata rows of `d` that are visible at `as_of`; content
/// tables are left empty.
fn visible_metadata(d: &SegmentData, as_of: Option<Tx>) -> SegmentData {
    fn keep<T: Clone>(rows: &[T], visible: impl Fn(&T) -> bool) -> Vec<T> {
        rows.iter().filter(|r| visible(r)).cloned().collect()
    }
    let vis = |tx: Tx| as_of.is_none_or(|a| tx <= a);
    SegmentData {
        nodes: keep(&d.nodes, |r| vis(r.created_tx)),
        uri_aliases: keep(&d.uri_aliases, |r| vis(r.created_tx)),
        node_state: keep(&d.node_state, |r| vis(r.tx)),
        versions: keep(&d.versions, |r| vis(r.created_tx)),
        version_state: keep(&d.version_state, |r| vis(r.tx)),
        edges: keep(&d.edges, |r| vis(r.created_tx)),
        edge_state: keep(&d.edge_state, |r| vis(r.tx)),
        mentions: keep(&d.mentions, |r| vis(r.created_tx)),
        mention_state: keep(&d.mention_state, |r| vis(r.tx)),
        reviews: keep(&d.reviews, |r| vis(r.tx)),
        acl_sets: keep(&d.acl_sets, |r| vis(r.created_tx)),
        erasures: keep(&d.erasures, |r| vis(r.tx)),
        withdrawals: keep(&d.withdrawals, |r| vis(r.tx)),
        ..SegmentData::default()
    }
}

/// The batch that created a version: the `batch_id` of its state row at
/// `created_tx`.
fn created_batch_of(e: &VersionEntry) -> Option<&str> {
    let ctx = e.row()?.created_tx;
    e.states
        .iter()
        .find(|s| s.row.tx == ctx)
        .map(|s| s.row.batch_id.as_str())
}

/// Removes `id` from the set under `key`, dropping an emptied set.
fn unlink_id<K: Clone, T: Ord + Clone, S: MapStore<K, BTreeSet<T>>>(map: &mut S, key: &K, id: &T) {
    let emptied = match map.get_mut(key) {
        Some(set) => {
            set.remove(id);
            set.is_empty()
        }
        None => false,
    };
    if emptied {
        map.remove(key);
    }
}

impl<M: MapFamily> Snapshot<M> {
    /// An empty snapshot (a database with no segments), under the default
    /// [`SupersessionPolicy`] (every kind uses supersession).
    #[must_use]
    pub fn empty(as_of: Option<Tx>) -> Self {
        Self {
            as_of,
            ..Default::default()
        }
    }

    /// An empty snapshot under `policy`.
    #[must_use]
    pub fn empty_with_policy(as_of: Option<Tx>, policy: SupersessionPolicy) -> Self {
        Self {
            as_of,
            policy,
            ..Default::default()
        }
    }

    /// The same snapshot under `policy` (resolution sets and shadows are
    /// recomputed when it differs).
    #[must_use]
    pub fn with_supersession_policy(mut self, policy: SupersessionPolicy) -> Self {
        self.set_supersession_policy(policy);
        self
    }

    /// Replaces the supersession policy, recomputing resolution sets and
    /// shadow records when it differs.
    pub fn set_supersession_policy(&mut self, policy: SupersessionPolicy) {
        if self.policy != policy {
            self.policy = policy;
            self.recompute_derived();
        }
    }

    /// The supersession policy.
    #[must_use]
    pub fn supersession_policy(&self) -> &SupersessionPolicy {
        &self.policy
    }

    /// Whether the snapshot maintains resolution sets and shadow records
    /// (false only for one loaded with
    /// [`load_without_shadows`](Self::load_without_shadows)).
    #[must_use]
    pub fn derives_resolution(&self) -> bool {
        !self.skip_resolution
    }

    /// The commit the snapshot reflects (`None` for an unbounded snapshot).
    #[must_use]
    pub fn as_of(&self) -> Option<Tx> {
        self.as_of
    }

    /// Merges the private delta of every map into its shared storage. A
    /// snapshot advanced from a shared one by
    /// [`apply_segment_data`](Self::apply_segment_data) keeps its changes in
    /// deltas over the shared maps; folding never changes what the snapshot
    /// reads.
    pub fn fold(&mut self) {
        self.uris.fold();
        self.uris_by_node.fold();
        self.nodes.fold();
        self.orphan_node_states.fold();
        self.versions.fold();
        self.versions_by_node.fold();
        self.edges.fold();
        self.mentions.fold();
        self.acl_sets.fold();
        self.acl_ids.fold();
        self.erasures.fold();
        self.withdrawals.fold();
        self.reviews.fold();
        self.segment_versions.fold();
        self.segment_edges.fold();
        self.created_batches.fold();
        self.versions_by_batch.fold();
        self.version_keys.fold();
        self.key_versions.fold();
        self.resolution_sets.fold();
        self.shadows.fold();
    }

    /// [`fold`](Self::fold) for the maps where it is cheap or due: those
    /// whose shared parts no other holder shares, or whose delta has
    /// reached `cap` entries.
    pub fn fold_if_unshared(&mut self, cap: usize) {
        self.uris.fold_if_unshared(cap);
        self.uris_by_node.fold_if_unshared(cap);
        self.nodes.fold_if_unshared(cap);
        self.orphan_node_states.fold_if_unshared(cap);
        self.versions.fold_if_unshared(cap);
        self.versions_by_node.fold_if_unshared(cap);
        self.edges.fold_if_unshared(cap);
        self.mentions.fold_if_unshared(cap);
        self.acl_sets.fold_if_unshared(cap);
        self.acl_ids.fold_if_unshared(cap);
        self.erasures.fold_if_unshared(cap);
        self.withdrawals.fold_if_unshared(cap);
        self.reviews.fold_if_unshared(cap);
        self.segment_versions.fold_if_unshared(cap);
        self.segment_edges.fold_if_unshared(cap);
        self.created_batches.fold_if_unshared(cap);
        self.versions_by_batch.fold_if_unshared(cap);
        self.version_keys.fold_if_unshared(cap);
        self.key_versions.fold_if_unshared(cap);
        self.resolution_sets.fold_if_unshared(cap);
        self.shadows.fold_if_unshared(cap);
    }

    /// How many map entries the snapshot holds in private deltas (0 once
    /// [folded](Self::fold)).
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.uris.delta_len()
            + self.uris_by_node.delta_len()
            + self.nodes.delta_len()
            + self.orphan_node_states.delta_len()
            + self.versions.delta_len()
            + self.versions_by_node.delta_len()
            + self.edges.delta_len()
            + self.mentions.delta_len()
            + self.acl_sets.delta_len()
            + self.acl_ids.delta_len()
            + self.erasures.delta_len()
            + self.withdrawals.delta_len()
            + self.reviews.delta_len()
            + self.segment_versions.delta_len()
            + self.segment_edges.delta_len()
            + self.created_batches.delta_len()
            + self.versions_by_batch.delta_len()
            + self.version_keys.delta_len()
            + self.key_versions.delta_len()
            + self.resolution_sets.delta_len()
            + self.shadows.delta_len()
    }

    /// Estimated heap bytes of every map (see [`crate::compact::heap`]).
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.uris.heap_bytes()
            + self.uris_by_node.heap_bytes()
            + self.nodes.heap_bytes()
            + self.orphan_node_states.heap_bytes()
            + self.versions.heap_bytes()
            + self.versions_by_node.heap_bytes()
            + self.edges.heap_bytes()
            + self.mentions.heap_bytes()
            + self.acl_sets.heap_bytes()
            + self.acl_ids.heap_bytes()
            + self.erasures.heap_bytes()
            + self.withdrawals.heap_bytes()
            + self.reviews.heap_bytes()
            + self.segment_versions.heap_bytes()
            + self.segment_edges.heap_bytes()
            + self.created_batches.heap_bytes()
            + self.versions_by_batch.heap_bytes()
            + self.version_keys.heap_bytes()
            + self.key_versions.heap_bytes()
            + self.resolution_sets.heap_bytes()
            + self.shadows.heap_bytes()
    }

    /// The same content in the storage `N`, map by map.
    #[must_use]
    pub fn convert<N: MapFamily>(&self) -> Snapshot<N> {
        fn copy<K: StoredKey, V: Stored, A: MapStore<K, V>, B: MapStore<K, V>>(a: &A) -> B {
            let mut b = B::default();
            for (k, v) in a.entries() {
                b.insert(k.into_owned(), v.into_owned());
            }
            b.fold();
            b
        }
        Snapshot {
            as_of: self.as_of,
            uris: copy(&self.uris),
            uris_by_node: copy(&self.uris_by_node),
            nodes: copy(&self.nodes),
            orphan_node_states: copy(&self.orphan_node_states),
            versions: copy(&self.versions),
            versions_by_node: copy(&self.versions_by_node),
            edges: copy(&self.edges),
            mentions: copy(&self.mentions),
            acl_sets: copy(&self.acl_sets),
            acl_ids: copy(&self.acl_ids),
            erasures: copy(&self.erasures),
            withdrawals: copy(&self.withdrawals),
            reviews: copy(&self.reviews),
            segment_versions: copy(&self.segment_versions),
            segment_edges: copy(&self.segment_edges),
            policy: self.policy.clone(),
            skip_resolution: self.skip_resolution,
            created_batches: copy(&self.created_batches),
            versions_by_batch: copy(&self.versions_by_batch),
            version_keys: copy(&self.version_keys),
            key_versions: copy(&self.key_versions),
            resolution_sets: copy(&self.resolution_sets),
            shadows: copy(&self.shadows),
        }
    }

    /// Recomputes every derived index (keys, creating batches, resolution
    /// sets, shadow records) from the primary rows. Incremental maintenance
    /// by [`apply_segment_data`](Self::apply_segment_data) always yields the
    /// same result; this is its reference.
    pub fn recompute_derived(&mut self) {
        self.created_batches.clear();
        self.versions_by_batch.clear();
        self.version_keys.clear();
        self.key_versions.clear();
        self.resolution_sets.clear();
        self.shadows.clear();
        let ids: Vec<VersionId> = self.versions.key_iter().map(Cow::into_owned).collect();
        let mut keys = BTreeSet::new();
        for id in ids {
            self.reindex_version(id, &mut keys);
        }
        for k in &keys {
            self.recompute_key(k);
        }
    }

    /// Refreshes the key and creating batch of one version; adds its old and
    /// new keys to `keys`.
    fn reindex_version(&mut self, id: VersionId, keys: &mut BTreeSet<VersionKey>) {
        let (new_key, new_batch) = {
            let entry = self.versions.get(&id);
            let e = entry.as_deref();
            (
                e.and_then(ItemEntry::row)
                    .map(|r| VersionKey::new(r.node_id, r.variant.clone())),
                e.and_then(created_batch_of).map(str::to_owned),
            )
        };

        let old_key = match &new_key {
            Some(k) => self.version_keys.insert(id, k.clone()),
            None => self.version_keys.remove(&id),
        };
        if old_key != new_key {
            if let Some(o) = &old_key {
                unlink_id(&mut self.key_versions, o, &id);
            }
            if let Some(n) = &new_key {
                self.key_versions.get_or_default(n.clone()).insert(id);
            }
        }
        keys.extend(old_key);
        keys.extend(new_key);

        let old_batch = match &new_batch {
            Some(b) => self.created_batches.insert(id, b.clone()),
            None => self.created_batches.remove(&id),
        };
        if old_batch != new_batch {
            if let Some(o) = &old_batch {
                unlink_id(&mut self.versions_by_batch, o, &id);
            }
            if let Some(n) = new_batch {
                self.versions_by_batch.get_or_default(n).insert(id);
            }
        }
    }

    /// Recomputes the resolution set and shadow records of one key.
    fn recompute_key(&mut self, key: &VersionKey) {
        if let Some(old) = self.resolution_sets.remove(key) {
            for id in &old {
                self.shadows.remove(id);
            }
        }
        let ids: Vec<VersionId> = self
            .key_versions
            .get(key)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default();
        for id in &ids {
            self.shadows.remove(id);
        }
        if self.skip_resolution {
            return;
        }
        let applies = self
            .nodes
            .get(&key.node_id)
            .is_none_or(|n| self.policy.applies(&n.row.kind));
        if !applies {
            return;
        }
        let members: Vec<ResolutionMember> =
            ids.iter().filter_map(|id| self.member_of(*id)).collect();
        if members.is_empty() {
            return;
        }
        self.resolution_sets
            .insert(key.clone(), members.iter().map(|m| m.version_id).collect());
        for (id, sh) in compute_shadows(&members) {
            if !sh.is_empty() {
                self.shadows.insert(id, sh);
            }
        }
    }

    /// Whether the batch that created a version is withdrawn.
    fn created_withdrawn(&self, id: VersionId) -> bool {
        self.created_batches
            .get(&id)
            .is_some_and(|b| self.withdrawals.contains_key(b.as_str()))
    }

    /// The resolution member of a version if it is `verified` and not
    /// withdrawn (ignoring the kind's policy).
    fn member_of(&self, id: VersionId) -> Option<ResolutionMember> {
        let e = self.versions.get(&id)?;
        let row = e.row()?;
        let st = e.state()?;
        is_resolution_member(st, self.created_withdrawn(id)).then(|| resolution_member(row, st))
    }

    /// The head state at `manifest.tx`: every live segment, under the
    /// default [`SupersessionPolicy`] (every kind uses supersession).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load(store: &DatabaseStore, manifest: &Manifest) -> Result<Self> {
        Self::load_with_policy(store, manifest, SupersessionPolicy::all()).await
    }

    /// [`load`](Self::load) under `policy`. Equal to
    /// `load(..).with_supersession_policy(policy)`, but resolution sets and
    /// shadow records are derived once, under `policy`.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_with_policy(
        store: &DatabaseStore,
        manifest: &Manifest,
        policy: SupersessionPolicy,
    ) -> Result<Self> {
        Self::load_filtered(store, manifest, Some(manifest.tx), None, policy, true).await
    }

    /// The head state at `manifest.tx` without resolution sets or shadow
    /// records: every other index (versions by key, creating batches, …)
    /// is maintained. For callers that only read rows, such as the
    /// builder's [`ContextSource`]; resolution sets and shadow records are
    /// empty on it.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_without_shadows(store: &DatabaseStore, manifest: &Manifest) -> Result<Self> {
        Self::load_filtered(
            store,
            manifest,
            Some(manifest.tx),
            None,
            SupersessionPolicy::all(),
            false,
        )
        .await
    }

    /// The state as of `as_of` (rows with a larger `tx` or `created_tx`
    /// are ignored) over the live segments of `manifest`.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_as_of(store: &DatabaseStore, manifest: &Manifest, as_of: Tx) -> Result<Self> {
        Self::load_as_of_with_policy(store, manifest, as_of, SupersessionPolicy::all()).await
    }

    /// [`load_as_of`](Self::load_as_of) under `policy`, deriving resolution
    /// sets and shadow records once.
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_as_of_with_policy(
        store: &DatabaseStore,
        manifest: &Manifest,
        as_of: Tx,
        policy: SupersessionPolicy,
    ) -> Result<Self> {
        Self::load_filtered(store, manifest, Some(as_of), None, policy, true).await
    }

    /// The context of a segment's build commit: the other live segments of
    /// `manifest`, restricted to rows with `tx` strictly below the
    /// segment's `tx_max` (see [`crate::segment`]).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn load_for_segment(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
    ) -> Result<Self> {
        Self::load_for_segment_inner(store, manifest, segment, true).await
    }

    /// [`load_for_segment`](Self::load_for_segment) without resolution sets
    /// or shadow records, for use as a [`ContextSource`] only.
    pub(crate) async fn load_for_segment_without_shadows(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
    ) -> Result<Self> {
        Self::load_for_segment_inner(store, manifest, segment, false).await
    }

    async fn load_for_segment_inner(
        store: &DatabaseStore,
        manifest: &Manifest,
        segment: &SegmentEntry,
        derive_resolution: bool,
    ) -> Result<Self> {
        match segment.tx_max.get().checked_sub(1).and_then(Tx::new) {
            Some(as_of) => {
                Self::load_filtered(
                    store,
                    manifest,
                    Some(as_of),
                    Some(segment.id),
                    SupersessionPolicy::all(),
                    derive_resolution,
                )
                .await
            }
            None => {
                let mut snap = Self::empty(None);
                snap.skip_resolution = !derive_resolution;
                Ok(snap)
            }
        }
    }

    async fn load_filtered(
        store: &DatabaseStore,
        manifest: &Manifest,
        as_of: Option<Tx>,
        exclude: Option<SegmentId>,
        policy: SupersessionPolicy,
        derive_resolution: bool,
    ) -> Result<Self> {
        let mut snap = Self::empty_with_policy(as_of, policy);
        snap.skip_resolution = !derive_resolution;
        let mut order: Vec<LiveEntry<'_>> = manifest
            .segments
            .iter()
            .map(LiveEntry::Segment)
            .chain(manifest.wal.iter().map(LiveEntry::Wal))
            .filter(|e| Some(e.id()) != exclude)
            .collect();
        order.sort_by_key(LiveEntry::id);
        let loads: Vec<_> = order
            .into_iter()
            .map(|entry| {
                let store = store.clone();
                let entry = entry.owned();
                async move {
                    let data = match &entry {
                        OwnedLiveEntry::Segment(e) => {
                            load_segment_data(&store, e, LoadScope::Metadata).await?
                        }
                        OwnedLiveEntry::Wal(e) => load_wal_data(&store, e).await?,
                    };
                    Ok((entry.id(), data))
                }
            })
            .collect();
        let mut segments = OrderedTasks::new(loads, SEGMENT_PREFETCH);
        while let Some(loaded) = segments.next().await {
            let (id, data) = loaded?;
            snap.apply_owned_segment(id, data);
            snap.fold_if_unshared(usize::MAX);
        }
        Ok(snap)
    }

    /// Builds a snapshot from in-memory segments (in manifest order).
    pub fn from_segments<'a>(
        as_of: Option<Tx>,
        segments: impl IntoIterator<Item = (SegmentId, &'a SegmentData)>,
    ) -> Self {
        Self::from_segments_with_policy(as_of, segments, SupersessionPolicy::all())
    }

    /// [`from_segments`](Self::from_segments) under `policy`, deriving
    /// resolution sets and shadow records once.
    pub fn from_segments_with_policy<'a>(
        as_of: Option<Tx>,
        segments: impl IntoIterator<Item = (SegmentId, &'a SegmentData)>,
        policy: SupersessionPolicy,
    ) -> Self {
        let mut snap = Self::empty_with_policy(as_of, policy);
        for (id, data) in segments {
            snap.apply_segment_data(id, data);
            snap.fold_if_unshared(usize::MAX);
        }
        snap
    }

    /// Raises `as_of` to `tx`, so rows of later segments up to `tx` become
    /// visible. Rows already applied are kept: advancing is only valid
    /// because every row of the segments applied so far has a `tx` at or
    /// below the old `as_of`. Lowering `as_of`, or bounding an unbounded
    /// snapshot, is an error.
    ///
    /// # Errors
    ///
    /// `invalid_request` if `tx` is below `as_of` or the snapshot is
    /// unbounded.
    pub fn advance_as_of(&mut self, tx: Tx) -> Result<()> {
        match self.as_of {
            Some(cur) if cur <= tx => {
                self.as_of = Some(tx);
                Ok(())
            }
            Some(cur) => Err(NormaError::invalid_request(format!(
                "cannot move a snapshot back from tx {cur} to tx {tx}"
            ))),
            None => Err(NormaError::invalid_request(
                "an unbounded snapshot has no as_of to advance",
            )),
        }
    }

    /// Loads the metadata rows of `entry` and applies them
    /// ([`apply_segment_data`](Self::apply_segment_data)).
    ///
    /// # Errors
    ///
    /// Any error of [`load_segment_data`] for a live segment (object store,
    /// verification, decoding).
    pub async fn apply_segment_from_store(
        &mut self,
        store: &DatabaseStore,
        entry: &SegmentEntry,
    ) -> Result<()> {
        let data = load_segment_data(store, entry, LoadScope::Metadata).await?;
        self.apply_owned_segment(entry.id, data);
        Ok(())
    }

    /// Loads the rows of the write-ahead log entry `entry`
    /// (`wal/<id>.parquet`, decoded with
    /// [`decode_wal_parquet`](normadb_canonical::decode_wal_parquet)) and
    /// applies them like a segment with the entry's ID
    /// ([`apply_segment_data`](Self::apply_segment_data)).
    ///
    /// # Errors
    ///
    /// Any error of [`load_wal_data`] (object store, verification,
    /// decoding).
    pub async fn apply_wal_entry(&mut self, store: &DatabaseStore, entry: &WalEntry) -> Result<()> {
        let data = load_wal_data(store, entry).await?;
        self.apply_owned_segment(entry.id, data);
        Ok(())
    }

    /// Adds the metadata rows of one segment in place, with the same result
    /// as [`load`](Self::load) scanning that segment after the ones already
    /// applied: rows above `as_of` are ignored, state histories stay sorted
    /// by `tx`, aliases by URI and reviews by `review_id`. Only the entries
    /// the segment touches are re-sorted, so the cost is proportional to the
    /// segment, not to the database. Content tables (`text_blocks`,
    /// `passages`, vectors) are ignored.
    ///
    /// Only the visible metadata rows are cloned; a caller that owns the
    /// rows (such as [`apply_segment_from_store`](Self::apply_segment_from_store))
    /// moves them in without any copy.
    pub fn apply_segment_data(&mut self, segment_id: SegmentId, data: &SegmentData) {
        let rows = visible_metadata(data, self.as_of);
        self.apply_owned_segment(segment_id, rows);
    }

    /// [`apply_segment_data`](Self::apply_segment_data) over rows the
    /// snapshot may keep: every row is moved into place, none is cloned.
    fn apply_owned_segment(&mut self, seg: SegmentId, d: SegmentData) {
        let as_of = self.as_of;
        let vis = |tx: Tx| as_of.is_none_or(|a| tx <= a);
        let SegmentData {
            nodes,
            uri_aliases,
            node_state,
            versions,
            version_state,
            edges,
            edge_state,
            mentions,
            mention_state,
            reviews,
            acl_sets,
            erasures,
            withdrawals,
            ..
        } = d;
        let mut alias_nodes: BTreeSet<NodeId> = BTreeSet::new();
        let mut node_states: BTreeSet<NodeId> = BTreeSet::new();
        let mut new_nodes: Vec<NodeId> = Vec::with_capacity(nodes.len());
        for n in nodes.into_iter().filter(|n| vis(n.created_tx)) {
            let node_id = n.node_id;
            self.set_uri(&n.uri, node_id, &mut alias_nodes);
            let states = self.orphan_node_states.remove(&node_id).unwrap_or_default();
            self.nodes.insert(
                node_id,
                NodeEntry {
                    row: n,
                    segment: seg,
                    aliases: Vec::new(),
                    states,
                },
            );
            alias_nodes.insert(node_id);
            node_states.insert(node_id);
            new_nodes.push(node_id);
        }
        for a in uri_aliases.iter().filter(|a| vis(a.created_tx)) {
            self.set_uri(&a.uri, a.node_id, &mut alias_nodes);
        }
        for s in node_state.into_iter().filter(|s| vis(s.tx)) {
            let node_id = s.node_id;
            let loc = Located {
                row: s,
                segment: seg,
            };
            match self.nodes.get_mut(&node_id) {
                Some(n) => {
                    n.states.push(loc);
                    node_states.insert(node_id);
                }
                None => self.orphan_node_states.get_or_default(node_id).push(loc),
            }
        }
        let mut touched: BTreeSet<VersionId> = BTreeSet::new();
        for v in versions.into_iter().filter(|v| vis(v.created_tx)) {
            let (version_id, node_id) = (v.version_id, v.node_id);
            let old = self
                .versions
                .get_or_default(version_id)
                .content
                .replace(Located {
                    row: v,
                    segment: seg,
                });
            if let Some(o) = old.filter(|o| o.segment != seg) {
                unlink_id(&mut self.segment_versions, &o.segment, &version_id);
            }
            self.segment_versions.get_or_default(seg).insert(version_id);
            self.versions_by_node
                .get_or_default(node_id)
                .insert(version_id);
            touched.insert(version_id);
        }
        let mut version_states: BTreeSet<VersionId> = BTreeSet::new();
        for s in version_state.into_iter().filter(|s| vis(s.tx)) {
            let version_id = s.version_id;
            self.versions
                .get_or_default(version_id)
                .states
                .push(Located {
                    row: s,
                    segment: seg,
                });
            version_states.insert(version_id);
        }
        for e in edges.into_iter().filter(|e| vis(e.created_tx)) {
            let edge_id = e.edge_id;
            self.edges.get_or_default(edge_id).content = Some(Located {
                row: e,
                segment: seg,
            });
        }
        let mut edge_states: BTreeSet<EdgeId> = BTreeSet::new();
        for s in edge_state.into_iter().filter(|s| vis(s.tx)) {
            let edge_id = s.edge_id;
            self.edges.get_or_default(edge_id).states.push(Located {
                row: s,
                segment: seg,
            });
            edge_states.insert(edge_id);
            self.segment_edges.get_or_default(seg).insert(edge_id);
        }
        for m in mentions.into_iter().filter(|m| vis(m.created_tx)) {
            let mention_id = m.mention_id;
            self.mentions.get_or_default(mention_id).content = Some(Located {
                row: m,
                segment: seg,
            });
        }
        let mut mention_states: BTreeSet<MentionId> = BTreeSet::new();
        for s in mention_state.into_iter().filter(|s| vis(s.tx)) {
            let mention_id = s.mention_id;
            self.mentions
                .get_or_default(mention_id)
                .states
                .push(Located {
                    row: s,
                    segment: seg,
                });
            mention_states.insert(mention_id);
        }
        for a in acl_sets.into_iter().filter(|a| vis(a.created_tx)) {
            let id = a.acl_set_id;
            if let Ok(set) = AclSet::new(a.allow, a.deny) {
                if !self.acl_ids.contains_key(&set) {
                    self.acl_ids.insert(set.clone(), id);
                }
                self.acl_sets.insert(id, set);
            }
        }
        let mut scrub: BTreeSet<NodeId> = new_nodes.iter().copied().collect();
        scrub.extend(
            uri_aliases
                .iter()
                .filter(|a| vis(a.created_tx))
                .map(|a| a.node_id),
        );
        let mut erased_items: Vec<(TargetType, u64)> = Vec::new();
        for e in erasures.into_iter().filter(|e| vis(e.tx)) {
            if let Some(t) = parse_target_type(&e.target_type) {
                if t.is_node() {
                    scrub.extend(u32::try_from(e.target_id).ok().and_then(NodeId::new));
                } else {
                    erased_items.push((t, e.target_id));
                }
                keep_earliest(&mut self.erasures, (t, e.target_id), e, |r| r.tx);
            }
        }
        for id in scrub {
            self.scrub_erased_node(id, &mut alias_nodes);
        }
        let mut withdrawn: Vec<String> = Vec::with_capacity(withdrawals.len());
        for w in withdrawals.into_iter().filter(|w| vis(w.tx)) {
            withdrawn.push(w.batch_id.clone());
            keep_earliest(&mut self.withdrawals, w.batch_id.clone(), w, |r| r.tx);
        }
        let mut review_keys: BTreeSet<(TargetType, u64)> = BTreeSet::new();
        for r in reviews.into_iter().filter(|r| vis(r.tx)) {
            if let Some(t) = parse_target_type(&r.target_type) {
                let key = (t, r.target_id);
                self.reviews.get_or_default(key).push(r);
                review_keys.insert(key);
            }
        }
        review_keys.extend(erased_items);
        for k in &review_keys {
            if self.erasures.contains_key(k) {
                if let Some(rows) = self.reviews.get_mut(k) {
                    rows.iter_mut().for_each(crate::erasure::blank_review);
                }
            }
        }

        for id in &node_states {
            if let Some(n) = self.nodes.get_mut(id) {
                n.states.sort_by_key(|s| s.row.tx);
            }
        }
        for id in &alias_nodes {
            let Some(n) = self.nodes.get_mut(id) else {
                continue;
            };
            let uris = self.uris_by_node.get(id);
            n.aliases = uris
                .as_deref()
                .into_iter()
                .flatten()
                .filter(|u| **u != n.row.uri)
                .cloned()
                .collect();
        }
        for id in &version_states {
            if let Some(v) = self.versions.get_mut(id) {
                v.states.sort_by_key(|s| s.row.tx);
            }
        }
        for id in &edge_states {
            if let Some(e) = self.edges.get_mut(id) {
                e.states.sort_by_key(|s| s.row.tx);
            }
        }
        for id in &mention_states {
            if let Some(m) = self.mentions.get_mut(id) {
                m.states.sort_by_key(|s| s.row.tx);
            }
        }
        for k in &review_keys {
            if let Some(r) = self.reviews.get_mut(k) {
                r.sort_by_key(|r| r.review_id);
            }
        }

        touched.extend(version_states);
        for n in new_nodes {
            if let Some(set) = self.versions_by_node.get(&n) {
                touched.extend(set.iter().copied());
            }
        }
        let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
        for id in &touched {
            self.reindex_version(*id, &mut keys);
        }
        for batch in &withdrawn {
            if let Some(set) = self.versions_by_batch.get(batch.as_str()) {
                for id in set.iter() {
                    keys.extend(self.version_keys.get(id).map(Cow::into_owned));
                }
            }
        }
        for k in &keys {
            self.recompute_key(k);
        }
    }

    /// Replaces the live segments `removed` by the segments `added` that a
    /// compaction wrote from them, in place, with the result of
    /// [`load`](Self::load) over the new segment list.
    ///
    /// A compaction changes no logical fact: its output holds every row of
    /// its inputs, except superseded state rows it pruned, content of erased
    /// or purged items it blanked, and rows of erased mentions it dropped.
    /// Only the entries those rows touch move: every version listed under a
    /// removed segment, every edge with a state row there, every item,
    /// node and node history with a row in `added`, and every erased
    /// mention whose row lived in a removed segment. Their rows located in a
    /// removed segment are dropped, the rows of `added` take their place,
    /// histories are sorted again and the derived indexes of the touched
    /// versions are recomputed. URIs, aliases, ACL sets, reviews, erasures
    /// and withdrawals carry no segment and stay as they are. The cost is
    /// O(rows of `added` and of the removed segments' index entries), never
    /// O(database); deltas over shared maps stay private until
    /// [`fold`](Self::fold).
    pub fn remap_compacted_segments(
        &mut self,
        removed: &BTreeSet<SegmentId>,
        added: &[(SegmentId, &SegmentData)],
    ) {
        let rows: Vec<(SegmentId, SegmentData)> = added
            .iter()
            .map(|(id, d)| (*id, visible_metadata(d, self.as_of)))
            .collect();
        let gone = |seg: SegmentId| removed.contains(&seg);

        let mut versions: BTreeSet<VersionId> = BTreeSet::new();
        let mut edges: BTreeSet<EdgeId> = BTreeSet::new();
        for seg in removed {
            if let Some(set) = self.segment_versions.remove(seg) {
                versions.extend(set);
            }
            if let Some(set) = self.segment_edges.remove(seg) {
                edges.extend(set);
            }
        }
        let mut mentions: BTreeSet<MentionId> = BTreeSet::new();
        let mut node_histories: BTreeSet<NodeId> = BTreeSet::new();
        for (_, d) in &rows {
            versions.extend(d.versions.iter().map(|r| r.version_id));
            versions.extend(d.version_state.iter().map(|r| r.version_id));
            edges.extend(d.edges.iter().map(|r| r.edge_id));
            edges.extend(d.edge_state.iter().map(|r| r.edge_id));
            mentions.extend(d.mentions.iter().map(|r| r.mention_id));
            mentions.extend(d.mention_state.iter().map(|r| r.mention_id));
            node_histories.extend(d.node_state.iter().map(|r| r.node_id));
        }
        let erased_mentions: Vec<MentionId> = self
            .erasures
            .key_iter()
            .filter(|k| k.0 == TargetType::Mention)
            .filter_map(|k| MentionId::new(k.1))
            .collect();
        for id in erased_mentions {
            let moved = self
                .mentions
                .get(&id)
                .is_some_and(|e| e.segment().is_some_and(gone));
            if moved {
                mentions.insert(id);
            }
        }

        let mut unlinked: Vec<(VersionId, NodeId)> = Vec::new();
        for id in &versions {
            if let Some(e) = self.versions.get_mut(id) {
                if e.segment().is_some_and(gone) {
                    if let Some(c) = e.content.take() {
                        unlinked.push((*id, c.row.node_id));
                    }
                }
                e.states.retain(|s| !gone(s.segment));
            }
        }
        for id in &edges {
            if let Some(e) = self.edges.get_mut(id) {
                if e.segment().is_some_and(gone) {
                    e.content = None;
                }
                e.states.retain(|s| !gone(s.segment));
            }
        }
        for id in &mentions {
            if let Some(e) = self.mentions.get_mut(id) {
                if e.segment().is_some_and(gone) {
                    e.content = None;
                }
                e.states.retain(|s| !gone(s.segment));
            }
        }
        for id in &node_histories {
            match self.nodes.get_mut(id) {
                Some(n) => n.states.retain(|s| !gone(s.segment)),
                None => {
                    if let Some(states) = self.orphan_node_states.get_mut(id) {
                        states.retain(|s| !gone(s.segment));
                    }
                }
            }
        }

        let mut alias_nodes: BTreeSet<NodeId> = BTreeSet::new();
        let mut scrubbed: BTreeSet<NodeId> = BTreeSet::new();
        for (seg, d) in rows {
            let SegmentData {
                nodes,
                node_state,
                versions: version_rows,
                version_state,
                edges: edge_rows,
                edge_state,
                mentions: mention_rows,
                mention_state,
                ..
            } = d;
            for n in nodes {
                let node_id = n.node_id;
                scrubbed.insert(node_id);
                if let Some(e) = self.nodes.get_mut(&node_id) {
                    e.row = n;
                    e.segment = seg;
                    continue;
                }
                self.set_uri(&n.uri, node_id, &mut alias_nodes);
                let states = self.orphan_node_states.remove(&node_id).unwrap_or_default();
                self.nodes.insert(
                    node_id,
                    NodeEntry {
                        row: n,
                        segment: seg,
                        aliases: Vec::new(),
                        states,
                    },
                );
                alias_nodes.insert(node_id);
                node_histories.insert(node_id);
                if let Some(set) = self.versions_by_node.get(&node_id) {
                    versions.extend(set.iter().copied());
                }
            }
            for st in node_state {
                let node_id = st.node_id;
                let loc = Located {
                    row: st,
                    segment: seg,
                };
                match self.nodes.get_mut(&node_id) {
                    Some(n) => n.states.push(loc),
                    None => self.orphan_node_states.get_or_default(node_id).push(loc),
                }
            }
            for v in version_rows {
                let (version_id, node_id) = (v.version_id, v.node_id);
                self.versions.get_or_default(version_id).content = Some(Located {
                    row: v,
                    segment: seg,
                });
                self.segment_versions.get_or_default(seg).insert(version_id);
                self.versions_by_node
                    .get_or_default(node_id)
                    .insert(version_id);
            }
            for st in version_state {
                self.versions
                    .get_or_default(st.version_id)
                    .states
                    .push(Located {
                        row: st,
                        segment: seg,
                    });
            }
            for e in edge_rows {
                let edge_id = e.edge_id;
                self.edges.get_or_default(edge_id).content = Some(Located {
                    row: e,
                    segment: seg,
                });
            }
            for st in edge_state {
                let edge_id = st.edge_id;
                self.edges.get_or_default(edge_id).states.push(Located {
                    row: st,
                    segment: seg,
                });
                self.segment_edges.get_or_default(seg).insert(edge_id);
            }
            for m in mention_rows {
                let mention_id = m.mention_id;
                self.mentions.get_or_default(mention_id).content = Some(Located {
                    row: m,
                    segment: seg,
                });
            }
            for st in mention_state {
                self.mentions
                    .get_or_default(st.mention_id)
                    .states
                    .push(Located {
                        row: st,
                        segment: seg,
                    });
            }
        }

        for id in scrubbed {
            self.scrub_erased_node(id, &mut alias_nodes);
        }
        for (id, node_id) in unlinked {
            let dropped = self.versions.get(&id).is_none_or(|e| e.content.is_none());
            if dropped {
                unlink_id(&mut self.versions_by_node, &node_id, &id);
            }
        }
        for id in &node_histories {
            let emptied = match self.nodes.get_mut(id) {
                Some(n) => {
                    n.states.sort_by_key(|s| s.row.tx);
                    false
                }
                None => self
                    .orphan_node_states
                    .get(id)
                    .is_some_and(|states| states.is_empty()),
            };
            if emptied {
                self.orphan_node_states.remove(id);
            }
        }
        for id in &alias_nodes {
            let Some(n) = self.nodes.get_mut(id) else {
                continue;
            };
            let uris = self.uris_by_node.get(id);
            n.aliases = uris
                .as_deref()
                .into_iter()
                .flatten()
                .filter(|u| **u != n.row.uri)
                .cloned()
                .collect();
        }
        for id in &versions {
            let empty = match self.versions.get_mut(id) {
                Some(e) => {
                    e.states.sort_by_key(|s| s.row.tx);
                    e.content.is_none() && e.states.is_empty()
                }
                None => false,
            };
            if empty {
                self.versions.remove(id);
            }
        }
        for id in &edges {
            let empty = match self.edges.get_mut(id) {
                Some(e) => {
                    e.states.sort_by_key(|s| s.row.tx);
                    e.content.is_none() && e.states.is_empty()
                }
                None => false,
            };
            if empty {
                self.edges.remove(id);
            }
        }
        for id in &mentions {
            let empty = match self.mentions.get_mut(id) {
                Some(e) => {
                    e.states.sort_by_key(|s| s.row.tx);
                    e.content.is_none() && e.states.is_empty()
                }
                None => false,
            };
            if empty {
                self.mentions.remove(id);
            }
        }

        let mut keys: BTreeSet<VersionKey> = BTreeSet::new();
        for id in &versions {
            self.reindex_version(*id, &mut keys);
        }
        for k in &keys {
            self.recompute_key(k);
        }
    }

    /// Points `uri` at `node`, keeping the reverse index in step. Both the
    /// previous and the new owner are recorded in `touched`.
    /// Applies a `node` or `node_attrs` erasure to the node `id`, if it has
    /// one: an erased node keeps only `urn:normadb:erased:<id>` (its other
    /// URIs and aliases stop resolving) and empty attributes; erased
    /// attributes are emptied. Idempotent, and equal to what compaction
    /// writes, so a snapshot over compacted segments reads the same.
    fn scrub_erased_node(&mut self, id: NodeId, touched: &mut BTreeSet<NodeId>) {
        let key = u64::from(id.get());
        let whole = self.erasures.contains_key(&(TargetType::Node, key));
        if !whole && !self.erasures.contains_key(&(TargetType::NodeAttrs, key)) {
            return;
        }
        if whole {
            let erased = erased_node_uri(id);
            let uris: Vec<String> = self
                .uris_by_node
                .get(&id)
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default();
            for u in uris.iter().filter(|u| **u != erased) {
                if self.uris.get(u.as_str()).is_some_and(|n| *n == id) {
                    self.uris.remove(u);
                }
            }
            self.uris_by_node.remove(&id);
            self.set_uri(&erased, id, touched);
            if let Some(n) = self.nodes.get_mut(&id) {
                n.row.uri = erased;
                n.aliases.clear();
            }
        }
        if let Some(n) = self.nodes.get_mut(&id) {
            n.row.attrs.clear();
        }
        touched.insert(id);
    }

    fn set_uri(&mut self, uri: &str, node: NodeId, touched: &mut BTreeSet<NodeId>) {
        if let Some(old) = self.uris.insert(uri.to_owned(), node) {
            if old != node {
                let emptied = match self.uris_by_node.get_mut(&old) {
                    Some(set) => {
                        set.remove(uri);
                        set.is_empty()
                    }
                    None => false,
                };
                if emptied {
                    self.uris_by_node.remove(&old);
                }
                touched.insert(old);
            }
        }
        self.uris_by_node
            .get_or_default(node)
            .insert(uri.to_owned());
        touched.insert(node);
    }

    /// Follows redirects to the final node. A cycle (which the committer
    /// never admits) stops at the first repeated node.
    #[must_use]
    pub fn final_node(&self, id: NodeId) -> NodeId {
        let mut seen = BTreeSet::new();
        let mut cur = id;
        while seen.insert(cur) {
            match SnapshotView::redirect_target(self, cur) {
                Some(next) => cur = next,
                None => break,
            }
        }
        cur
    }
}

impl Snapshot<Compact> {
    pub(crate) fn restored(
        as_of: Option<Tx>,
        policy: SupersessionPolicy,
        derives_resolution: bool,
    ) -> Self {
        let mut snap = Self::empty_with_policy(as_of, policy);
        snap.skip_resolution = !derives_resolution;
        snap
    }

    pub(crate) fn visit_maps(&self, v: &mut impl MapVisitor) {
        v.visit(&self.uris);
        v.visit(&self.uris_by_node);
        v.visit(&self.nodes);
        v.visit(&self.orphan_node_states);
        v.visit(&self.versions);
        v.visit(&self.versions_by_node);
        v.visit(&self.edges);
        v.visit(&self.mentions);
        v.visit(&self.acl_sets);
        v.visit(&self.acl_ids);
        v.visit(&self.erasures);
        v.visit(&self.withdrawals);
        v.visit(&self.reviews);
        v.visit(&self.segment_versions);
        v.visit(&self.segment_edges);
        v.visit(&self.created_batches);
        v.visit(&self.versions_by_batch);
        v.visit(&self.version_keys);
        v.visit(&self.key_versions);
        v.visit(&self.resolution_sets);
        v.visit(&self.shadows);
    }

    pub(crate) fn visit_maps_mut(&mut self, v: &mut impl MapVisitorMut) -> Result<()> {
        v.visit(&mut self.uris)?;
        v.visit(&mut self.uris_by_node)?;
        v.visit(&mut self.nodes)?;
        v.visit(&mut self.orphan_node_states)?;
        v.visit(&mut self.versions)?;
        v.visit(&mut self.versions_by_node)?;
        v.visit(&mut self.edges)?;
        v.visit(&mut self.mentions)?;
        v.visit(&mut self.acl_sets)?;
        v.visit(&mut self.acl_ids)?;
        v.visit(&mut self.erasures)?;
        v.visit(&mut self.withdrawals)?;
        v.visit(&mut self.reviews)?;
        v.visit(&mut self.segment_versions)?;
        v.visit(&mut self.segment_edges)?;
        v.visit(&mut self.created_batches)?;
        v.visit(&mut self.versions_by_batch)?;
        v.visit(&mut self.version_keys)?;
        v.visit(&mut self.key_versions)?;
        v.visit(&mut self.resolution_sets)?;
        v.visit(&mut self.shadows)?;
        Ok(())
    }
}

impl DatabaseSnapshot {
    /// The node a URI (canonical or alias) names.
    #[must_use]
    pub fn resolve_uri(&self, uri: &str) -> Option<NodeId> {
        self.uris.get(uri).copied()
    }

    /// Every URI → node mapping, canonical and alias.
    #[must_use]
    pub fn uris(&self) -> &LayeredMap<String, NodeId> {
        &self.uris
    }

    /// A node.
    #[must_use]
    pub fn node(&self, id: NodeId) -> Option<&NodeEntry> {
        self.nodes.get(&id)
    }

    /// Every node.
    pub fn nodes(&self) -> impl Iterator<Item = &NodeEntry> + '_ {
        self.nodes.values()
    }

    /// The latest `node_state` row of a node.
    #[must_use]
    pub fn node_state(&self, id: NodeId) -> Option<&NodeStateRow> {
        self.nodes
            .get(&id)
            .and_then(|n| n.states.last())
            .or_else(|| self.orphan_node_states.get(&id).and_then(|s| s.last()))
            .map(|s| &s.row)
    }

    /// The node a node currently redirects to, if any.
    #[must_use]
    pub fn redirect_target(&self, id: NodeId) -> Option<NodeId> {
        self.node_state(id).and_then(|s| s.redirect_to)
    }

    /// Follows redirects to the final node. A cycle (which the committer
    /// never admits) stops at the first repeated node.
    #[must_use]
    pub fn resolve_redirects(&self, id: NodeId) -> NodeId {
        self.final_node(id)
    }

    /// A version.
    #[must_use]
    pub fn version(&self, id: VersionId) -> Option<&VersionEntry> {
        self.versions.get(&id)
    }

    /// The latest state of a version.
    pub fn version_state(&self, id: VersionId) -> Option<&VersionStateRow> {
        self.versions.get(&id).and_then(ItemEntry::state)
    }

    /// The versions of a node, ascending.
    pub fn versions_of_node(&self, id: NodeId) -> impl Iterator<Item = VersionId> + '_ {
        self.versions_by_node
            .get(&id)
            .into_iter()
            .flat_map(|s| s.iter().copied())
    }

    /// The versions of a version key, ascending.
    pub fn versions_of_key<'a>(
        &'a self,
        key: &'a VersionKey,
    ) -> impl Iterator<Item = VersionId> + 'a {
        self.versions_for_key(key).iter().copied()
    }

    /// Every version of a key with a content row, whatever its lifecycle
    /// and whether it is erased or withdrawn.
    #[must_use]
    pub fn versions_for_key(&self, key: &VersionKey) -> &BTreeSet<VersionId> {
        self.key_versions.get(key).unwrap_or(&NO_VERSIONS)
    }

    /// The key of a version (`None` without a content row).
    #[must_use]
    pub fn version_key(&self, id: VersionId) -> Option<&VersionKey> {
        self.version_keys.get(&id)
    }

    /// Every version key, ascending.
    pub fn version_keys(&self) -> impl Iterator<Item = &VersionKey> + '_ {
        self.key_versions.keys()
    }

    /// The batch that created a version, if its creation state row is known.
    pub fn version_created_batch(&self, id: VersionId) -> Option<&str> {
        self.created_batches.get(&id).map(String::as_str)
    }

    /// Whether the batch that created a version is withdrawn.
    #[must_use]
    pub fn version_withdrawn(&self, id: VersionId) -> bool {
        self.created_withdrawn(id)
    }

    /// The resolution set of a key: its `verified`, non-withdrawn versions
    /// (erased included). Empty for a kind without supersession.
    #[must_use]
    pub fn resolution_set(&self, key: &VersionKey) -> &BTreeSet<VersionId> {
        self.resolution_sets.get(key).unwrap_or(&NO_VERSIONS)
    }

    /// Every key with a non-empty resolution set, with its members.
    pub fn resolution_sets(
        &self,
    ) -> impl Iterator<Item = (&VersionKey, &BTreeSet<VersionId>)> + '_ {
        self.resolution_sets.iter()
    }

    /// The members of a key's resolution set, by `version_id`, as
    /// [`normadb_types::compute_shadows`] takes them.
    #[must_use]
    pub fn resolution_members(&self, key: &VersionKey) -> Vec<ResolutionMember> {
        self.resolution_set(key)
            .iter()
            .filter_map(|id| self.member_of(*id))
            .collect()
    }

    /// Whether a version is a member of its key's resolution set.
    #[must_use]
    pub fn in_resolution_set(&self, id: VersionId) -> bool {
        self.version_key(id)
            .is_some_and(|k| self.resolution_set(k).contains(&id))
    }

    /// The shadow records of a version (empty outside every resolution set).
    pub fn shadows_for(&self, id: VersionId) -> &[ShadowRecord] {
        self.shadows.get(&id).map_or(&[], Vec::as_slice)
    }

    /// Every version with a non-empty shadow list.
    #[must_use]
    pub fn shadows(&self) -> &LayeredMap<VersionId, Vec<ShadowRecord>> {
        &self.shadows
    }

    /// The versions whose content row is in segment `seg` (as
    /// [`VersionEntry::segment`] gives it), ascending.
    #[must_use]
    pub fn segment_versions(&self, seg: SegmentId) -> &BTreeSet<VersionId> {
        self.segment_versions.get(&seg).unwrap_or(&NO_VERSIONS)
    }

    /// Every version.
    pub fn versions(&self) -> impl Iterator<Item = (VersionId, &VersionEntry)> + '_ {
        self.versions.iter().map(|(k, v)| (*k, v))
    }

    /// An edge.
    #[must_use]
    pub fn edge(&self, id: EdgeId) -> Option<&EdgeEntry> {
        self.edges.get(&id)
    }

    /// The latest state of an edge.
    pub fn edge_state(&self, id: EdgeId) -> Option<&EdgeStateRow> {
        self.edges.get(&id).and_then(ItemEntry::state)
    }

    /// The edges with at least one state row in segment `seg`, ascending.
    #[must_use]
    pub fn segment_edges(&self, seg: SegmentId) -> &BTreeSet<EdgeId> {
        self.segment_edges.get(&seg).unwrap_or(&NO_EDGES)
    }

    /// Every edge.
    pub fn edges(&self) -> impl Iterator<Item = (EdgeId, &EdgeEntry)> + '_ {
        self.edges.iter().map(|(k, v)| (*k, v))
    }

    /// A mention.
    #[must_use]
    pub fn mention(&self, id: MentionId) -> Option<&MentionEntry> {
        self.mentions.get(&id)
    }

    /// Every mention (with a content row or only state rows).
    pub fn mentions(&self) -> impl Iterator<Item = (MentionId, &MentionEntry)> + '_ {
        self.mentions.iter().map(|(k, v)| (*k, v))
    }

    /// The latest state of a mention.
    pub fn mention_state(&self, id: MentionId) -> Option<&MentionStateRow> {
        self.mentions.get(&id).and_then(ItemEntry::state)
    }

    /// The node a mention currently resolves to.
    #[must_use]
    pub fn mention_target(&self, id: MentionId) -> Option<NodeId> {
        self.mention_state(id).and_then(|s| s.node_id)
    }

    /// Whether an item exists (has a content row).
    #[must_use]
    pub fn exists(&self, t: TargetType, id: u64) -> bool {
        SnapshotView::exists(self, t, id)
    }

    /// The `tx` of the latest state row of a version, edge or mention.
    #[must_use]
    pub fn state_tx(&self, t: TargetType, id: u64) -> Option<Tx> {
        SnapshotView::state_tx(self, t, id)
    }

    /// The ID of an ACL set, if it is already stored.
    #[must_use]
    pub fn acl_set_id(&self, set: &AclSet) -> Option<AclSetId> {
        self.acl_ids.get(set).copied()
    }

    /// An ACL set by ID.
    #[must_use]
    pub fn acl_set(&self, id: AclSetId) -> Option<&AclSet> {
        self.acl_sets.get(&id)
    }

    /// Every ACL set.
    #[must_use]
    pub fn acl_sets(&self) -> &LayeredMap<AclSetId, AclSet> {
        &self.acl_sets
    }

    /// The erasure record of an item.
    #[must_use]
    pub fn erasure(&self, t: TargetType, id: u64) -> Option<&ErasureRow> {
        self.erasures.get(&(t, id))
    }

    /// Whether an item is erased.
    #[must_use]
    pub fn is_erased(&self, t: TargetType, id: u64) -> bool {
        self.erasures.contains_key(&(t, id))
    }

    /// Every erasure record.
    pub fn erasures(&self) -> impl Iterator<Item = &ErasureRow> + '_ {
        self.erasures.values()
    }

    /// The withdrawal of a batch.
    #[must_use]
    pub fn withdrawal(&self, batch_id: &str) -> Option<&WithdrawalRow> {
        self.withdrawals.get(batch_id)
    }

    /// Whether a batch is withdrawn.
    #[must_use]
    pub fn is_withdrawn(&self, batch_id: &str) -> bool {
        self.withdrawals.contains_key(batch_id)
    }

    /// Every withdrawal.
    pub fn withdrawals(&self) -> impl Iterator<Item = &WithdrawalRow> + '_ {
        self.withdrawals.values()
    }

    /// The reviews of an item, by `review_id`.
    pub fn reviews(&self, t: TargetType, id: u64) -> &[ReviewRow] {
        self.reviews.get(&(t, id)).map_or(&[], Vec::as_slice)
    }
}

/// The latest row of a state history.
#[expect(
    clippy::owned_cow,
    reason = "maps hand out `Cow<Vec<_>>`; an owned history is popped rather than copied"
)]
fn latest_row(c: Cow<'_, Vec<Located<NodeStateRow>>>) -> Option<Cow<'_, NodeStateRow>> {
    match c {
        Cow::Borrowed(v) => v.last().map(|s| Cow::Borrowed(&s.row)),
        Cow::Owned(mut v) => v.pop().map(|s| Cow::Owned(s.row)),
    }
}

/// Maps a borrowed-or-owned entry to one of its parts.
fn part<'a, T: Clone, U: Clone>(
    c: Cow<'a, T>,
    by_ref: impl FnOnce(&T) -> &U,
    by_val: impl FnOnce(T) -> U,
) -> Cow<'a, U> {
    match c {
        Cow::Borrowed(t) => Cow::Borrowed(by_ref(t)),
        Cow::Owned(t) => Cow::Owned(by_val(t)),
    }
}

impl<M: MapFamily> ContextSource for Snapshot<M> {
    fn node_row(&self, id: NodeId) -> Option<Cow<'_, NodeRow>> {
        SnapshotView::node_content(self, id)
    }
    fn latest_version_state(&self, id: VersionId) -> Option<Cow<'_, VersionStateRow>> {
        SnapshotView::version_state(self, id)
    }
    fn edge_row(&self, id: EdgeId) -> Option<Cow<'_, EdgeRow>> {
        SnapshotView::edge_content(self, id)
    }
    fn latest_edge_state(&self, id: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
        SnapshotView::edge_state(self, id)
    }
    fn latest_mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        SnapshotView::mention_state(self, id)
    }
    fn key_versions(&self, key: &VersionKey) -> Vec<KeyVersion<'_>> {
        let Some(ids) = self.key_versions.get(key) else {
            return Vec::new();
        };
        ids.iter()
            .filter_map(|id| {
                let e = self.versions.get(id)?;
                let (row, state) = match e {
                    Cow::Borrowed(e) => (Cow::Borrowed(e.row()?), Cow::Borrowed(e.state()?)),
                    Cow::Owned(mut e) => {
                        let state = e.states.pop()?.row;
                        (Cow::Owned(e.content?.row), Cow::Owned(state))
                    }
                };
                Some(KeyVersion {
                    row,
                    state,
                    created_batch: SnapshotView::version_created_batch(self, *id),
                })
            })
            .collect()
    }
    fn batch_withdrawn(&self, batch_id: &str) -> bool {
        self.withdrawals.contains_key(batch_id)
    }
}

impl<M: MapFamily> SnapshotView for Snapshot<M> {
    fn as_of(&self) -> Option<Tx> {
        self.as_of
    }

    fn supersession_policy(&self) -> &SupersessionPolicy {
        &self.policy
    }

    fn derives_resolution(&self) -> bool {
        !self.skip_resolution
    }

    fn resolve_uri(&self, uri: &str) -> Option<NodeId> {
        self.uris.get(uri).map(|n| *n)
    }

    fn uris_with_prefix<'a>(&'a self, prefix: &'a str) -> ViewIter<'a, (String, NodeId)> {
        Box::new(
            self.uris
                .entries_from(&prefix.to_owned())
                .take_while(move |(uri, _)| uri.starts_with(prefix))
                .map(|(uri, node)| (uri.into_owned(), *node)),
        )
    }

    fn node(&self, id: NodeId) -> Option<Cow<'_, NodeEntry>> {
        self.nodes.get(&id)
    }

    fn nodes(&self) -> ViewIter<'_, Cow<'_, NodeEntry>> {
        Box::new(self.nodes.entries().map(|(_, v)| v))
    }

    fn node_state(&self, id: NodeId) -> Option<Cow<'_, NodeStateRow>> {
        self.nodes
            .get(&id)
            .and_then(|n| latest_row(part(n, |n| &n.states, |n| n.states)))
            .or_else(|| self.orphan_node_states.get(&id).and_then(latest_row))
    }

    fn version(&self, id: VersionId) -> Option<Cow<'_, VersionEntry>> {
        self.versions.get(&id)
    }

    fn versions(&self) -> ViewIter<'_, (VersionId, Cow<'_, VersionEntry>)> {
        Box::new(self.versions.entries().map(|(k, v)| (*k, v)))
    }

    fn versions_of_node(&self, id: NodeId) -> ViewIter<'_, VersionId> {
        ids_of(self.versions_by_node.get(&id))
    }

    fn versions_of_key<'a>(&'a self, key: &'a VersionKey) -> ViewIter<'a, VersionId> {
        ids_of(self.key_versions.get(key))
    }

    fn version_key(&self, id: VersionId) -> Option<Cow<'_, VersionKey>> {
        self.version_keys.get(&id)
    }

    fn version_keys(&self) -> ViewIter<'_, Cow<'_, VersionKey>> {
        self.key_versions.key_iter()
    }

    fn version_created_batch(&self, id: VersionId) -> Option<Cow<'_, str>> {
        self.created_batches.get(&id).map(|b| match b {
            Cow::Borrowed(b) => Cow::Borrowed(b.as_str()),
            Cow::Owned(b) => Cow::Owned(b),
        })
    }

    fn versions_created_by<'a>(&'a self, batch_id: &'a str) -> ViewIter<'a, VersionId> {
        ids_of(self.versions_by_batch.get(batch_id))
    }

    fn version_withdrawn(&self, id: VersionId) -> bool {
        self.created_withdrawn(id)
    }

    fn shadows_for(&self, id: VersionId) -> Cow<'_, [ShadowRecord]> {
        slice_of(self.shadows.get(&id))
    }

    fn segment_versions(&self, seg: SegmentId) -> ViewIter<'_, VersionId> {
        ids_of(self.segment_versions.get(&seg))
    }

    fn segment_edges(&self, seg: SegmentId) -> ViewIter<'_, EdgeId> {
        ids_of(self.segment_edges.get(&seg))
    }

    fn edge(&self, id: EdgeId) -> Option<Cow<'_, EdgeEntry>> {
        self.edges.get(&id)
    }

    fn edges(&self) -> ViewIter<'_, (EdgeId, Cow<'_, EdgeEntry>)> {
        Box::new(self.edges.entries().map(|(k, v)| (*k, v)))
    }

    fn mention(&self, id: MentionId) -> Option<Cow<'_, MentionEntry>> {
        self.mentions.get(&id)
    }

    fn mentions(&self) -> ViewIter<'_, (MentionId, Cow<'_, MentionEntry>)> {
        Box::new(self.mentions.entries().map(|(k, v)| (*k, v)))
    }

    fn acl_set_id(&self, set: &AclSet) -> Option<AclSetId> {
        self.acl_ids.get(set).map(|id| *id)
    }

    fn acl_set(&self, id: AclSetId) -> Option<Cow<'_, AclSet>> {
        self.acl_sets.get(&id)
    }

    fn erasure(&self, t: TargetType, id: u64) -> Option<Cow<'_, ErasureRow>> {
        self.erasures.get(&(t, id))
    }

    fn is_erased(&self, t: TargetType, id: u64) -> bool {
        self.erasures.contains_key(&(t, id))
    }

    fn erasures(&self) -> ViewIter<'_, Cow<'_, ErasureRow>> {
        Box::new(self.erasures.entries().map(|(_, v)| v))
    }

    fn withdrawal(&self, batch_id: &str) -> Option<Cow<'_, WithdrawalRow>> {
        self.withdrawals.get(batch_id)
    }

    fn is_withdrawn(&self, batch_id: &str) -> bool {
        self.withdrawals.contains_key(batch_id)
    }

    fn withdrawals(&self) -> ViewIter<'_, Cow<'_, WithdrawalRow>> {
        Box::new(self.withdrawals.entries().map(|(_, v)| v))
    }

    fn reviews(&self, t: TargetType, id: u64) -> Cow<'_, [ReviewRow]> {
        slice_of(self.reviews.get(&(t, id)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use normadb_canonical::{
        EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
        ReviewRow, UriAliasRow, VersionRow, VersionStateRow, WithdrawalRow,
    };
    use normadb_types::{
        AclSetId, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId, SegmentId, Sha256, Source,
        TargetType, Tx, VersionId, DAY_MAX, DAY_MIN,
    };

    use super::*;

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }
    fn nid(n: u32) -> NodeId {
        NodeId::new(n).unwrap()
    }
    fn vid(n: u64) -> VersionId {
        VersionId::new(n).unwrap()
    }
    fn node(id: u32, uri: &str, t: u64) -> NodeRow {
        NodeRow {
            node_id: nid(id),
            uri: uri.into(),
            kind: "k".into(),
            scope: "s".into(),
            attrs: BTreeMap::new(),
            created_tx: tx(t),
        }
    }
    fn alias(uri: &str, id: u32, t: u64) -> UriAliasRow {
        UriAliasRow {
            uri: uri.into(),
            node_id: nid(id),
            created_tx: tx(t),
        }
    }
    fn redirect(id: u32, to: Option<u32>, t: u64) -> NodeStateRow {
        NodeStateRow {
            node_id: nid(id),
            tx: tx(t),
            redirect_to: to.map(nid),
            batch_id: format!("b{t}"),
        }
    }
    fn version(id: u64, node: u32, t: u64) -> VersionRow {
        VersionRow {
            version_id: vid(id),
            node_id: nid(node),
            variant: "en".into(),
            title: None,
            text_len: 0,
            text_sha256: Sha256::digest(b""),
            attrs: BTreeMap::new(),
            evidence: Vec::new(),
            void: false,
            source: Source {
                uri: "s".into(),
                locator: None,
                retrieved_at: None,
                sha256: None,
                producer: "p".into(),
                producer_version: None,
            },
            created_tx: tx(t),
            created_by: None,
        }
    }
    fn vstate(id: u64, t: u64, tier: &str) -> VersionStateRow {
        VersionStateRow {
            version_id: vid(id),
            tx: tx(t),
            valid_from: DAY_MIN,
            valid_to: DAY_MAX,
            asserted_at: normadb_types::Assertion::UNKNOWN,
            lifecycle: Lifecycle::Proposed,
            tier: tier.into(),
            flags: Flags(0),
            acl_set_id: AclSetId::new(1).unwrap(),
            correction: None,
            batch_id: format!("b{t}"),
            state_note: None,
        }
    }
    fn review(id: u64, version: u64, t: u64) -> ReviewRow {
        ReviewRow {
            review_id: ReviewId::new(id).unwrap(),
            target_type: "version".into(),
            target_id: version,
            principal: "p".into(),
            principal_class: "human".into(),
            verdict: "approve".into(),
            tier: None,
            note: None,
            tx: tx(t),
        }
    }

    /// The original two-phase `load`: every segment's rows added, then one
    /// pass sorting histories and collecting aliases. Covers the tables the
    /// tests below use.
    fn reference(as_of: Option<Tx>, segs: &[(SegmentId, &SegmentData)]) -> DatabaseSnapshot {
        let vis = |t: Tx| as_of.is_none_or(|a| t <= a);
        let mut uris: BTreeMap<String, NodeId> = BTreeMap::new();
        let mut uris_by_node: BTreeMap<NodeId, BTreeSet<String>> = BTreeMap::new();
        let mut nodes: BTreeMap<NodeId, NodeEntry> = BTreeMap::new();
        let mut orphans: BTreeMap<NodeId, Vec<Located<NodeStateRow>>> = BTreeMap::new();
        let mut versions: BTreeMap<VersionId, VersionEntry> = BTreeMap::new();
        let mut segment_versions: BTreeMap<SegmentId, BTreeSet<VersionId>> = BTreeMap::new();
        let mut versions_by_node: BTreeMap<NodeId, BTreeSet<VersionId>> = BTreeMap::new();
        let mut reviews: BTreeMap<(TargetType, u64), Vec<ReviewRow>> = BTreeMap::new();
        for (seg, d) in segs {
            for n in d.nodes.iter().filter(|n| vis(n.created_tx)) {
                uris.insert(n.uri.clone(), n.node_id);
                let states = orphans.remove(&n.node_id).unwrap_or_default();
                nodes.insert(
                    n.node_id,
                    NodeEntry {
                        row: n.clone(),
                        segment: *seg,
                        aliases: Vec::new(),
                        states,
                    },
                );
            }
            for a in d.uri_aliases.iter().filter(|a| vis(a.created_tx)) {
                uris.insert(a.uri.clone(), a.node_id);
            }
            for st in d.node_state.iter().filter(|x| vis(x.tx)) {
                let loc = Located {
                    row: st.clone(),
                    segment: *seg,
                };
                match nodes.get_mut(&st.node_id) {
                    Some(n) => n.states.push(loc),
                    None => orphans.entry(st.node_id).or_default().push(loc),
                }
            }
            for v in d.versions.iter().filter(|v| vis(v.created_tx)) {
                versions.entry(v.version_id).or_default().content = Some(Located {
                    row: v.clone(),
                    segment: *seg,
                });
                for set in segment_versions.values_mut() {
                    set.remove(&v.version_id);
                }
                segment_versions
                    .entry(*seg)
                    .or_default()
                    .insert(v.version_id);
                versions_by_node
                    .entry(v.node_id)
                    .or_default()
                    .insert(v.version_id);
            }
            for st in d.version_state.iter().filter(|x| vis(x.tx)) {
                versions
                    .entry(st.version_id)
                    .or_default()
                    .states
                    .push(Located {
                        row: st.clone(),
                        segment: *seg,
                    });
            }
            for r in d.reviews.iter().filter(|r| vis(r.tx)) {
                if let Some(t) = parse_target_type(&r.target_type) {
                    reviews.entry((t, r.target_id)).or_default().push(r.clone());
                }
            }
        }
        for n in nodes.values_mut() {
            n.states.sort_by_key(|x| x.row.tx);
        }
        for (uri, id) in &uris {
            uris_by_node.entry(*id).or_default().insert(uri.clone());
            if let Some(n) = nodes.get_mut(id) {
                if *uri != n.row.uri {
                    n.aliases.push(uri.clone());
                }
            }
        }
        for v in versions.values_mut() {
            v.states.sort_by_key(|x| x.row.tx);
        }
        for r in reviews.values_mut() {
            r.sort_by_key(|r| r.review_id);
        }
        segment_versions.retain(|_, set| !set.is_empty());
        let mut s = DatabaseSnapshot::empty(as_of);
        s.uris = uris.into();
        s.uris_by_node = uris_by_node.into();
        s.nodes = nodes.into();
        s.orphan_node_states = orphans.into();
        s.versions = versions.into();
        s.segment_versions = segment_versions.into();
        s.versions_by_node = versions_by_node.into();
        s.reviews = reviews.into();
        s.recompute_derived();
        s
    }

    #[test]
    fn apply_segment_data_matches_the_two_phase_load() {
        let seg = |n: u64| SegmentId::new(n).unwrap();
        let a = SegmentData {
            nodes: vec![node(1, "/a", 1)],
            uri_aliases: vec![alias("/a1", 1, 1), alias("/early", 3, 1)],
            node_state: vec![redirect(2, Some(1), 1)],
            versions: vec![version(10, 1, 1)],
            version_state: vec![vstate(10, 3, "late"), vstate(10, 1, "first")],
            reviews: vec![review(7, 10, 1)],
            ..Default::default()
        };
        let b = SegmentData {
            nodes: vec![node(2, "/b", 2), node(3, "/c", 2)],
            uri_aliases: vec![alias("/b2", 2, 2), alias("/a2", 1, 2)],
            node_state: vec![redirect(1, None, 2)],
            version_state: vec![vstate(10, 2, "second"), vstate(11, 2, "orphan")],
            reviews: vec![review(3, 10, 2), review(5, 10, 9)],
            ..Default::default()
        };
        let c = SegmentData {
            nodes: vec![node(1, "/a-renamed", 3)],
            uri_aliases: vec![alias("/a1", 2, 3)],
            node_state: vec![redirect(2, None, 3)],
            versions: vec![version(11, 3, 3)],
            reviews: vec![review(4, 10, 3)],
            ..Default::default()
        };
        let segs = [(seg(1), &a), (seg(2), &b), (seg(3), &c)];
        for as_of in [None, Some(tx(2)), Some(tx(5))] {
            let want = reference(as_of, &segs);
            let mut got = DatabaseSnapshot::empty(as_of);
            for (id, d) in segs {
                got.apply_segment_data(id, d);
            }
            assert_eq!(got, want, "as_of {as_of:?}");
            assert_eq!(DatabaseSnapshot::from_segments(as_of, segs), want);
        }
        let s = DatabaseSnapshot::from_segments(Some(tx(5)), segs);
        assert_eq!(s.node(nid(1)).unwrap().aliases, ["/a", "/a2"]);
        assert_eq!(s.node(nid(2)).unwrap().aliases, ["/a1", "/b2"]);
        assert_eq!(s.node(nid(3)).unwrap().aliases, ["/early"]);
        assert_eq!(s.version_state(vid(10)).unwrap().tier, "late");
        let ids: Vec<u64> = s
            .reviews(TargetType::Version, 10)
            .iter()
            .map(|r| r.review_id.get())
            .collect();
        assert_eq!(ids, [3, 4, 7], "review 5 is above as_of");
    }

    fn seg(n: u64) -> SegmentId {
        SegmentId::new(n).unwrap()
    }
    fn eid(n: u64) -> EdgeId {
        EdgeId::new(n).unwrap()
    }
    fn mid(n: u64) -> MentionId {
        MentionId::new(n).unwrap()
    }
    fn provenance() -> Source {
        Source {
            uri: "s".into(),
            locator: None,
            retrieved_at: None,
            sha256: None,
            producer: "p".into(),
            producer_version: None,
        }
    }
    fn rich_version(id: u64, node: u32, t: u64) -> VersionRow {
        VersionRow {
            title: Some("Title".into()),
            text_len: 4,
            text_sha256: Sha256::digest(b"text"),
            attrs: BTreeMap::from([("topic".to_owned(), "tax".to_owned())]),
            ..version(id, node, t)
        }
    }
    fn verified(id: u64, t: u64, tier: &str) -> VersionStateRow {
        VersionStateRow {
            lifecycle: Lifecycle::Verified,
            ..vstate(id, t, tier)
        }
    }
    fn edge(id: u64, src: u32, dst: u32, t: u64) -> EdgeRow {
        EdgeRow {
            edge_id: eid(id),
            kind: "cites".into(),
            src_node: nid(src),
            dst_node: Some(nid(dst)),
            dst_mention: None,
            severity: 0,
            evidence: None,
            target_span: None,
            attrs: BTreeMap::from([("weight".to_owned(), "1".to_owned())]),
            source: provenance(),
            created_tx: tx(t),
            created_by: None,
        }
    }
    fn estate(id: u64, t: u64) -> EdgeStateRow {
        EdgeStateRow {
            edge_id: eid(id),
            tx: tx(t),
            valid_from: DAY_MIN,
            valid_to: DAY_MAX,
            asserted_at: normadb_types::Assertion::UNKNOWN,
            end_asserted_at: normadb_types::Assertion::UNKNOWN,
            lifecycle: Lifecycle::Verified,
            tier: "machine".into(),
            flags: Flags(0),
            acl_set_id: AclSetId::new(1).unwrap(),
            correction: None,
            batch_id: format!("b{t}"),
            state_note: None,
        }
    }
    fn mention(id: u64, version: u64, t: u64) -> MentionRow {
        MentionRow {
            mention_id: mid(id),
            span: normadb_types::Span {
                version_id: vid(version),
                byte_start: 0,
                byte_len: 1,
            },
            surface: "x".into(),
            expected_kind: None,
            source: provenance(),
            created_tx: tx(t),
            created_by: None,
        }
    }
    fn mstate(id: u64, node: u32, t: u64) -> MentionStateRow {
        MentionStateRow {
            mention_id: mid(id),
            tx: tx(t),
            node_id: Some(nid(node)),
            lifecycle: Lifecycle::Verified,
            confidence: 100,
            batch_id: format!("b{t}"),
        }
    }
    fn erasure(t: TargetType, id: u64, at: u64) -> ErasureRow {
        ErasureRow {
            target_type: target_type_name(t).into(),
            target_id: id,
            tx: tx(at),
            reason: "r".into(),
            principal: "p".into(),
        }
    }
    fn blank(mut v: VersionRow) -> VersionRow {
        v.title = None;
        v.text_len = 0;
        v.text_sha256 = Sha256::digest(b"");
        v.attrs.clear();
        v.evidence.clear();
        v
    }

    fn compaction_fixture() -> [SegmentData; 6] {
        let s1 = SegmentData {
            nodes: vec![node(1, "/law/a", 1), node(2, "/law/b", 1)],
            uri_aliases: vec![alias("/law/a-alias", 1, 1)],
            node_state: vec![redirect(2, None, 1)],
            versions: vec![version(10, 1, 1), rich_version(11, 2, 1)],
            version_state: vec![verified(10, 1, "first"), verified(11, 1, "first")],
            edges: vec![edge(100, 1, 2, 1)],
            edge_state: vec![estate(100, 1)],
            mentions: vec![mention(200, 10, 1)],
            mention_state: vec![mstate(200, 2, 1)],
            ..Default::default()
        };
        let s2 = SegmentData {
            node_state: vec![redirect(9, None, 2)],
            versions: vec![rich_version(12, 1, 2)],
            version_state: vec![verified(12, 2, "first"), verified(10, 2, "second")],
            edge_state: vec![estate(100, 2)],
            mentions: vec![mention(201, 11, 2), mention(202, 10, 2)],
            mention_state: vec![mstate(200, 1, 2), mstate(201, 1, 2)],
            reviews: vec![review(1, 10, 2)],
            ..Default::default()
        };
        let s3 = SegmentData {
            versions: vec![version(13, 2, 3)],
            version_state: vec![
                verified(13, 3, "first"),
                verified(10, 3, "third"),
                verified(12, 3, "later"),
            ],
            mention_state: vec![mstate(202, 2, 3)],
            ..Default::default()
        };
        let s4 = SegmentData {
            node_state: vec![redirect(2, None, 4)],
            edge_state: vec![estate(100, 4)],
            mention_state: vec![mstate(200, 2, 4)],
            erasures: vec![
                erasure(TargetType::Version, 11, 4),
                erasure(TargetType::Edge, 100, 4),
                erasure(TargetType::Mention, 201, 4),
                erasure(TargetType::Mention, 202, 4),
            ],
            withdrawals: vec![WithdrawalRow {
                batch_id: "b2".into(),
                tx: tx(4),
                principal: "p".into(),
                reason: "r".into(),
                purge: true,
            }],
            ..Default::default()
        };
        let s21 = SegmentData {
            nodes: vec![node(3, "/law/c", 5)],
            uri_aliases: vec![alias("/law/b2", 2, 5)],
            versions: vec![version(14, 3, 5)],
            version_state: vec![verified(14, 5, "first")],
            edge_state: vec![estate(100, 5)],
            ..Default::default()
        };
        let mut out = SegmentData::default();
        for d in [&s1, &s2, &s4] {
            out.nodes.extend(d.nodes.iter().cloned());
            out.uri_aliases.extend(d.uri_aliases.iter().cloned());
            out.node_state.extend(d.node_state.iter().cloned());
            out.versions.extend(d.versions.iter().cloned());
            out.version_state.extend(d.version_state.iter().cloned());
            out.edges.extend(d.edges.iter().cloned());
            out.edge_state.extend(d.edge_state.iter().cloned());
            out.mentions.extend(d.mentions.iter().cloned());
            out.mention_state.extend(d.mention_state.iter().cloned());
            out.reviews.extend(d.reviews.iter().cloned());
            out.erasures.extend(d.erasures.iter().cloned());
            out.withdrawals.extend(d.withdrawals.iter().cloned());
        }
        out.versions = out
            .versions
            .into_iter()
            .map(|v| match v.version_id.get() {
                11 | 12 => blank(v),
                _ => v,
            })
            .collect();
        for e in &mut out.edges {
            e.attrs.clear();
        }
        out.mentions
            .retain(|m| !matches!(m.mention_id.get(), 201 | 202));
        out.node_state
            .retain(|r| !(r.node_id == nid(2) && r.tx == tx(1)));
        out.edge_state.retain(|r| r.tx != tx(2));
        out.mention_state
            .retain(|r| !(r.mention_id == mid(200) && r.tx == tx(2)));
        [s1, s2, s3, s4, s21, out]
    }

    fn check_remap<M: MapFamily>() {
        let [s1, s2, s3, s4, s21, out] = compaction_fixture();
        let as_of = Some(tx(5));
        let pre_segs = [
            (seg(1), &s1),
            (seg(2), &s2),
            (seg(3), &s3),
            (seg(4), &s4),
            (seg(21), &s21),
        ];
        let post_segs = [(seg(3), &s3), (seg(20), &out), (seg(21), &s21)];
        let pre = Snapshot::<M>::from_segments(as_of, pre_segs);
        let want = Snapshot::<M>::from_segments(as_of, post_segs);
        let removed: BTreeSet<SegmentId> = [seg(1), seg(2), seg(4)].into();

        let mut got = pre.clone();
        got.remap_compacted_segments(&removed, &[(seg(20), &out)]);
        assert_eq!(got, want, "a remap equals a fresh load of the new segments");
        assert!(got.delta_len() > 0, "the shared maps were not copied");
        assert_eq!(pre, Snapshot::<M>::from_segments(as_of, pre_segs));
        got.fold();
        assert_eq!(got, want);

        let versions: Vec<u64> = SnapshotView::segment_versions(&got, seg(20))
            .map(VersionId::get)
            .collect();
        assert_eq!(versions, [10, 11, 12]);
        assert!(SnapshotView::segment_versions(&got, seg(1))
            .next()
            .is_none());
        let edges: Vec<u64> = SnapshotView::segment_edges(&got, seg(20))
            .map(EdgeId::get)
            .collect();
        assert_eq!(edges, [100]);
        assert!(SnapshotView::segment_edges(&got, seg(4)).next().is_none());
        let v11 = SnapshotView::version_content(&got, vid(11)).unwrap();
        assert!(
            v11.attrs.is_empty() && v11.title.is_none(),
            "erased content is blanked"
        );
        assert!(SnapshotView::is_erased(&got, TargetType::Version, 11));
        assert!(SnapshotView::is_withdrawn(&got, "b2"));
        assert!(SnapshotView::version_withdrawn(&got, vid(12)));
        let m202 = SnapshotView::mention(&got, mid(202)).unwrap();
        assert!(m202.content.is_none(), "an erased mention's row is dropped");
        assert_eq!(m202.states.len(), 1, "its state rows stay");
        let e100 = SnapshotView::edge(&got, eid(100)).unwrap();
        let located: Vec<(u64, u64)> = e100
            .states
            .iter()
            .map(|s| (s.row.tx.get(), s.segment.get()))
            .collect();
        assert_eq!(located, [(1, 20), (4, 20), (5, 21)], "a pruned row is gone");
        let v10 = SnapshotView::version(&got, vid(10)).unwrap();
        assert_eq!(v10.segment(), Some(seg(20)));
        assert_eq!(v10.state_segment(), Some(seg(3)));
        assert_eq!(
            SnapshotView::node(&got, nid(2)).unwrap().states.len(),
            1,
            "a pruned node state is gone"
        );
        assert_eq!(SnapshotView::resolve_uri(&got, "/law/b2"), Some(nid(2)));
        assert_eq!(
            SnapshotView::reviews(&got, TargetType::Version, 10).len(),
            1,
            "reviews are kept"
        );
    }

    #[test]
    fn remapping_a_compaction_equals_a_fresh_load() {
        check_remap::<Layered>();
        check_remap::<Compact>();
    }

    #[test]
    fn remapping_matches_across_storages() {
        let [s1, s2, s3, s4, s21, out] = compaction_fixture();
        let as_of = Some(tx(5));
        let pre_segs = [
            (seg(1), &s1),
            (seg(2), &s2),
            (seg(3), &s3),
            (seg(4), &s4),
            (seg(21), &s21),
        ];
        let removed: BTreeSet<SegmentId> = [seg(1), seg(2), seg(4)].into();
        let mut layered = DatabaseSnapshot::from_segments(as_of, pre_segs);
        let mut compact = CompactSnapshot::from_segments(as_of, pre_segs);
        layered.remap_compacted_segments(&removed, &[(seg(20), &out)]);
        compact.remap_compacted_segments(&removed, &[(seg(20), &out)]);
        assert_eq!(compact.convert::<Layered>(), layered);
        let again = compact.clone();
        compact.remap_compacted_segments(&BTreeSet::from([seg(99)]), &[]);
        assert_eq!(
            compact, again,
            "removing an unknown segment changes nothing"
        );
    }

    fn prefix_scan<M: MapFamily>(s: &Snapshot<M>, prefix: &str) -> Vec<(String, u32)> {
        s.uris_with_prefix(prefix)
            .map(|(u, n)| (u, n.get()))
            .collect()
    }

    fn check_prefixes<M: MapFamily>() {
        let a = SegmentData {
            nodes: vec![
                node(1, "/law/a", 1),
                node(2, "/law/b", 1),
                node(3, "/lax", 1),
                node(4, "/z\u{10FFFF}", 1),
                node(5, "/z\u{10FFFF}\u{10FFFF}", 1),
                node(6, "/", 1),
            ],
            uri_aliases: vec![alias("/law/a-alias", 1, 1)],
            ..Default::default()
        };
        let b = SegmentData {
            nodes: vec![node(7, "/law/aa", 2)],
            uri_aliases: vec![alias("/law/b", 7, 2)],
            ..Default::default()
        };
        let base = Snapshot::<M>::from_segments(Some(tx(2)), [(seg(1), &a)]);
        let mut s = base.clone();
        s.advance_as_of(tx(2)).unwrap();
        s.apply_segment_data(seg(2), &b);
        assert!(s.delta_len() > 0, "the newer rows sit in deltas");
        let all: Vec<(String, u32)> = s
            .uris
            .entries()
            .map(|(u, n)| (u.into_owned(), n.get()))
            .collect();
        assert_eq!(prefix_scan(&s, ""), all, "an empty prefix lists every URI");
        assert_eq!(
            prefix_scan(&s, "/law/a"),
            [
                ("/law/a".to_owned(), 1),
                ("/law/a-alias".to_owned(), 1),
                ("/law/aa".to_owned(), 7)
            ]
        );
        assert_eq!(
            prefix_scan(&s, "/law/b"),
            [("/law/b".to_owned(), 7)],
            "the delta overrides the shared row"
        );
        assert_eq!(
            prefix_scan(&s, "/law/a-alias"),
            [("/law/a-alias".to_owned(), 1)]
        );
        assert!(prefix_scan(&s, "/nope").is_empty());
        assert!(prefix_scan(&s, "/law/c").is_empty());
        assert_eq!(prefix_scan(&s, "/z\u{10FFFF}").len(), 2);
        assert_eq!(prefix_scan(&s, "/z\u{10FFFF}\u{10FFFF}").len(), 1);
        assert!(prefix_scan(&s, "\u{10FFFF}").is_empty());
        assert_eq!(prefix_scan(&base, "/law/b"), [("/law/b".to_owned(), 2)]);
        s.fold();
        assert_eq!(prefix_scan(&s, ""), all);
    }

    #[test]
    fn uris_with_prefix_scans_one_range() {
        check_prefixes::<Layered>();
        check_prefixes::<Compact>();
        let a = SegmentData {
            nodes: vec![node(1, "/law/a", 1), node(2, "/law/ab", 1)],
            ..Default::default()
        };
        let d = DatabaseSnapshot::from_segments(None, [(seg(1), &a)]);
        let c = CompactSnapshot::from_segments(None, [(seg(1), &a)]);
        for p in ["", "/", "/law/a", "/law/ab", "/law/abc", "~"] {
            assert_eq!(prefix_scan(&d, p), prefix_scan(&c, p), "prefix {p:?}");
        }
    }

    #[test]
    fn range_scans_cross_chunks_patches_and_deltas() {
        use crate::compact::CompactMap;
        let key = |i: u32| format!("/n/{i:06}");
        let mut reference: BTreeMap<String, NodeId> = BTreeMap::new();
        let mut compact: CompactMap<String, NodeId> = CompactMap::default();
        for i in 0..150_000u32 {
            reference.insert(key(i), nid(i + 1));
            compact.insert(key(i), nid(i + 1));
        }
        compact.fold();
        let mut layered = LayeredMap::from(reference.clone());
        let shared = layered.clone();
        let edits: [(String, Option<u32>); 4] = [
            (format!("{}x", key(50_000)), Some(7)),
            (key(70_000), None),
            (key(100_000), Some(9)),
            (key(149_999), None),
        ];
        let check = |compact: &CompactMap<String, NodeId>,
                     layered: &LayeredMap<String, NodeId>,
                     reference: &BTreeMap<String, NodeId>| {
            let starts = [
                String::new(),
                key(0),
                key(32_768),
                key(49_999),
                format!("{}x", key(50_000)),
                "/n/07".to_owned(),
                key(99_999),
                key(149_999),
                "/o".to_owned(),
            ];
            for from in &starts {
                let want: Vec<(String, NodeId)> = reference
                    .range(from.clone()..)
                    .take(40_000)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                let got: Vec<(String, NodeId)> = compact
                    .range_from(from)
                    .take(40_000)
                    .map(|(k, v)| (k.into_owned(), *v))
                    .collect();
                assert_eq!(got, want, "compact from {from:?}");
                let got: Vec<(String, NodeId)> = layered
                    .range_from(from)
                    .take(40_000)
                    .map(|(k, v)| (k.clone(), *v))
                    .collect();
                assert_eq!(got, want, "layered from {from:?}");
            }
        };
        check(&compact, &layered, &reference);
        for (k, v) in &edits {
            match v {
                Some(n) => {
                    reference.insert(k.clone(), nid(*n));
                    compact.insert(k.clone(), nid(*n));
                    layered.insert(k.clone(), nid(*n));
                }
                None => {
                    reference.remove(k);
                    compact.remove(k);
                    layered.remove(k);
                }
            }
        }
        assert!(compact.delta_len() > 0 && layered.delta_len() > 0);
        check(&compact, &layered, &reference);
        compact.fold();
        assert!(compact.patch_len() > 0, "pending entries wait in the patch");
        check(&compact, &layered, &reference);
        assert_eq!(shared.len(), 150_000, "the shared base is untouched");
    }

    #[test]
    fn advancing_as_of() {
        let mut s = DatabaseSnapshot::empty(Some(tx(3)));
        assert!(s.advance_as_of(tx(2)).is_err());
        s.advance_as_of(tx(4)).unwrap();
        assert_eq!(s.as_of(), Some(tx(4)));
        assert!(DatabaseSnapshot::empty(None).advance_as_of(tx(1)).is_err());
    }
}
