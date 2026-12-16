//! Read-only accessors for the reference snapshot.

use std::collections::BTreeSet;

use normadb_canonical::{
    EdgeStateRow, ErasureRow, MentionStateRow, NodeStateRow, ReviewRow, VersionStateRow,
    WithdrawalRow,
};
use normadb_types::{
    AclSet, AclSetId, EdgeId, MentionId, NodeId, ResolutionMember, SegmentId, ShadowRecord,
    TargetType, Tx, VersionId, VersionKey,
};

use crate::build::layered::LayeredMap;
use crate::build::view::SnapshotView;

use super::{DatabaseSnapshot, EdgeEntry, ItemEntry, MentionEntry, NodeEntry, VersionEntry};

static NO_VERSIONS: BTreeSet<VersionId> = BTreeSet::new();
static NO_EDGES: BTreeSet<EdgeId> = BTreeSet::new();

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
