//! [`SnapshotView`]: read access to the head state of a database at one
//! commit, whatever its storage.
//!
//! The committer's validation, triggers, adjacency, patches and change log
//! read the state only through this trait, so the compact representation
//! ([`CompactSnapshot`](crate::build::CompactSnapshot)) serves them as well as the
//! reference one ([`DatabaseSnapshot`](crate::build::DatabaseSnapshot)). Values come
//! back as [`Cow`]: borrowed from a store of owned rows, decoded from a
//! compact one. Every iterator yields its items in ascending key order.

use std::borrow::Cow;
use std::collections::BTreeSet;

use normadb_canonical::{
    EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ReviewRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSet, AclSetId, EdgeId, MentionId, NodeId, SegmentId, ShadowRecord, TargetType, Tx,
    VersionId, VersionKey,
};

use crate::build::resolution::SupersessionPolicy;
use crate::build::snapshot::{EdgeEntry, ItemEntry, MentionEntry, NodeEntry, VersionEntry};

/// An iterator borrowed from a [`SnapshotView`].
pub type ViewIter<'a, T> = Box<dyn Iterator<Item = T> + 'a>;

/// The latest state row of an item.
#[must_use]
pub fn state_of<C: Clone, S: Clone>(e: Cow<'_, ItemEntry<C, S>>) -> Option<Cow<'_, S>> {
    match e {
        Cow::Borrowed(e) => e.state().map(Cow::Borrowed),
        Cow::Owned(mut e) => e.states.pop().map(|s| Cow::Owned(s.row)),
    }
}

/// The content row of an item.
#[must_use]
pub fn row_of<C: Clone, S: Clone>(e: Cow<'_, ItemEntry<C, S>>) -> Option<Cow<'_, C>> {
    match e {
        Cow::Borrowed(e) => e.row().map(Cow::Borrowed),
        Cow::Owned(e) => e.content.map(|c| Cow::Owned(c.row)),
    }
}

/// The IDs of an optional set, ascending.
#[must_use]
pub fn ids_of<'a, T: Copy + Ord + 'a>(set: Option<Cow<'a, BTreeSet<T>>>) -> ViewIter<'a, T> {
    match set {
        None => Box::new(std::iter::empty()),
        Some(Cow::Borrowed(s)) => Box::new(s.iter().copied()),
        Some(Cow::Owned(s)) => Box::new(s.into_iter()),
    }
}

/// A slice of an optional list (empty when absent).
#[must_use]
pub fn slice_of<T: Clone>(list: Option<Cow<'_, Vec<T>>>) -> Cow<'_, [T]> {
    match list {
        None => Cow::Borrowed(&[]),
        Some(Cow::Borrowed(v)) => Cow::Borrowed(v.as_slice()),
        Some(Cow::Owned(v)) => Cow::Owned(v),
    }
}

/// Read access to the head state of a database at one commit.
pub trait SnapshotView: Send + Sync {
    /// The commit the state reflects (`None` when unbounded).
    fn as_of(&self) -> Option<Tx>;

    /// The supersession policy resolution sets follow.
    fn supersession_policy(&self) -> &SupersessionPolicy;

    /// Whether resolution sets and shadow records are maintained.
    fn derives_resolution(&self) -> bool;

    /// The node a URI (canonical or alias) names.
    fn resolve_uri(&self, uri: &str) -> Option<NodeId>;

    /// Every URI (canonical or alias) that starts with `prefix`, with the
    /// node it names, ascending by URI: one seek to `prefix`, then one step
    /// per match (O(log n + matches)). An empty prefix lists every URI.
    fn uris_with_prefix<'a>(&'a self, prefix: &'a str) -> ViewIter<'a, (String, NodeId)>;

    /// A node.
    fn node(&self, id: NodeId) -> Option<Cow<'_, NodeEntry>>;

    /// The row of a node.
    fn node_content(&self, id: NodeId) -> Option<Cow<'_, NodeRow>> {
        self.node(id).map(|n| match n {
            Cow::Borrowed(n) => Cow::Borrowed(&n.row),
            Cow::Owned(n) => Cow::Owned(n.row),
        })
    }

    /// Every node.
    fn nodes(&self) -> ViewIter<'_, Cow<'_, NodeEntry>>;

    /// The latest `node_state` row of a node.
    fn node_state(&self, id: NodeId) -> Option<Cow<'_, NodeStateRow>>;

    /// The node a node currently redirects to.
    fn redirect_target(&self, id: NodeId) -> Option<NodeId> {
        self.node_state(id).and_then(|s| s.redirect_to)
    }

    /// A version.
    fn version(&self, id: VersionId) -> Option<Cow<'_, VersionEntry>>;

    /// The content row of a version.
    fn version_content(&self, id: VersionId) -> Option<Cow<'_, VersionRow>> {
        self.version(id).and_then(row_of)
    }

    /// The latest state of a version.
    fn version_state(&self, id: VersionId) -> Option<Cow<'_, VersionStateRow>> {
        self.version(id).and_then(state_of)
    }

    /// Every version.
    fn versions(&self) -> ViewIter<'_, (VersionId, Cow<'_, VersionEntry>)>;

    /// The versions of a node.
    fn versions_of_node(&self, id: NodeId) -> ViewIter<'_, VersionId>;

    /// Every version of a key with a content row.
    fn versions_of_key<'a>(&'a self, key: &'a VersionKey) -> ViewIter<'a, VersionId>;

    /// The key of a version (`None` without a content row).
    fn version_key(&self, id: VersionId) -> Option<Cow<'_, VersionKey>>;

    /// Every version key.
    fn version_keys(&self) -> ViewIter<'_, Cow<'_, VersionKey>>;

    /// The batch that created a version, when its creation state row is
    /// known.
    fn version_created_batch(&self, id: VersionId) -> Option<Cow<'_, str>>;

    /// The versions a batch created.
    fn versions_created_by<'a>(&'a self, batch_id: &'a str) -> ViewIter<'a, VersionId>;

    /// Whether the batch that created a version is withdrawn.
    fn version_withdrawn(&self, id: VersionId) -> bool {
        self.version_created_batch(id)
            .is_some_and(|b| self.is_withdrawn(&b))
    }

    /// The shadow records of a version.
    fn shadows_for(&self, id: VersionId) -> Cow<'_, [ShadowRecord]>;

    /// The versions whose content row is in segment `seg`.
    fn segment_versions(&self, seg: SegmentId) -> ViewIter<'_, VersionId>;

    /// The edges with at least one state row in segment `seg`.
    fn segment_edges(&self, seg: SegmentId) -> ViewIter<'_, EdgeId>;

    /// An edge.
    fn edge(&self, id: EdgeId) -> Option<Cow<'_, EdgeEntry>>;

    /// The content row of an edge.
    fn edge_content(&self, id: EdgeId) -> Option<Cow<'_, EdgeRow>> {
        self.edge(id).and_then(row_of)
    }

    /// The latest state of an edge.
    fn edge_state(&self, id: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
        self.edge(id).and_then(state_of)
    }

    /// Every edge.
    fn edges(&self) -> ViewIter<'_, (EdgeId, Cow<'_, EdgeEntry>)>;

    /// A mention.
    fn mention(&self, id: MentionId) -> Option<Cow<'_, MentionEntry>>;

    /// The content row of a mention.
    fn mention_content(&self, id: MentionId) -> Option<Cow<'_, MentionRow>> {
        self.mention(id).and_then(row_of)
    }

    /// The latest state of a mention.
    fn mention_state(&self, id: MentionId) -> Option<Cow<'_, MentionStateRow>> {
        self.mention(id).and_then(state_of)
    }

    /// The node a mention currently resolves to.
    fn mention_target(&self, id: MentionId) -> Option<NodeId> {
        self.mention_state(id).and_then(|s| s.node_id)
    }

    /// Every mention.
    fn mentions(&self) -> ViewIter<'_, (MentionId, Cow<'_, MentionEntry>)>;

    /// Whether an item has a content row (for `node` and `node_attrs`:
    /// whether the node exists).
    fn exists(&self, t: TargetType, id: u64) -> bool {
        match t {
            TargetType::Node | TargetType::NodeAttrs => u32::try_from(id)
                .ok()
                .and_then(NodeId::new)
                .is_some_and(|n| self.node(n).is_some()),
            TargetType::Version => VersionId::new(id)
                .and_then(|v| self.version(v))
                .is_some_and(|e| e.content.is_some()),
            TargetType::Edge => EdgeId::new(id)
                .and_then(|v| self.edge(v))
                .is_some_and(|e| e.content.is_some()),
            TargetType::Mention => MentionId::new(id)
                .and_then(|v| self.mention(v))
                .is_some_and(|e| e.content.is_some()),
        }
    }

    /// The `tx` of the latest state row of an item (`None` for node
    /// targets, which carry no state rows).
    fn state_tx(&self, t: TargetType, id: u64) -> Option<Tx> {
        match t {
            TargetType::Node | TargetType::NodeAttrs => None,
            TargetType::Version => VersionId::new(id)
                .and_then(|v| self.version_state(v))
                .map(|s| s.tx),
            TargetType::Edge => EdgeId::new(id)
                .and_then(|v| self.edge_state(v))
                .map(|s| s.tx),
            TargetType::Mention => MentionId::new(id)
                .and_then(|v| self.mention_state(v))
                .map(|s| s.tx),
        }
    }

    /// The ID of a stored ACL set.
    fn acl_set_id(&self, set: &AclSet) -> Option<AclSetId>;

    /// An ACL set.
    fn acl_set(&self, id: AclSetId) -> Option<Cow<'_, AclSet>>;

    /// The erasure record of an item.
    fn erasure(&self, t: TargetType, id: u64) -> Option<Cow<'_, ErasureRow>>;

    /// Whether an item is erased.
    fn is_erased(&self, t: TargetType, id: u64) -> bool {
        self.erasure(t, id).is_some()
    }

    /// Every erasure record.
    fn erasures(&self) -> ViewIter<'_, Cow<'_, ErasureRow>>;

    /// The withdrawal of a batch.
    fn withdrawal(&self, batch_id: &str) -> Option<Cow<'_, WithdrawalRow>>;

    /// Whether a batch is withdrawn.
    fn is_withdrawn(&self, batch_id: &str) -> bool {
        self.withdrawal(batch_id).is_some()
    }

    /// Every withdrawal.
    fn withdrawals(&self) -> ViewIter<'_, Cow<'_, WithdrawalRow>>;

    /// The reviews of an item, by `review_id`.
    fn reviews(&self, t: TargetType, id: u64) -> Cow<'_, [ReviewRow]>;
}
