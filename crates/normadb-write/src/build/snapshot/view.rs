//! Read-only trait implementations of snapshots.

use std::borrow::Cow;

use normadb_canonical::{
    EdgeRow, EdgeStateRow, ErasureRow, MentionStateRow, NodeRow, NodeStateRow, ReviewRow,
    VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSet, AclSetId, EdgeId, MentionId, NodeId, SegmentId, ShadowRecord, TargetType, Tx,
    VersionId, VersionKey,
};

use crate::build::family::{MapFamily, MapStore};
use crate::build::resolution::SupersessionPolicy;
use crate::build::segment::{ContextSource, KeyVersion};
use crate::build::view::{ids_of, slice_of, SnapshotView, ViewIter};

use super::{EdgeEntry, Located, MentionEntry, NodeEntry, Snapshot, VersionEntry};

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
