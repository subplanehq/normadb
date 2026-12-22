//! Incremental segment application to a snapshot.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::mem::take;

use normadb_types::{
    erased_node_uri, AclSet, EdgeId, MentionId, NodeId, SegmentId, TargetType, Tx, VersionId,
    VersionKey,
};

use crate::build::family::{MapFamily, MapStore};
use crate::build::segment::SegmentData;

use super::state::{keep_earliest, unlink_id, visible_metadata};
use super::{parse_target_type, ItemEntry, Located, NodeEntry, Snapshot};

/// The entries whose rows changed, to [settle](Snapshot::settle) once every
/// row is in place.
#[derive(Default)]
pub(super) struct Touched {
    /// Nodes whose URIs changed.
    aliases: BTreeSet<NodeId>,
    /// Nodes whose history changed.
    pub(super) nodes: BTreeSet<NodeId>,
    pub(super) versions: BTreeSet<VersionId>,
    pub(super) edges: BTreeSet<EdgeId>,
    pub(super) mentions: BTreeSet<MentionId>,
    /// Version keys whose resolution set changed.
    keys: BTreeSet<VersionKey>,
}

/// Sorts the histories of `ids` by `tx` and removes the entries that hold no
/// row.
fn settle_items<K: Clone, C: Clone, S: Clone, M: MapStore<K, ItemEntry<C, S>>>(
    map: &mut M,
    ids: &BTreeSet<K>,
    tx: impl Fn(&S) -> Tx,
) {
    for id in ids {
        let Some(e) = map.get_mut(id) else {
            continue;
        };
        e.states.sort_by_key(|s| tx(&s.row));
        if e.content.is_none() && e.states.is_empty() {
            map.remove(id);
        }
    }
}

impl<M: MapFamily> Snapshot<M> {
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
    pub(super) fn apply_owned_segment(&mut self, seg: SegmentId, mut d: SegmentData) {
        let as_of = self.as_of;
        let vis = |tx: Tx| as_of.is_none_or(|a| tx <= a);
        let mut touched = Touched::default();
        self.insert_rows(seg, &mut d, &mut touched);
        for a in d.uri_aliases.iter().filter(|a| vis(a.created_tx)) {
            self.set_uri(&a.uri, a.node_id, &mut touched.aliases);
            self.scrub_erased_node(a.node_id, &mut touched.aliases);
        }
        for a in d.acl_sets.into_iter().filter(|a| vis(a.created_tx)) {
            let id = a.acl_set_id;
            if let Ok(set) = AclSet::new(a.allow, a.deny) {
                if !self.acl_ids.contains_key(&set) {
                    self.acl_ids.insert(set.clone(), id);
                }
                self.acl_sets.insert(id, set);
            }
        }
        let mut review_keys: BTreeSet<(TargetType, u64)> = BTreeSet::new();
        for e in d.erasures.into_iter().filter(|e| vis(e.tx)) {
            if let Some(t) = parse_target_type(&e.target_type) {
                let id = e.target_id;
                keep_earliest(&mut self.erasures, (t, id), e, |r| r.tx);
                if !t.is_node() {
                    review_keys.insert((t, id));
                } else if let Some(node) = u32::try_from(id).ok().and_then(NodeId::new) {
                    self.scrub_erased_node(node, &mut touched.aliases);
                }
            }
        }
        for w in d.withdrawals.into_iter().filter(|w| vis(w.tx)) {
            if let Some(set) = self.versions_by_batch.get(w.batch_id.as_str()) {
                for id in set.iter() {
                    let key = self.version_keys.get(id).map(Cow::into_owned);
                    touched.keys.extend(key);
                }
            }
            keep_earliest(&mut self.withdrawals, w.batch_id.clone(), w, |r| r.tx);
        }
        for r in d.reviews.into_iter().filter(|r| vis(r.tx)) {
            if let Some(t) = parse_target_type(&r.target_type) {
                let key = (t, r.target_id);
                self.reviews.get_or_default(key).push(r);
                review_keys.insert(key);
            }
        }
        for k in &review_keys {
            let erased = self.erasures.contains_key(k);
            if let Some(rows) = self.reviews.get_mut(k) {
                if erased {
                    rows.iter_mut()
                        .for_each(crate::build::erasure::blank_review);
                }
                rows.sort_by_key(|r| r.review_id);
            }
        }
        self.settle(touched);
    }

    /// Moves the visible rows of `d` that a snapshot locates in a segment
    /// (nodes, versions, edges, mentions and their states) into place as
    /// rows of `seg`: the one way such a row enters a snapshot. A node the
    /// snapshot already holds keeps its history, and only a new URI or kind
    /// reaches beyond its row. Everything that has to be sorted or derived
    /// again is recorded in `touched`, for [`settle`](Self::settle).
    pub(super) fn insert_rows(
        &mut self,
        seg: SegmentId,
        d: &mut SegmentData,
        touched: &mut Touched,
    ) {
        let as_of = self.as_of;
        let vis = |tx: Tx| as_of.is_none_or(|a| tx <= a);
        for row in take(&mut d.nodes).into_iter().filter(|n| vis(n.created_tx)) {
            let id = row.node_id;
            let known = self.nodes.get_mut(&id);
            let same = known.filter(|n| n.row.uri == row.uri && n.row.kind == row.kind);
            if let Some(n) = same {
                n.row = row;
                n.segment = seg;
            } else {
                self.set_uri(&row.uri, id, &mut touched.aliases);
                let states = match self.nodes.remove(&id) {
                    Some(n) => n.states,
                    None => self.orphan_node_states.remove(&id).unwrap_or_default(),
                };
                let entry = NodeEntry {
                    row,
                    segment: seg,
                    aliases: Vec::new(),
                    states,
                };
                self.nodes.insert(id, entry);
                touched.nodes.insert(id);
                if let Some(set) = self.versions_by_node.get(&id) {
                    touched.versions.extend(set.iter().copied());
                }
            }
            self.scrub_erased_node(id, &mut touched.aliases);
        }
        for row in take(&mut d.node_state).into_iter().filter(|s| vis(s.tx)) {
            let id = row.node_id;
            let states = match self.nodes.get_mut(&id) {
                Some(n) => &mut n.states,
                None => self.orphan_node_states.get_or_default(id),
            };
            states.push(Located { row, segment: seg });
            touched.nodes.insert(id);
        }
        for row in take(&mut d.versions)
            .into_iter()
            .filter(|v| vis(v.created_tx))
        {
            let (id, node_id) = (row.version_id, row.node_id);
            let content = &mut self.versions.get_or_default(id).content;
            let old = content.replace(Located { row, segment: seg });
            if let Some(o) = old.filter(|o| o.segment != seg) {
                unlink_id(&mut self.segment_versions, &o.segment, &id);
            }
            self.segment_versions.get_or_default(seg).insert(id);
            self.versions_by_node.get_or_default(node_id).insert(id);
            touched.versions.insert(id);
        }
        for row in take(&mut d.version_state).into_iter().filter(|s| vis(s.tx)) {
            let id = row.version_id;
            let states = &mut self.versions.get_or_default(id).states;
            states.push(Located { row, segment: seg });
            touched.versions.insert(id);
        }
        for row in take(&mut d.edges).into_iter().filter(|e| vis(e.created_tx)) {
            let id = row.edge_id;
            self.edges.get_or_default(id).content = Some(Located { row, segment: seg });
        }
        for row in take(&mut d.edge_state).into_iter().filter(|s| vis(s.tx)) {
            let id = row.edge_id;
            let states = &mut self.edges.get_or_default(id).states;
            states.push(Located { row, segment: seg });
            self.segment_edges.get_or_default(seg).insert(id);
            touched.edges.insert(id);
        }
        for row in take(&mut d.mentions)
            .into_iter()
            .filter(|m| vis(m.created_tx))
        {
            let id = row.mention_id;
            self.mentions.get_or_default(id).content = Some(Located { row, segment: seg });
        }
        for row in take(&mut d.mention_state).into_iter().filter(|s| vis(s.tx)) {
            let id = row.mention_id;
            let states = &mut self.mentions.get_or_default(id).states;
            states.push(Located { row, segment: seg });
            touched.mentions.insert(id);
        }
    }

    /// Sorts the histories of the `touched` entries, drops the entries left
    /// without a row, and derives again what depends on them: aliases,
    /// version keys, creating batches, resolution sets and shadow records.
    pub(super) fn settle(&mut self, touched: Touched) {
        for id in &touched.nodes {
            if let Some(n) = self.nodes.get_mut(id) {
                n.states.sort_by_key(|s| s.row.tx);
            } else if let Some(states) = self.orphan_node_states.get_mut(id) {
                states.sort_by_key(|s| s.row.tx);
                if states.is_empty() {
                    self.orphan_node_states.remove(id);
                }
            }
        }
        for id in &touched.aliases {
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
        settle_items(&mut self.versions, &touched.versions, |s| s.tx);
        settle_items(&mut self.edges, &touched.edges, |s| s.tx);
        settle_items(&mut self.mentions, &touched.mentions, |s| s.tx);
        let mut keys = touched.keys;
        for id in &touched.versions {
            self.reindex_version(*id, &mut keys);
        }
        for k in &keys {
            self.recompute_key(k);
        }
    }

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

    /// Points `uri` at `node`, keeping the reverse index in step. Both the
    /// previous and the new owner are recorded in `touched`.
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
}
