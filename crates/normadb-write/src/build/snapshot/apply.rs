//! Incremental segment application to a snapshot.

use std::borrow::Cow;
use std::collections::BTreeSet;

use normadb_types::{
    erased_node_uri, AclSet, EdgeId, MentionId, NodeId, SegmentId, TargetType, Tx, VersionId,
    VersionKey,
};

use crate::build::family::{MapFamily, MapStore};
use crate::build::segment::SegmentData;

use super::state::{keep_earliest, unlink_id, visible_metadata};
use super::{parse_target_type, Located, NodeEntry, Snapshot};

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
    pub(super) fn apply_owned_segment(&mut self, seg: SegmentId, d: SegmentData) {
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
                    rows.iter_mut()
                        .for_each(crate::build::erasure::blank_review);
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

    /// Points `uri` at `node`, keeping the reverse index in step. Both the
    /// previous and the new owner are recorded in `touched`.
    /// Applies a `node` or `node_attrs` erasure to the node `id`, if it has
    /// one: an erased node keeps only `urn:normadb:erased:<id>` (its other
    /// URIs and aliases stop resolving) and empty attributes; erased
    /// attributes are emptied. Idempotent, and equal to what compaction
    /// writes, so a snapshot over compacted segments reads the same.
    pub(super) fn scrub_erased_node(&mut self, id: NodeId, touched: &mut BTreeSet<NodeId>) {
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

    pub(super) fn set_uri(&mut self, uri: &str, node: NodeId, touched: &mut BTreeSet<NodeId>) {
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
