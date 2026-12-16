//! In-place compaction remapping of a snapshot.

use std::collections::BTreeSet;

use normadb_types::{EdgeId, MentionId, NodeId, SegmentId, TargetType, VersionId, VersionKey};

use crate::build::family::{MapFamily, MapStore};
use crate::build::segment::SegmentData;

use super::state::{unlink_id, visible_metadata};
use super::{Located, NodeEntry, Snapshot};

impl<M: MapFamily> Snapshot<M> {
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
}
