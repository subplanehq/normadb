//! In-place compaction remapping of a snapshot.

use std::collections::BTreeSet;

use normadb_types::{MentionId, SegmentId, TargetType};

use crate::build::family::{MapFamily, MapStore};
use crate::build::segment::SegmentData;

use super::apply::Touched;
use super::state::{unlink_id, visible_metadata};
use super::{ItemEntry, Snapshot};

impl<M: MapFamily> Snapshot<M> {
    /// Replaces the live segments `removed` by the segments `added` that a
    /// compaction wrote from them, in place, with the result of
    /// [`load`](Self::load) over the new segment list: the rows of the
    /// removed segments are taken out, then those of `added` are inserted
    /// as [`apply_segment_data`](Self::apply_segment_data) inserts them.
    ///
    /// A compaction changes no logical fact: its output holds every row of
    /// its inputs, except superseded state rows it pruned, content of erased
    /// or purged items it blanked, and rows of erased mentions it dropped.
    /// URIs, aliases, ACL sets, reviews, erasures and withdrawals carry no
    /// segment and stay as they are. The cost is O(rows of `added` and of
    /// the removed segments' index entries), never O(database); deltas over
    /// shared maps stay private until [`fold`](Self::fold).
    pub fn remap_compacted_segments(
        &mut self,
        removed: &BTreeSet<SegmentId>,
        added: &[(SegmentId, &SegmentData)],
    ) {
        let mut touched = self.take_out(removed, added);
        for (seg, d) in added {
            let mut rows = visible_metadata(d, self.as_of);
            self.insert_rows(*seg, &mut rows, &mut touched);
        }
        self.settle(touched);
    }

    /// Takes out the rows the segments `removed` hold of every version
    /// listed under one, every edge with a state row there, every item and
    /// node history with a row in `added`, and every erased mention. The
    /// node rows stay until those of `added` replace them.
    fn take_out(
        &mut self,
        removed: &BTreeSet<SegmentId>,
        added: &[(SegmentId, &SegmentData)],
    ) -> Touched {
        let mut touched = Touched::default();
        for seg in removed {
            let versions = self.segment_versions.remove(seg);
            touched.versions.extend(versions.into_iter().flatten());
            let edges = self.segment_edges.remove(seg);
            touched.edges.extend(edges.into_iter().flatten());
        }
        for (_, d) in added {
            let states = d.version_state.iter().map(|r| r.version_id);
            touched.versions.extend(states);
            touched.edges.extend(d.edges.iter().map(|r| r.edge_id));
            let mentions = d.mentions.iter().map(|r| r.mention_id);
            touched.mentions.extend(mentions);
            let states = d.mention_state.iter().map(|r| r.mention_id);
            touched.mentions.extend(states);
            touched.nodes.extend(d.node_state.iter().map(|r| r.node_id));
        }
        let erased = self
            .erasures
            .key_iter()
            .filter(|k| k.0 == TargetType::Mention)
            .filter_map(|k| MentionId::new(k.1))
            .filter(|id| {
                let entry = self.mentions.get(id);
                entry.is_some_and(|e| e.segment().is_some_and(|s| removed.contains(&s)))
            });
        touched.mentions.extend(erased);

        for id in &touched.versions {
            let entry = self.versions.get_mut(id);
            if let Some(row) = entry.and_then(|e| take_rows(e, removed)) {
                unlink_id(&mut self.versions_by_node, &row.node_id, id);
            }
        }
        for id in &touched.edges {
            self.edges.get_mut(id).map(|e| take_rows(e, removed));
        }
        for id in &touched.mentions {
            self.mentions.get_mut(id).map(|e| take_rows(e, removed));
        }
        for id in &touched.nodes {
            let states = match self.nodes.get_mut(id) {
                Some(n) => Some(&mut n.states),
                None => self.orphan_node_states.get_mut(id),
            };
            if let Some(states) = states {
                states.retain(|s| !removed.contains(&s.segment));
            }
        }
        touched
    }
}

/// Takes the rows a `removed` segment holds out of `entry`; returns the
/// content row if it was one of them.
fn take_rows<C, S>(entry: &mut ItemEntry<C, S>, removed: &BTreeSet<SegmentId>) -> Option<C> {
    entry.states.retain(|s| !removed.contains(&s.segment));
    let content = entry.content.take_if(|c| removed.contains(&c.segment));
    content.map(|c| c.row)
}
