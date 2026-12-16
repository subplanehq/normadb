use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use normadb_pack::{DomainPack, GraphPriorityKey};
use normadb_types::{EdgeId, EdgeOrd, Result};
use roaring::RoaringBitmap;

use crate::le::corrupt;
use crate::rows::RowsSidecar;

use super::slice::GraphSlice;
use super::types::GraphEntry;

/// Maps an `EdgeOrd` of one segment to its permanent `edge_id`.
pub trait EdgeIdLookup {
    /// The `edge_id` of an ordinal, if it exists.
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId>;
}

impl EdgeIdLookup for RowsSidecar {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.edge_id(ord)
    }
}

impl EdgeIdLookup for [EdgeId] {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.get(ord.index()).copied()
    }
}

impl EdgeIdLookup for Vec<EdgeId> {
    fn edge_id_of(&self, ord: EdgeOrd) -> Option<EdgeId> {
        self.get(ord.index()).copied()
    }
}

/// One segment's contribution to a cross-segment read.
#[derive(Copy, Clone)]
pub struct MergeSource<'a> {
    /// The node's slice in this segment.
    pub slice: GraphSlice<'a>,
    /// The segment's `EdgeOrd → edge_id` map (its rows sidecar).
    pub edge_ids: &'a dyn EdgeIdLookup,
    /// The segment's tombstoned `EdgeOrd`s (from its live state patch).
    pub tombstones: Option<&'a RoaringBitmap>,
}

impl std::fmt::Debug for MergeSource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeSource")
            .field("slice", &self.slice)
            .field("tombstones", &self.tombstones.map(RoaringBitmap::len))
            .finish_non_exhaustive()
    }
}

/// An entry produced by [`GraphMerge`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct MergedEntry {
    /// Index of the source (segment) in the input.
    pub source: usize,
    /// The permanent edge ID.
    pub edge_id: EdgeId,
    /// The entry.
    pub entry: GraphEntry,
}

#[derive(PartialEq, Eq)]
pub(super) struct Head {
    key: GraphPriorityKey,
    edge_id: EdgeId,
    source: usize,
}

impl Ord for Head {
    fn cmp(&self, o: &Self) -> Ordering {
        self.key
            .cmp(&o.key)
            .then(self.edge_id.cmp(&o.edge_id))
            .then(self.source.cmp(&o.source))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// A bounded k-way merge of one node's slices across segments, in
/// `(pack priority tuple, edge_id ascending)` order (spec 09 §3), skipping
/// tombstoned entries.
///
/// Each slice is already in that order: within a segment `EdgeOrd` is the
/// rank by `edge_id`. The merge holds one head per segment and stops after
/// `limit` entries, so its work is `O((limit + skipped) × log segments)`,
/// independent of the node's degree. Equal `(priority, edge_id)` pairs from
/// different segments are returned in source order.
pub struct GraphMerge<'a> {
    pack: &'a DomainPack,
    sources: Vec<MergeSource<'a>>,
    pos: Vec<usize>,
    pub(super) heap: BinaryHeap<Reverse<Head>>,
    remaining: usize,
}

impl std::fmt::Debug for GraphMerge<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphMerge")
            .field("sources", &self.sources)
            .field("pos", &self.pos)
            .field("heads", &self.heap.len())
            .field("remaining", &self.remaining)
            .finish_non_exhaustive()
    }
}

impl<'a> GraphMerge<'a> {
    /// Starts a merge returning at most `limit` entries.
    ///
    /// # Errors
    ///
    /// `corrupt` when a slice holds an `EdgeOrd` its lookup does not know.
    pub fn new(pack: &'a DomainPack, sources: Vec<MergeSource<'a>>, limit: usize) -> Result<Self> {
        let mut m = GraphMerge {
            pack,
            pos: vec![0; sources.len()],
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            remaining: limit,
        };
        if limit > 0 {
            for s in 0..m.sources.len() {
                m.push_head(s)?;
            }
        }
        Ok(m)
    }

    /// Advances source `s` past tombstones and pushes its next entry.
    fn push_head(&mut self, s: usize) -> Result<()> {
        let src = self.sources[s];
        while let Some(e) = src.slice.get(self.pos[s]) {
            if src.tombstones.is_some_and(|t| t.contains(e.edge_ord)) {
                self.pos[s] += 1;
                continue;
            }
            let edge_id = src.edge_ids.edge_id_of(e.edge_ord()).ok_or_else(|| {
                corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
            })?;
            self.heap.push(Reverse(Head {
                key: self.pack.graph_priority_key(&e.priority_input()),
                edge_id,
                source: s,
            }));
            return Ok(());
        }
        Ok(())
    }

    fn next_entry(&mut self) -> Result<Option<MergedEntry>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let Some(Reverse(head)) = self.heap.pop() else {
            return Ok(None);
        };
        let s = head.source;
        let entry = self.sources[s]
            .slice
            .get(self.pos[s])
            .ok_or_else(|| corrupt("merge head past the end of its slice"))?;
        self.pos[s] += 1;
        self.remaining -= 1;
        if self.remaining > 0 {
            self.push_head(s)?;
        }
        Ok(Some(MergedEntry {
            source: s,
            edge_id: head.edge_id,
            entry,
        }))
    }
}

impl Iterator for GraphMerge<'_> {
    type Item = Result<MergedEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry().transpose()
    }
}

/// Collects the first `limit` merged entries of a node across segments.
///
/// # Errors
///
/// `corrupt` when a slice holds an `EdgeOrd` its lookup does not know.
pub fn merge_graph_slices<'a>(
    pack: &'a DomainPack,
    sources: Vec<MergeSource<'a>>,
    limit: usize,
) -> Result<Vec<MergedEntry>> {
    GraphMerge::new(pack, sources, limit)?.collect()
}
