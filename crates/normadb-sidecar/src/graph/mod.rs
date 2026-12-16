//! The graph sidecars (spec 04 §6, kind 4): `graph.out` (edges by source
//! node) and `graph.in` (edges by target node).
//!
//! | Section | Content |
//! |---|---|
//! | `nodes` | `u32[M]`: sorted node IDs that have adjacency in this file |
//! | `offs` | `u64[M+1]`: entry offsets (in entries) |
//! | `ents` | entries, 40 bytes each |
//! | `skip` | run tables for high-degree nodes |
//! | `nfilt` | Bloom filter over `nodes` |
//! | `ment` | `graph.out` only: `(mention_id: u64, EdgeOrd: u32)[]` sorted |
//!
//! Entries of a node are sorted by the pack's priority tuple, then by
//! `edge_ord` ascending, so the controlling entries of any node are a prefix
//! of its slice. [`GraphMerge`] merges slices of several segments in
//! `(priority, edge_id)` order, skipping tombstoned entries, bounded by the
//! number of entries requested.

mod build;
mod index;
mod merge;
mod reader;
mod slice;
mod types;

#[cfg(test)]
mod tests;

pub use build::{build_graph, build_graph_direction, GraphFiles, SkipRun};
pub use merge::{merge_graph_slices, EdgeIdLookup, GraphMerge, MergeSource, MergedEntry};
pub use reader::{GraphSidecar, LazyGraphSidecar};
pub use slice::GraphSlice;
pub use types::{
    GraphDirection, GraphEdgeInput, GraphEntry, ENTRY_LEN, ENTRY_SIZE, SKIP_MAX_RUNS,
    SKIP_MIN_ENTRIES,
};
