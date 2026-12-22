//! Pure segment assembly: canonical row order (spec 02 §4.1), every
//! segment sidecar (spec 04 §3–§10), canonical and sidecar file writing
//! (spec 02 §3, §4.2) and sidecar rebuilds from canonical files
//! (G-REBUILD, spec 09 §1).
//!
//! # What a sidecar is a function of
//!
//! A sidecar's bytes depend only on
//!
//! 1. the segment's own logical rows ([`SegmentData`]),
//! 2. the **build context** ([`SidecarBuildContext`]): the state the rows had
//!    at the segment's build commit, taken from the segment itself and from
//!    the rows of *other* live segments with `tx` strictly below the
//!    segment's `tx_max`,
//! 3. the Domain Pack and the layout epoch.
//!
//! Rows written by other segments of the same commit (the committer's
//! trigger segment) are excluded from the context on purpose: the builder
//! cannot see them, and the committer supersedes the affected entries with
//! state patches and tombstones instead (spec 03 §7, spec 04 §11).
//!
//! Every sidecar is built independently from shared read-only inputs and
//! collected by name, so the result is identical for any number of threads.

mod context;
mod data;
mod jobs;
mod load;
mod sidecar;
mod write;

pub use context::{
    ContextSource, EmptyContext, IndexedEdge, KeyVersion, NodeMeta, SidecarBuildContext,
};
pub use data::{
    check_segment_passages, sort_segment_data, LoadScope, DEFAULT_MAX_SEGMENT_PASSAGES,
};
pub use jobs::lexical_stats_only;
pub use load::{load_passage_keys, load_segment_data, load_version_texts, load_wal_data};
pub use normadb_canonical::SegmentData;
#[cfg(test)]
pub(crate) use sidecar::sidecar_jobs_run;
pub(crate) use sidecar::wal_entry_metadata;
pub use sidecar::{
    build_all_sidecars, build_all_sidecars_streamed, build_all_sidecars_with, BuiltSidecars,
    SidecarFile, StreamedSidecars,
};
pub use write::{
    rebuild_segment_sidecars_from_canonical, write_canonical_table_streamed,
    write_canonical_tables_streamed, write_segment_to_store, write_segment_to_store_streamed,
    StreamedTable, STREAM_BATCH_ROWS,
};
