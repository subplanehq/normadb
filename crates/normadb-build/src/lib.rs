//! The segment builder (spec 03 §6).
//!
//! Turns a staged batch into a delta segment: canonical Parquet files in
//! the row order of spec 02 §4.1 and every sidecar of spec 04, plus a
//! commit request for the committer.
//!
//! Modules:
//!
//! * [`staging`]: the batch input schema (spec 08 §6.2), NDJSON / Arrow IPC
//!   / Parquet upload parsers and the `staging/<batch_id>/` area;
//! * [`analyzers`]: pack analyzers and lexical fields, compiled once;
//! * [`ids`]: ID reservations and assigned IDs;
//! * [`snapshot`]: [`Snapshot`], the head state at one commit, with per-key
//!   resolution sets and shadow records maintained incrementally, over the
//!   reference storage ([`DatabaseSnapshot`], shared with maintenance and
//!   queries) or the compact one ([`CompactSnapshot`], the committer's
//!   cached head);
//! * [`compact`]: [`CompactMap`], 64k-row encoded chunks with interned
//!   symbols, an encoded patch and an owned delta; sealed chunks can spill
//!   to local files ([`ChunkSpillStore`]) with a warm-restart watermark;
//! * [`family`]: the map storages a [`Snapshot`] is generic over;
//! * [`layered`]: [`LayeredMap`], the copy-on-write map (shared base plus
//!   private delta) a snapshot is made of, so advancing a shared snapshot
//!   by one batch costs O(batch);
//! * [`resolution`]: [`SupersessionPolicy`] and resolution-set membership;
//! * [`segment`]: pure segment assembly — row order, every sidecar, file
//!   writing and G-REBUILD rebuilds from canonical files;
//! * [`builder`]: the build pipeline, touch sets and commit requests;
//! * [`view`]: [`SnapshotView`], read access to the head state whatever
//!   its storage.
//!
//! Layering: this crate may depend only on the workspace crates listed in
//! its `Cargo.toml`; see `spec/10-roadmap.md` §7 for the repository layout.
//!
//! Determinism: segment Parquet files, sidecars, manifest zone maps, ID
//! assignment and snapshot state are pure functions of their inputs. Work
//! that runs in parallel (sidecar jobs, Parquet encoding) or concurrently
//! (object-store reads and writes) is always folded back in a fixed order,
//! and every map whose iteration order reaches an output is ordered.

pub mod analyzers;
pub mod builder;
pub mod compact;
mod concurrent;
pub mod erasure;
pub mod family;
pub mod ids;
pub mod layered;
pub mod resolution;
pub mod segment;
pub mod snapshot;
pub mod staging;
pub mod view;

pub use analyzers::{LexicalFieldAnalyzers, PackAnalyzers};
pub use builder::{
    invariant_edge_kinds, plan_batch, BatchPlan, CommitRequest, SegmentBuilder, TouchSet,
};
pub use compact::{
    load_warm_snapshot, read_watermark, save_watermark, ChunkSpillStore, CompactMap,
    SpillCacheStats, SpillConfig, SpillStats, Watermark, CHUNK_ROWS, SPILL_FORMAT,
};
pub use erasure::{
    blank_review, blank_source, erasure_closure, erasure_node, review_is_blank, source_is_blank,
    ERASED_SOURCE_URI,
};
pub use family::{Compact, Layered, MapFamily, MapStore};
pub use ids::{AssignedIds, IdAllocator, IdRange, IdReservation, ReservationRequest};
pub use layered::LayeredMap;
pub use resolution::SupersessionPolicy;
pub use segment::{
    build_all_sidecars, build_all_sidecars_streamed, build_all_sidecars_with,
    check_segment_passages, load_passage_keys, load_segment_data, load_version_texts,
    rebuild_segment_sidecars_from_canonical, sort_segment_data, write_canonical_table_streamed,
    write_canonical_tables_streamed, write_segment_to_store, write_segment_to_store_streamed,
    BuiltSidecars, ContextSource, EmptyContext, IndexedEdge, KeyVersion, LoadScope, NodeMeta,
    SegmentData, SidecarBuildContext, SidecarFile, StreamedSidecars, StreamedTable,
    DEFAULT_MAX_SEGMENT_PASSAGES, STREAM_BATCH_ROWS,
};
pub use snapshot::{CompactSnapshot, DatabaseSnapshot, Snapshot};
pub use staging::{decode_vector_base64, deserialize_vector, deserialize_vectors};
pub use staging::{
    BatchMetadata, InputAcl, InputEdge, InputEdgeState, InputErasure, InputMention,
    InputMentionResolution, InputNode, InputPassage, InputRedirect, InputResolution, InputReview,
    InputSpan, InputState, InputStateChange, InputStatePatchSet, InputTable, InputVector,
    InputVersion, ItemRef, StagedBatch, TargetId, TargetRef, UploadFormat,
};
pub use view::{ids_of, row_of, slice_of, state_of, SnapshotView, ViewIter};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<PackAnalyzers>();
    assert_send_sync::<LexicalFieldAnalyzers>();
    assert_send_sync::<SegmentBuilder>();
    assert_send_sync::<CommitRequest>();
    assert_send_sync::<TouchSet>();
    assert_send_sync::<BatchPlan>();
    assert_send_sync::<IdAllocator>();
    assert_send_sync::<IdReservation>();
    assert_send_sync::<AssignedIds>();
    assert_send_sync::<SupersessionPolicy>();
    assert_send_sync::<SegmentData>();
    assert_send_sync::<SidecarBuildContext>();
    assert_send_sync::<BuiltSidecars>();
    assert_send_sync::<SidecarFile>();
    assert_send_sync::<StreamedSidecars>();
    assert_send_sync::<StreamedTable>();
    assert_send_sync::<DatabaseSnapshot>();
    assert_send_sync::<CompactSnapshot>();
    assert_send_sync::<CompactMap<u64, Vec<u64>>>();
    assert_send_sync::<ChunkSpillStore>();
    assert_send_sync::<SpillConfig>();
    assert_send_sync::<Watermark>();
    assert_send_sync::<LayeredMap<u64, Vec<u64>>>();
    assert_send_sync::<StagedBatch>();
    assert_send_sync::<Box<dyn SnapshotView>>();
};
