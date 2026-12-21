//! The sidecar container and every sidecar reader and writer.
//!
//! Sidecars are the derived, rebuildable index files that sit next to
//! canonical segments (spec 04). Every sidecar is a pure function of the
//! logical rows of its segment, the Domain Pack and the layout epoch, so
//! every builder here is deterministic: the same logical input gives the
//! same bytes regardless of input order where order carries no meaning.
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.
//!
//! Modules:
//!
//! * [`container`]: the `.nrmx` container and the bitmap directory (§1, §2);
//! * [`lazy`]: partially resident containers, for readers that range-read
//!   their large sections (vector `codes`, graph `ents`, lexical `post`);
//! * [`paged`]: sections read by pages through a sparse fence index (rows
//!   `eid` and `eck`, URI `ustr`, lexical `dlen`);
//! * [`rows`]: kind 1, ID ↔ ordinal maps (§3);
//! * [`temporal`]: kind 2, in-force sets (§4);
//! * [`bitmaps`]: kind 3, named attribute bitmaps (§5);
//! * [`graph`]: kind 4, adjacency slices and the cross-segment merge (§6);
//! * [`hints`]: kind 5, negative-treatment pruning hints (§7);
//! * [`vector`]: kind 6, flat and IVF vector search (§8);
//! * [`lexical`]: kind 7, term dictionary and postings (§9);
//! * [`uri`]: kind 8, URI resolution (§10);
//! * [`patch`]: kind 9, state patches (§11);
//! * [`delta_patch`]: kind 10, WAL delta patches keyed by permanent IDs (§12);
//! * [`shadow`]: the shared on-disk form of shadow records (§4.1);
//! * [`spool`]: temporary files for out-of-core builds.

#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_possible_wrap,
        reason = "test fixtures use small literal casts; not every test module trips each lint"
    )
)]

pub mod bitmaps;
pub mod container;
pub mod delta_patch;
pub mod graph;
pub mod hints;
pub mod lazy;
mod le;
pub mod lexical;
pub mod paged;
pub mod patch;
pub mod rows;
pub mod shadow;
pub mod spool;
pub mod temporal;
pub mod uri;
pub mod vector;

pub use bitmaps::{
    build_bitmaps, BitmapsBuilder, BitmapsSidecar, VersionAttrs, KEY_ASSERTION_UNKNOWN, KEY_VOID,
};
pub use container::{
    accepted_kind_versions, is_stale_sidecar, stale_error, BitmapDirectory, BitmapDirectoryBuilder,
    ContainerParams, KindVersion, NrmxHeader, NrmxLayout, NrmxReader, NrmxWriter, SectionEntry,
    SectionSpool, SidecarKind, StaleSidecar, StreamingNrmxWriter,
};
pub use delta_patch::{
    build_delta_patch, DeltaEdgeTombstone, DeltaPatchInput, DeltaPatchSidecar, DeltaVersionOverride,
};
pub use graph::{
    build_graph, build_graph_direction, merge_graph_slices, EdgeIdLookup, GraphDirection,
    GraphEdgeInput, GraphEntry, GraphFiles, GraphMerge, GraphSidecar, GraphSlice, LazyGraphSidecar,
    MergeSource, MergedEntry, SkipRun,
};
pub use hints::{build_hints, HintEntry, HintsBuilder, HintsSidecar, HAST_UNDATED};
pub use lazy::{coalesce_ranges, paged_sections, remote_sections, FetchedRanges, NrmxSections};
pub use lexical::{
    bm25_idf, bm25_term_score, build_lexical, Bm25Params, Bm25Stats, Bm25TermScorer,
    LazyLexicalOpener, LazyLexicalSidecar, LexicalFormat, LexicalSidecar, PostingsCursor, TermInfo,
    WalkedPostings,
};
pub use paged::{open_resident, PagePlan, PageSet, PagedOpen, U32_PAGE_ENTRIES, U64_PAGE_ENTRIES};
pub use patch::{build_patch, PatchOverride, PatchReader, PatchSidecar, VersionStateOverride};
pub use rows::{
    build_rows, LazyRowsOpener, LazyRowsSidecar, Redirect, RedirectRow, RowsInput, RowsSidecar,
    RowsVersion,
};
pub use spool::{StreamedFile, StreamedFileWriter, TempLocation};
pub use temporal::{build_temporal, CutoffPath, InForceSet, TemporalSidecar, TemporalVersion};
pub use uri::{build_uri, LazyUriOpener, LazyUriSidecar, UriSidecar, URI_PAGE_BLOCKS};
pub use vector::{
    build_vector, build_vector_streaming, build_vector_streaming_with_ivf_threshold,
    build_vector_with_ivf_threshold, LazyVectorSidecar, VectorCodeSource, VectorHit, VectorMetric,
    VectorSearchOptions, VectorSearchPlan, VectorSearchResult, VectorSidecar, VectorSpaceParams,
};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    /// Fails to compile unless `T` is `Send + Sync` (`api-types-send`): every
    /// reader is shared across query threads behind an `Arc`.
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NrmxReader>();
    assert_send_sync::<NrmxLayout>();
    assert_send_sync::<NrmxWriter>();
    assert_send_sync::<StreamingNrmxWriter>();
    assert_send_sync::<SectionSpool>();
    assert_send_sync::<StreamedFile>();
    assert_send_sync::<StreamedFileWriter>();
    assert_send_sync::<TempLocation>();
    assert_send_sync::<BitmapDirectory>();
    assert_send_sync::<BitmapDirectoryBuilder>();
    assert_send_sync::<RowsSidecar>();
    assert_send_sync::<LazyRowsSidecar>();
    assert_send_sync::<LazyRowsOpener>();
    assert_send_sync::<PagePlan>();
    assert_send_sync::<PageSet>();
    assert_send_sync::<TemporalSidecar>();
    assert_send_sync::<InForceSet>();
    assert_send_sync::<BitmapsSidecar>();
    assert_send_sync::<BitmapsBuilder>();
    assert_send_sync::<GraphSidecar>();
    assert_send_sync::<GraphSlice<'static>>();
    assert_send_sync::<HintsSidecar>();
    assert_send_sync::<HintsBuilder>();
    assert_send_sync::<VectorSidecar>();
    assert_send_sync::<LexicalSidecar>();
    assert_send_sync::<PostingsCursor<'static>>();
    assert_send_sync::<UriSidecar>();
    assert_send_sync::<LazyUriSidecar>();
    assert_send_sync::<LazyUriOpener>();
    assert_send_sync::<PatchSidecar>();
    assert_send_sync::<DeltaPatchSidecar>();
    assert_send_sync::<DeltaPatchInput>();
    assert_send_sync::<DeltaVersionOverride>();
    assert_send_sync::<DeltaEdgeTombstone>();
    assert_send_sync::<NrmxSections>();
    assert_send_sync::<FetchedRanges>();
    assert_send_sync::<LazyGraphSidecar>();
    assert_send_sync::<LazyVectorSidecar>();
    assert_send_sync::<VectorSearchPlan>();
    assert_send_sync::<LazyLexicalSidecar>();
    assert_send_sync::<LazyLexicalOpener>();
};

const _: () = {
    use std::mem::size_of;
    assert!(size_of::<GraphEntry>() == 40);
    assert!(size_of::<SkipRun>() == 12);
    assert!(size_of::<HintEntry>() == 16);
    assert!(size_of::<VersionStateOverride>() == 24);
    assert!(size_of::<DeltaEdgeTombstone>() == 16);
    assert!(size_of::<TermInfo>() == 24);
    assert!(size_of::<VectorHit>() == 24);
    assert!(size_of::<Redirect>() == 16);
    assert!(size_of::<SectionEntry>() == 32);
};

#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<MergedEntry>() == 56);
