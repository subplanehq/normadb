//! Query execution: eligibility, retrieval, rerank, closure and packing.
//!
//! Reads a pinned manifest and answers queries against its canonical
//! segments and sidecars.
//!
//! Layering: this crate may depend only on the `NormaDB` crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod acl;
pub(crate) mod adopt;
pub mod context;
pub mod engine;
mod lookup;
pub(crate) mod projection;
pub(crate) mod query_validate;
pub(crate) mod scan;
pub(crate) mod scan_items;
pub(crate) mod stage1;
pub(crate) mod stage2;
pub(crate) mod stage3;
pub(crate) mod stage4;
pub(crate) mod stage5;
pub mod state;
pub mod tuning;
pub mod types;
pub(crate) mod util;
pub(crate) mod view;

pub use adopt::AdoptionStats;
pub use context::ReadContext;
pub use engine::{decode_token, encode_token, result_sha256, QueryEngine, PACK_FORMAT};
pub use scan::scan_cursor_tx;
pub use stage1::cache::{EligibilityCacheStats, DEFAULT_ELIGIBILITY_CACHE_BYTES};
pub use state::LoadedCommit;
pub use types::*;
pub use view::RECONSTRUCTION_MAX_ENTRIES;

/// Releases the pinned cache entries of every adopted commit an engine still
/// holds when its owning handle is dropped.
impl Drop for QueryEngine {
    fn drop(&mut self) {
        self.clear_cache();
    }
}

/// Compile-time thread-safety guarantees (`api-types-send`): the engine is
/// shared across a multi-threaded server's workers, and loaded commits and
/// responses cross task boundaries. A change that made any of these
/// `!Send` or `!Sync` fails to build here rather than downstream.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<QueryEngine>();
    assert_send_sync::<LoadedCommit>();
    assert_send_sync::<state::LoadedSegment>();
    assert_send_sync::<state::StateBitmaps>();
    assert_send_sync::<acl::AclIndex>();
    assert_send_sync::<state::RedirectTable>();
    assert_send_sync::<state::MentionIndex>();
    assert_send_sync::<ReadContext>();
    assert_send_sync::<QueryRequest>();
    assert_send_sync::<QueryResponse>();
    assert_send_sync::<EvidencePack>();
    assert_send_sync::<LookupResponse>();
    assert_send_sync::<TextResponse>();
    assert_send_sync::<TraverseResponse>();
    assert_send_sync::<ScanRequest>();
    assert_send_sync::<ScanResponse>();
    assert_send_sync::<ReplayResponse>();
};
