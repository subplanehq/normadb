//! Deterministic fixed-point arithmetic, quantization and hashing for NormaDB.
//!
//! All score, weight and hash computations that must be bit-identical across
//! platforms and implementations live here. No floating point leaks into
//! persisted or compared values.
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.
//!
//! Modules:
//!
//! * [`int`]: floor division, `div_round`, `isqrt` and the checked arithmetic
//!   the other modules use (spec 09 §4);
//! * [`vector`]: SQ8 quantization and integer dot products (spec 09 §5);
//! * [`bm25`]: Q32.32 logarithm and fixed-point BM25 (spec 09 §6);
//! * [`rrf`]: reciprocal-rank fusion (spec 09 §7);
//! * [`hash`]: SHA-256, CRC32C, xxHash64 (spec 09 §2);
//! * [`bloom`]: the sidecar Bloom filter (spec 04 §2);
//! * [`roaring_canon`]: canonical Roaring serialization (spec 04 §2);
//! * [`heap`]: a counting global allocator for peak-memory tests (law 7).

pub mod bloom;
pub mod bm25;
pub mod hash;
pub mod heap;
pub mod int;
pub mod roaring_canon;
pub mod rrf;
pub mod vector;

pub use normadb_types::{NormaError, Result};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
