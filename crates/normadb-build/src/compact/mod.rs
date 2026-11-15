//! Compact storage for the committer's head state.
//!
//! * [`codec`]: varint/symbol encodings of every snapshot key and value;
//! * [`map`]: [`CompactMap`], immutable [`CHUNK_ROWS`]-row chunks plus an
//!   encoded patch and an owned delta;
//! * [`heap`]: the heap model used to compare representations;
//! * [`spill`]: sealed chunks spilled to local files behind an LRU, and
//!   the warm-restart watermark.

pub mod codec;
pub mod heap;
pub mod map;
pub mod spill;

pub use codec::{Codec, KeyCodec, Probe, SymbolTable};
pub use heap::HeapSize;
pub use map::{CompactMap, CHUNK_ROWS};
pub use spill::{
    load_warm_snapshot, read_watermark, save_watermark, ChunkSpillStore, SpillCacheStats,
    SpillConfig, SpillStats, Watermark, SPILL_FORMAT,
};
