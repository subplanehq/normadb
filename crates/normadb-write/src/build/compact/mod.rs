//! Compact storage for the committer's head state.
//!
//! * [`codec`]: varint/symbol encodings of every snapshot key and value;
//! * [`map`]: [`CompactMap`], immutable [`CHUNK_ROWS`]-row chunks plus an
//!   encoded patch and an owned delta.

pub mod codec;
pub mod map;

pub use codec::{Codec, KeyCodec, Probe, SymbolTable};
pub use map::{CompactMap, CHUNK_ROWS};
