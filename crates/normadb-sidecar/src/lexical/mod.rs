//! The lexical sidecar (spec 04 §9, kind 7): one file per lexical field.
//!
//! | Section | Content |
//! |---|---|
//! | `meta` | `docs: u32, terms: u32, total_len: u64`, padded to 32 bytes |
//! | `dlen` | `u32[P]`: token count of each passage in this field |
//! | `tidx` | for every 64th term, `offset: u64` into `tdir` |
//! | `tdir` | term dictionary sorted by term bytes, front-coded |
//! | `post` | posting lists |
//!
//! **Dictionary entry:** `shared: u8` (0 at a block start), `suffix_len: u8`,
//! `suffix`, `df: u32`, `post_off: u64`, `post_len: u32`.
//!
//! **Posting block** (up to 128 postings, ascending `PassageOrd`):
//! `last_doc: u32, count: u8 (postings − 1), doc_bits: u8, tf_bits: u8,
//! reserved: u8`, then `count + 1` doc deltas and `count + 1` values
//! `tf − 1`, each packed LSB-first at the block's width and padded to a
//! byte. The first delta of a block is relative to the previous block's
//! `last_doc`, or to −1 for the first block; a width of 0 stores nothing.
//!
//! `docs` is `P`, the number of passages in the segment, and `total_len`
//! the sum of `dlen`.

mod build;
mod cursor;
mod dict;
mod lazy;
mod reader;
mod types;

#[cfg(test)]
mod tests;

pub use build::build_lexical;
pub use cursor::PostingsCursor;
pub use lazy::{LazyLexicalOpener, LazyLexicalSidecar, WalkedPostings};
pub use reader::LexicalSidecar;
pub use types::{
    bm25_idf, bm25_term_score, Bm25Params, Bm25Stats, Bm25TermScorer, TermInfo, BLOCK_HEADER_LEN,
    MAX_TERM_BYTES, POSTING_BLOCK, TERM_BLOCK,
};
