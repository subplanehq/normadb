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
//!
//! **Positions** (kind version 3, fields with `positions = true`): two more
//! sections follow `post`.
//!
//! | Section | Content |
//! |---|---|
//! | `pidx` | for every term, `offset: u64` into `pos` (strictly ascending from 0) |
//! | `pos` | per term in dictionary order, per posting in passage order, the term's `tf` positions |
//!
//! A position is the token's index among the passage's kept tokens. The
//! positions of one posting are unsigned LEB128 varints, minimal: the
//! first position, then each gap to the previous one minus 1. A term's
//! positions end where the next term's begin (the last term's at the end of
//! `pos`). Kind version 2 is the same file without these two sections.

mod build;
mod cursor;
mod dict;
mod lazy;
mod positions;
mod reader;
mod types;

#[cfg(test)]
mod positions_tests;
#[cfg(test)]
mod tests;

pub use build::build_lexical;
pub use cursor::PostingsCursor;
pub use lazy::{LazyLexicalOpener, LazyLexicalSidecar, WalkedPostings};
pub use reader::LexicalSidecar;
pub use types::{
    bm25_idf, bm25_term_score, Bm25Params, Bm25Stats, Bm25TermScorer, LexicalFormat, TermInfo,
    BLOCK_HEADER_LEN, MAX_TERM_BYTES, POSTING_BLOCK, TERM_BLOCK,
};
