//! The frozen built-in analyzer registry: tokenizers, filters and atomic patterns.
//!
//! Implements the registry of spec 05 §10.2 (`unicode_v1`, `whitespace_v1`,
//! `cjk_bigram_v1`, `lowercase_v1`, `nfkc_v1`, `strip_marks_v1`,
//! `ascii_fold_v1`, `ar_normalize_v1`, `ar_light10_v1` and the Snowball
//! stemmers for English, French, German, Spanish, Danish, Norwegian, Swedish
//! and Finnish). Registry entries are frozen: a behaviour change ships under
//! a new name, and each entry is pinned by conformance test vectors.
//!
//! # Pipeline
//!
//! An analyzer ([`AnalyzerConfig`], compiled into a [`CompiledAnalyzer`]) runs:
//!
//! 1. **Atomic patterns** ([`AtomicPatternSpec`]) over the raw text. Each
//!    match emits its compound token, transformed only by its
//!    [`NormalizeMode`], followed by component tokens tokenized from the raw
//!    match by the analyzer's tokenizer and passed through every filter.
//! 2. The **tokenizer** ([`Tokenizer`]) over every gap between atomic matches.
//! 3. The **filters** ([`Filter`]), in order, over every gap and component
//!    token.
//!
//! Tokens keep their source order. A final token that is empty or longer
//! than [`MAX_TOKEN_BYTES`] UTF-8 bytes is discarded (spec 04 §9).
//!
//! # Unicode version
//!
//! Spec 09 §2 fixes Unicode 16.0 for every registry entry. This crate pins
//! `unicode-segmentation` and `unicode-normalization` to their Unicode 16.0
//! releases and carries its own generated Unicode 16.0 tables (simple case
//! folding, letters/digits), so results do not depend on the Rust toolchain's
//! `char` tables. Regex Unicode classes come from `regex-syntax` (Unicode 16.0).
//!
//! Layering: this crate may depend only on the NormaDB crates listed in its
//! `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

mod atomic;
mod cjk;
mod error;
mod filters;
mod pipeline;
mod registry;
mod tables;
mod tokenizer;

pub use atomic::{compile_pattern, AtomicPatternSpec, CompiledPattern, NormalizeMode};
pub use cjk::is_cjk;
pub use error::{AnalyzerError, Result};
pub use filters::{ar_light10, ar_normalize, ascii_fold, simple_case_fold, strip_marks, Filter};
pub use pipeline::{AnalyzerConfig, CompiledAnalyzer};
pub use registry::{is_known_filter, is_known_tokenizer, FILTERS, TOKENIZERS};
pub use tokenizer::{is_letter_or_digit, is_white_space, Tokenizer};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The Unicode version every registry entry is frozen at (spec 09 §2).
pub const UNICODE_VERSION: (u8, u8, u8) = (16, 0, 0);

/// Longest token kept, in UTF-8 bytes; longer tokens are discarded (spec 04 §9).
pub const MAX_TOKEN_BYTES: usize = normadb_types::limits::MAX_TOKEN_BYTES;

/// Most distinct query terms per field after analysis (spec 09 §6.2).
pub const MAX_QUERY_TERMS: usize = 64;

/// Longest atomic pattern, in bytes of its source text (spec 05 §10.2).
pub const MAX_PATTERN_BYTES: usize = 1024;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dependencies_are_pinned_to_unicode_16() {
        assert_eq!(unicode_normalization::UNICODE_VERSION, UNICODE_VERSION);
        let (a, b, c) = unicode_segmentation::UNICODE_VERSION;
        assert_eq!((a, b, c), (16, 0, 0));
    }
}
