use normadb_arith::bm25::{bm25_idf_q, bm25_score_q, Bm25FieldConstants, Bm25TermMemo};
use normadb_types::Result;

/// Terms per dictionary block.
pub const TERM_BLOCK: usize = 64;
/// Postings per block.
pub const POSTING_BLOCK: usize = 128;
/// Longest term kept, in bytes.
pub const MAX_TERM_BYTES: usize = normadb_types::limits::MAX_TOKEN_BYTES;
/// Size of a posting block header.
pub const BLOCK_HEADER_LEN: usize = 8;

/// A dictionary entry.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct TermInfo {
    /// Passages containing the term.
    pub df: u32,
    /// Offset of the posting list in `post`.
    pub post_off: u64,
    /// Length of the posting list in bytes.
    pub post_len: u32,
    /// The term's number in dictionary order, which locates its positions
    /// in a sidecar that stores them.
    pub ordinal: u32,
}

/// Whether a lexical sidecar stores token positions: a field with
/// `positions = true` is written at
/// [`LEXICAL_POSITIONS_KIND_VERSION`](crate::container::LEXICAL_POSITIONS_KIND_VERSION),
/// every other field at
/// [`LEXICAL_KIND_VERSION`](crate::container::LEXICAL_KIND_VERSION).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Default)]
pub enum LexicalFormat {
    /// Terms, document frequencies and term frequencies only.
    #[default]
    Plain,
    /// Also the position of every token occurrence, for phrase matching.
    Positions,
}

/// Global statistics of a field over the live segments (spec 04 §9).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Bm25Stats {
    /// `N`: passages, summed over live segments.
    pub docs: u64,
    /// `L`: total token length, summed over live segments.
    pub total_len: u64,
    /// The term's `df`, summed over live segments.
    pub df: u64,
}

/// The pack's BM25 parameters.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Bm25Params {
    /// `k1_milli`.
    pub k1_milli: u32,
    /// `b_milli`.
    pub b_milli: u32,
}

impl Default for Bm25Params {
    fn default() -> Self {
        Self {
            k1_milli: 1200,
            b_milli: 750,
        }
    }
}

/// The fixed-point BM25 term score `term_q` of one posting (spec 09 §6.2).
///
/// # Errors
///
/// Propagates the fixed-point BM25 arithmetic errors of `normadb_arith::bm25` (for example `df > N`, or an overflow).
pub fn bm25_term_score(stats: Bm25Stats, params: Bm25Params, tf: u32, dl: u32) -> Result<u64> {
    bm25_score_q(
        stats.docs,
        stats.total_len,
        stats.df,
        tf,
        dl,
        params.k1_milli,
        params.b_milli,
    )
}

/// The fixed-point BM25 `idf_q` of a term with global statistics `stats`
/// (spec 09 §6.2). It depends only on `(N, df)`, so it is computed once per
/// query term, not once per posting.
///
/// # Errors
///
/// Propagates the fixed-point BM25 arithmetic errors of `normadb_arith::bm25`.
pub fn bm25_idf(stats: Bm25Stats) -> Result<u64> {
    bm25_idf_q(stats.docs, stats.df)
}

/// A BM25 scorer for one `(field, term)`: the IDF and the field invariants
/// are computed once, so each posting costs only the `tf`/`dl` part.
///
/// [`Bm25TermScorer::score`] is bit-identical to [`bm25_term_score`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Bm25TermScorer {
    idf_q: u64,
    field: Bm25FieldConstants,
}

impl Bm25TermScorer {
    /// Precomputes `idf_q` and the field constants.
    ///
    /// # Errors
    ///
    /// Propagates the fixed-point BM25 arithmetic errors of `normadb_arith::bm25`.
    pub fn new(stats: Bm25Stats, params: Bm25Params) -> Result<Self> {
        Ok(Self {
            idf_q: bm25_idf(stats)?,
            field: Bm25FieldConstants::new(
                stats.docs,
                stats.total_len,
                params.k1_milli,
                params.b_milli,
            )?,
        })
    }

    /// The term's `idf_q`.
    #[must_use]
    #[inline]
    pub fn idf_q(&self) -> u64 {
        self.idf_q
    }

    /// `term_q` of one posting with term frequency `tf` in a passage of
    /// length `dl`.
    ///
    /// # Errors
    ///
    /// Propagates the fixed-point BM25 arithmetic errors of `normadb_arith::bm25`.
    #[inline]
    pub fn score(&self, tf: u32, dl: u32) -> Result<u64> {
        self.field.term_from_idf(self.idf_q, tf, dl)
    }

    /// A memo of [`Self::score`] for scoring about `postings` postings.
    #[must_use]
    pub fn memo(&self, postings: u32) -> Bm25TermMemo {
        Bm25TermMemo::new(self.idf_q, self.field, postings)
    }
}
