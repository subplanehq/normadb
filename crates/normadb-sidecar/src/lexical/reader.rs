use bytes::Bytes;
use normadb_types::{PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::container::{NrmxReader, SidecarKind, LEXICAL_POSITIONS_KIND_VERSION};
use crate::le::{corrupt, u32_at, ux};

use super::cursor::PostingsCursor;
use super::dict::{
    dlen_mismatch, dlen_sum, for_each_eligible, no_positions, posting_bounds, LexicalDict,
};
use super::positions::{all_positions, phrase_passages, PositionsIndex};
use super::types::{
    Bm25Params, Bm25Stats, Bm25TermScorer, TermInfo, BLOCK_HEADER_LEN, POSTING_BLOCK,
};

/// A validated lexical sidecar.
#[derive(Clone, Debug)]
pub struct LexicalSidecar {
    dict: LexicalDict,
    dlen: Bytes,
    pub(super) post: Bytes,
    positions: Option<(PositionsIndex, Bytes)>,
}

impl LexicalSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container, including a walk of
    /// the dictionary.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Lexical)?;
        let post = reader.section("post")?;
        let dlen = reader.section("dlen")?;
        let dict = LexicalDict::validate(
            &reader.section("meta")?,
            dlen.len(),
            reader.section("tidx")?,
            reader.section("tdir")?,
            post.len(),
        )?;
        if dlen_sum(&dlen) != dict.total_len {
            return Err(dlen_mismatch());
        }
        let positions = if reader.header().kind_version == LEXICAL_POSITIONS_KIND_VERSION {
            let pos = reader.section("pos")?;
            let index = PositionsIndex::validate(reader.section("pidx")?, dict.terms, pos.len())?;
            Some((index, pos))
        } else {
            None
        };
        Ok(Self {
            dict,
            dlen,
            post,
            positions,
        })
    }

    /// Whether the sidecar stores token positions.
    #[must_use]
    #[inline]
    pub fn has_positions(&self) -> bool {
        self.positions.is_some()
    }

    fn term_positions(&self, info: &TermInfo) -> Result<&[u8]> {
        let (index, pos) = self.positions.as_ref().ok_or_else(no_positions)?;
        pos.get(index.bounds(info)?)
            .ok_or_else(|| corrupt("positions out of bounds"))
    }

    /// A term's postings with the position of each occurrence, ascending.
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar stores no positions, or the postings or
    /// positions are malformed.
    pub fn read_positions(&self, info: &TermInfo) -> Result<Vec<(PassageOrd, Vec<u32>)>> {
        all_positions(
            self.postings(info)?,
            self.term_positions(info)?,
            self.dict.docs,
        )
    }

    /// The passages of `eligible` in which the terms of `phrase` occur at
    /// consecutive positions, in order.
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar stores no positions, or a posting list or
    /// its positions are malformed.
    pub fn phrase_passages(
        &self,
        phrase: &[TermInfo],
        eligible: &RoaringBitmap,
    ) -> Result<RoaringBitmap> {
        phrase_passages(phrase, eligible, |info| {
            Ok((self.postings(info)?, self.term_positions(info)?))
        })
    }

    /// `docs` (`P`).
    #[must_use]
    #[inline]
    pub fn docs(&self) -> u32 {
        self.dict.docs
    }

    /// The number of distinct terms.
    #[must_use]
    #[inline]
    pub fn term_count(&self) -> u32 {
        self.dict.terms
    }

    /// The sum of `dlen`.
    #[must_use]
    #[inline]
    pub fn total_len(&self) -> u64 {
        self.dict.total_len
    }

    /// The token count of a passage in this field.
    #[must_use]
    #[inline]
    pub fn doc_len(&self, p: PassageOrd) -> Option<u32> {
        (p.index() < ux(self.dict.docs)).then(|| u32_at(&self.dlen, p.index()))
    }

    /// The dictionary entry of a term: a binary search over the block
    /// index, then a scan of at most 64 entries.
    ///
    /// # Errors
    ///
    /// `corrupt` when the term dictionary is malformed.
    pub fn lookup_term(&self, term: &[u8]) -> Result<Option<TermInfo>> {
        self.dict.lookup_term(term)
    }

    /// Every `(term, info)` in byte order.
    ///
    /// # Errors
    ///
    /// `corrupt` when the term dictionary is malformed.
    pub fn terms(&self) -> Result<Vec<(Vec<u8>, TermInfo)>> {
        let mut out = Vec::with_capacity(ux(self.dict.terms));
        let mut cur: Vec<u8> = Vec::new();
        let mut pos = 0;
        for i in 0..self.dict.terms {
            let e = self.dict.entry(pos, i)?;
            cur.truncate(e.shared);
            cur.extend_from_slice(e.suffix);
            out.push((cur.clone(), e.info));
            pos = e.next;
        }
        Ok(out)
    }

    /// A cursor over a term's postings.
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list lies outside `post`.
    pub fn postings(&self, info: &TermInfo) -> Result<PostingsCursor<'_>> {
        let data = self
            .post
            .get(posting_bounds(info, self.post.len())?)
            .ok_or_else(|| corrupt("posting list out of bounds"))?;
        Ok(PostingsCursor::over(data, info))
    }

    /// A term's postings `(passage, tf)`, ascending.
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list is malformed or does not hold `df` postings.
    pub fn read_postings(&self, info: &TermInfo) -> Result<Vec<(PassageOrd, u32)>> {
        let mut c = self.postings(info)?;
        let bound = ux(info.post_len).saturating_mul(POSTING_BLOCK / BLOCK_HEADER_LEN);
        let mut out = Vec::with_capacity(ux(info.df).min(bound));
        while let Some(p) = c.next_posting()? {
            out.push(p);
        }
        if out.len() != ux(info.df) {
            return Err(corrupt("posting count does not match df"));
        }
        Ok(out)
    }

    /// Calls `f(passage, tf)` for every posting of a term whose passage is
    /// in `eligible`, in ascending `PassageOrd` order.
    ///
    /// The posting cursor and the bitmap leapfrog: the cursor seeks the next
    /// eligible passage with [`PostingsCursor::advance_to`] (so posting
    /// blocks whose `last_doc` is below it are skipped without decoding),
    /// and the bitmap seeks the next posting's passage. The pairs produced
    /// are exactly those of [`Self::read_postings`] filtered by `eligible`.
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list is malformed, or the first error `f` returns.
    pub fn for_each_eligible_posting(
        &self,
        info: &TermInfo,
        eligible: &RoaringBitmap,
        f: impl FnMut(PassageOrd, u32) -> Result<()>,
    ) -> Result<()> {
        if eligible.is_empty() {
            return Ok(());
        }
        for_each_eligible(self.postings(info)?, eligible, f)
    }

    /// The BM25 contribution `term_q` of a term to each of its passages in
    /// this segment, with global statistics `stats`.
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list is malformed or names a passage past `P`; BM25 arithmetic errors are propagated.
    pub fn score_term(
        &self,
        info: &TermInfo,
        stats: Bm25Stats,
        params: Bm25Params,
    ) -> Result<Vec<(PassageOrd, u64)>> {
        let scorer = Bm25TermScorer::new(stats, params)?;
        self.read_postings(info)?
            .into_iter()
            .map(|(p, tf)| {
                let dl = self
                    .doc_len(p)
                    .ok_or_else(|| corrupt("posting past the passage count"))?;
                Ok((p, scorer.score(tf, dl)?))
            })
            .collect()
    }
}
