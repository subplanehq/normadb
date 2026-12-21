use std::ops::RangeInclusive;

use bytes::Bytes;
use normadb_types::{NormaError, PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::container::{SidecarKind, LEXICAL_POSITIONS_KIND_VERSION};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{corrupt, to_u64, ux};
use crate::paged::{
    fixed_starts, open_resident, PagePlan, PageSet, PagedBuild, PagedOpen, PagedStream, PagedU32,
    U32_PAGE_ENTRIES,
};

use super::cursor::PostingsCursor;
use super::dict::{
    dlen_mismatch, dlen_sum, for_each_eligible, no_positions, posting_bounds, LexicalDict,
};
use super::positions::{phrase_passages, PositionsIndex};
use super::types::TermInfo;

/// One walk of a term's posting list over an eligible set, as
/// [`LazyLexicalSidecar::doc_len_pages`] made it.
#[derive(Clone, Debug)]
pub struct WalkedPostings {
    /// `(passage, tf)` of every eligible posting before the walk stopped,
    /// in passage order.
    pub postings: Vec<(PassageOrd, u32)>,
    /// The error that stopped the walk.
    pub error: Option<NormaError>,
}

impl WalkedPostings {
    /// Calls `f` on the walked postings whose passage is `within`, as
    /// [`LazyLexicalSidecar::for_each_eligible_posting`] did, then returns
    /// the error that stopped the walk when it stopped `within`: the walk
    /// stops just past its last posting, so replaying consecutive ranges
    /// in turn reports the error once, as one replay of every passage does.
    ///
    /// # Errors
    ///
    /// The first error `f` returns, else the walk's error.
    pub fn replay(
        &self,
        within: RangeInclusive<u32>,
        mut f: impl FnMut(PassageOrd, u32) -> Result<()>,
    ) -> Result<()> {
        let lo = self
            .postings
            .partition_point(|(p, _)| p.get() < *within.start());
        let hi = self
            .postings
            .partition_point(|(p, _)| p.get() <= *within.end());
        for &(p, tf) in self.postings.get(lo..hi).unwrap_or_default() {
            f(p, tf)?;
        }
        let stop = self
            .postings
            .last()
            .map_or(0, |(p, _)| p.get().saturating_add(1));
        match &self.error {
            Some(e) if within.contains(&stop) => Err(e.clone()),
            _ => Ok(()),
        }
    }
}

/// A lexical sidecar whose `post` section may stay in the file
/// ([`crate::lazy`]) and whose `dlen` may be read by pages
/// ([`crate::paged`]): `meta`, `tidx` and `tdir` are resident, so term
/// lookups need no read, and a term's posting list, and the document
/// lengths of the passages it scores, are range-read only for the segments
/// that score it.
///
/// Scoring a term takes [`Self::posting_fetch_range`] and
/// [`Self::for_each_eligible_posting`], plus, when `dlen` is paged,
/// [`Self::doc_len_pages`], [`Self::dlen_fetch_ranges`] and
/// [`Self::load_dlen_pages`] for [`Self::doc_len`].
#[derive(Clone, Debug)]
pub struct LazyLexicalSidecar {
    dict: LexicalDict,
    pub(super) dlen: PagedU32,
    post: Section,
    positions: Option<(PositionsIndex, Section)>,
}

/// [`LazyLexicalSidecar`] being opened: a remote `dlen` is streamed once.
#[derive(Debug)]
pub struct LazyLexicalOpener {
    dict: LexicalDict,
    post: Section,
    positions: Option<(PositionsIndex, Section)>,
    stream: PagedStream,
    sum: u64,
}

impl PagedOpen for LazyLexicalOpener {
    type Reader = LazyLexicalSidecar;

    fn stream_ranges(&self, max_chunk: u64) -> Vec<std::ops::Range<u64>> {
        self.stream.stream_ranges(max_chunk)
    }

    fn feed(&mut self, range: std::ops::Range<u64>, bytes: &[u8]) -> Result<()> {
        let Self { stream, sum, .. } = self;
        stream.feed(range, bytes, |_, _, page| {
            *sum = sum.saturating_add(dlen_sum(page));
            Ok(())
        })
    }

    fn finish(self) -> Result<LazyLexicalSidecar> {
        if self.sum != self.dict.total_len {
            return Err(dlen_mismatch());
        }
        let dlen = self
            .stream
            .finish()?
            .into_iter()
            .next()
            .ok_or_else(|| corrupt("lexical sidecar without dlen"))?;
        let docs = ux(self.dict.docs);
        Ok(LazyLexicalSidecar {
            dict: self.dict,
            dlen: PagedU32::new(dlen, docs),
            post: self.post,
            positions: self.positions,
        })
    }
}

impl LazyLexicalSidecar {
    /// Starts opening a partially resident container: `meta`, `tidx` and
    /// `tdir` must be resident and are validated here; `dlen` is validated
    /// here when resident, else as it is streamed; `post` may be remote.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section
    /// is not resident, or any resident section fails validation.
    pub fn opener(s: &NrmxSections) -> Result<LazyLexicalOpener> {
        s.expect_kind(SidecarKind::Lexical)?;
        let post = s.section("post")?;
        let dlen_len = PagedBuild::section_len(s, "dlen")?;
        let dict = LexicalDict::validate(
            &s.resident("meta")?,
            dlen_len,
            s.resident("tidx")?,
            s.resident("tdir")?,
            post.len(),
        )?;
        let positions = if s.layout().header.kind_version == LEXICAL_POSITIONS_KIND_VERSION {
            let pos = s.section("pos")?;
            let index = PositionsIndex::validate(s.resident("pidx")?, dict.terms, pos.len())?;
            Some((index, pos))
        } else {
            None
        };
        let mut stream = PagedStream::default();
        let b = stream.push(PagedBuild::new(
            s,
            "dlen",
            fixed_starts(dlen_len, U32_PAGE_ENTRIES * 4),
        )?);
        let mut sum = 0u64;
        stream.build_mut(b)?.feed_resident(|_, page| {
            sum = sum.saturating_add(dlen_sum(page));
            Ok(())
        })?;
        Ok(LazyLexicalOpener {
            dict,
            post,
            positions,
            stream,
            sum,
        })
    }

    /// A reader over a partially resident container whose `dlen` is
    /// resident. Every section but `post` must be resident; `post` may be.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section
    /// is not resident, or any section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        open_resident(Self::opener(s)?)
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`LexicalSidecar::open`](crate::lexical::LexicalSidecar::open).
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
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

    /// Whether `dlen` stays in the file.
    #[must_use]
    #[inline]
    pub fn is_dlen_paged(&self) -> bool {
        !self.dlen.is_resident()
    }

    /// The `dlen` pages holding the document lengths of every posting of
    /// `terms` whose passage is in `eligible`, walking the posting lists in
    /// `fetched`, with what each walk found so scoring need not walk the
    /// lists again; none when `dlen` is resident. A posting list that
    /// cannot be walked stops the walks: its error is kept in its
    /// [`WalkedPostings`], and later terms are not walked.
    #[must_use]
    pub fn doc_len_pages(
        &self,
        terms: &[TermInfo],
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
    ) -> (PagePlan, Vec<WalkedPostings>) {
        let mut plan = PagePlan::new();
        let mut walks = Vec::new();
        if self.dlen.is_resident() || eligible.is_empty() {
            return (plan, walks);
        }
        for info in terms {
            let mut postings = Vec::new();
            let walked = self.for_each_eligible_posting(info, eligible, fetched, |p, tf| {
                self.dlen.plan_index(&mut plan, p.index());
                postings.push((p, tf));
                Ok(())
            });
            let error = walked.err();
            let stop = error.is_some();
            walks.push(WalkedPostings { postings, error });
            if stop {
                break;
            }
        }
        (plan, walks)
    }

    /// The file ranges of planned `dlen` pages; empty when `dlen` is
    /// resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a planned page does not exist.
    pub fn dlen_fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<std::ops::Range<u64>>> {
        self.dlen.fetch_ranges(plan)
    }

    /// The planned `dlen` pages, from `fetched`, each checked against its
    /// CRC32C.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page was not fetched or fails its CRC32C.
    pub fn load_dlen_pages(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.dlen.load(plan, fetched)
    }

    /// The token count of a passage in this field, from loaded `dlen`
    /// pages (ignored when `dlen` is resident); `None` past `P`.
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded.
    #[inline]
    pub fn doc_len(&self, p: PassageOrd, pages: &PageSet) -> Result<Option<u32>> {
        self.dlen.get(p.index(), pages)
    }

    /// As [`LexicalSidecar::lookup_term`](crate::lexical::LexicalSidecar::lookup_term).
    ///
    /// # Errors
    ///
    /// `corrupt` when the term dictionary is malformed.
    pub fn lookup_term(&self, term: &[u8]) -> Result<Option<TermInfo>> {
        self.dict.lookup_term(term)
    }

    /// The bytes held in memory: the resident sections and the `dlen` page
    /// fences.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        let d = &self.dict;
        [&d.tidx, &d.tdir]
            .iter()
            .map(|b| to_u64(b.len()))
            .sum::<u64>()
            + 32
            + self.dlen.resident_bytes()
            + self.post.resident_len()
            + self.positions.as_ref().map_or(0, |(index, pos)| {
                to_u64(index.resident_bytes()).saturating_add(pos.resident_len())
            })
    }

    /// Whether the sidecar stores token positions.
    #[must_use]
    #[inline]
    pub fn has_positions(&self) -> bool {
        self.positions.is_some()
    }

    fn positions_section(&self, info: &TermInfo) -> Result<(&Section, std::ops::Range<usize>)> {
        let (index, pos) = self.positions.as_ref().ok_or_else(no_positions)?;
        Ok((pos, index.bounds(info)?))
    }

    /// The file range holding a term's positions; `None` when `pos` is
    /// resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar stores no positions or the term's
    /// positions lie outside `pos`.
    pub fn positions_fetch_range(&self, info: &TermInfo) -> Result<Option<std::ops::Range<u64>>> {
        let (pos, bounds) = self.positions_section(info)?;
        pos.fetch_range(bounds)
    }

    /// As [`LexicalSidecar::phrase_passages`](crate::lexical::LexicalSidecar::phrase_passages),
    /// reading a remote `post` and `pos` from `fetched` (the ranges of
    /// [`Self::posting_fetch_range`] and [`Self::positions_fetch_range`] of
    /// every term of `phrase`, verified by the caller).
    ///
    /// # Errors
    ///
    /// `corrupt` when the sidecar stores no positions, or a posting list or
    /// its positions were not fetched or are malformed.
    pub fn phrase_passages(
        &self,
        phrase: &[TermInfo],
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
    ) -> Result<RoaringBitmap> {
        phrase_passages(phrase, eligible, |info| {
            let post = self
                .post
                .get(posting_bounds(info, self.post.len())?, fetched)?;
            let (pos, bounds) = self.positions_section(info)?;
            Ok((PostingsCursor::over(post, info), pos.get(bounds, fetched)?))
        })
    }

    /// The file range holding a term's posting list; `None` when `post` is
    /// resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list lies outside `post`.
    pub fn posting_fetch_range(&self, info: &TermInfo) -> Result<Option<std::ops::Range<u64>>> {
        self.post
            .fetch_range(posting_bounds(info, self.post.len())?)
    }

    /// As [`LexicalSidecar::for_each_eligible_posting`](crate::lexical::LexicalSidecar::for_each_eligible_posting), reading a remote
    /// `post` from `fetched` (the range of [`Self::posting_fetch_range`],
    /// verified by the caller).
    ///
    /// # Errors
    ///
    /// `corrupt` when the posting list was not fetched or is malformed, or
    /// the first error `f` returns.
    pub fn for_each_eligible_posting(
        &self,
        info: &TermInfo,
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
        f: impl FnMut(PassageOrd, u32) -> Result<()>,
    ) -> Result<()> {
        if eligible.is_empty() {
            return Ok(());
        }
        let data = self
            .post
            .get(posting_bounds(info, self.post.len())?, fetched)?;
        for_each_eligible(PostingsCursor::over(data, info), eligible, f)
    }
}
