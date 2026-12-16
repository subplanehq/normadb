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

use std::collections::BTreeMap;

use bytes::Bytes;
use normadb_arith::bm25::{bm25_idf_q, bm25_score_q, Bm25FieldConstants};
use normadb_types::{PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{
    bit_width, check_sorted, corrupt, element_count, expect_len_of, invalid, pack_bits, packed_len,
    partition_point, rd_u32, rd_u64, to_u32, to_u64, u32_at, u32s, u64_at, u64_to_usize,
    unpack_bits, ux,
};
use crate::paged::{
    fixed_starts, open_resident, PagePlan, PageSet, PagedBuild, PagedOpen, PagedStream, PagedU32,
    U32_PAGE_ENTRIES,
};

/// Terms per dictionary block.
pub const TERM_BLOCK: usize = 64;
/// Postings per block.
pub const POSTING_BLOCK: usize = 128;
/// Longest term kept, in bytes.
pub const MAX_TERM_BYTES: usize = 255;
/// Size of a posting block header.
pub const BLOCK_HEADER_LEN: usize = 8;

fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// Encodes one posting list (`postings` ascending by passage, `tf ≥ 1`).
fn encode_postings(postings: &[(u32, u32)], out: &mut Vec<u8>) -> Result<()> {
    let mut prev: i64 = -1;
    let mut deltas = Vec::with_capacity(POSTING_BLOCK);
    let mut tfs = Vec::with_capacity(POSTING_BLOCK);
    for block in postings.chunks(POSTING_BLOCK) {
        deltas.clear();
        tfs.clear();
        for &(doc, tf) in block {
            let d = i64::from(doc) - prev;
            deltas.push(u32::try_from(d).map_err(|_| invalid("doc delta exceeds u32"))?);
            tfs.push(
                tf.checked_sub(1)
                    .ok_or_else(|| invalid("term frequency 0"))?,
            );
            prev = i64::from(doc);
        }
        let last = block[block.len() - 1].0;
        let doc_bits = bit_width(deltas.iter().copied().max().unwrap_or(0));
        let tf_bits = bit_width(tfs.iter().copied().max().unwrap_or(0));
        out.extend_from_slice(&last.to_le_bytes());
        out.push(u8::try_from(block.len() - 1).unwrap_or(u8::MAX));
        out.push(doc_bits);
        out.push(tf_bits);
        out.push(0);
        pack_bits(out, &deltas, doc_bits);
        pack_bits(out, &tfs, tf_bits);
    }
    Ok(())
}

/// Builds a lexical sidecar from the analyzed tokens of every passage, by
/// `PassageOrd` (the slice length is `P`). Tokens longer than 255 bytes are
/// discarded and not counted in `dlen`.
///
/// # Errors
///
/// `invalid_request` when the passage count, a passage's token count, the term count or a posting list length exceeds `u32`.
pub fn build_lexical<T: AsRef<[u8]>>(
    params: ContainerParams,
    passages: &[Vec<T>],
) -> Result<Vec<u8>> {
    let docs = to_u32(passages.len(), "passage count")?;
    let mut dlen = Vec::with_capacity(passages.len());
    let mut index: BTreeMap<&[u8], Vec<(u32, u32)>> = BTreeMap::new();
    let mut total_len = 0u64;
    for (p, tokens) in passages.iter().enumerate() {
        let p = to_u32(p, "passage ordinal")?;
        let mut tf: BTreeMap<&[u8], u32> = BTreeMap::new();
        let mut len = 0u32;
        for t in tokens {
            let t = t.as_ref();
            if t.len() > MAX_TERM_BYTES {
                continue;
            }
            len = len
                .checked_add(1)
                .ok_or_else(|| invalid("passage token count exceeds u32"))?;
            *tf.entry(t).or_insert(0) += 1;
        }
        for (t, f) in tf {
            index.entry(t).or_default().push((p, f));
        }
        dlen.push(len);
        total_len += u64::from(len);
    }
    let terms = to_u32(index.len(), "term count")?;
    let mut tidx = Vec::new();
    let mut tdir = Vec::new();
    let mut post = Vec::new();
    let mut prev: &[u8] = &[];
    for (i, (term, postings)) in index.iter().enumerate() {
        let shared = if i % TERM_BLOCK == 0 {
            tidx.extend_from_slice(&to_u64(tdir.len()).to_le_bytes());
            0
        } else {
            common_prefix(prev, term)
        };
        let suffix = &term[shared..];
        let off = to_u64(post.len());
        encode_postings(postings, &mut post)?;
        let post_len = to_u32(post.len() - u64_to_usize(off)?, "posting list length")?;
        tdir.push(u8::try_from(shared).unwrap_or(u8::MAX));
        tdir.push(u8::try_from(suffix.len()).unwrap_or(u8::MAX));
        tdir.extend_from_slice(suffix);
        tdir.extend_from_slice(&to_u32(postings.len(), "df")?.to_le_bytes());
        tdir.extend_from_slice(&off.to_le_bytes());
        tdir.extend_from_slice(&post_len.to_le_bytes());
        prev = term;
    }
    let mut meta = Vec::with_capacity(32);
    meta.extend_from_slice(&docs.to_le_bytes());
    meta.extend_from_slice(&terms.to_le_bytes());
    meta.extend_from_slice(&total_len.to_le_bytes());
    meta.resize(32, 0);

    let mut w = NrmxWriter::new(SidecarKind::Lexical, params);
    w.section("meta", meta)?;
    w.section("dlen", u32s(&dlen))?;
    w.section("tidx", tidx)?;
    w.section("tdir", tdir)?;
    w.section("post", post)?;
    w.finish()
}

/// A dictionary entry.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct TermInfo {
    /// Passages containing the term.
    pub df: u32,
    /// Offset of the posting list in `post`.
    pub post_off: u64,
    /// Length of the posting list in bytes.
    pub post_len: u32,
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
}

#[cold]
#[inline(never)]
fn tdir_truncated() -> normadb_types::NormaError {
    corrupt("tdir truncated")
}

#[cold]
#[inline(never)]
fn block_truncated() -> normadb_types::NormaError {
    corrupt("posting block truncated")
}

struct DirEntry<'a> {
    shared: usize,
    suffix: &'a [u8],
    info: TermInfo,
    next: usize,
}

/// The dictionary of a lexical sidecar: `meta`, `tidx` and `tdir`,
/// validated. Shared by [`LexicalSidecar`] (whole file) and
/// [`LazyLexicalSidecar`] (`post` range-read, `dlen` paged).
#[derive(Clone, Debug)]
struct LexicalDict {
    docs: u32,
    terms: u32,
    total_len: u64,
    tidx: Bytes,
    tdir: Bytes,
}

fn dlen_sum(dlen: &[u8]) -> u64 {
    dlen.chunks_exact(4).map(|c| u64::from(rd_u32(c, 0))).sum()
}

#[cold]
#[inline(never)]
fn dlen_mismatch() -> normadb_types::NormaError {
    corrupt("lexical total_len does not match dlen")
}

impl LexicalDict {
    /// Validates `meta`, `tidx` and `tdir` (with a walk of the dictionary)
    /// against a `dlen` section of `dlen_len` bytes and a `post` section of
    /// `post_len` bytes.
    fn validate(
        meta: &[u8],
        dlen_len: usize,
        tidx: Bytes,
        tdir: Bytes,
        post_len: usize,
    ) -> Result<Self> {
        if meta.len() != 32 || meta[16..].iter().any(|&b| b != 0) {
            return Err(corrupt("bad lexical meta"));
        }
        let (docs, terms, total_len) = (rd_u32(meta, 0), rd_u32(meta, 4), rd_u64(meta, 8));
        expect_len_of(dlen_len, 4, ux(docs), "dlen")?;
        let blocks = element_count(&tidx, 8, "tidx")?;
        if blocks != ux(terms).div_ceil(TERM_BLOCK) {
            return Err(corrupt("tidx has the wrong number of blocks"));
        }
        check_sorted(blocks, true, |i| u64_at(&tidx, i), "tidx")?;
        let s = Self {
            docs,
            terms,
            total_len,
            tidx,
            tdir,
        };
        let mut pos = 0usize;
        let mut prev: Vec<u8> = Vec::new();
        let mut cur: Vec<u8> = Vec::new();
        let mut expected_off = 0u64;
        for i in 0..ux(terms) {
            if i % TERM_BLOCK == 0 && u64_to_usize(u64_at(&s.tidx, i / TERM_BLOCK))? != pos {
                return Err(corrupt("tidx does not match tdir blocks"));
            }
            let e = s.entry(pos)?;
            if (i % TERM_BLOCK == 0 && e.shared != 0) || e.shared > prev.len() {
                return Err(corrupt("bad front coding in tdir"));
            }
            cur.clear();
            cur.extend_from_slice(prev.get(..e.shared).unwrap_or_default());
            cur.extend_from_slice(e.suffix);
            if i > 0 && cur <= prev {
                return Err(corrupt("tdir is not strictly ascending"));
            }
            if e.info.post_off != expected_off || e.info.df == 0 || e.info.df > docs {
                return Err(corrupt("tdir posting reference is not canonical"));
            }
            expected_off += u64::from(e.info.post_len);
            std::mem::swap(&mut prev, &mut cur);
            pos = e.next;
        }
        if pos != s.tdir.len() || expected_off != to_u64(post_len) {
            return Err(corrupt("tdir or post has trailing bytes"));
        }
        Ok(s)
    }

    /// The dictionary entry at byte `pos` of `tdir`. Every read is checked,
    /// so an offset from a damaged index cannot panic or overflow.
    #[inline]
    fn entry(&self, pos: usize) -> Result<DirEntry<'_>> {
        let b: &[u8] = &self.tdir;
        let Some(&[shared, len]) = b.get(pos..).and_then(<[u8]>::first_chunk::<2>) else {
            return Err(tdir_truncated());
        };
        let s = pos + 2;
        let end = s + usize::from(len);
        let (Some(suffix), Some(fixed)) = (
            b.get(s..end),
            b.get(end..).and_then(<[u8]>::first_chunk::<16>),
        ) else {
            return Err(tdir_truncated());
        };
        let fixed: &[u8] = fixed;
        Ok(DirEntry {
            shared: usize::from(shared),
            suffix,
            info: TermInfo {
                df: rd_u32(fixed, 0),
                post_off: rd_u64(fixed, 4),
                post_len: rd_u32(fixed, 12),
            },
            next: end + 16,
        })
    }

    fn lookup_term(&self, term: &[u8]) -> Result<Option<TermInfo>> {
        if term.len() > MAX_TERM_BYTES || self.terms == 0 {
            return Ok(None);
        }
        let blocks = self.tidx.len() / 8;
        let mut err = None;
        let n = partition_point(blocks, |b| {
            let pos = usize::try_from(u64_at(&self.tidx, b)).unwrap_or(usize::MAX);
            match self.entry(pos) {
                Ok(e) => e.suffix <= term,
                Err(e) => {
                    err = Some(e);
                    false
                }
            }
        });
        if let Some(e) = err {
            return Err(e);
        }
        if n == 0 {
            return Ok(None);
        }
        let block = n - 1;
        let mut pos = u64_to_usize(u64_at(&self.tidx, block))?;
        let count = (ux(self.terms) - block * TERM_BLOCK).min(TERM_BLOCK);
        let mut cur: Vec<u8> = Vec::with_capacity(MAX_TERM_BYTES);
        for _ in 0..count {
            let e = self.entry(pos)?;
            if e.shared > cur.len() {
                return Err(corrupt("bad front coding in tdir"));
            }
            cur.truncate(e.shared);
            cur.extend_from_slice(e.suffix);
            match cur.as_slice().cmp(term) {
                std::cmp::Ordering::Equal => return Ok(Some(e.info)),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => pos = e.next,
            }
        }
        Ok(None)
    }
}

/// The byte range of a term's posting list within a `post` section of
/// `post_len` bytes.
fn posting_bounds(info: &TermInfo, post_len: usize) -> Result<std::ops::Range<usize>> {
    let start = u64_to_usize(info.post_off)?;
    let end = start
        .checked_add(ux(info.post_len))
        .filter(|&e| e <= post_len)
        .ok_or_else(|| corrupt("posting list out of bounds"))?;
    Ok(start..end)
}

/// Calls `f(passage, tf)` for every posting of `cursor` whose passage is in
/// `eligible` (see [`LexicalSidecar::for_each_eligible_posting`]).
fn for_each_eligible(
    mut cursor: PostingsCursor<'_>,
    eligible: &RoaringBitmap,
    mut f: impl FnMut(PassageOrd, u32) -> Result<()>,
) -> Result<()> {
    let Some(mut target) = eligible.min() else {
        return Ok(());
    };
    while let Some((p, tf)) = cursor.advance_to(PassageOrd::new(target))? {
        let next = if p.get() == target {
            f(p, tf)?;
            match target.checked_add(1) {
                Some(t) => t,
                None => break,
            }
        } else {
            p.get()
        };
        match eligible.range(next..).next() {
            Some(t) => target = t,
            None => break,
        }
    }
    Ok(())
}

/// A validated lexical sidecar.
#[derive(Clone, Debug)]
pub struct LexicalSidecar {
    dict: LexicalDict,
    dlen: Bytes,
    post: Bytes,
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
        Ok(Self { dict, dlen, post })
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
        for _ in 0..ux(self.dict.terms) {
            let e = self.dict.entry(pos)?;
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
    dlen: PagedU32,
    post: Section,
}

/// [`LazyLexicalSidecar`] being opened: a remote `dlen` is streamed once.
#[derive(Debug)]
pub struct LazyLexicalOpener {
    dict: LexicalDict,
    post: Section,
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
    /// As [`LexicalSidecar::open`].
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
    /// `fetched`; none when `dlen` is resident. A posting list that cannot
    /// be walked stops its walk: the pages planned so far are kept, and the
    /// scoring walk reports the error.
    #[must_use]
    pub fn doc_len_pages(
        &self,
        terms: &[TermInfo],
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
    ) -> PagePlan {
        let mut plan = PagePlan::new();
        if self.dlen.is_resident() || eligible.is_empty() {
            return plan;
        }
        for info in terms {
            let walked = self.for_each_eligible_posting(info, eligible, fetched, |p, _| {
                self.dlen.plan_index(&mut plan, p.index());
                Ok(())
            });
            if walked.is_err() {
                break;
            }
        }
        plan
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

    /// As [`LexicalSidecar::lookup_term`].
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

    /// As [`LexicalSidecar::for_each_eligible_posting`], reading a remote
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

/// A forward cursor over one posting list, able to skip whole blocks by
/// their `last_doc`.
#[derive(Debug)]
pub struct PostingsCursor<'a> {
    data: &'a [u8],
    pos: usize,
    prev: i64,
    docs: Vec<u32>,
    tfs: Vec<u32>,
    idx: usize,
    remaining: u32,
}

impl<'a> PostingsCursor<'a> {
    /// A cursor over the posting bytes `data` of a term.
    fn over(data: &'a [u8], info: &TermInfo) -> Self {
        Self {
            data,
            pos: 0,
            prev: -1,
            docs: Vec::with_capacity(POSTING_BLOCK),
            tfs: Vec::with_capacity(POSTING_BLOCK),
            idx: 0,
            remaining: info.df,
        }
    }

    /// Parses the header of the block at `pos`: one length check, then
    /// fixed-offset reads from an 8-byte array.
    #[inline]
    fn header(&self) -> Result<(u32, usize, u8, u8, usize)> {
        let at = self.pos;
        let Some(h) = self
            .data
            .get(at..)
            .and_then(<[u8]>::first_chunk::<BLOCK_HEADER_LEN>)
        else {
            return Err(block_truncated());
        };
        let &[l0, l1, l2, l3, count, db, tb, reserved] = h;
        let last = u32::from_le_bytes([l0, l1, l2, l3]);
        let count = usize::from(count) + 1;
        if db > 32 || tb > 32 || reserved != 0 {
            return Err(corrupt("bad posting block header"));
        }
        let size = BLOCK_HEADER_LEN + packed_len(count, db) + packed_len(count, tb);
        if at + size > self.data.len() {
            return Err(block_truncated());
        }
        Ok((last, count, db, tb, size))
    }

    /// Decodes the block at `pos`. Returns false at the end of the list.
    fn load_block(&mut self) -> Result<bool> {
        self.docs.clear();
        self.tfs.clear();
        self.idx = 0;
        if self.pos >= self.data.len() {
            return Ok(false);
        }
        let (last, count, db, tb, size) = self.header()?;
        if let Err(e) = self.decode_block(last, count, db, tb, size) {
            self.docs.clear();
            self.tfs.clear();
            return Err(e);
        }
        self.prev = i64::from(last);
        self.pos += size;
        Ok(true)
    }

    /// Decodes the body of a block whose header was validated by
    /// [`Self::header`] into `docs` and `tfs`, reusing both buffers: the
    /// doc deltas are unpacked straight into `docs` and prefix-summed in
    /// place, so decoding a block allocates nothing.
    fn decode_block(&mut self, last: u32, count: usize, db: u8, tb: u8, size: usize) -> Result<()> {
        let body = self
            .data
            .get(self.pos + BLOCK_HEADER_LEN..self.pos + size)
            .ok_or_else(block_truncated)?;
        let (doc_bytes, tf_bytes) = body
            .split_at_checked(packed_len(count, db))
            .ok_or_else(block_truncated)?;
        unpack_bits(doc_bytes, count, db, &mut self.docs);
        unpack_bits(tf_bytes, count, tb, &mut self.tfs);
        let mut d = self.prev;
        for doc in &mut self.docs {
            let delta = *doc;
            if delta == 0 {
                return Err(corrupt("zero doc delta"));
            }
            d += i64::from(delta);
            *doc = u32::try_from(d).map_err(|_| corrupt("doc past u32"))?;
        }
        for tf in &mut self.tfs {
            *tf = tf
                .checked_add(1)
                .ok_or_else(|| corrupt("term frequency overflow"))?;
        }
        if self.docs.last().copied() != Some(last) {
            return Err(corrupt("posting block last_doc mismatch"));
        }
        Ok(())
    }

    /// The posting under the cursor, if any.
    #[inline]
    fn current(&self) -> Option<(PassageOrd, u32)> {
        let (&doc, &tf) = self.docs.get(self.idx).zip(self.tfs.get(self.idx))?;
        Some((PassageOrd::new(doc), tf))
    }

    /// The next posting.
    ///
    /// # Errors
    ///
    /// `corrupt` when the next posting block is malformed.
    pub fn next_posting(&mut self) -> Result<Option<(PassageOrd, u32)>> {
        if self.idx >= self.docs.len() && !self.load_block()? {
            return Ok(None);
        }
        let Some(p) = self.current() else {
            return Ok(None);
        };
        self.idx += 1;
        self.remaining = self.remaining.saturating_sub(1);
        Ok(Some(p))
    }

    /// Moves to the first remaining posting with `PassageOrd ≥ target` and
    /// returns it without consuming it (the next [`Self::next_posting`]
    /// returns it again); postings before it are consumed. Blocks whose
    /// `last_doc < target` are skipped without decoding.
    ///
    /// # Errors
    ///
    /// `corrupt` when a posting block is malformed.
    pub fn advance_to(&mut self, target: PassageOrd) -> Result<Option<(PassageOrd, u32)>> {
        let t = target.get();
        loop {
            if let (true, Some(&last)) = (self.idx < self.docs.len(), self.docs.last()) {
                if last >= t {
                    let rest = self.docs.get(self.idx..).unwrap_or_default();
                    self.idx += rest.partition_point(|&d| d < t);
                    return Ok(self.current());
                }
                self.idx = self.docs.len();
            }
            if self.pos >= self.data.len() {
                return Ok(None);
            }
            let (last, _, _, _, size) = self.header()?;
            if last < t {
                self.prev = i64::from(last);
                self.pos += size;
                self.docs.clear();
                self.tfs.clear();
                self.idx = 0;
                continue;
            }
            self.load_block()?;
        }
    }
}

impl Iterator for PostingsCursor<'_> {
    type Item = Result<(PassageOrd, u32)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_posting().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn toks(s: &str) -> Vec<Vec<u8>> {
        s.split_whitespace()
            .map(|t| t.as_bytes().to_vec())
            .collect()
    }

    #[test]
    fn small_round_trip_and_block_layout() {
        let passages = vec![toks("a b a"), toks(""), toks("b c"), toks("a")];
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f.clone()).unwrap();
        assert_eq!(l.docs(), 4);
        assert_eq!(l.term_count(), 3);
        assert_eq!(l.total_len(), 6);
        assert_eq!(l.doc_len(PassageOrd::new(0)), Some(3));
        assert_eq!(l.doc_len(PassageOrd::new(1)), Some(0));
        let a = l.lookup_term(b"a").unwrap().unwrap();
        assert_eq!(a.df, 2);
        assert_eq!(
            l.read_postings(&a).unwrap(),
            vec![(PassageOrd::new(0), 2), (PassageOrd::new(3), 1)]
        );
        let r = NrmxReader::open(f).unwrap();
        let post = r.section("post").unwrap();
        let blk = &post[a.post_off as usize..(a.post_off + u64::from(a.post_len)) as usize];
        assert_eq!(blk, &[3, 0, 0, 0, 1, 2, 1, 0, 0b1101, 0b01]);
        let c = l.lookup_term(b"c").unwrap().unwrap();
        let blk = &post[c.post_off as usize..(c.post_off + u64::from(c.post_len)) as usize];
        assert_eq!(blk, &[2, 0, 0, 0, 0, 2, 0, 0, 3]);
        assert!(l.lookup_term(b"d").unwrap().is_none());
        assert!(l.lookup_term(b"").unwrap().is_none());
    }

    /// A lazy lexical read (`post` range-read) visits exactly the postings
    /// of the whole-file read, fetches only the term's posting list, and
    /// rejects a missing or damaged posting list as `corrupt`.
    #[test]
    fn lazy_postings_equal_whole_file_postings() {
        use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
        let p_count = 700usize;
        let terms: Vec<String> = (0..150).map(|k| format!("t{k:03}")).collect();
        let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
            .map(|p| {
                terms
                    .iter()
                    .enumerate()
                    .filter(|(k, _)| p % (k % 9 + 1) == 0)
                    .flat_map(|(k, t)| std::iter::repeat_n(t.as_bytes().to_vec(), 1 + (p + k) % 3))
                    .collect()
            })
            .collect();
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let whole = LexicalSidecar::open(f.clone()).unwrap();
        let lazy = LazyLexicalSidecar::from_sections(&lazy_sections(&f)).unwrap();
        let resident = LazyLexicalSidecar::open(f.clone()).unwrap();
        assert!(lazy.resident_bytes() < to_u64(f.len()));
        assert_eq!(lazy.docs(), whole.docs());
        let collect = |l: &LexicalSidecar, info: &TermInfo, g: &RoaringBitmap| {
            let mut v = Vec::new();
            l.for_each_eligible_posting(info, g, |p, tf| {
                v.push((p, tf));
                Ok(())
            })
            .unwrap();
            v
        };
        for (k, t) in terms.iter().enumerate() {
            let info = whole.lookup_term(t.as_bytes()).unwrap().unwrap();
            assert_eq!(lazy.lookup_term(t.as_bytes()).unwrap(), Some(info));
            let g: RoaringBitmap = (0..p_count as u32)
                .filter(|p| !(p + k as u32).is_multiple_of(4))
                .collect();
            let want = collect(&whole, &info, &g);
            let r = lazy.posting_fetch_range(&info).unwrap().unwrap();
            assert_eq!(r.end - r.start, u64::from(info.post_len));
            let fetched = fetch(&f, vec![r.clone()]);
            let mut got = Vec::new();
            lazy.for_each_eligible_posting(&info, &g, &fetched, |p, tf| {
                got.push((p, tf));
                Ok(())
            })
            .unwrap();
            assert_eq!(got, want, "{t}");
            assert_eq!(resident.posting_fetch_range(&info).unwrap(), None);
            let mut res = Vec::new();
            resident
                .for_each_eligible_posting(&info, &g, &FetchedRanges::new(), |p, tf| {
                    res.push((p, tf));
                    Ok(())
                })
                .unwrap();
            assert_eq!(res, want);
            for i in 0..p_count as u32 {
                assert_eq!(
                    lazy.doc_len(PassageOrd::new(i), &PageSet::new()).unwrap(),
                    whole.doc_len(PassageOrd::new(i))
                );
            }
            assert_unfetched(|| {
                lazy.for_each_eligible_posting(&info, &g, &FetchedRanges::new(), |_, _| Ok(()))
            });
            let mut b = f[r.start as usize..r.end as usize].to_vec();
            b[7] = 1;
            let bad = FetchedRanges::from_pieces(vec![(r, Bytes::from(b))]).unwrap();
            let err = lazy
                .for_each_eligible_posting(&info, &g, &bad, |_, _| Ok(()))
                .unwrap_err();
            assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        }
        assert_eq!(lazy.lookup_term(b"absent").unwrap(), None);
    }

    #[test]
    fn many_terms_and_long_lists() {
        let p_count = 1000usize;
        let terms: Vec<String> = (0..300)
            .map(|k| format!("term{:04}x", k * 7 % 300))
            .collect();
        let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
            .map(|p| {
                let mut v = Vec::new();
                for (k, t) in terms.iter().enumerate() {
                    if p % (k % 7 + 1) == 0 {
                        let tf = if k % 2 == 0 { 1 + p % 3 } else { 1 };
                        for _ in 0..tf {
                            v.push(t.as_bytes().to_vec());
                        }
                    }
                }
                v
            })
            .collect();
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f.clone()).unwrap();
        assert_eq!(l.term_count(), 300);
        let all = l.terms().unwrap();
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
        for (k, t) in terms.iter().enumerate() {
            let info = l.lookup_term(t.as_bytes()).unwrap().unwrap();
            let want: Vec<(PassageOrd, u32)> = (0..p_count)
                .filter(|p| p % (k % 7 + 1) == 0)
                .map(|p| {
                    let tf = if k % 2 == 0 { 1 + p % 3 } else { 1 };
                    (PassageOrd::new(p as u32), tf as u32)
                })
                .collect();
            assert!(want.len() > POSTING_BLOCK);
            assert_eq!(info.df as usize, want.len());
            assert_eq!(l.read_postings(&info).unwrap(), want, "{t}");
            let mut c = l.postings(&info).unwrap();
            for target in [0u32, 1, 127, 128, 129, 500, 777, 998, 999] {
                let expect = want.iter().find(|x| x.0.get() >= target).copied();
                assert_eq!(c.advance_to(PassageOrd::new(target)).unwrap(), expect);
            }
            assert_eq!(c.advance_to(PassageOrd::new(1000)).unwrap(), None);
        }
        assert!(l.lookup_term(b"term").unwrap().is_none());
        assert!(l.lookup_term(b"term0000").unwrap().is_none());
        assert!(l.lookup_term(b"zzz").unwrap().is_none());
        let shuffled: Vec<Vec<Vec<u8>>> = passages
            .iter()
            .map(|v| {
                let mut v = v.clone();
                v.reverse();
                v
            })
            .collect();
        let g = build_lexical(ContainerParams::default(), &shuffled).unwrap();
        assert_eq!(sha256(&f), sha256(&g));
    }

    #[test]
    fn advance_skips_blocks_without_decoding() {
        let passages: Vec<Vec<Vec<u8>>> = (0..1000).map(|_| toks("x")).collect();
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        let info = l.lookup_term(b"x").unwrap().unwrap();
        let mut c = l.postings(&info).unwrap();
        assert_eq!(
            c.advance_to(PassageOrd::new(900)).unwrap(),
            Some((PassageOrd::new(900), 1))
        );
        assert_eq!(c.docs.first().copied(), Some(896));
        assert_eq!(
            c.advance_to(PassageOrd::new(10)).unwrap(),
            Some((PassageOrd::new(900), 1))
        );
        assert_eq!(c.next_posting().unwrap(), Some((PassageOrd::new(900), 1)));
        assert_eq!(c.next_posting().unwrap(), Some((PassageOrd::new(901), 1)));
        assert_eq!(c.count(), 98);
    }

    #[test]
    fn long_tokens_are_discarded() {
        let long = vec![b'a'; 256];
        let ok = vec![b'b'; 255];
        let passages = vec![vec![long.clone(), ok.clone(), b"c".to_vec()]];
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        assert_eq!(l.term_count(), 2);
        assert_eq!(l.doc_len(PassageOrd::new(0)), Some(2));
        assert!(l.lookup_term(&long).unwrap().is_none());
        assert_eq!(l.lookup_term(&ok).unwrap().unwrap().df, 1);
    }

    #[test]
    fn bm25_matches_spec_vectors() {
        let stats = Bm25Stats {
            docs: 1_000_000,
            total_len: 80_000_000,
            df: 1000,
        };
        assert_eq!(
            bm25_term_score(stats, Bm25Params::default(), 3, 120).unwrap(),
            42_107_205_675
        );
        let passages = vec![toks("q q z"), toks("z")];
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        let info = l.lookup_term(b"z").unwrap().unwrap();
        let st = Bm25Stats {
            docs: 2,
            total_len: 4,
            df: 2,
        };
        let s = l.score_term(&info, st, Bm25Params::default()).unwrap();
        assert_eq!(s.len(), 2);
        assert_eq!(
            s[0].1,
            bm25_term_score(st, Bm25Params::default(), 1, 3).unwrap()
        );
        assert!(s[1].1 > s[0].1);
    }

    #[test]
    fn empty_field() {
        let f = build_lexical::<Vec<u8>>(ContainerParams::default(), &[]).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        assert!(l.lookup_term(b"a").unwrap().is_none());
    }

    fn eligible_pairs(
        l: &LexicalSidecar,
        info: &TermInfo,
        g: &RoaringBitmap,
    ) -> Vec<(PassageOrd, u32)> {
        let mut out = Vec::new();
        l.for_each_eligible_posting(info, g, |p, tf| {
            out.push((p, tf));
            Ok(())
        })
        .unwrap();
        out
    }

    #[test]
    fn eligible_postings_match_filtered_read() {
        let p_count = 2000u32;
        let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
            .map(|p| {
                let mut v = toks("d");
                if p % 97 == 5 {
                    v.extend(toks("s s"));
                }
                if p % 3 == 0 {
                    for _ in 0..(1 + p % 4) {
                        v.extend(toks("m"));
                    }
                }
                if p == 1999 {
                    v.extend(toks("o"));
                }
                v
            })
            .collect();
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        let mut sets: Vec<RoaringBitmap> = vec![
            RoaringBitmap::new(),
            (0..p_count).collect(),
            (0..p_count).filter(|p| p % 2 == 1).collect(),
            (0..p_count).filter(|p| p % 500 == 7).collect(),
            [0u32, 127, 128, 129, 255, 256, 1999, 5000, u32::MAX]
                .into_iter()
                .collect(),
            (1500..1600).collect(),
            (p_count..p_count + 100).collect(),
        ];
        let mut s = 99u64;
        for density in [1u64, 10, 200] {
            let mut g = RoaringBitmap::new();
            for p in 0..p_count {
                s = s
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                if (s >> 33) % 1000 < density {
                    g.insert(p);
                }
            }
            sets.push(g);
        }
        for term in [&b"d"[..], b"s", b"m", b"o"] {
            let info = l.lookup_term(term).unwrap().unwrap();
            let all = l.read_postings(&info).unwrap();
            for g in &sets {
                let want: Vec<(PassageOrd, u32)> = all
                    .iter()
                    .copied()
                    .filter(|(p, _)| g.contains(p.get()))
                    .collect();
                assert_eq!(eligible_pairs(&l, &info, g), want);
            }
        }
        let info = l.lookup_term(b"d").unwrap().unwrap();
        let mut seen = 0;
        let r = l.for_each_eligible_posting(&info, &sets[1], |_, _| {
            seen += 1;
            if seen == 3 {
                Err(corrupt("stop"))
            } else {
                Ok(())
            }
        });
        assert!(r.is_err());
        assert_eq!(seen, 3);
    }

    #[test]
    fn term_scorer_is_bit_identical() {
        let params = [
            Bm25Params::default(),
            Bm25Params {
                k1_milli: 0,
                b_milli: 0,
            },
            Bm25Params {
                k1_milli: 10_000,
                b_milli: 1000,
            },
        ];
        let mut s = 7u64;
        let mut next = || {
            s = s
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            s >> 33
        };
        for i in 0..300 {
            let docs = next() % 1_000_000 + 1;
            let stats = Bm25Stats {
                docs,
                total_len: if i % 6 == 0 {
                    0
                } else {
                    docs * (next() % 300 + 1)
                },
                df: next() % docs + 1,
            };
            let p = params[i % 3];
            let scorer = Bm25TermScorer::new(stats, p).unwrap();
            assert_eq!(scorer.idf_q(), bm25_idf(stats).unwrap());
            for _ in 0..10 {
                let tf = u32::try_from(next() % 20 + 1).unwrap();
                let dl = u32::try_from(next() % 2000).unwrap();
                assert_eq!(
                    scorer.score(tf, dl).ok(),
                    bm25_term_score(stats, p, tf, dl).ok()
                );
            }
        }
        let stats = Bm25Stats {
            docs: 1_000_000,
            total_len: 80_000_000,
            df: 1000,
        };
        let scorer = Bm25TermScorer::new(stats, Bm25Params::default()).unwrap();
        assert_eq!(scorer.score(3, 120).unwrap(), 42_107_205_675);
        assert!(Bm25TermScorer::new(
            Bm25Stats {
                docs: 1,
                total_len: 1,
                df: 2
            },
            Bm25Params::default()
        )
        .is_err());
    }

    #[test]
    fn a_failed_block_decode_is_not_left_half_loaded() {
        let passages: Vec<Vec<Vec<u8>>> = (0..300).map(|_| toks("t")).collect();
        let f = build_lexical(ContainerParams::default(), &passages).unwrap();
        let l = LexicalSidecar::open(f).unwrap();
        let info = l.lookup_term(b"t").unwrap().unwrap();
        let start = info.post_off as usize;
        let mut post = l.post[start..start + info.post_len as usize].to_vec();
        post[0] ^= 1;
        let mut c = PostingsCursor {
            data: &post,
            pos: 0,
            prev: -1,
            docs: Vec::new(),
            tfs: Vec::new(),
            idx: 0,
            remaining: info.df,
        };
        assert!(c.next_posting().is_err());
        assert!(c.docs.is_empty() && c.tfs.is_empty());
        assert!(c.next_posting().is_err());
    }

    fn many_passages() -> (Vec<u8>, Vec<String>, usize) {
        let p_count = 2 * U32_PAGE_ENTRIES + 777;
        let terms: Vec<String> = (0..40).map(|k| format!("w{k:02}")).collect();
        let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
            .map(|p| {
                terms
                    .iter()
                    .enumerate()
                    .filter(|(k, _)| p % (k * 37 % 101 + 1) == 0)
                    .flat_map(|(k, t)| std::iter::repeat_n(t.as_bytes().to_vec(), 1 + (p + k) % 4))
                    .chain(std::iter::repeat_n(b"pad".to_vec(), p % 13))
                    .collect()
            })
            .collect();
        (
            build_lexical(ContainerParams::default(), &passages).unwrap(),
            terms,
            p_count,
        )
    }

    fn paged_lexical(f: &[u8], chunk: u64) -> LazyLexicalSidecar {
        use crate::lazy::testing::{paged_lazy_sections, stream_open};
        stream_open(
            f,
            LazyLexicalSidecar::opener(&paged_lazy_sections(f)).unwrap(),
            chunk,
        )
        .unwrap()
    }

    #[test]
    fn paged_doc_lengths_score_exactly_like_the_whole_file() {
        use crate::lazy::testing::fetch;
        let (f, terms, p_count) = many_passages();
        let whole = LexicalSidecar::open(f.clone()).unwrap();
        let stats = Bm25Stats {
            docs: u64::from(whole.docs()),
            total_len: whole.total_len(),
            df: 1,
        };
        let params = Bm25Params::default();
        for chunk in [1, 20_000, u64::MAX] {
            let lazy = paged_lexical(&f, chunk);
            assert!(lazy.is_dlen_paged());
            let dlen_bytes = 4 * p_count as u64;
            assert!(
                lazy.resident_bytes() + dlen_bytes / 2
                    < LazyLexicalSidecar::open(f.clone())
                        .unwrap()
                        .resident_bytes()
            );
            assert!(lazy
                .doc_len_pages(&[], &RoaringBitmap::new(), &FetchedRanges::new())
                .is_empty());
            for (k, t) in terms.iter().enumerate() {
                let Some(info) = whole.lookup_term(t.as_bytes()).unwrap() else {
                    continue;
                };
                let st = Bm25Stats {
                    df: u64::from(info.df),
                    ..stats
                };
                let eligible: RoaringBitmap = (0..p_count as u32)
                    .filter(|p| !(p + k as u32).is_multiple_of(5))
                    .collect();
                let want: Vec<(PassageOrd, u64)> = whole
                    .score_term(&info, st, params)
                    .unwrap()
                    .into_iter()
                    .filter(|(p, _)| eligible.contains(p.get()))
                    .collect();
                let post = lazy.posting_fetch_range(&info).unwrap().unwrap();
                let post = fetch(&f, vec![post]);
                let plan = lazy.doc_len_pages(&[info], &eligible, &post);
                let dlen = fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap());
                let pages = lazy.load_dlen_pages(&plan, &dlen).unwrap();
                let scorer = Bm25TermScorer::new(st, params).unwrap();
                let mut got = Vec::new();
                lazy.for_each_eligible_posting(&info, &eligible, &post, |p, tf| {
                    let dl = lazy.doc_len(p, &pages)?.unwrap();
                    got.push((p, scorer.score(tf, dl)?));
                    Ok(())
                })
                .unwrap();
                assert_eq!(got, want, "{t}");
            }
            for p in [0u32, 1, 4095, 4096, 8191, 8192, p_count as u32 - 1] {
                let p = PassageOrd::new(p);
                let mut plan = PagePlan::new();
                lazy.dlen.plan_index(&mut plan, p.index());
                let pages = lazy
                    .load_dlen_pages(&plan, &fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap()))
                    .unwrap();
                assert_eq!(lazy.doc_len(p, &pages).unwrap(), whole.doc_len(p));
            }
            assert_eq!(
                lazy.doc_len(PassageOrd::new(p_count as u32), &PageSet::new())
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn damaged_doc_length_pages_are_corrupt() {
        use crate::lazy::testing::fetch;
        let (f, _, _) = many_passages();
        let lazy = paged_lexical(&f, u64::MAX);
        let mut plan = PagePlan::new();
        lazy.dlen.plan_index(&mut plan, 5000);
        let range = lazy.dlen_fetch_ranges(&plan).unwrap()[0].clone();
        let mut b = f[range.start as usize..range.end as usize].to_vec();
        b[44] ^= 0x01;
        let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
        let err = lazy.load_dlen_pages(&plan, &bad).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        let err = lazy
            .doc_len(PassageOrd::new(5000), &PageSet::new())
            .unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        let pages = lazy
            .load_dlen_pages(&plan, &fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap()))
            .unwrap();
        assert!(lazy.doc_len(PassageOrd::new(10), &pages).is_err());

        let layout = crate::container::NrmxLayout::parse(&f).unwrap();
        let mut g = f.clone();
        g[layout.section_range("dlen").unwrap().start as usize + 4 * 6000] ^= 0x02;
        let sections = crate::lazy::testing::paged_lazy_sections(&g);
        let err = crate::lazy::testing::stream_open(
            &g,
            LazyLexicalSidecar::opener(&sections).unwrap(),
            20_000,
        )
        .unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        assert!(
            LazyLexicalSidecar::from_sections(&crate::lazy::testing::paged_lazy_sections(&f))
                .is_err()
        );
    }
}
