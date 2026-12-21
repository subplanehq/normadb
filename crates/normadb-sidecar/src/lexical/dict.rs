use bytes::Bytes;
use normadb_types::{PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::le::{
    check_sorted, corrupt, element_count, expect_len_of, partition_point, rd_u32, rd_u64, to_u32,
    to_u64, u64_at, u64_to_usize, ux,
};

use super::cursor::PostingsCursor;
use super::types::{TermInfo, MAX_TERM_BYTES, TERM_BLOCK};

#[cold]
#[inline(never)]
fn tdir_truncated() -> normadb_types::NormaError {
    corrupt("tdir truncated")
}

/// Phrase matching on a lexical sidecar written without positions.
#[cold]
#[inline(never)]
pub(super) fn no_positions() -> normadb_types::NormaError {
    corrupt("the lexical sidecar stores no token positions")
}

#[cold]
#[inline(never)]
pub(super) fn block_truncated() -> normadb_types::NormaError {
    corrupt("posting block truncated")
}

pub(super) struct DirEntry<'a> {
    pub(super) shared: usize,
    pub(super) suffix: &'a [u8],
    pub(super) info: TermInfo,
    pub(super) next: usize,
}

/// The dictionary of a lexical sidecar: `meta`, `tidx` and `tdir`,
/// validated. Shared by [`LexicalSidecar`](crate::lexical::LexicalSidecar) (whole file) and
/// [`LazyLexicalSidecar`](crate::lexical::LazyLexicalSidecar) (`post` range-read, `dlen` paged).
#[derive(Clone, Debug)]
pub(super) struct LexicalDict {
    pub(super) docs: u32,
    pub(super) terms: u32,
    pub(super) total_len: u64,
    pub(super) tidx: Bytes,
    pub(super) tdir: Bytes,
}

pub(super) fn dlen_sum(dlen: &[u8]) -> u64 {
    dlen.chunks_exact(4).map(|c| u64::from(rd_u32(c, 0))).sum()
}

#[cold]
#[inline(never)]
pub(super) fn dlen_mismatch() -> normadb_types::NormaError {
    corrupt("lexical total_len does not match dlen")
}

impl LexicalDict {
    /// Validates `meta`, `tidx` and `tdir` (with a walk of the dictionary)
    /// against a `dlen` section of `dlen_len` bytes and a `post` section of
    /// `post_len` bytes.
    pub(super) fn validate(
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
            let e = s.entry(pos, 0)?;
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

    /// The dictionary entry at byte `pos` of `tdir`, the term numbered
    /// `ordinal` in dictionary order. Every read is checked, so an offset
    /// from a damaged index cannot panic or overflow.
    #[inline]
    pub(super) fn entry(&self, pos: usize, ordinal: u32) -> Result<DirEntry<'_>> {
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
                ordinal,
            },
            next: end + 16,
        })
    }

    pub(super) fn lookup_term(&self, term: &[u8]) -> Result<Option<TermInfo>> {
        if term.len() > MAX_TERM_BYTES || self.terms == 0 {
            return Ok(None);
        }
        let blocks = self.tidx.len() / 8;
        let mut err = None;
        let n = partition_point(blocks, |b| {
            let pos = usize::try_from(u64_at(&self.tidx, b)).unwrap_or(usize::MAX);
            match self.entry(pos, 0) {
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
        for k in 0..count {
            let e = self.entry(pos, to_u32(block * TERM_BLOCK + k, "term ordinal")?)?;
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
pub(super) fn posting_bounds(info: &TermInfo, post_len: usize) -> Result<std::ops::Range<usize>> {
    let start = u64_to_usize(info.post_off)?;
    let end = start
        .checked_add(ux(info.post_len))
        .filter(|&e| e <= post_len)
        .ok_or_else(|| corrupt("posting list out of bounds"))?;
    Ok(start..end)
}

/// Calls `f(passage, tf)` for every posting of `cursor` whose passage is in
/// `eligible` (see [`LexicalSidecar::for_each_eligible_posting`](crate::lexical::LexicalSidecar::for_each_eligible_posting)).
pub(super) fn for_each_eligible(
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
