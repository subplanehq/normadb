//! Paged and searched sections: large sections of a lazily opened sidecar
//! that stay in the file. The file format is unchanged, and opening reads
//! none of their bytes.
//!
//! A column read by position is cut into fixed pages: a read names the
//! file ranges of the pages it needs, the caller fetches them, and entries
//! are read from the [`FetchedRanges`]. A sorted section read by key
//! is binary searched in place ([`Search`]): each step reads one key, from
//! the resident bytes or from ranges the caller already fetched, and when
//! a key is not there yet the search asks for the granule-aligned file
//! range that holds it. Every fetched byte was verified by the caller.

use std::collections::BTreeSet;
use std::ops::Range;

use normadb_types::Result;

use crate::lazy::{coalesce_ranges, not_fetched, FetchedRanges, NrmxSections, Section};
use crate::le::{check_sorted, corrupt, element_count_len, rd_u64, to_u64, u64_at};

/// Entries per page of a paged column.
pub(crate) const PAGE_ENTRIES: usize = 4096;

/// Where a lazy read by key stands: its result, or the file ranges it
/// needs fetched before it can go on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Search<T> {
    /// The read is complete.
    Done(T),
    /// Fetch these ranges, verified, add them to the ranges already
    /// fetched ([`FetchedRanges::merge`]), and run the read again.
    Fetch(Vec<Range<u64>>),
}

impl<T> Search<T> {
    /// The result mapped by `f`; the ranges to fetch unchanged.
    #[must_use]
    pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> Search<U> {
        match self {
            Self::Done(t) => Search::Done(f(t)),
            Self::Fetch(r) => Search::Fetch(r),
        }
    }

    /// The result of a read over resident sections, which never fetches.
    ///
    /// # Errors
    ///
    /// `corrupt` when the read needs ranges fetched first.
    pub fn done(self) -> Result<T> {
        match self {
            Self::Done(t) => Ok(t),
            Self::Fetch(r) => Err(corrupt(format!("ranges {r:?} are not in memory"))),
        }
    }
}

/// One step of a key search: reads keys of a section from its resident
/// bytes or the ranges already fetched, and collects the granule-aligned
/// file ranges of those it cannot read yet.
pub(crate) struct Probe<'a> {
    known: &'a FetchedRanges,
    granule: u64,
    fetch: Vec<Range<u64>>,
}

impl<'a> Probe<'a> {
    pub(crate) fn new(known: &'a FetchedRanges, granule: u64) -> Self {
        Self {
            known,
            granule: granule.max(1),
            fetch: Vec::new(),
        }
    }

    /// Bytes `r` of `section`; `None` when they are not fetched yet, in
    /// which case the file range holding them, widened to whole granules
    /// within the section, is queued for fetching.
    pub(crate) fn bytes<'s>(
        &mut self,
        section: &'s Section,
        r: Range<usize>,
    ) -> Result<Option<&'s [u8]>>
    where
        'a: 's,
    {
        let known: &'a FetchedRanges = self.known;
        match section {
            Section::Resident(b) => b
                .get(r)
                .map(Some)
                .ok_or_else(|| corrupt("section range out of bounds")),
            Section::Remote { offset, len } => {
                let Some(fr) = section.fetch_range(r)? else {
                    return Ok(None);
                };
                if let Some(b) = known.get(fr.clone()) {
                    return Ok(Some(b));
                }
                let g = self.granule;
                let end = offset.saturating_add(to_u64(*len));
                let start = (fr.start / g).saturating_mul(g).max(*offset);
                let stop = fr.end.div_ceil(g).saturating_mul(g).min(end);
                self.fetch.push(start..stop);
                Ok(None)
            }
        }
    }

    /// The number of `i` in `0..n` for which `pred` holds, `pred` being
    /// true then false; `None` when a step needs a key not fetched yet.
    pub(crate) fn partition(
        &mut self,
        n: usize,
        mut pred: impl FnMut(&mut Self, usize) -> Result<Option<bool>>,
    ) -> Result<Option<usize>> {
        let (mut lo, mut hi) = (0usize, n);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match pred(self, mid)? {
                Some(true) => lo = mid + 1,
                Some(false) => hi = mid,
                None => return Ok(None),
            }
        }
        Ok(Some(lo))
    }

    /// `done`, unless some key was missing: then the ranges to fetch.
    pub(crate) fn finish<T>(self, done: T) -> Search<T> {
        if self.fetch.is_empty() {
            Search::Done(done)
        } else {
            Search::Fetch(coalesce_ranges(self.fetch, 0))
        }
    }
}

/// A column of `W`-byte entries read by position, whole pages at a time
/// when it stays in the file.
#[derive(Clone, Debug)]
pub(crate) struct PagedColumn<const W: usize> {
    section: Section,
    count: usize,
}

impl<const W: usize> PagedColumn<W> {
    pub(crate) fn new(s: &NrmxSections, name: &str) -> Result<Self> {
        let section = s.section(name)?;
        let count = element_count_len(section.len(), W, name)?;
        Ok(Self { section, count })
    }

    #[inline]
    pub(crate) fn section(&self) -> &Section {
        &self.section
    }

    #[inline]
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    #[inline]
    pub(crate) fn is_resident(&self) -> bool {
        matches!(self.section, Section::Resident(_))
    }

    /// The file ranges of the pages holding the entries at `positions`, one
    /// per page, ascending; positions past the end need none, and neither
    /// does a resident column.
    pub(crate) fn page_ranges(
        &self,
        positions: impl IntoIterator<Item = usize>,
    ) -> Vec<Range<u64>> {
        let Section::Remote { offset, len } = self.section else {
            return Vec::new();
        };
        let mut pages = BTreeSet::new();
        pages.extend(
            positions
                .into_iter()
                .filter(|&i| i < self.count)
                .map(|i| i / PAGE_ENTRIES),
        );
        let at = |entry: usize| offset.saturating_add(to_u64((entry * W).min(len)));
        pages
            .into_iter()
            .map(|p| at(p * PAGE_ENTRIES)..at((p + 1) * PAGE_ENTRIES))
            .collect()
    }

    /// The entry at `i`, from the resident bytes or `fetched`; `None` past
    /// the end.
    #[inline]
    pub(crate) fn get(&self, i: usize, fetched: &FetchedRanges) -> Result<Option<[u8; W]>> {
        if i >= self.count {
            return Ok(None);
        }
        let r = i * W..i * W + W;
        let entry = match &self.section {
            Section::Resident(b) => b.get(r),
            Section::Remote { offset, .. } => {
                let start = offset.saturating_add(to_u64(r.start));
                let fr = start..start.saturating_add(to_u64(W));
                Some(fetched.get(fr.clone()).ok_or_else(|| not_fetched(&fr))?)
            }
        };
        entry
            .and_then(<[u8]>::first_chunk::<W>)
            .map(|a| Some(*a))
            .ok_or_else(|| corrupt("paged column shorter than its count"))
    }
}

impl PagedColumn<8> {
    /// The column `name` of `s`, checked whole when resident.
    pub(crate) fn ascending(s: &NrmxSections, name: &str) -> Result<Self> {
        let column = Self::new(s, name)?;
        if let Section::Resident(b) = &column.section {
            check_sorted(column.count, true, |i| u64_at(b, i), name)?;
        }
        Ok(column)
    }

    fn key(&self, probe: &mut Probe<'_>, i: usize) -> Result<Option<u64>> {
        Ok(probe
            .bytes(&self.section, i * 8..i * 8 + 8)?
            .map(|b| rd_u64(b, 0)))
    }

    /// The position of every key of `keys` in the column, `None` when
    /// absent, searched in the resident bytes or `known`.
    pub(crate) fn find_all(
        &self,
        keys: impl IntoIterator<Item = u64>,
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<Vec<Option<usize>>>> {
        let mut probe = Probe::new(known, granule);
        let mut out = Vec::new();
        for k in keys {
            let at = probe.partition(self.count, |p, i| Ok(self.key(p, i)?.map(|x| x <= k)))?;
            let found = match at.and_then(|c| c.checked_sub(1)) {
                Some(i) => self.key(&mut probe, i)?.filter(|&x| x == k).map(|_| i),
                None => None,
            };
            out.push(found);
        }
        Ok(probe.finish(out))
    }
}
