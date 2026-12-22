//! Paged and searched sections: large sections of a lazily opened sidecar
//! that stay in the file. The file format is unchanged, and opening reads
//! none of their bytes.
//!
//! A column read by position is cut into fixed pages: a read plans the
//! pages it needs ([`PagePlan`]), the caller fetches their file ranges,
//! and a [`PageSet`] holds the fetched pages. A sorted section read by key
//! is binary searched in place ([`Search`]): each step reads one key, from
//! the resident bytes or from ranges the caller already fetched, and when
//! a key is not there yet the search asks for the granule-aligned file
//! range that holds it. Every fetched byte was verified by the caller.

use std::collections::BTreeSet;
use std::ops::Range;

use bytes::Bytes;
use normadb_types::Result;

use crate::lazy::{coalesce_ranges, FetchedRanges, NrmxSections, Section};
use crate::le::{check_sorted, corrupt, element_count_len, rd_u32, rd_u64, to_u64, u64_at};

/// Entries per page of a paged `u64` column (32 KiB pages).
pub const U64_PAGE_ENTRIES: usize = 4096;

/// Entries per page of a paged `u32` column (16 KiB pages).
pub const U32_PAGE_ENTRIES: usize = 4096;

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
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Search<U> {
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

/// The pages of one paged section a lookup needs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PagePlan {
    pages: BTreeSet<usize>,
}

impl PagePlan {
    /// No pages.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            pages: BTreeSet::new(),
        }
    }

    /// True when no page is needed.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// The number of pages.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// The page indices, ascending.
    pub fn pages(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.pages.iter().copied()
    }

    #[inline]
    pub(crate) fn insert(&mut self, page: usize) {
        self.pages.insert(page);
    }
}

/// Fetched pages of one paged section.
#[derive(Clone, Debug, Default)]
pub struct PageSet {
    section: Option<u64>,
    pages: Vec<(usize, Bytes)>,
}

impl PageSet {
    /// No pages.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            section: None,
            pages: Vec::new(),
        }
    }

    /// The number of pages held.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// True when no page is held.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// The bytes held.
    #[must_use]
    pub fn byte_len(&self) -> u64 {
        self.pages.iter().map(|(_, b)| to_u64(b.len())).sum()
    }

    fn get(&self, section: u64, page: usize) -> Option<&[u8]> {
        if self.section != Some(section) {
            return None;
        }
        let i = self.pages.binary_search_by_key(&page, |(p, _)| *p).ok()?;
        self.pages.get(i).map(|(_, b)| &b[..])
    }
}

#[cold]
#[inline(never)]
fn page_not_loaded(name: &str, page: usize) -> normadb_types::NormaError {
    corrupt(format!(
        "internal planning error: page {page} of section `{name}` was not loaded \
         (the page plan and the lookup disagree)"
    ))
}

/// A section read by position in fixed-size pages.
#[derive(Clone, Debug)]
pub(crate) struct PagedSection {
    name: &'static str,
    section: Section,
    page_len: usize,
}

impl PagedSection {
    pub(crate) fn new(s: &NrmxSections, name: &'static str, page_len: usize) -> Result<Self> {
        Ok(Self {
            name,
            section: s.section(name)?,
            page_len: page_len.max(1),
        })
    }

    #[inline]
    pub(crate) fn section(&self) -> &Section {
        &self.section
    }

    #[inline]
    pub(crate) fn is_resident(&self) -> bool {
        matches!(self.section, Section::Resident(_))
    }

    #[inline]
    pub(crate) fn page_count(&self) -> usize {
        self.section.len().div_ceil(self.page_len)
    }

    fn bounds(&self, page: usize) -> Result<Range<usize>> {
        if page >= self.page_count() {
            return Err(corrupt(format!(
                "no page {page} in section `{}`",
                self.name
            )));
        }
        let s = page * self.page_len;
        Ok(s..s.saturating_add(self.page_len).min(self.section.len()))
    }

    fn file_range(&self, page: usize) -> Result<Option<Range<u64>>> {
        self.section.fetch_range(self.bounds(page)?)
    }

    pub(crate) fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        let mut out = Vec::with_capacity(if self.is_resident() { 0 } else { plan.len() });
        for p in plan.pages() {
            out.extend(self.file_range(p)?);
        }
        Ok(out)
    }

    pub(crate) fn load(
        &self,
        plan: &PagePlan,
        fetched: &FetchedRanges,
        check: impl Fn(&[u8]) -> Result<()>,
    ) -> Result<PageSet> {
        let mut pages = Vec::with_capacity(if self.is_resident() { 0 } else { plan.len() });
        for p in plan.pages() {
            let Some(fr) = self.file_range(p)? else {
                continue;
            };
            let bytes = fetched
                .get_bytes(fr)
                .ok_or_else(|| page_not_loaded(self.name, p))?;
            check(&bytes)?;
            pages.push((p, bytes));
        }
        Ok(PageSet {
            section: self.section.offset(),
            pages,
        })
    }

    pub(crate) fn page<'a>(&'a self, page: usize, pages: &'a PageSet) -> Result<&'a [u8]> {
        match &self.section {
            Section::Resident(b) => b
                .get(self.bounds(page)?)
                .ok_or_else(|| corrupt("page out of bounds")),
            Section::Remote { offset, .. } => pages
                .get(*offset, page)
                .ok_or_else(|| page_not_loaded(self.name, page)),
        }
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> u64 {
        self.section.resident_len()
    }
}

/// A strictly ascending `u64` column, read by position in pages or by key
/// through a [`Search`].
#[derive(Clone, Debug)]
pub(crate) struct PagedU64 {
    paged: PagedSection,
    count: usize,
}

impl PagedU64 {
    /// The column `name` of `s`, checked whole when resident.
    pub(crate) fn new(s: &NrmxSections, name: &'static str) -> Result<Self> {
        let paged = PagedSection::new(s, name, U64_PAGE_ENTRIES * 8)?;
        let count = element_count_len(paged.section.len(), 8, name)?;
        if let Section::Resident(b) = &paged.section {
            check_sorted(count, true, |i| u64_at(b, i), name)?;
        }
        Ok(Self { paged, count })
    }

    #[inline]
    pub(crate) fn count(&self) -> usize {
        self.count
    }

    #[inline]
    pub(crate) fn is_resident(&self) -> bool {
        self.paged.is_resident()
    }

    pub(crate) fn plan_index(&self, plan: &mut PagePlan, i: usize) {
        if i < self.count {
            plan.insert(i / U64_PAGE_ENTRIES);
        }
    }

    pub(crate) fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.paged.fetch_ranges(plan)
    }

    pub(crate) fn load(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        let name = self.paged.name;
        self.paged.load(plan, fetched, |page| {
            check_sorted(page.len() / 8, true, |i| u64_at(page, i), name)
        })
    }

    pub(crate) fn get(&self, i: usize, pages: &PageSet) -> Result<Option<u64>> {
        if i >= self.count {
            return Ok(None);
        }
        let page = self.paged.page(i / U64_PAGE_ENTRIES, pages)?;
        let j = (i % U64_PAGE_ENTRIES) * 8;
        page.get(j..)
            .and_then(<[u8]>::first_chunk::<8>)
            .map(|a| Some(u64::from_le_bytes(*a)))
            .ok_or_else(|| corrupt("paged column shorter than its count"))
    }

    fn key(&self, probe: &mut Probe<'_>, i: usize) -> Result<Option<u64>> {
        Ok(probe
            .bytes(&self.paged.section, i * 8..i * 8 + 8)?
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

    #[inline]
    pub(crate) fn resident_bytes(&self) -> u64 {
        self.paged.resident_bytes()
    }
}

/// A `u32` column read by position in pages.
#[derive(Clone, Debug)]
pub(crate) struct PagedU32 {
    paged: PagedSection,
    count: usize,
}

impl PagedU32 {
    pub(crate) fn new(paged: PagedSection, count: usize) -> Self {
        Self { paged, count }
    }

    #[inline]
    pub(crate) fn is_resident(&self) -> bool {
        self.paged.is_resident()
    }

    pub(crate) fn plan_index(&self, plan: &mut PagePlan, i: usize) {
        if i < self.count {
            plan.insert(i / U32_PAGE_ENTRIES);
        }
    }

    pub(crate) fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.paged.fetch_ranges(plan)
    }

    pub(crate) fn load(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.paged.load(plan, fetched, |_| Ok(()))
    }

    pub(crate) fn get(&self, i: usize, pages: &PageSet) -> Result<Option<u32>> {
        if i >= self.count {
            return Ok(None);
        }
        let page = self.paged.page(i / U32_PAGE_ENTRIES, pages)?;
        let j = (i % U32_PAGE_ENTRIES) * 4;
        if page.len() < j + 4 {
            return Err(corrupt("paged column shorter than its count"));
        }
        Ok(Some(rd_u32(page, j)))
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> u64 {
        self.paged.resident_bytes()
    }
}
