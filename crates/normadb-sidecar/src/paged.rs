//! Paged sections: large sections of a lazily opened sidecar that stay in
//! the file and are read page by page through a sparse fence index held in
//! memory. The file format is unchanged.
//!
//! Opening streams each paged section once, in file order ([`PagedOpen`]):
//! the reader validates every page exactly as its whole-file form does,
//! checks the section's table CRC32C, and keeps per page only its start,
//! its CRC32C and a reader-specific fence key. A lookup plans the pages it
//! needs ([`PagePlan`]), the caller fetches their file ranges, and a
//! [`PageSet`] holds the fetched pages once each has passed its CRC32C.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use crc32c::crc32c_append;
use normadb_arith::hash::crc32c;
use normadb_types::Result;

use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{corrupt, invalid, partition_point, rd_u32, rd_u64, to_u64, u64_at};

/// Entries per page of a paged `u64` column (32 KiB pages).
pub const U64_PAGE_ENTRIES: usize = 4096;

/// Entries per page of a paged `u32` column (16 KiB pages).
pub const U32_PAGE_ENTRIES: usize = 4096;

/// A lazy reader being opened: its paged sections are streamed once, in
/// file order, and validated page by page.
pub trait PagedOpen {
    /// The reader this opens.
    type Reader;

    /// The file ranges still to stream, in order: runs of whole pages of at
    /// most `max_chunk` bytes, or one page when a page is larger.
    fn stream_ranges(&self, max_chunk: u64) -> Vec<Range<u64>>;

    /// Feeds the next range of [`Self::stream_ranges`], verified by the
    /// caller.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `range` is not the next range to stream or
    /// `bytes` does not match it; `corrupt` when a page fails validation.
    fn feed(&mut self, range: Range<u64>, bytes: &[u8]) -> Result<()>;

    /// The opened reader.
    ///
    /// # Errors
    ///
    /// `corrupt` when a paged section was not fully streamed, fails its
    /// table CRC32C, or fails a whole-section check.
    fn finish(self) -> Result<Self::Reader>;
}

/// Opens a reader whose paged sections are all resident: nothing to stream.
///
/// # Errors
///
/// As [`PagedOpen::finish`]; `corrupt` when a paged section is remote.
pub fn open_resident<O: PagedOpen>(opener: O) -> Result<O::Reader> {
    if !opener.stream_ranges(u64::MAX).is_empty() {
        return Err(corrupt("a paged section must be streamed before use"));
    }
    opener.finish()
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

/// Fetched pages of one paged section, each checked against its CRC32C.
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

#[derive(Clone, Debug)]
pub(crate) struct PagedSection {
    name: &'static str,
    offset: u64,
    section: Section,
    starts: Arc<[usize]>,
    crcs: Arc<[u32]>,
}

impl PagedSection {
    #[inline]
    pub(crate) fn is_resident(&self) -> bool {
        matches!(self.section, Section::Resident(_))
    }

    #[inline]
    pub(crate) fn page_count(&self) -> usize {
        self.starts.len()
    }

    fn bounds(&self, page: usize) -> Result<Range<usize>> {
        let s = *self
            .starts
            .get(page)
            .ok_or_else(|| corrupt(format!("no page {page} in section `{}`", self.name)))?;
        let e = self
            .starts
            .get(page + 1)
            .copied()
            .unwrap_or(self.section.len());
        Ok(s..e)
    }

    fn file_range(&self, r: &Range<usize>) -> Range<u64> {
        self.offset.saturating_add(to_u64(r.start))..self.offset.saturating_add(to_u64(r.end))
    }

    pub(crate) fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        if self.is_resident() {
            return Ok(Vec::new());
        }
        plan.pages()
            .map(|p| Ok(self.file_range(&self.bounds(p)?)))
            .collect()
    }

    pub(crate) fn load(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        let mut pages = Vec::with_capacity(if self.is_resident() { 0 } else { plan.len() });
        if !self.is_resident() {
            for p in plan.pages() {
                let fr = self.file_range(&self.bounds(p)?);
                let bytes = fetched
                    .get_bytes(fr)
                    .ok_or_else(|| page_not_loaded(self.name, p))?;
                let want = self.crcs.get(p).copied();
                if want != Some(crc32c(&bytes)) {
                    return Err(corrupt(format!(
                        "page {p} of section `{}` fails its CRC32C",
                        self.name
                    )));
                }
                pages.push((p, bytes));
            }
        }
        Ok(PageSet {
            section: Some(self.offset),
            pages,
        })
    }

    pub(crate) fn page<'a>(&'a self, page: usize, pages: &'a PageSet) -> Result<&'a [u8]> {
        match &self.section {
            Section::Resident(b) => b
                .get(self.bounds(page)?)
                .ok_or_else(|| corrupt("page out of bounds")),
            Section::Remote { .. } => pages
                .get(self.offset, page)
                .ok_or_else(|| page_not_loaded(self.name, page)),
        }
    }

    pub(crate) fn resident_bytes(&self) -> u64 {
        self.section
            .resident_len()
            .saturating_add(to_u64(self.starts.len().saturating_mul(8)))
            .saturating_add(to_u64(self.crcs.len().saturating_mul(4)))
    }
}

pub(crate) fn fixed_starts(len: usize, page_len: usize) -> Vec<usize> {
    (0..len).step_by(page_len.max(1)).collect()
}

fn check_starts(starts: &[usize], len: usize, name: &str) -> Result<()> {
    let bad = match starts.first() {
        None => len != 0,
        Some(&first) => {
            first != 0
                || starts.windows(2).any(|w| w[0] >= w[1])
                || starts.last().is_some_and(|&l| l >= len)
        }
    };
    if bad {
        return Err(corrupt(format!(
            "section `{name}` cannot be cut into pages at its index offsets"
        )));
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct PagedBuild {
    name: &'static str,
    offset: u64,
    expected_crc: u32,
    section: Section,
    starts: Vec<usize>,
    crcs: Vec<u32>,
    running: u32,
    next: usize,
}

impl PagedBuild {
    pub(crate) fn section_len(s: &NrmxSections, name: &str) -> Result<usize> {
        Ok(s.section(name)?.len())
    }

    pub(crate) fn new(s: &NrmxSections, name: &'static str, starts: Vec<usize>) -> Result<Self> {
        let entry = *s.layout().entry(name)?;
        let section = s.section(name)?;
        check_starts(&starts, section.len(), name)?;
        Ok(Self {
            name,
            offset: entry.offset,
            expected_crc: entry.crc32c,
            section,
            crcs: Vec::with_capacity(starts.len()),
            starts,
            running: 0,
            next: 0,
        })
    }

    #[inline]
    fn is_remote(&self) -> bool {
        matches!(self.section, Section::Remote { .. })
    }

    fn bounds(&self, page: usize) -> Option<Range<usize>> {
        let s = *self.starts.get(page)?;
        Some(
            s..self
                .starts
                .get(page + 1)
                .copied()
                .unwrap_or(self.section.len()),
        )
    }

    fn accept(&mut self, page: &[u8]) {
        self.crcs.push(crc32c(page));
        self.running = crc32c_append(self.running, page);
        self.next += 1;
    }

    pub(crate) fn feed_resident(
        &mut self,
        mut on_page: impl FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let Section::Resident(bytes) = &self.section else {
            return Ok(());
        };
        let bytes = bytes.clone();
        while let Some(r) = self.bounds(self.next) {
            let page = bytes.get(r).ok_or_else(|| corrupt("page out of bounds"))?;
            on_page(self.next, page)?;
            self.accept(page);
        }
        Ok(())
    }

    fn push_ranges(&self, max: u64, out: &mut Vec<Range<u64>>) {
        if !self.is_remote() {
            return;
        }
        let mut p = self.next;
        while let Some(first) = self.bounds(p) {
            let mut end = first.end;
            p += 1;
            while let Some(b) = self.bounds(p) {
                if to_u64(b.end - first.start) > max {
                    break;
                }
                end = b.end;
                p += 1;
            }
            out.push(
                self.offset.saturating_add(to_u64(first.start))
                    ..self.offset.saturating_add(to_u64(end)),
            );
        }
    }

    fn expects(&self, start: u64) -> bool {
        self.is_remote()
            && self
                .bounds(self.next)
                .is_some_and(|b| self.offset.checked_add(to_u64(b.start)) == Some(start))
    }

    fn feed(
        &mut self,
        bytes: &[u8],
        mut on_page: impl FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut at = 0usize;
        while at < bytes.len() {
            let b = self
                .bounds(self.next)
                .ok_or_else(|| invalid("a streamed range runs past its section"))?;
            let page = bytes
                .get(at..at + b.len())
                .ok_or_else(|| invalid("a streamed range ends inside a page"))?;
            on_page(self.next, page)?;
            self.accept(page);
            at += b.len();
        }
        Ok(())
    }

    fn finish(self) -> Result<PagedSection> {
        if self.next != self.starts.len() {
            return Err(corrupt(format!(
                "section `{}` was not fully streamed",
                self.name
            )));
        }
        if self.running != self.expected_crc {
            return Err(corrupt(format!("section `{}` fails its CRC32C", self.name)));
        }
        Ok(PagedSection {
            name: self.name,
            offset: self.offset,
            section: self.section,
            starts: self.starts.into(),
            crcs: self.crcs.into(),
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct PagedStream {
    builds: Vec<PagedBuild>,
}

impl PagedStream {
    pub(crate) fn push(&mut self, build: PagedBuild) -> usize {
        self.builds.push(build);
        self.builds.len() - 1
    }

    pub(crate) fn build_mut(&mut self, i: usize) -> Result<&mut PagedBuild> {
        self.builds
            .get_mut(i)
            .ok_or_else(|| invalid("no such paged section"))
    }

    pub(crate) fn stream_ranges(&self, max: u64) -> Vec<Range<u64>> {
        let mut out = Vec::new();
        for b in &self.builds {
            b.push_ranges(max, &mut out);
        }
        out.sort_unstable_by_key(|r| r.start);
        out
    }

    pub(crate) fn feed(
        &mut self,
        range: Range<u64>,
        bytes: &[u8],
        mut on_page: impl FnMut(usize, usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if range.end.checked_sub(range.start) != Some(to_u64(bytes.len())) {
            return Err(invalid(format!(
                "streamed range {range:?} has {} bytes",
                bytes.len()
            )));
        }
        let i = self
            .builds
            .iter()
            .position(|b| b.expects(range.start))
            .ok_or_else(|| invalid(format!("{range:?} is not the next range to stream")))?;
        self.build_mut(i)?
            .feed(bytes, |p, page| on_page(i, p, page))
    }

    pub(crate) fn finish(self) -> Result<Vec<PagedSection>> {
        self.builds.into_iter().map(PagedBuild::finish).collect()
    }
}

#[derive(Debug)]
pub(crate) struct SortedU64Check {
    name: &'static str,
    fences: Vec<u64>,
    last: Option<u64>,
    count: usize,
}

impl SortedU64Check {
    pub(crate) fn new(name: &'static str, count: usize) -> Self {
        Self {
            name,
            fences: Vec::with_capacity(count.div_ceil(U64_PAGE_ENTRIES)),
            last: None,
            count: 0,
        }
    }

    pub(crate) fn check(&mut self, page: &[u8]) -> Result<()> {
        let mut first = true;
        for c in page.chunks_exact(8) {
            let x = rd_u64(c, 0);
            if self.last.is_some_and(|l| l >= x) {
                return Err(corrupt(format!(
                    "section `{}` is not sorted at position {}",
                    self.name, self.count
                )));
            }
            if first {
                self.fences.push(x);
                first = false;
            }
            self.last = Some(x);
            self.count += 1;
        }
        Ok(())
    }

    pub(crate) fn finish(self, paged: PagedSection) -> Result<PagedU64> {
        if self.fences.len() != paged.page_count() {
            return Err(corrupt(format!(
                "section `{}` has a page without entries",
                self.name
            )));
        }
        Ok(PagedU64 {
            paged,
            fences: self.fences.into(),
            count: self.count,
            last: self.last,
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PagedU64 {
    paged: PagedSection,
    fences: Arc<[u64]>,
    count: usize,
    last: Option<u64>,
}

impl PagedU64 {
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

    pub(crate) fn plan_key(&self, plan: &mut PagePlan, k: u64) {
        if let Some(p) = self.page_of_key(k) {
            plan.insert(p);
        }
    }

    fn page_of_key(&self, k: u64) -> Option<usize> {
        if self.last.is_none_or(|l| k > l) {
            return None;
        }
        self.fences.partition_point(|&f| f <= k).checked_sub(1)
    }

    pub(crate) fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.paged.fetch_ranges(plan)
    }

    pub(crate) fn load(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.paged.load(plan, fetched)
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

    pub(crate) fn count_le(&self, k: u64, pages: &PageSet) -> Result<usize> {
        if self.last.is_none_or(|l| k >= l) {
            return Ok(self.count);
        }
        let Some(p) = self.fences.partition_point(|&f| f <= k).checked_sub(1) else {
            return Ok(0);
        };
        let page = self.paged.page(p, pages)?;
        let n = page.len() / 8;
        Ok(p * U64_PAGE_ENTRIES + partition_point(n, |j| u64_at(page, j) <= k))
    }

    pub(crate) fn find(&self, k: u64, pages: &PageSet) -> Result<Option<usize>> {
        let Some(p) = self.page_of_key(k) else {
            return Ok(None);
        };
        let page = self.paged.page(p, pages)?;
        let n = page.len() / 8;
        let j = partition_point(n, |j| u64_at(page, j) < k);
        Ok((j < n && u64_at(page, j) == k).then_some(p * U64_PAGE_ENTRIES + j))
    }

    pub(crate) fn resident_bytes(&self) -> u64 {
        self.paged
            .resident_bytes()
            .saturating_add(to_u64(self.fences.len().saturating_mul(8)))
    }
}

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
        self.paged.load(plan, fetched)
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

    pub(crate) fn resident_bytes(&self) -> u64 {
        self.paged.resident_bytes()
    }
}
