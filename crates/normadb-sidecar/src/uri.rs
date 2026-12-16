//! The URI sidecar (spec 04 §10, kind 8): resolves URIs, including aliases,
//! to node IDs.
//!
//! | Section | Content |
//! |---|---|
//! | `uidx` | for every 32nd URI, `offset: u64` into `ustr` |
//! | `ustr` | sorted URIs, front-coded: `shared: u16, suffix_len: u16, suffix, node_id: u32` |
//! | `ufilt` | Bloom filter over the URIs |
//!
//! `shared` is 0 for the first URI of every block of 32, so a block can be
//! decoded from its index offset alone.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_types::{NodeId, Result};

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::lazy::{FetchedRanges, NrmxSections};
use crate::le::{
    check_sorted, corrupt, element_count, invalid, partition_point, rd_u16, to_u64, try_rd_u16,
    u64_at, u64_to_usize,
};
use crate::paged::{
    open_resident, PagePlan, PageSet, PagedBuild, PagedOpen, PagedSection, PagedStream,
};

/// URIs per index block.
pub const URI_BLOCK: usize = 32;

fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// Builds the URI sidecar from `(uri, node)` pairs (any order). A URI may
/// appear once.
///
/// # Errors
///
/// `invalid_request` when a URI repeats or is longer than 65,535 bytes.
pub fn build_uri(params: ContainerParams, uris: &[(String, NodeId)]) -> Result<Vec<u8>> {
    let mut sorted: Vec<(&[u8], u32)> = uris.iter().map(|(u, n)| (u.as_bytes(), n.get())).collect();
    sorted.sort_unstable();
    if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(invalid("duplicate URI"));
    }
    let mut uidx = Vec::new();
    let mut ustr = Vec::new();
    let mut ufilt = BloomFilter::with_capacity(to_u64(sorted.len()))?;
    let mut prev: &[u8] = &[];
    for (i, &(uri, node)) in sorted.iter().enumerate() {
        let shared = if i % URI_BLOCK == 0 {
            uidx.extend_from_slice(&to_u64(ustr.len()).to_le_bytes());
            0
        } else {
            common_prefix(prev, uri)
        };
        let suffix = &uri[shared..];
        let shared16 = u16::try_from(shared).map_err(|_| invalid("URI longer than 65535 bytes"))?;
        let len16 =
            u16::try_from(suffix.len()).map_err(|_| invalid("URI longer than 65535 bytes"))?;
        ustr.extend_from_slice(&shared16.to_le_bytes());
        ustr.extend_from_slice(&len16.to_le_bytes());
        ustr.extend_from_slice(suffix);
        ustr.extend_from_slice(&node.to_le_bytes());
        ufilt.insert_bytes(uri);
        prev = uri;
    }
    let mut w = NrmxWriter::new(SidecarKind::Uri, params);
    w.section("uidx", uidx)?;
    w.section("ustr", ustr)?;
    w.section("ufilt", ufilt.into_bytes())?;
    w.finish()
}

/// A validated URI sidecar.
#[derive(Clone, Debug)]
pub struct UriSidecar {
    uidx: Bytes,
    ustr: Bytes,
    ufilt: BloomFilter,
    blocks: usize,
}

/// One decoded `ustr` entry: (entry end offset, node).
struct Decoded {
    next: usize,
    node: u32,
}

/// The raw parts of the entry at `pos` of `b`: `(shared, suffix, decoded)`.
/// Every read is checked, so a damaged offset cannot panic or overflow.
#[inline]
fn raw_entry(b: &[u8], pos: usize) -> Result<(usize, &[u8], Decoded)> {
    let Some(h) = b.get(pos..).and_then(<[u8]>::first_chunk::<4>) else {
        return Err(corrupt("ustr truncated"));
    };
    let shared = usize::from(rd_u16(h, 0));
    let end = pos + 4 + usize::from(rd_u16(h, 2));
    let (Some(suffix), Some(node)) = (
        b.get(pos + 4..end),
        b.get(end..).and_then(<[u8]>::first_chunk::<4>),
    ) else {
        return Err(entry_out_of_bounds());
    };
    Ok((
        shared,
        suffix,
        Decoded {
            next: end + 4,
            node: u32::from_le_bytes(*node),
        },
    ))
}

/// Decodes the entry at `pos`, given the previous URI in `buf`, leaving the
/// entry's URI in `buf`.
fn decode(b: &[u8], pos: usize, buf: &mut Vec<u8>) -> Result<Decoded> {
    let (shared, suffix, d) = raw_entry(b, pos)?;
    if shared > buf.len() {
        return Err(entry_out_of_bounds());
    }
    buf.truncate(shared);
    buf.extend_from_slice(suffix);
    Ok(d)
}

/// Decodes the entry at `pos` against the previous URI `prev`, leaving the
/// entry's URI in `cur` (whose allocation is reused).
fn decode_from(b: &[u8], pos: usize, prev: &[u8], cur: &mut Vec<u8>) -> Result<Decoded> {
    let (shared, suffix, d) = raw_entry(b, pos)?;
    let Some(head) = prev.get(..shared) else {
        return Err(entry_out_of_bounds());
    };
    cur.clear();
    cur.extend_from_slice(head);
    cur.extend_from_slice(suffix);
    Ok(d)
}

impl UriSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container (index offsets and the
    /// entry framing; a full scan of `ustr`).
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Uri)?;
        let uidx = reader.section("uidx")?;
        let blocks = element_count(&uidx, 8, "uidx")?;
        check_sorted(blocks, true, |i| u64_at(&uidx, i), "uidx")?;
        let ustr = reader.section("ustr")?;
        let ufilt = BloomFilter::from_bytes(&reader.section("ufilt")?)?;
        let s = Self {
            uidx,
            ustr,
            ufilt,
            blocks,
        };
        let mut pos = 0usize;
        let mut i = 0usize;
        let mut prev: Vec<u8> = Vec::new();
        let mut cur: Vec<u8> = Vec::new();
        while pos < s.ustr.len() {
            if i.is_multiple_of(URI_BLOCK) {
                if i / URI_BLOCK >= blocks || u64_to_usize(u64_at(&s.uidx, i / URI_BLOCK))? != pos {
                    return Err(corrupt("uidx does not match ustr blocks"));
                }
                if try_rd_u16(&s.ustr, pos).ok_or_else(|| corrupt("ustr truncated"))? != 0 {
                    return Err(corrupt("ustr block does not start with shared = 0"));
                }
            }
            let d = decode_from(&s.ustr, pos, &prev, &mut cur)?;
            if d.node == 0 {
                return Err(corrupt("URI maps to node 0"));
            }
            if std::str::from_utf8(&cur).is_err() {
                return Err(corrupt("URI is not UTF-8"));
            }
            if i > 0 && cur <= prev {
                return Err(corrupt("ustr is not strictly ascending"));
            }
            std::mem::swap(&mut prev, &mut cur);
            pos = d.next;
            i += 1;
        }
        if i.div_ceil(URI_BLOCK) != blocks {
            return Err(corrupt("uidx has the wrong number of blocks"));
        }
        Ok(s)
    }

    /// The first URI of the block starting at `pos`, borrowed in place: a
    /// block start has `shared = 0`, so its URI is its suffix (zero-copy).
    #[inline]
    fn block_first(&self, pos: usize) -> Result<&[u8]> {
        let (shared, suffix, _) = raw_entry(&self.ustr, pos)?;
        if shared != 0 {
            return Err(entry_out_of_bounds());
        }
        Ok(suffix)
    }

    /// The number of URIs is not stored; this is the number of blocks.
    #[must_use]
    #[inline]
    pub fn block_count(&self) -> usize {
        self.blocks
    }

    /// The node a URI resolves to in this segment. Checks `ufilt`, binary
    /// searches the block index and scans at most 32 entries.
    ///
    /// # Errors
    ///
    /// `corrupt` when `uidx` or `ustr` is malformed.
    pub fn lookup(&self, uri: &str) -> Result<Option<NodeId>> {
        let key = uri.as_bytes();
        if self.blocks == 0 || !self.ufilt.may_contain_bytes(key) {
            return Ok(None);
        }
        let mut err = None;
        let n = partition_point(self.blocks, |b| {
            let pos = usize::try_from(u64_at(&self.uidx, b)).unwrap_or(usize::MAX);
            match self.block_first(pos) {
                Ok(first) => first <= key,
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
        let mut pos = u64_to_usize(u64_at(&self.uidx, block))?;
        let end = if block + 1 < self.blocks {
            u64_to_usize(u64_at(&self.uidx, block + 1))?
        } else {
            self.ustr.len()
        };
        let mut buf = Vec::new();
        while pos < end {
            let d = decode(&self.ustr, pos, &mut buf)?;
            match buf.as_slice().cmp(key) {
                std::cmp::Ordering::Equal => return Ok(NodeId::new(d.node)),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => pos = d.next,
            }
        }
        Ok(None)
    }

    /// Every `(uri, node)` in byte order.
    ///
    /// # Errors
    ///
    /// `corrupt` when `ustr` is malformed, a URI is not UTF-8, or a URI maps to node 0.
    pub fn entries(&self) -> Result<Vec<(String, NodeId)>> {
        let mut out = Vec::new();
        let mut buf = Vec::new();
        let mut pos = 0;
        while pos < self.ustr.len() {
            let d = decode(&self.ustr, pos, &mut buf)?;
            let uri = String::from_utf8(buf.clone()).map_err(|_| corrupt("URI is not UTF-8"))?;
            let node = NodeId::new(d.node).ok_or_else(|| corrupt("URI maps to node 0"))?;
            out.push((uri, node));
            pos = d.next;
        }
        Ok(out)
    }
}

/// Index blocks per page of a paged `ustr` (2,048 URIs).
pub const URI_PAGE_BLOCKS: usize = 64;

#[derive(Debug, Default)]
struct UriFences {
    bytes: Vec<u8>,
    ends: Vec<usize>,
    last: Vec<u8>,
}

impl UriFences {
    #[inline]
    fn len(&self) -> usize {
        self.ends.len()
    }

    fn first(&self, page: usize) -> &[u8] {
        let start = page
            .checked_sub(1)
            .and_then(|p| self.ends.get(p).copied())
            .unwrap_or(0);
        let end = self.ends.get(page).copied().unwrap_or(start);
        self.bytes.get(start..end).unwrap_or_default()
    }

    fn push(&mut self, uri: &[u8]) {
        self.bytes.extend_from_slice(uri);
        self.ends.push(self.bytes.len());
    }

    fn heap_bytes(&self) -> u64 {
        to_u64(
            self.bytes
                .len()
                .saturating_add(self.ends.len().saturating_mul(8))
                .saturating_add(self.last.len()),
        )
    }
}

#[derive(Debug)]
struct UriPageCheck {
    uidx: Bytes,
    blocks: usize,
    starts: Vec<usize>,
    prev: Vec<u8>,
    cur: Vec<u8>,
    entries: usize,
    fences: UriFences,
}

impl UriPageCheck {
    fn check(&mut self, page_index: usize, page: &[u8]) -> Result<()> {
        let page_start = self
            .starts
            .get(page_index)
            .copied()
            .ok_or_else(|| corrupt("no such ustr page"))?;
        let mut pos = 0usize;
        while pos < page.len() {
            let i = self.entries;
            if i.is_multiple_of(URI_BLOCK) {
                let b = i / URI_BLOCK;
                if b >= self.blocks || u64_to_usize(u64_at(&self.uidx, b))? != page_start + pos {
                    return Err(corrupt("uidx does not match ustr blocks"));
                }
                if try_rd_u16(page, pos).ok_or_else(|| corrupt("ustr truncated"))? != 0 {
                    return Err(corrupt("ustr block does not start with shared = 0"));
                }
            }
            let d = decode_from(page, pos, &self.prev, &mut self.cur)?;
            if d.node == 0 {
                return Err(corrupt("URI maps to node 0"));
            }
            if std::str::from_utf8(&self.cur).is_err() {
                return Err(corrupt("URI is not UTF-8"));
            }
            if i > 0 && self.cur <= self.prev {
                return Err(corrupt("ustr is not strictly ascending"));
            }
            if pos == 0 {
                self.fences.push(&self.cur);
            }
            std::mem::swap(&mut self.prev, &mut self.cur);
            pos = d.next;
            self.entries += 1;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<UriFences> {
        if self.entries.div_ceil(URI_BLOCK) != self.blocks {
            return Err(corrupt("uidx has the wrong number of blocks"));
        }
        self.fences.last = self.prev;
        self.fences.bytes.shrink_to_fit();
        self.fences.ends.shrink_to_fit();
        Ok(self.fences)
    }
}

/// A URI sidecar whose `ustr` may stay in the file and be read by pages of
/// [`URI_PAGE_BLOCKS`] index blocks ([`crate::paged`]). Only the first URI
/// of every page, and the last URI, are held; `uidx` is read while opening
/// and dropped, and `ufilt` is used only when resident. A lookup reads one
/// page.
#[derive(Clone, Debug)]
pub struct LazyUriSidecar {
    ustr: PagedSection,
    fences: Arc<UriFences>,
    ufilt: Option<Arc<BloomFilter>>,
}

/// [`LazyUriSidecar`] being opened: `ustr` is streamed once.
#[derive(Debug)]
pub struct LazyUriOpener {
    stream: PagedStream,
    check: UriPageCheck,
    ufilt: Option<BloomFilter>,
}

impl PagedOpen for LazyUriOpener {
    type Reader = LazyUriSidecar;

    fn stream_ranges(&self, max_chunk: u64) -> Vec<Range<u64>> {
        self.stream.stream_ranges(max_chunk)
    }

    fn feed(&mut self, range: Range<u64>, bytes: &[u8]) -> Result<()> {
        let Self { stream, check, .. } = self;
        stream.feed(range, bytes, |_, p, page| check.check(p, page))
    }

    fn finish(self) -> Result<LazyUriSidecar> {
        let ustr = self
            .stream
            .finish()?
            .into_iter()
            .next()
            .ok_or_else(|| corrupt("URI sidecar without ustr"))?;
        Ok(LazyUriSidecar {
            ustr,
            fences: Arc::new(self.check.finish()?),
            ufilt: self.ufilt.map(Arc::new),
        })
    }
}

impl LazyUriSidecar {
    /// Starts opening a partially resident container: `uidx` must be
    /// resident; `ustr` is validated here when resident, else as it is
    /// streamed; `ufilt` is validated and used when resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, `uidx` is not
    /// resident, or a resident section fails validation.
    pub fn opener(s: &NrmxSections) -> Result<LazyUriOpener> {
        s.expect_kind(SidecarKind::Uri)?;
        let uidx = s.resident("uidx")?;
        let blocks = element_count(&uidx, 8, "uidx")?;
        check_sorted(blocks, true, |i| u64_at(&uidx, i), "uidx")?;
        let ufilt = match s.resident("ufilt") {
            Ok(b) => Some(BloomFilter::from_bytes(&b)?),
            Err(_) => None,
        };
        let starts = (0..blocks)
            .step_by(URI_PAGE_BLOCKS)
            .map(|b| u64_to_usize(u64_at(&uidx, b)))
            .collect::<Result<Vec<usize>>>()?;
        let mut stream = PagedStream::default();
        let b = stream.push(PagedBuild::new(s, "ustr", starts.clone())?);
        let mut check = UriPageCheck {
            uidx,
            blocks,
            fences: UriFences {
                ends: Vec::with_capacity(starts.len()),
                ..UriFences::default()
            },
            starts,
            prev: Vec::new(),
            cur: Vec::new(),
            entries: 0,
        };
        stream
            .build_mut(b)?
            .feed_resident(|p, page| check.check(p, page))?;
        Ok(LazyUriOpener {
            stream,
            check,
            ufilt,
        })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`UriSidecar::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        open_resident(Self::opener(&NrmxSections::open(bytes)?)?)
    }

    /// Whether `ustr` stays in the file.
    #[must_use]
    #[inline]
    pub fn is_paged(&self) -> bool {
        !self.ustr.is_resident()
    }

    /// The number of `ustr` pages.
    #[must_use]
    #[inline]
    pub fn page_count(&self) -> usize {
        self.ustr.page_count()
    }

    /// The bytes held in memory: the fences, plus `ustr` and `ufilt` when
    /// resident.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.ustr
            .resident_bytes()
            .saturating_add(self.fences.heap_bytes())
            .saturating_add(
                self.ufilt
                    .as_ref()
                    .map_or(0, |f| to_u64(f.as_bytes().len())),
            )
    }

    fn page_of(&self, key: &[u8]) -> Option<usize> {
        let n = self.fences.len();
        if n == 0
            || key > self.fences.last.as_slice()
            || self
                .ufilt
                .as_ref()
                .is_some_and(|f| !f.may_contain_bytes(key))
        {
            return None;
        }
        partition_point(n, |p| self.fences.first(p) <= key).checked_sub(1)
    }

    /// The page a lookup of `uri` reads: none when the URI is certainly
    /// absent.
    #[must_use]
    pub fn lookup_pages(&self, uri: &str) -> PagePlan {
        let mut plan = PagePlan::new();
        if let Some(p) = self.page_of(uri.as_bytes()) {
            plan.insert(p);
        }
        plan
    }

    /// The file ranges of planned pages; empty when `ustr` is resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a planned page does not exist.
    pub fn fetch_ranges(&self, plan: &PagePlan) -> Result<Vec<Range<u64>>> {
        self.ustr.fetch_ranges(plan)
    }

    /// The planned pages, from `fetched`, each checked against its CRC32C.
    ///
    /// # Errors
    ///
    /// `corrupt` when a page was not fetched or fails its CRC32C.
    pub fn load_pages(&self, plan: &PagePlan, fetched: &FetchedRanges) -> Result<PageSet> {
        self.ustr.load(plan, fetched)
    }

    /// The node a URI resolves to in this segment, from the page of
    /// [`Self::lookup_pages`].
    ///
    /// # Errors
    ///
    /// `corrupt` when the page was not loaded or is malformed.
    pub fn lookup(&self, uri: &str, pages: &PageSet) -> Result<Option<NodeId>> {
        let key = uri.as_bytes();
        let Some(p) = self.page_of(key) else {
            return Ok(None);
        };
        let page = self.ustr.page(p, pages)?;
        let (mut pos, mut i, mut block) = (0usize, 0usize, 0usize);
        while pos < page.len() {
            let (shared, suffix, d) = raw_entry(page, pos)?;
            if i % URI_BLOCK == 0 {
                if shared != 0 {
                    return Err(entry_out_of_bounds());
                }
                if suffix > key {
                    break;
                }
                block = pos;
            }
            pos = d.next;
            i += 1;
        }
        let mut buf = Vec::new();
        let mut pos = block;
        for _ in 0..URI_BLOCK {
            if pos >= page.len() {
                break;
            }
            let d = decode(page, pos, &mut buf)?;
            match buf.as_slice().cmp(key) {
                std::cmp::Ordering::Equal => return Ok(NodeId::new(d.node)),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => pos = d.next,
            }
        }
        Ok(None)
    }
}

#[cold]
#[inline(never)]
fn entry_out_of_bounds() -> normadb_types::NormaError {
    corrupt("ustr entry out of bounds")
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;

    fn sample() -> Vec<(String, NodeId)> {
        (1..=100u32)
            .map(|i| {
                (
                    format!(
                        "https://law.example.org/us/usc/title-{:03}/section/{}",
                        i % 37,
                        i
                    ),
                    NodeId::new(i).unwrap(),
                )
            })
            .chain([
                ("a".to_string(), NodeId::new(500).unwrap()),
                ("ab".to_string(), NodeId::new(501).unwrap()),
                (
                    "https://law.example.org/".to_string(),
                    NodeId::new(502).unwrap(),
                ),
            ])
            .collect()
    }

    #[test]
    fn lookup_every_uri() {
        let s = sample();
        let f = build_uri(ContainerParams::default(), &s).unwrap();
        let u = UriSidecar::open(f).unwrap();
        assert_eq!(u.block_count(), 103usize.div_ceil(32));
        for (uri, n) in &s {
            assert_eq!(u.lookup(uri).unwrap(), Some(*n), "{uri}");
        }
        for miss in [
            "",
            "0",
            "aa",
            "https://law.example.org",
            "https://law.example.org/us/usc/title-001/section/1x",
            "zzz",
        ] {
            assert_eq!(u.lookup(miss).unwrap(), None, "{miss}");
        }
        let mut want: Vec<(String, NodeId)> = s;
        want.sort();
        assert_eq!(u.entries().unwrap(), want);
    }

    #[test]
    fn front_coding_shares_prefixes() {
        let s = sample();
        let f = build_uri(ContainerParams::default(), &s).unwrap();
        let r = NrmxReader::open(f).unwrap();
        let ustr = r.section("ustr").unwrap();
        let raw: usize = s.iter().map(|(u, _)| u.len() + 8).sum();
        assert!(ustr.len() < raw / 2, "{} vs {}", ustr.len(), raw);
        let uidx = r.section("uidx").unwrap();
        for b in 0..uidx.len() / 8 {
            let off = u64_at(&uidx, b) as usize;
            assert_eq!(rd_u16(&ustr, off), 0);
        }
    }

    #[test]
    fn bloom_negative_short_circuits() {
        let f = build_uri(ContainerParams::default(), &sample()).unwrap();
        let u = UriSidecar::open(f).unwrap();
        let miss = (0..1000)
            .map(|i| format!("urn:absent:{i}"))
            .find(|m| !u.ufilt.may_contain_bytes(m.as_bytes()))
            .unwrap();
        assert_eq!(u.lookup(&miss).unwrap(), None);
    }

    #[test]
    fn deterministic_and_rejects_duplicates() {
        let s = sample();
        let a = build_uri(ContainerParams::default(), &s).unwrap();
        let mut r = s.clone();
        r.reverse();
        let b = build_uri(ContainerParams::default(), &r).unwrap();
        assert_eq!(sha256(&a), sha256(&b));
        let mut d = s;
        d.push(("a".into(), NodeId::new(9).unwrap()));
        assert!(build_uri(ContainerParams::default(), &d).is_err());
    }

    #[test]
    fn empty() {
        let f = build_uri(ContainerParams::default(), &[]).unwrap();
        let u = UriSidecar::open(f).unwrap();
        assert_eq!(u.lookup("x").unwrap(), None);
    }

    #[test]
    fn zero_copy_block_search_over_many_blocks() {
        let uris: Vec<(String, NodeId)> = (0..1000u32)
            .map(|i| {
                (
                    format!("urn:x:{:03}/{}", i % 97, i),
                    NodeId::new(i + 1).unwrap(),
                )
            })
            .collect();
        let f = build_uri(ContainerParams::default(), &uris).unwrap();
        let s = UriSidecar::open(f).unwrap();
        assert!(s.block_count() > 30);
        let mut sorted = uris.clone();
        sorted.sort();
        assert_eq!(s.entries().unwrap(), sorted);
        for (u, n) in &uris {
            assert_eq!(s.lookup(u).unwrap(), Some(*n), "{u}");
            assert_eq!(s.lookup(&format!("{u}~")).unwrap(), None);
        }
        assert_eq!(s.lookup("").unwrap(), None);
        assert_eq!(s.lookup("urn:x:000/0!").unwrap(), None);
    }

    fn many_uris() -> Vec<(String, NodeId)> {
        (0..5000u32)
            .map(|i| {
                let uri = match i % 4 {
                    0 => format!("https://law.example.org/us/usc/t{:02}/s{i}", i % 53),
                    1 => format!("urn:lex:fr:loi:{:04}-§{i}", i % 211),
                    2 => format!("/de/bgb/§{i}/absatz-ü{}", i % 7),
                    _ => format!("a{}", "b".repeat((i % 40) as usize) + &i.to_string()),
                };
                (uri, NodeId::new(i + 1).unwrap())
            })
            .collect()
    }

    fn paged(f: &[u8], chunk: u64) -> LazyUriSidecar {
        use crate::lazy::testing::{paged_lazy_sections, stream_open};
        stream_open(
            f,
            LazyUriSidecar::opener(&paged_lazy_sections(f)).unwrap(),
            chunk,
        )
        .unwrap()
    }

    fn paged_lookup(u: &LazyUriSidecar, f: &[u8], uri: &str) -> Option<NodeId> {
        let plan = u.lookup_pages(uri);
        assert!(plan.len() <= 1);
        let fetched = crate::lazy::testing::fetch(f, u.fetch_ranges(&plan).unwrap());
        let pages = u.load_pages(&plan, &fetched).unwrap();
        u.lookup(uri, &pages).unwrap()
    }

    #[test]
    fn paged_uri_lookups_match_the_whole_file() {
        let uris = many_uris();
        let f = build_uri(ContainerParams::default(), &uris).unwrap();
        let whole = UriSidecar::open(f.clone()).unwrap();
        let resident = LazyUriSidecar::open(f.clone()).unwrap();
        assert!(!resident.is_paged());
        let mut sorted: Vec<String> = uris.iter().map(|(u, _)| u.clone()).collect();
        sorted.sort();
        let per_page = URI_BLOCK * URI_PAGE_BLOCKS;
        let mut probes: Vec<String> = Vec::new();
        for (i, u) in sorted.iter().enumerate() {
            probes.push(u.clone());
            if i % per_page == 0 || i % per_page == per_page - 1 || i % 97 == 0 {
                probes.push(format!("{u}~"));
                probes.push(format!("{u}\u{0}"));
                let mut short = u.clone();
                short.pop();
                probes.push(short);
            }
        }
        probes.extend(
            [
                "",
                "\u{0}",
                "0",
                "a",
                "zzzz",
                "\u{10ffff}",
                "https://law.example.org",
            ]
            .map(String::from),
        );
        for chunk in [1, 50_000, u64::MAX] {
            let u = paged(&f, chunk);
            assert!(u.is_paged());
            assert_eq!(u.page_count(), sorted.len().div_ceil(per_page));
            for p in &probes {
                let want = whole.lookup(p).unwrap();
                assert_eq!(paged_lookup(&u, &f, p), want, "{p:?}");
                assert_eq!(resident.lookup(p, &PageSet::new()).unwrap(), want, "{p:?}");
            }
            let ustr = NrmxReader::open(f.clone())
                .unwrap()
                .section("ustr")
                .unwrap()
                .len() as u64;
            assert!(
                u.resident_bytes() * 50 < ustr,
                "{} vs {ustr}",
                u.resident_bytes()
            );
        }
        for (uri, n) in &uris {
            assert_eq!(paged_lookup(&paged(&f, u64::MAX), &f, uri), Some(*n));
        }
    }

    #[test]
    fn damaged_uri_pages_are_corrupt() {
        let uris = many_uris();
        let f = build_uri(ContainerParams::default(), &uris).unwrap();
        let u = paged(&f, u64::MAX);
        let probe = &uris[1234].0;
        let plan = u.lookup_pages(probe);
        let range = u.fetch_ranges(&plan).unwrap()[0].clone();
        let mut b = f[range.start as usize..range.end as usize].to_vec();
        b[100] ^= 0x20;
        let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
        let err = u.load_pages(&plan, &bad).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
        let err = u.lookup(probe, &PageSet::new()).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);

        let layout = crate::container::NrmxLayout::parse(&f).unwrap();
        let start = layout.section_range("ustr").unwrap().start as usize;
        for at in [0usize, 5, 40_000, 70_000] {
            let mut g = f.clone();
            g[start + at] ^= 0x04;
            let sections = crate::lazy::testing::paged_lazy_sections(&g);
            let err = crate::lazy::testing::stream_open(
                &g,
                LazyUriSidecar::opener(&sections).unwrap(),
                50_000,
            )
            .unwrap_err();
            assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{at}");
        }
    }

    #[test]
    fn empty_and_tiny_paged_uri() {
        let f = build_uri(ContainerParams::default(), &[]).unwrap();
        let u = paged(&f, 1);
        assert_eq!(u.page_count(), 0);
        assert!(u.lookup_pages("x").is_empty());
        assert_eq!(u.lookup("x", &PageSet::new()).unwrap(), None);
        let s = sample();
        let f = build_uri(ContainerParams::default(), &s).unwrap();
        let u = paged(&f, 1);
        assert_eq!(u.page_count(), 1);
        for (uri, n) in &s {
            assert_eq!(paged_lookup(&u, &f, uri), Some(*n));
        }
    }
}
