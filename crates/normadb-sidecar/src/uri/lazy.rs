use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_types::{NodeId, Result};

use super::{decode, entry_out_of_bounds, raw_entry, validate_ustr, URI_PAGE_BLOCKS};
use crate::container::SidecarKind;
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{check_sorted, corrupt, element_count, to_u64, u64_at, u64_to_usize};
use crate::paged::{Probe, Search};

/// A URI sidecar whose `ustr` may stay in the file. `uidx`, the offset of
/// every block of 32 URIs, is resident, so a lookup binary searches the
/// first URIs of the blocks ([`Search`]), reading each from the bytes
/// already fetched or asking for the granule-aligned range that holds it,
/// then scans one block. `ufilt` is used only when resident.
#[derive(Clone, Debug)]
pub struct LazyUriSidecar {
    uidx: Bytes,
    blocks: usize,
    ustr: Section,
    ufilt: Option<Arc<BloomFilter>>,
}

impl LazyUriSidecar {
    /// A reader over a partially resident container: `uidx` must be
    /// resident; `ustr` is validated whole when resident, else only its
    /// extent against `uidx`; `ufilt` is validated and used when resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, `uidx` is not
    /// resident, or a section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        s.expect_kind(SidecarKind::Uri)?;
        let uidx = s.resident("uidx")?;
        let blocks = element_count(&uidx, 8, "uidx")?;
        check_sorted(blocks, true, |i| u64_at(&uidx, i), "uidx")?;
        let ufilt = match s.resident("ufilt") {
            Ok(b) => Some(Arc::new(BloomFilter::from_bytes(&b)?)),
            Err(_) => None,
        };
        let ustr = s.section("ustr")?;
        match &ustr {
            Section::Resident(b) => validate_ustr(&uidx, blocks, b)?,
            Section::Remote { len, .. } => {
                let fits = match blocks.checked_sub(1) {
                    None => *len == 0,
                    Some(last) => u64_at(&uidx, 0) == 0 && u64_at(&uidx, last) < to_u64(*len),
                };
                if !fits {
                    return Err(corrupt("uidx does not match ustr blocks"));
                }
            }
        }
        Ok(Self {
            uidx,
            blocks,
            ustr,
            ufilt,
        })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`NrmxReader::open`](crate::container::NrmxReader::open) and [`Self::from_sections`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
    }

    /// Whether `ustr` stays in the file.
    #[must_use]
    #[inline]
    pub fn is_paged(&self) -> bool {
        matches!(self.ustr, Section::Remote { .. })
    }

    /// The bytes held in memory: `uidx`, plus `ustr` and `ufilt` when
    /// resident.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        to_u64(self.uidx.len())
            .saturating_add(self.ustr.resident_len())
            .saturating_add(
                self.ufilt
                    .as_ref()
                    .map_or(0, |f| to_u64(f.as_bytes().len())),
            )
    }

    fn block_range(&self, b: usize) -> Result<Range<usize>> {
        let start = u64_to_usize(u64_at(&self.uidx, b))?;
        let end = if b + 1 < self.blocks {
            u64_to_usize(u64_at(&self.uidx, b + 1))?
        } else {
            self.ustr.len()
        };
        if start >= end || end > self.ustr.len() {
            return Err(corrupt("uidx does not match ustr blocks"));
        }
        Ok(start..end)
    }

    fn block<'s, 'a: 's>(&'s self, probe: &mut Probe<'a>, b: usize) -> Result<Option<&'s [u8]>> {
        probe.bytes(&self.ustr, self.block_range(b)?)
    }

    fn first<'s, 'a: 's>(&'s self, probe: &mut Probe<'a>, b: usize) -> Result<Option<&'s [u8]>> {
        let Some(block) = self.block(probe, b)? else {
            return Ok(None);
        };
        let (shared, suffix, _) = raw_entry(block, 0)?;
        if shared != 0 {
            return Err(entry_out_of_bounds());
        }
        Ok(Some(suffix))
    }

    /// The node a URI resolves to in this segment, searched in the resident
    /// bytes or `known`, else the `granule`-aligned ranges to fetch first.
    ///
    /// # Errors
    ///
    /// `corrupt` when `uidx` or a read block is malformed.
    pub fn lookup(
        &self,
        uri: &str,
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<Option<NodeId>>> {
        let key = uri.as_bytes();
        if self.blocks == 0
            || self
                .ufilt
                .as_ref()
                .is_some_and(|f| !f.may_contain_bytes(key))
        {
            return Ok(Search::Done(None));
        }
        let mut probe = Probe::new(known, granule);
        let at = probe.partition(self.blocks, |p, b| Ok(self.first(p, b)?.map(|f| f <= key)))?;
        let mut found = None;
        if let Some(b) = at.and_then(|c| c.checked_sub(1)) {
            if let Some(block) = self.block(&mut probe, b)? {
                found = scan(block, key)?;
            }
        }
        Ok(probe.finish(found))
    }

    fn last_uri(&self, probe: &mut Probe<'_>) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.block(probe, self.blocks.saturating_sub(1))? else {
            return Ok(None);
        };
        let (mut buf, mut pos) = (Vec::new(), 0usize);
        while pos < block.len() {
            pos = decode(block, pos, &mut buf)?.next;
        }
        Ok(Some(buf))
    }

    /// The run of blocks that may hold a URI starting with `key`; `None`
    /// until the keys it reads are fetched.
    fn prefix_blocks(&self, probe: &mut Probe<'_>, key: &[u8]) -> Result<Option<Range<usize>>> {
        if self.blocks == 0 {
            return Ok(Some(0..0));
        }
        let n = self.blocks;
        let below = probe.partition(n, |p, b| Ok(self.first(p, b)?.map(|f| f < key)))?;
        let within = probe.partition(n, |p, b| {
            Ok(self.first(p, b)?.map(|f| f < key || f.starts_with(key)))
        })?;
        let (Some(below), Some(within)) = (below, within) else {
            return Ok(None);
        };
        if below == n {
            match self.last_uri(probe)? {
                None => return Ok(None),
                Some(last) if last.as_slice() < key => return Ok(Some(0..0)),
                Some(_) => {}
            }
        }
        Ok(Some(below.saturating_sub(1)..within))
    }

    /// How many pages of 64 blocks may hold a URI starting
    /// with `prefix`: what expanding it would read.
    ///
    /// # Errors
    ///
    /// `corrupt` when `uidx` or a read block is malformed.
    pub fn prefix_page_count(
        &self,
        prefix: &str,
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<usize>> {
        let mut probe = Probe::new(known, granule);
        let pages = match self.prefix_blocks(&mut probe, prefix.as_bytes())? {
            Some(r) if !r.is_empty() => {
                (r.end - 1) / URI_PAGE_BLOCKS - r.start / URI_PAGE_BLOCKS + 1
            }
            _ => 0,
        };
        Ok(probe.finish(pages))
    }

    /// The node of every URI starting with `prefix`, in URI order, searched
    /// as [`Self::lookup`] searches.
    ///
    /// # Errors
    ///
    /// `corrupt` when a read block is malformed or a URI maps to node 0.
    pub fn prefix_nodes(
        &self,
        prefix: &str,
        known: &FetchedRanges,
        granule: u64,
    ) -> Result<Search<Vec<NodeId>>> {
        let key = prefix.as_bytes();
        let mut probe = Probe::new(known, granule);
        let mut out = Vec::new();
        if let Some(r) = self
            .prefix_blocks(&mut probe, key)?
            .filter(|r| !r.is_empty())
        {
            let run = self.block_range(r.start)?.start..self.block_range(r.end - 1)?.end;
            if let Some(bytes) = probe.bytes(&self.ustr, run)? {
                let (mut buf, mut pos) = (Vec::new(), 0usize);
                while pos < bytes.len() {
                    let d = decode(bytes, pos, &mut buf)?;
                    if buf.starts_with(key) {
                        out.push(NodeId::new(d.node).ok_or_else(|| corrupt("URI maps to node 0"))?);
                    } else if buf.as_slice() > key {
                        break;
                    }
                    pos = d.next;
                }
            }
        }
        Ok(probe.finish(out))
    }
}

/// The node of `key` in one block of `ustr`, scanned from its first URI.
fn scan(block: &[u8], key: &[u8]) -> Result<Option<NodeId>> {
    let (mut buf, mut pos) = (Vec::new(), 0usize);
    while pos < block.len() {
        let d = decode(block, pos, &mut buf)?;
        match buf.as_slice().cmp(key) {
            std::cmp::Ordering::Equal => return Ok(NodeId::new(d.node)),
            std::cmp::Ordering::Greater => return Ok(None),
            std::cmp::Ordering::Less => pos = d.next,
        }
    }
    Ok(None)
}
