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

use bytes::Bytes;
use normadb_arith::bloom::BloomFilter;
use normadb_types::{NodeId, Result};

use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::le::{
    check_sorted, corrupt, element_count, invalid, partition_point, rd_u16, to_u64, try_rd_u16,
    u64_at, u64_to_usize,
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
        validate_ustr(&s.uidx, blocks, &s.ustr)?;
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

/// Checks a whole `ustr` against `uidx`: every index block starts at its
/// offset with `shared = 0`, every URI is UTF-8, maps to a node and sorts
/// strictly after the one before.
fn validate_ustr(uidx: &[u8], blocks: usize, ustr: &[u8]) -> Result<()> {
    let mut pos = 0usize;
    let mut i = 0usize;
    let mut prev: Vec<u8> = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    while pos < ustr.len() {
        if i.is_multiple_of(URI_BLOCK) {
            if i / URI_BLOCK >= blocks || u64_to_usize(u64_at(uidx, i / URI_BLOCK))? != pos {
                return Err(corrupt("uidx does not match ustr blocks"));
            }
            if try_rd_u16(ustr, pos).ok_or_else(|| corrupt("ustr truncated"))? != 0 {
                return Err(corrupt("ustr block does not start with shared = 0"));
            }
        }
        let d = decode_from(ustr, pos, &prev, &mut cur)?;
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
    Ok(())
}

#[cold]
#[inline(never)]
fn entry_out_of_bounds() -> normadb_types::NormaError {
    corrupt("ustr entry out of bounds")
}

mod lazy;

pub use lazy::LazyUriSidecar;

#[cfg(test)]
mod tests;
