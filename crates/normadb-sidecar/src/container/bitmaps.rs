use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use normadb_arith::roaring_canon::{deserialize_portable_roaring, serialize_canonical_roaring};
use normadb_types::Result;
use roaring::RoaringBitmap;

use crate::le::{corrupt, invalid, rd_u32, rd_u64, to_u64, try_rd_u16, u64_to_usize};

/// Builds a bitmap directory: the `dir` and `data` sections of spec 04 §2.
///
/// Keys are sorted by bytes; bitmaps use the canonical Roaring form and are
/// concatenated in key order, each `offset` relative to the start of `data`.
#[derive(Clone, Debug, Default)]
pub struct BitmapDirectoryBuilder {
    entries: BTreeMap<Vec<u8>, RoaringBitmap>,
}

impl BitmapDirectoryBuilder {
    /// An empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `member` to the bitmap named `key`, creating it if needed.
    pub fn insert(&mut self, key: impl AsRef<[u8]>, member: u32) {
        let key = key.as_ref();
        if let Some(bm) = self.entries.get_mut(key) {
            bm.insert(member);
        } else {
            let mut bm = RoaringBitmap::new();
            bm.insert(member);
            self.entries.insert(key.to_vec(), bm);
        }
    }

    /// Sets the bitmap named `key` (replacing any previous one).
    pub fn set(&mut self, key: impl Into<Vec<u8>>, bitmap: RoaringBitmap) {
        self.entries.insert(key.into(), bitmap);
    }

    /// The number of keys.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if there are no keys.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Encodes `(dir, data)`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when there are more than `u32::MAX` keys or a key
    /// is longer than 65,535 bytes.
    pub fn encode(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let count = u32::try_from(self.entries.len())
            .map_err(|_| invalid("too many bitmap directory keys"))?;
        let mut dir = count.to_le_bytes().to_vec();
        let mut data = Vec::new();
        for (key, bm) in &self.entries {
            let key_len = u16::try_from(key.len())
                .map_err(|_| invalid("bitmap directory key longer than 65535 bytes"))?;
            let bytes = serialize_canonical_roaring(bm);
            dir.extend_from_slice(&key_len.to_le_bytes());
            dir.extend_from_slice(key);
            dir.extend_from_slice(&to_u64(data.len()).to_le_bytes());
            dir.extend_from_slice(&to_u64(bytes.len()).to_le_bytes());
            data.extend_from_slice(&bytes);
        }
        Ok((dir, data))
    }
}

#[derive(Clone, Debug)]
struct DirEntry {
    key: Range<usize>,
    data: Range<usize>,
}

/// A parsed bitmap directory over its `dir` and `data` sections.
///
/// Each bitmap is decoded at most once through [`BitmapDirectory::decoded`]
/// and kept beside its bytes, so the memo is bounded by the directory
/// itself; clones share it.
#[derive(Clone, Debug)]
pub struct BitmapDirectory {
    dir: Bytes,
    data: Bytes,
    entries: Vec<DirEntry>,
    memo: Arc<[OnceLock<RoaringBitmap>]>,
}

impl BitmapDirectory {
    /// Parses and validates a directory: keys strictly ascending, bitmaps
    /// contiguous in key order and covering `data` exactly.
    ///
    /// # Errors
    ///
    /// `corrupt` when `dir` is truncated or has trailing bytes, keys are not
    /// strictly ascending, or the offsets are not contiguous over `data`.
    pub fn parse(dir: Bytes, data: Bytes) -> Result<Self> {
        if dir.len() < 4 {
            return Err(corrupt("bitmap directory shorter than its count"));
        }
        let count = crate::le::ux(rd_u32(&dir, 0));
        let mut entries: Vec<DirEntry> = Vec::with_capacity(count.min(dir.len() / 18));
        let mut pos = 4usize;
        let mut expected_off = 0u64;
        for _ in 0..count {
            let Some(key_len) = try_rd_u16(&dir, pos) else {
                return Err(corrupt("bitmap directory truncated"));
            };
            let key = pos + 2..pos + 2 + usize::from(key_len);
            if key.end + 16 > dir.len() {
                return Err(corrupt("bitmap directory truncated"));
            }
            let off = rd_u64(&dir, key.end);
            let len = rd_u64(&dir, key.end + 8);
            if off != expected_off {
                return Err(corrupt("bitmap directory offsets are not contiguous"));
            }
            expected_off = off
                .checked_add(len)
                .ok_or_else(|| corrupt("bitmap directory overflow"))?;
            if let Some(prev) = entries.last() {
                if dir.get(prev.key.clone()) >= dir.get(key.clone()) {
                    return Err(corrupt("bitmap directory keys are not strictly ascending"));
                }
            }
            pos = key.end + 16;
            entries.push(DirEntry {
                key,
                data: u64_to_usize(off)?..u64_to_usize(expected_off)?,
            });
        }
        if pos != dir.len() {
            return Err(corrupt("trailing bytes in bitmap directory"));
        }
        if expected_off != to_u64(data.len()) {
            return Err(corrupt("bitmap directory does not cover its data section"));
        }
        let memo = entries.iter().map(|_| OnceLock::new()).collect();
        Ok(Self {
            dir,
            data,
            entries,
            memo,
        })
    }

    /// The number of keys.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True if there are no keys.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The key bytes of an entry (validated on parse).
    #[inline]
    fn key_of(&self, e: &DirEntry) -> &[u8] {
        self.dir.get(e.key.clone()).unwrap_or_default()
    }

    /// Every key, in byte order.
    pub fn keys(&self) -> impl ExactSizeIterator<Item = &[u8]> + '_ {
        self.entries.iter().map(|e| self.key_of(e))
    }

    fn index_of(&self, key: &[u8]) -> Option<usize> {
        self.entries
            .binary_search_by(|e| self.key_of(e).cmp(key))
            .ok()
    }

    fn raw_at(&self, i: usize) -> Option<&[u8]> {
        self.data.get(self.entries.get(i)?.data.clone())
    }

    /// The serialized bitmap of a key, without decoding it.
    #[must_use]
    pub fn get_raw(&self, key: &[u8]) -> Option<&[u8]> {
        self.raw_at(self.index_of(key)?)
    }

    /// The bitmap of a key, decoded on first use and memoized.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn decoded(&self, key: &[u8]) -> Result<Option<&RoaringBitmap>> {
        let Some(i) = self.index_of(key) else {
            return Ok(None);
        };
        let (Some(cell), Some(raw)) = (self.memo.get(i), self.raw_at(i)) else {
            return Ok(None);
        };
        if let Some(bm) = cell.get() {
            return Ok(Some(bm));
        }
        let bm = deserialize_portable_roaring(raw)?;
        Ok(Some(cell.get_or_init(|| bm)))
    }

    /// The bitmap of a key.
    ///
    /// # Errors
    ///
    /// `corrupt` when the stored bitmap does not deserialize.
    pub fn get(&self, key: &[u8]) -> Result<Option<RoaringBitmap>> {
        self.get_raw(key)
            .map(deserialize_portable_roaring)
            .transpose()
    }
}
