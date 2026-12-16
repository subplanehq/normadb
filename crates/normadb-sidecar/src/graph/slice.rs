use std::ops::Range;

use normadb_types::Result;

use crate::le::{corrupt, rd_i32};

use super::types::{entry_array, GraphEntry, ENTRY_LEN};

/// A node's adjacency slice in one file, read in place.
#[derive(Copy, Clone, Debug, Default)]
pub struct GraphSlice<'a> {
    pub(super) bytes: &'a [u8],
}

impl<'a> GraphSlice<'a> {
    /// The number of entries.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len() / ENTRY_LEN
    }

    /// True if empty.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Entry `i`.
    #[must_use]
    #[inline]
    pub fn get(&self, i: usize) -> Option<GraphEntry> {
        GraphEntry::try_decode(self.bytes.get(i.checked_mul(ENTRY_LEN)?..)?)
    }

    /// The entries `range` of the slice.
    #[must_use]
    #[inline]
    pub fn sub(&self, start: usize, end: usize) -> Self {
        let end = end.min(self.len());
        let start = start.min(end);
        GraphSlice {
            bytes: self
                .bytes
                .get(start * ENTRY_LEN..end * ENTRY_LEN)
                .unwrap_or_default(),
        }
    }

    /// The raw bytes.
    #[must_use]
    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Iterates over the entries in slice order.
    #[inline]
    #[must_use]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = GraphEntry> + 'a {
        self.bytes
            .chunks_exact(ENTRY_LEN)
            .map(|c| GraphEntry::decode_array(entry_array(c)))
    }
}

pub(super) fn entry_bytes(range: Range<usize>) -> Result<Range<usize>> {
    match (
        range.start.checked_mul(ENTRY_LEN),
        range.end.checked_mul(ENTRY_LEN),
    ) {
        (Some(a), Some(b)) if a <= b => Ok(a..b),
        _ => Err(corrupt("graph entry range out of bounds")),
    }
}

/// Checks every encoded entry of `ents` (a whole number of entries): the
/// reserved byte, the lifecycle code and the assertion days.
pub(super) fn check_entries(ents: &[u8]) -> Result<()> {
    for c in ents.chunks_exact(ENTRY_LEN) {
        if c[39] != 0 || c[37] > 3 {
            return Err(corrupt("graph entry with a bad lifecycle or reserved byte"));
        }
        if rd_i32(c, 16) == i32::MAX || rd_i32(c, 20) == i32::MAX {
            return Err(corrupt("graph entry with a DAY_MAX assertion day"));
        }
    }
    Ok(())
}
