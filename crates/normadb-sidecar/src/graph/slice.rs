use std::ops::Range;

use normadb_types::Result;

use crate::le::{corrupt, rd_i32};

use super::types::{entry_array, GraphEntry, ENTRY_LEN};

/// The entries encoded in `ents` (a whole number of entries), in order.
#[inline]
pub(super) fn decode_entries(ents: &[u8]) -> impl ExactSizeIterator<Item = GraphEntry> + '_ {
    ents.chunks_exact(ENTRY_LEN)
        .map(|c| GraphEntry::decode_array(entry_array(c)))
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
