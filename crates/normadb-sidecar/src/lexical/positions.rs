use std::collections::BTreeMap;
use std::ops::Range;

use bytes::Bytes;
use normadb_types::{PassageOrd, Result};
use roaring::RoaringBitmap;

use crate::le::{check_sorted, corrupt, expect_len_of, u64_at, u64_to_usize, ux};

use super::cursor::PostingsCursor;
use super::types::TermInfo;

/// The longest LEB128 encoding of a `u32`.
const MAX_VARINT_BYTES: usize = 5;

#[cold]
#[inline(never)]
fn bad_positions() -> normadb_types::NormaError {
    corrupt("malformed token positions")
}

/// Appends `v` as a minimal unsigned LEB128 varint.
pub(super) fn put_varint(out: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        out.push(u8::try_from(v & 0x7f).unwrap_or(0) | 0x80);
        v >>= 7;
    }
    out.push(u8::try_from(v).unwrap_or(0));
}

/// Reads a minimal unsigned LEB128 `u32` at `*at`, advancing it.
#[inline]
fn get_varint(b: &[u8], at: &mut usize) -> Result<u32> {
    let mut v = 0u32;
    for i in 0..MAX_VARINT_BYTES {
        let &byte = b.get(*at).ok_or_else(bad_positions)?;
        *at += 1;
        let part = u32::from(byte & 0x7f);
        if i == MAX_VARINT_BYTES - 1 && part > 0x0f {
            return Err(bad_positions());
        }
        v |= part << (7 * i);
        if byte & 0x80 == 0 {
            if byte == 0 && i > 0 {
                return Err(bad_positions());
            }
            return Ok(v);
        }
    }
    Err(bad_positions())
}

/// Appends the positions of one posting: the first absolute, each next one
/// as its gap to the previous one minus 1.
pub(super) fn put_positions(out: &mut Vec<u8>, positions: &[u32]) {
    let mut prev: Option<u32> = None;
    for &p in positions {
        put_varint(out, prev.map_or(p, |q| p - q - 1));
        prev = Some(p);
    }
}

/// Decodes the `tf` positions of one posting at `*at` into `out`.
fn read_positions(b: &[u8], at: &mut usize, tf: u32, out: &mut Vec<u32>) -> Result<()> {
    out.clear();
    let mut prev: Option<u32> = None;
    for _ in 0..tf {
        let v = get_varint(b, at)?;
        let p = match prev {
            None => v,
            Some(q) => q
                .checked_add(v)
                .and_then(|x| x.checked_add(1))
                .ok_or_else(bad_positions)?,
        };
        out.push(p);
        prev = Some(p);
    }
    Ok(())
}

/// The `pidx` section of a lexical sidecar with positions, validated
/// against its dictionary and the length of its `pos` section.
#[derive(Clone, Debug)]
pub(super) struct PositionsIndex {
    pidx: Bytes,
    pos_len: usize,
}

impl PositionsIndex {
    /// Validates `pidx` (one `u64` start offset per term, strictly
    /// ascending from 0, each below the `pos` length) for `terms` terms
    /// and a `pos` section of `pos_len` bytes.
    pub(super) fn validate(pidx: Bytes, terms: u32, pos_len: usize) -> Result<Self> {
        let n = ux(terms);
        expect_len_of(pidx.len(), 8, n, "pidx")?;
        check_sorted(n, true, |i| u64_at(&pidx, i), "pidx")?;
        let first = (n > 0).then(|| u64_at(&pidx, 0));
        let last = n.checked_sub(1).map(|i| u64_at(&pidx, i));
        let fits = last.map_or(pos_len == 0, |l| u64_to_usize(l).is_ok_and(|l| l < pos_len));
        if first.is_some_and(|f| f != 0) || !fits {
            return Err(corrupt("pidx does not cover pos"));
        }
        Ok(Self { pidx, pos_len })
    }

    /// The byte range of a term's positions within `pos`.
    pub(super) fn bounds(&self, info: &TermInfo) -> Result<Range<usize>> {
        let i = ux(info.ordinal);
        let n = self.pidx.len() / 8;
        if i >= n {
            return Err(corrupt("term ordinal past the positions index"));
        }
        let start = u64_to_usize(u64_at(&self.pidx, i))?;
        let end = match i + 1 {
            j if j < n => u64_to_usize(u64_at(&self.pidx, j))?,
            _ => self.pos_len,
        };
        Ok(start..end)
    }

    /// The bytes held in memory.
    pub(super) fn resident_bytes(&self) -> usize {
        self.pidx.len()
    }
}

/// Every posting of `cursor` whose passage is in `eligible`, with its
/// positions decoded from `pos` (the term's positions bytes): every
/// posting is walked, as each one's positions follow the previous ones.
fn eligible_positions(
    mut cursor: PostingsCursor<'_>,
    pos: &[u8],
    eligible: &RoaringBitmap,
) -> Result<BTreeMap<u32, Vec<u32>>> {
    let mut out = BTreeMap::new();
    let Some(max) = eligible.max() else {
        return Ok(out);
    };
    let mut at = 0usize;
    let mut buf = Vec::new();
    while let Some((p, tf)) = cursor.next_posting()? {
        if p.get() > max {
            return Ok(out);
        }
        read_positions(pos, &mut at, tf, &mut buf)?;
        if eligible.contains(p.get()) {
            out.insert(p.get(), buf.clone());
        }
    }
    if at != pos.len() {
        return Err(bad_positions());
    }
    Ok(out)
}

/// The passages of `eligible` in which the terms of `phrase`, in order,
/// occur at consecutive positions. `lists` gives a term's postings cursor
/// and positions bytes. Terms are walked rarest first, each over the
/// passages every earlier term matched.
pub(super) fn phrase_passages<'a>(
    phrase: &[TermInfo],
    eligible: &RoaringBitmap,
    lists: impl Fn(&TermInfo) -> Result<(PostingsCursor<'a>, &'a [u8])>,
) -> Result<RoaringBitmap> {
    let mut distinct: Vec<TermInfo> = phrase.to_vec();
    distinct.sort_by_key(|t| (t.df, t.ordinal));
    distinct.dedup_by_key(|t| t.ordinal);
    let mut candidates = eligible.clone();
    let mut positions: BTreeMap<u32, BTreeMap<u32, Vec<u32>>> = BTreeMap::new();
    for info in &distinct {
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let (cursor, pos) = lists(info)?;
        let found = eligible_positions(cursor, pos, &candidates)?;
        candidates = found.keys().copied().collect();
        positions.insert(info.ordinal, found);
    }
    let mut out = RoaringBitmap::new();
    for p in &candidates {
        let at = |i: usize| {
            phrase
                .get(i)
                .and_then(|t| positions.get(&t.ordinal))
                .and_then(|m| m.get(&p))
        };
        let Some(starts) = at(0) else {
            continue;
        };
        let matched = starts.iter().any(|&s| {
            (1..phrase.len()).all(|i| {
                let want = u32::try_from(i).ok().and_then(|i| s.checked_add(i));
                match (want, at(i)) {
                    (Some(w), Some(list)) => list.binary_search(&w).is_ok(),
                    _ => false,
                }
            })
        });
        if matched {
            out.insert(p);
        }
    }
    Ok(out)
}

/// Every posting of a term with its positions, in passage order.
pub(super) fn all_positions(
    cursor: PostingsCursor<'_>,
    pos: &[u8],
    docs: u32,
) -> Result<Vec<(PassageOrd, Vec<u32>)>> {
    let mut every = RoaringBitmap::new();
    every.insert_range(0..docs);
    Ok(eligible_positions(cursor, pos, &every)?
        .into_iter()
        .map(|(p, list)| (PassageOrd::new(p), list))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{get_varint, put_positions, put_varint, read_positions};

    #[test]
    fn varints_round_trip_and_reject_non_minimal_forms() {
        for v in [0u32, 1, 127, 128, 300, 16_383, 16_384, u32::MAX] {
            let mut b = Vec::new();
            put_varint(&mut b, v);
            let mut at = 0;
            assert_eq!(get_varint(&b, &mut at).unwrap(), v);
            assert_eq!(at, b.len());
        }
        for bad in [
            &[0x80u8, 0x00][..],
            &[0xff, 0xff, 0xff, 0xff, 0x1f],
            &[0x80],
            &[],
        ] {
            assert!(get_varint(bad, &mut 0).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn positions_round_trip() {
        let list = [0u32, 1, 5, 6, 1000];
        let mut b = Vec::new();
        put_positions(&mut b, &list);
        let (mut at, mut out) = (0, Vec::new());
        read_positions(&b, &mut at, 5, &mut out).unwrap();
        assert_eq!(out, list);
        assert_eq!(at, b.len());
    }
}
