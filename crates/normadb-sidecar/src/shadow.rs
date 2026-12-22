//! The on-disk form of shadow records (spec 04 §4.1), shared by the
//! temporal sidecar (`sord`, `soff`, `srec`) and the state patch (`soff`,
//! `srec`).
//!
//! A record is 12 bytes, little-endian: `from: i32, to: i32, a: i32`.

use normadb_types::{Assertion, Day, Result, ShadowRecord};

use crate::le::{corrupt, invalid, rd_i32, rd_u64, u64_to_usize};

/// Size of one encoded shadow record.
pub(crate) const SHADOW_RECORD_LEN: usize = 12;

/// Appends the encoding of `r`.
#[inline]
pub(crate) fn push_record(out: &mut Vec<u8>, r: &ShadowRecord) {
    out.extend_from_slice(&r.from.0.to_le_bytes());
    out.extend_from_slice(&r.to.0.to_le_bytes());
    out.extend_from_slice(&r.a.0.to_le_bytes());
}

/// Decodes one 12-byte record (no bounds checks: the array is exact).
#[inline]
pub(crate) fn decode_record(b: &[u8; SHADOW_RECORD_LEN]) -> ShadowRecord {
    let b: &[u8] = b;
    ShadowRecord {
        from: Day(rd_i32(b, 0)),
        to: Day(rd_i32(b, 4)),
        a: Day(rd_i32(b, 8)),
    }
}

/// Record `i` of an `srec` section (bounds checked by the caller).
#[inline]
#[track_caller]
pub(crate) fn record_at(srec: &[u8], i: usize) -> ShadowRecord {
    let at = i * SHADOW_RECORD_LEN;
    ShadowRecord {
        from: Day(rd_i32(srec, at)),
        to: Day(rd_i32(srec, at + 4)),
        a: Day(rd_i32(srec, at + 8)),
    }
}

/// The bytes of records `start..end` of an `srec` section, or an empty
/// slice when the range is not inside it (callers validate it first).
#[inline]
fn record_bytes(srec: &[u8], start: usize, end: usize) -> &[u8] {
    start
        .checked_mul(SHADOW_RECORD_LEN)
        .zip(end.checked_mul(SHADOW_RECORD_LEN))
        .and_then(|(a, b)| srec.get(a..b))
        .unwrap_or_default()
}

/// Records `start..end` of an `srec` section, read in place with
/// `chunks_exact` (no per-field bounds checks).
#[inline]
pub(crate) fn records_iter(
    srec: &[u8],
    start: usize,
    end: usize,
) -> impl ExactSizeIterator<Item = ShadowRecord> + '_ {
    record_bytes(srec, start, end)
        .chunks_exact(SHADOW_RECORD_LEN)
        .map(|c| decode_record(c.first_chunk().unwrap_or(&[0; SHADOW_RECORD_LEN])))
}

/// Decodes records `start..end` of an `srec` section.
pub(crate) fn records(srec: &[u8], start: usize, end: usize) -> Vec<ShadowRecord> {
    records_iter(srec, start, end).collect()
}

/// Decodes records `start..end` of an `srec` section into `out`, replacing
/// its contents and reusing its allocation (`mem-reuse-collections`).
pub(crate) fn records_into(srec: &[u8], start: usize, end: usize, out: &mut Vec<ShadowRecord>) {
    out.clear();
    out.extend(records_iter(srec, start, end));
}

/// Whether records `start..end` (sorted, disjoint) supersede on `day` under
/// `cutoff`: a record contains `day` and is active. Same rule as
/// [`normadb_types::is_superseded`], read in place.
pub(crate) fn superseded_in(
    srec: &[u8],
    start: usize,
    end: usize,
    day: Day,
    cutoff: Option<Day>,
) -> bool {
    debug_assert!(start <= end && end * SHADOW_RECORD_LEN <= srec.len());
    let (mut lo, mut hi) = (start, end);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if rd_i32(srec, mid * SHADOW_RECORD_LEN + 4) <= day.0 {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo < end && {
        let r = record_at(srec, lo);
        r.from <= day && r.active(cutoff)
    }
}

/// Checks the canonical-form invariants of one version's shadow list
/// (spec 04 §4.1): every record is non-empty and inside
/// `[valid_from, valid_to)`, records are sorted by `from` and disjoint, `a`
/// is a known day later than the version's own known `asserted_at`, and a
/// version whose `asserted_at` is unknown has no records (K9).
pub(crate) fn check_shadow_list(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    shadows: &[ShadowRecord],
) -> std::result::Result<(), &'static str> {
    if shadows.is_empty() {
        return Ok(());
    }
    let Some(own) = asserted_at.as_day() else {
        return Err("a version with an unknown asserted_at has shadow records");
    };
    let mut prev_to: Option<Day> = None;
    for r in shadows {
        if r.from >= r.to {
            return Err("empty shadow record");
        }
        if r.from < valid_from || r.to > valid_to {
            return Err("shadow record outside the valid interval");
        }
        if prev_to.is_some_and(|p| r.from < p) {
            return Err("shadow records are not sorted and disjoint");
        }
        if r.a.is_sentinel() || r.a <= own {
            return Err("shadow record assertion day is not a known day after the version's");
        }
        prev_to = Some(r.to);
    }
    Ok(())
}

/// [`check_shadow_list`] as a builder error.
pub(crate) fn check_input(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    shadows: &[ShadowRecord],
) -> Result<()> {
    check_shadow_list(valid_from, valid_to, asserted_at, shadows).map_err(invalid)
}

/// Validates a `soff` section of `n + 1` record-index offsets against an
/// `srec` section, returning the record count. Offsets must start at 0, be
/// non-decreasing (strictly increasing when `non_empty`), and end at the
/// record count.
pub(crate) fn check_offsets(soff: &[u8], n: usize, srec: &[u8], non_empty: bool) -> Result<usize> {
    let want = n.saturating_add(1).saturating_mul(8);
    if soff.len() != want {
        return Err(corrupt(format!(
            "soff has {} bytes, expected {want}",
            soff.len()
        )));
    }
    if !srec.len().is_multiple_of(SHADOW_RECORD_LEN) {
        return Err(corrupt("srec is not a whole number of records"));
    }
    let total = srec.len() / SHADOW_RECORD_LEN;
    if rd_u64(soff, 0) != 0 || u64_to_usize(rd_u64(soff, n * 8))? != total {
        return Err(corrupt("soff does not cover srec"));
    }
    let mut prev = 0u64;
    for c in soff.chunks_exact(8).skip(1) {
        let b = rd_u64(c, 0);
        if b < prev || (non_empty && prev == b) {
            return Err(corrupt("soff is not increasing"));
        }
        prev = b;
    }
    Ok(total)
}

/// Offset `i` of a validated `soff` section, as an index.
#[inline]
pub(crate) fn offset_at(soff: &[u8], i: usize) -> usize {
    usize::try_from(rd_u64(soff, i * 8)).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_place_record_readers_agree() {
        let recs: Vec<ShadowRecord> = (0..9)
            .map(|i| ShadowRecord {
                from: Day(i * 10),
                to: Day(i * 10 + 5),
                a: Day(1000 + i),
            })
            .collect();
        let mut srec = Vec::new();
        for r in &recs {
            push_record(&mut srec, r);
        }
        for start in 0..recs.len() {
            for end in start..=recs.len() {
                let by_index: Vec<ShadowRecord> =
                    (start..end).map(|i| record_at(&srec, i)).collect();
                assert_eq!(records(&srec, start, end), by_index);
                assert_eq!(records_iter(&srec, start, end).len(), end - start);
                let mut buf = vec![recs[0]; 3];
                records_into(&srec, start, end, &mut buf);
                assert_eq!(buf, by_index);
            }
        }
        assert_eq!(records_iter(&srec, 5, 100).len(), 0);
        assert_eq!(records_iter(&srec, usize::MAX, usize::MAX).len(), 0);
    }
}
