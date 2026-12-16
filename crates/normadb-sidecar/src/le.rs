//! Little-endian encoding helpers shared by every sidecar.
//!
//! Readers keep section bytes as they are on disk and decode fixed-width
//! values on demand; these helpers do the bounds-checked arithmetic.
//!
//! The fixed-width readers ([`rd_u32`] and friends) are the innermost loop
//! of every sidecar reader. They take a byte offset the caller has already
//! validated against the section length on open, so they read through
//! [`slice::first_chunk`] (one bounds check, no per-byte checks) and route
//! the impossible out-of-bounds case to a cold, never-inlined panic that
//! keeps the hot path small.

use normadb_types::{NormaError, Result};

/// A `corrupt` error with a sidecar prefix.
///
/// Error construction is cold: it is kept out of line so the validation
/// loops that call it stay small (`opt-inline-never-cold`).
#[cold]
#[inline(never)]
pub(crate) fn corrupt(msg: impl Into<String>) -> NormaError {
    NormaError::corrupt(format!("sidecar: {}", msg.into()))
}

/// An `invalid_request` error with a sidecar prefix (bad builder input).
#[cold]
#[inline(never)]
pub(crate) fn invalid(msg: impl Into<String>) -> NormaError {
    NormaError::invalid_request(format!("sidecar: {}", msg.into()))
}

/// `usize` → `u32`, failing with `invalid_request` past `u32::MAX`.
#[inline]
pub(crate) fn to_u32(v: usize, what: &str) -> Result<u32> {
    u32::try_from(v).map_err(|_| invalid(format!("{what} exceeds u32: {v}")))
}

/// `usize` → `u64` (lossless on every supported target).
#[inline]
pub(crate) fn to_u64(v: usize) -> u64 {
    u64::try_from(v).unwrap_or(u64::MAX)
}

/// `u32` → `usize` (lossless on every supported target).
#[inline]
pub(crate) fn ux(v: u32) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// `u64` → `usize`, failing with `corrupt` if it does not fit.
#[inline]
pub(crate) fn u64_to_usize(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| corrupt(format!("value {v} exceeds the address space")))
}

/// The number of `width`-byte elements in a section, which must divide it.
pub(crate) fn element_count(bytes: &[u8], width: usize, section: &str) -> Result<usize> {
    element_count_len(bytes.len(), width, section)
}

pub(crate) fn element_count_len(len: usize, width: usize, section: &str) -> Result<usize> {
    if !len.is_multiple_of(width) {
        return Err(corrupt(format!(
            "section `{section}` has {len} bytes, not a multiple of {width}"
        )));
    }
    Ok(len / width)
}

pub(crate) fn expect_len_of(len: usize, width: usize, n: usize, section: &str) -> Result<()> {
    if n.checked_mul(width) != Some(len) {
        return Err(corrupt(format!(
            "section `{section}` has {len} bytes; expected {n} × {width}"
        )));
    }
    Ok(())
}

/// Requires a section to hold exactly `n` elements of `width` bytes.
pub(crate) fn expect_len(bytes: &[u8], width: usize, n: usize, section: &str) -> Result<()> {
    if n.checked_mul(width) != Some(bytes.len()) {
        return Err(corrupt(format!(
            "section `{section}` has {} bytes; expected {n} × {width}",
            bytes.len()
        )));
    }
    Ok(())
}

/// The out-of-bounds arm of the fixed-width readers. Reaching it is a bug:
/// every caller validates its offsets against the section length first.
#[cold]
#[inline(never)]
#[track_caller]
#[expect(
    clippy::panic,
    reason = "unreachable after open-time offset validation; a hit is a bug"
)]
fn out_of_bounds(at: usize, n: usize, len: usize) -> ! {
    panic!(
        "BUG: sidecar {n}-byte read at offset {at} past the end of a {len}-byte buffer \
         (offsets are validated on open)"
    )
}

/// The `N` bytes at offset `at`.
#[inline(always)]
#[track_caller]
fn arr<const N: usize>(b: &[u8], at: usize) -> [u8; N] {
    match b.get(at..).and_then(<[u8]>::first_chunk::<N>) {
        Some(a) => *a,
        None => out_of_bounds(at, N, b.len()),
    }
}

/// The `u16` at byte offset `at`.
///
/// # Panics
///
/// Panics if `at + 2` is past the end of `b`; callers validate offsets.
#[inline]
#[track_caller]
pub(crate) fn rd_u16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(arr(b, at))
}

/// The `u32` at byte offset `at` (same contract as [`rd_u16`]).
#[inline]
#[track_caller]
pub(crate) fn rd_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(arr(b, at))
}

/// The `i32` at byte offset `at` (same contract as [`rd_u16`]).
#[inline]
#[track_caller]
pub(crate) fn rd_i32(b: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(arr(b, at))
}

/// The `u64` at byte offset `at` (same contract as [`rd_u16`]).
#[inline]
#[track_caller]
pub(crate) fn rd_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(arr(b, at))
}

/// The `u16` at byte offset `at`, or `None` when it is out of bounds. For
/// offsets that have not been validated.
#[inline]
pub(crate) fn try_rd_u16(b: &[u8], at: usize) -> Option<u16> {
    b.get(at..)
        .and_then(<[u8]>::first_chunk::<2>)
        .map(|a| u16::from_le_bytes(*a))
}

/// Element `i` of a `u32` array.
#[inline]
#[track_caller]
pub(crate) fn u32_at(b: &[u8], i: usize) -> u32 {
    rd_u32(b, i * 4)
}

/// Element `i` of an `i32` array.
#[inline]
#[track_caller]
pub(crate) fn i32_at(b: &[u8], i: usize) -> i32 {
    rd_i32(b, i * 4)
}

/// Element `i` of a `u64` array.
#[inline]
#[track_caller]
pub(crate) fn u64_at(b: &[u8], i: usize) -> u64 {
    rd_u64(b, i * 8)
}

/// Encodes a sequence of `u32`s, allocating once.
pub(crate) fn u32s_from(it: impl ExactSizeIterator<Item = u32>) -> Vec<u8> {
    let mut out = Vec::with_capacity(it.len().saturating_mul(4));
    for x in it {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

/// Encodes a sequence of `i32`s, allocating once.
pub(crate) fn i32s_from(it: impl ExactSizeIterator<Item = i32>) -> Vec<u8> {
    let mut out = Vec::with_capacity(it.len().saturating_mul(4));
    for x in it {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

/// Encodes a sequence of `u64`s, allocating once.
pub(crate) fn u64s_from(it: impl ExactSizeIterator<Item = u64>) -> Vec<u8> {
    let mut out = Vec::with_capacity(it.len().saturating_mul(8));
    for x in it {
        out.extend_from_slice(&x.to_le_bytes());
    }
    out
}

/// Encodes a `u32` slice.
pub(crate) fn u32s(v: &[u32]) -> Vec<u8> {
    u32s_from(v.iter().copied())
}

/// Encodes an `i32` slice.
pub(crate) fn i32s(v: &[i32]) -> Vec<u8> {
    i32s_from(v.iter().copied())
}

/// Encodes a `u64` slice.
pub(crate) fn u64s(v: &[u64]) -> Vec<u8> {
    u64s_from(v.iter().copied())
}

/// The first index in `0..n` for which `pred` is false, given that `pred` is
/// true for a prefix and false for the rest.
#[inline]
pub(crate) fn partition_point(n: usize, mut pred: impl FnMut(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0usize, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Requires `f(i) <= f(i + 1)` for every `i` (or `<` when `strict`).
pub(crate) fn check_sorted<T: Ord>(
    n: usize,
    strict: bool,
    f: impl Fn(usize) -> T,
    section: &str,
) -> Result<()> {
    for i in 1..n {
        let (a, b) = (f(i - 1), f(i));
        if a > b || (strict && a == b) {
            return Err(corrupt(format!(
                "section `{section}` is not sorted at position {i}"
            )));
        }
    }
    Ok(())
}

/// Bit-packs `values` LSB-first at `bits` each, padded with zero bits to a
/// whole byte. `bits == 0` writes nothing.
pub(crate) fn pack_bits(out: &mut Vec<u8>, values: &[u32], bits: u8) {
    if bits == 0 {
        return;
    }
    let mut acc: u64 = 0;
    let mut n: u32 = 0;
    for &v in values {
        acc |= u64::from(v) << n;
        n += u32::from(bits);
        while n >= 8 {
            out.push((acc & 0xFF) as u8);
            acc >>= 8;
            n -= 8;
        }
    }
    if n > 0 {
        out.push((acc & 0xFF) as u8);
    }
}

/// Bytes used by [`pack_bits`] for `count` values of `bits` each
/// (saturating, so an untrusted `count` cannot overflow).
#[inline]
pub(crate) fn packed_len(count: usize, bits: u8) -> usize {
    count.saturating_mul(usize::from(bits)).div_ceil(8)
}

/// Reads `count` values of `bits` each, packed LSB-first, from `b`, which
/// must hold at least [`packed_len`] bytes (callers check the block size
/// first; a short buffer reads as zero bits rather than panicking).
pub(crate) fn unpack_bits(b: &[u8], count: usize, bits: u8, out: &mut Vec<u32>) {
    if bits == 0 {
        out.extend(std::iter::repeat_n(0, count));
        return;
    }
    debug_assert!(
        b.len() >= packed_len(count, bits),
        "packed buffer too short"
    );
    out.reserve(count);
    let width = u32::from(bits);
    let mask: u64 = (1u64 << bits) - 1;
    let mut acc: u64 = 0;
    let mut n: u32 = 0;
    let mut bytes = b.iter().copied();
    for _ in 0..count {
        while n < width {
            acc |= u64::from(bytes.next().unwrap_or(0)) << n;
            n += 8;
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the mask keeps at most 32 bits"
        )]
        out.push((acc & mask) as u32);
        acc >>= bits;
        n -= width;
    }
}

/// The minimum number of bits that holds `v` (0 for 0).
#[inline]
pub(crate) fn bit_width(v: u32) -> u8 {
    #[expect(clippy::cast_possible_truncation, reason = "at most 32")]
    let w = (u32::BITS - v.leading_zeros()) as u8;
    w
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bit_packing_round_trips() {
        for bits in 0u8..=32 {
            let max = if bits == 0 {
                0
            } else {
                u32::MAX >> (32 - bits)
            };
            let vals: Vec<u32> = (0..37u32)
                .map(|i| {
                    if bits == 0 {
                        0
                    } else {
                        i.wrapping_mul(2_654_435_761) & max
                    }
                })
                .collect();
            let mut out = Vec::new();
            pack_bits(&mut out, &vals, bits);
            assert_eq!(out.len(), packed_len(vals.len(), bits));
            let mut back = Vec::new();
            unpack_bits(&out, vals.len(), bits, &mut back);
            assert_eq!(back, vals, "bits = {bits}");
        }
    }

    #[test]
    fn widths() {
        assert_eq!(bit_width(0), 0);
        assert_eq!(bit_width(1), 1);
        assert_eq!(bit_width(255), 8);
        assert_eq!(bit_width(256), 9);
        assert_eq!(bit_width(u32::MAX), 32);
    }

    #[test]
    fn lsb_first_layout() {
        let mut out = Vec::new();
        pack_bits(&mut out, &[1, 2, 3], 3);
        assert_eq!(out, vec![0b1101_0001, 0b0000_0000]);
    }

    #[test]
    fn encoders_match_reference_flat_map() {
        let a: Vec<u32> = (0..257u32).map(|i| i.wrapping_mul(0x9E37_79B9)).collect();
        let b: Vec<i32> = a.iter().map(|&x| x as i32).collect();
        let c: Vec<u64> = a.iter().map(|&x| u64::from(x) << 17 | 3).collect();
        let r32: Vec<u8> = a.iter().flat_map(|x| x.to_le_bytes()).collect();
        let ri32: Vec<u8> = b.iter().flat_map(|x| x.to_le_bytes()).collect();
        let r64: Vec<u8> = c.iter().flat_map(|x| x.to_le_bytes()).collect();
        assert_eq!(u32s(&a), r32);
        assert_eq!(i32s(&b), ri32);
        assert_eq!(u64s(&c), r64);
        assert_eq!(u32s_from(a.iter().copied()).capacity(), a.len() * 4);
        assert!(u32s(&[]).is_empty());
    }

    #[test]
    fn fixed_width_readers() {
        let b = [1u8, 2, 3, 4, 5, 6, 7, 8, 9];
        assert_eq!(rd_u16(&b, 7), u16::from_le_bytes([8, 9]));
        assert_eq!(rd_u32(&b, 5), u32::from_le_bytes([6, 7, 8, 9]));
        assert_eq!(rd_u64(&b, 1), u64::from_le_bytes([2, 3, 4, 5, 6, 7, 8, 9]));
        assert_eq!(try_rd_u16(&b, 7), Some(u16::from_le_bytes([8, 9])));
        assert_eq!(try_rd_u16(&b, 8), None);
        assert_eq!(try_rd_u16(&b, usize::MAX), None);
    }

    #[test]
    #[should_panic(expected = "BUG: sidecar 4-byte read")]
    fn fixed_width_reader_out_of_bounds_is_a_bug() {
        let _ = rd_u32(&[0u8; 3], 0);
    }

    #[test]
    fn packed_len_saturates() {
        assert_eq!(packed_len(usize::MAX, 32), usize::MAX.div_ceil(8));
        assert_eq!(packed_len(3, 3), 2);
    }
}
