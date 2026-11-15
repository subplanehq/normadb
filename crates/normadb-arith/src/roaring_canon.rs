//! Canonical 32-bit Roaring serialization (spec 04 §2).
//!
//! Bitmaps are stored in the 32-bit Roaring *portable* format
//! (<https://github.com/RoaringBitmap/RoaringFormatSpec>), in one canonical
//! form so that equal sets always have equal bytes:
//!
//! * a container is an **array** container if its cardinality is at most
//!   4096 and a **bitmap** container otherwise;
//! * it is replaced by a **run** container if and only if the run container's
//!   serialized size (`2 + 4 × runs`) is strictly smaller than that
//!   (`2 × cardinality` for an array, 8192 for a bitmap).
//!
//! The `roaring` crate's own `serialize_into` writes whatever container types
//! it happens to hold, so it is not canonical; this module writes the format
//! directly. Its output is read correctly by `RoaringBitmap::deserialize_from`
//! and by every other portable-format reader.
//!
//! Layout (all integers little-endian):
//!
//! ```text
//! no run containers:  u32 cookie = 12346, u32 size
//! some run containers: u32 cookie = 12347 | (size − 1) << 16,
//!                      run flags: ceil(size / 8) bytes, bit i (LSB first) set
//!                      if container i is a run container
//! per container:      u16 key, u16 cardinality − 1
//! offsets (if no run containers, or size ≥ 4):
//!                     u32 byte offset of each container from the start
//! containers:         array:  cardinality × u16, ascending
//!                     bitmap: 1024 × u64, bit j of word i is value 64i + j
//!                     run:    u16 runs, then runs × (u16 start, u16 length − 1)
//! ```

use normadb_types::{NormaError, Result};
use roaring::RoaringBitmap;

const SERIAL_COOKIE_NO_RUNCONTAINER: u32 = 12346;
const SERIAL_COOKIE: u16 = 12347;
const NO_OFFSET_THRESHOLD: usize = 4;
/// Largest cardinality stored as an array container.
pub const ARRAY_MAX_CARDINALITY: usize = 4096;
/// Serialized size of a bitmap container.
pub const BITMAP_CONTAINER_BYTES: usize = 8192;

/// The canonical type of one container.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ContainerKind {
    /// Sorted `u16` values.
    Array,
    /// A 65536-bit bitmap.
    Bitmap,
    /// Runs of consecutive values.
    Run,
}

/// The canonical container type for a cardinality and number of runs.
///
/// The run size `2 + 4 × runs` saturates instead of wrapping, so absurd
/// inputs can never be misclassified as a (smaller) run container.
#[inline]
#[must_use]
pub const fn canonical_kind(cardinality: usize, runs: usize) -> ContainerKind {
    let (base, base_size) = if cardinality <= ARRAY_MAX_CARDINALITY {
        (ContainerKind::Array, 2 * cardinality)
    } else {
        (ContainerKind::Bitmap, BITMAP_CONTAINER_BYTES)
    };
    if runs.saturating_mul(4).saturating_add(2) < base_size {
        ContainerKind::Run
    } else {
        base
    }
}

struct Container {
    key: u16,
    cardinality: usize,
    values_empty_if_full: Vec<u16>,
    runs_start_and_len_minus_one: Vec<(u16, u16)>,
    kind: ContainerKind,
}

impl Container {
    fn new(key: u16, values: Vec<u16>) -> Self {
        let mut runs: Vec<(u16, u16)> = Vec::new();
        for &v in &values {
            match runs.last_mut() {
                Some((start, len_minus_one))
                    if u32::from(*start) + u32::from(*len_minus_one) + 1 == u32::from(v) =>
                {
                    *len_minus_one += 1;
                }
                _ => runs.push((v, 0)),
            }
        }
        let cardinality = values.len();
        let kind = canonical_kind(cardinality, runs.len());
        Self {
            key,
            cardinality,
            values_empty_if_full: values,
            runs_start_and_len_minus_one: runs,
            kind,
        }
    }

    fn full(key: u16) -> Self {
        Self {
            key,
            cardinality: 65536,
            values_empty_if_full: Vec::new(),
            runs_start_and_len_minus_one: vec![(0, u16::MAX)],
            kind: ContainerKind::Run,
        }
    }

    fn serialized_size(&self) -> usize {
        match self.kind {
            ContainerKind::Array => 2 * self.cardinality,
            ContainerKind::Bitmap => BITMAP_CONTAINER_BYTES,
            ContainerKind::Run => 2 + 4 * self.runs_start_and_len_minus_one.len(),
        }
    }
}

#[inline]
const fn low16(v: u32) -> u16 {
    let [a, b, _, _] = v.to_le_bytes();
    u16::from_le_bytes([a, b])
}

#[inline]
const fn high16(v: u32) -> u16 {
    let [_, _, c, d] = v.to_le_bytes();
    u16::from_le_bytes([c, d])
}

/// The containers of a bitmap, in key order. Full containers are detected by
/// cardinality and never iterated, so dense bitmaps serialize quickly.
fn containers_of(bm: &RoaringBitmap) -> Vec<Container> {
    let mut out: Vec<Container> = Vec::new();
    let mut next = bm.min();
    while let Some(first) = next {
        let key = high16(first);
        let lo = u32::from(key) << 16;
        let hi = lo | 0xFFFF;
        let card = bm.range_cardinality(lo..=hi);
        if card == 65536 {
            out.push(Container::full(key));
        } else {
            let mut values = Vec::with_capacity(usize::try_from(card).unwrap_or(0));
            values.extend(bm.range(lo..=hi).map(low16));
            out.push(Container::new(key, values));
        }
        next = hi.checked_add(1).and_then(|n| bm.range(n..).next());
    }
    out
}

#[inline]
#[expect(
    clippy::expect_used,
    reason = "bounded by the 2^32 universe; a failure is a bug"
)]
fn to_u32(v: usize) -> u32 {
    u32::try_from(v).expect("BUG: roaring header field exceeds u32")
}

#[inline]
#[expect(
    clippy::expect_used,
    reason = "bounded by container limits; a failure is a bug"
)]
fn to_u16(v: usize) -> u16 {
    u16::try_from(v).expect("BUG: roaring container field exceeds u16")
}

/// Serializes a bitmap in canonical portable Roaring form.
#[must_use]
pub fn serialize_canonical_roaring(bm: &RoaringBitmap) -> Vec<u8> {
    let containers = containers_of(bm);
    let size = containers.len();
    let has_run = containers.iter().any(|c| c.kind == ContainerKind::Run);
    let with_offsets = !has_run || size >= NO_OFFSET_THRESHOLD;

    let mut header = if has_run { 4 + size.div_ceil(8) } else { 8 };
    header += 4 * size;
    if with_offsets {
        header += 4 * size;
    }
    let body: usize = containers.iter().map(Container::serialized_size).sum();
    let mut out = Vec::with_capacity(header + body);

    if has_run {
        out.extend_from_slice(&SERIAL_COOKIE.to_le_bytes());
        out.extend_from_slice(&to_u16(size - 1).to_le_bytes());
        out.extend(containers.chunks(8).map(|group| {
            group
                .iter()
                .enumerate()
                .filter(|(_, c)| c.kind == ContainerKind::Run)
                .fold(0u8, |byte, (bit, _)| byte | (1 << bit))
        }));
    } else {
        out.extend_from_slice(&SERIAL_COOKIE_NO_RUNCONTAINER.to_le_bytes());
        out.extend_from_slice(&to_u32(size).to_le_bytes());
    }
    for c in &containers {
        out.extend_from_slice(&c.key.to_le_bytes());
        out.extend_from_slice(&to_u16(c.cardinality - 1).to_le_bytes());
    }
    if with_offsets {
        let mut offset = header;
        for c in &containers {
            out.extend_from_slice(&to_u32(offset).to_le_bytes());
            offset += c.serialized_size();
        }
    }
    for c in &containers {
        match c.kind {
            ContainerKind::Array => {
                for v in &c.values_empty_if_full {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            ContainerKind::Bitmap => {
                let mut words = [0u64; 1024];
                for &v in &c.values_empty_if_full {
                    words[usize::from(v >> 6)] |= 1u64 << (v & 63);
                }
                for w in words {
                    out.extend_from_slice(&w.to_le_bytes());
                }
            }
            ContainerKind::Run => {
                out.extend_from_slice(&to_u16(c.runs_start_and_len_minus_one.len()).to_le_bytes());
                for &(start, len_minus_one) in &c.runs_start_and_len_minus_one {
                    out.extend_from_slice(&start.to_le_bytes());
                    out.extend_from_slice(&len_minus_one.to_le_bytes());
                }
            }
        }
    }
    debug_assert_eq!(out.len(), header + body);
    out
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

#[cold]
#[inline(never)]
fn corrupt(msg: &str) -> NormaError {
    NormaError::corrupt(format!("roaring bitmap: {msg}"))
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| corrupt("length overflow"))?;
        let s = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| corrupt("truncated"))?;
        self.pos = end;
        Ok(s)
    }

    /// The next `N` bytes as an array, with no panicking index.
    #[inline]
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let a = self
            .bytes
            .get(self.pos..)
            .and_then(<[u8]>::first_chunk::<N>)
            .ok_or_else(|| corrupt("truncated"))?;
        self.pos += N;
        Ok(*a)
    }

    #[inline]
    fn u16(&mut self) -> Result<u16> {
        self.array().map(u16::from_le_bytes)
    }

    #[inline]
    fn u32(&mut self) -> Result<u32> {
        self.array().map(u32::from_le_bytes)
    }

    /// `count` records of `N` bytes, read with one bounds check for all.
    #[inline]
    fn records<const N: usize>(
        &mut self,
        count: usize,
    ) -> Result<impl Iterator<Item = [u8; N]> + 'a> {
        let len = count
            .checked_mul(N)
            .ok_or_else(|| corrupt("length overflow"))?;
        Ok(self.take(len)?.chunks_exact(N).map(|c| {
            let mut a = [0u8; N];
            a.copy_from_slice(c);
            a
        }))
    }
}

#[inline]
const fn u16_le([a, b]: [u8; 2]) -> u16 {
    u16::from_le_bytes([a, b])
}

#[inline]
const fn u32_le(b: [u8; 4]) -> u32 {
    u32::from_le_bytes(b)
}

/// Reads any valid 32-bit portable Roaring serialization (canonical or not).
///
/// Every structural property is checked (lengths, offsets, key and value
/// order, cardinalities); trailing bytes are rejected.
///
/// # Errors
///
/// [`NormaError::corrupt`] for any malformed, truncated or trailing input.
pub fn deserialize_portable_roaring(bytes: &[u8]) -> Result<RoaringBitmap> {
    let mut r = Reader { bytes, pos: 0 };
    let cookie = r.u32()?;
    let (size, run_flags): (usize, Option<&[u8]>) = if cookie == SERIAL_COOKIE_NO_RUNCONTAINER {
        let size = usize::try_from(r.u32()?).map_err(|_| corrupt("size"))?;
        if size > 65536 {
            return Err(corrupt("more than 65536 containers"));
        }
        (size, None)
    } else if cookie & 0xFFFF == u32::from(SERIAL_COOKIE) {
        let size = usize::try_from(cookie >> 16).map_err(|_| corrupt("size"))? + 1;
        (size, Some(r.take(size.div_ceil(8))?))
    } else {
        return Err(corrupt("unknown cookie"));
    };
    let is_run =
        |i: usize| run_flags.is_some_and(|f| f.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0));

    let descr: Vec<(u16, usize)> = r
        .records::<4>(size)?
        .map(|[k0, k1, c0, c1]| (u16_le([k0, k1]), usize::from(u16_le([c0, c1])) + 1))
        .collect();
    if descr.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(corrupt("container keys are not strictly increasing"));
    }
    let offsets: Option<Vec<u32>> = if run_flags.is_none() || size >= NO_OFFSET_THRESHOLD {
        Some(r.records::<4>(size)?.map(u32_le).collect())
    } else {
        None
    };

    let mut bm = RoaringBitmap::new();
    for (i, &(key, card)) in descr.iter().enumerate() {
        if let Some(&o) = offsets.as_ref().and_then(|o| o.get(i)) {
            if usize::try_from(o).ok() != Some(r.pos) {
                return Err(corrupt("container offset mismatch"));
            }
        }
        let base = u32::from(key) << 16;
        if is_run(i) {
            let n_runs = usize::from(r.u16()?);
            let mut total = 0usize;
            let mut min_start_keeping_runs_ascending_and_disjoint = 0u32;
            for _ in 0..n_runs {
                let (start, len_minus_one) = (r.u16()?, r.u16()?);
                let end = u32::from(start) + u32::from(len_minus_one);
                if end > 0xFFFF || u32::from(start) < min_start_keeping_runs_ascending_and_disjoint
                {
                    return Err(corrupt("run out of order or out of range"));
                }
                min_start_keeping_runs_ascending_and_disjoint = end + 1;
                total += usize::from(len_minus_one) + 1;
                bm.insert_range(base + u32::from(start)..=base + end);
            }
            if total != card {
                return Err(corrupt("run container cardinality mismatch"));
            }
        } else if card <= ARRAY_MAX_CARDINALITY {
            for _ in 0..card {
                if !bm.push(base | u32::from(r.u16()?)) {
                    return Err(corrupt("array values are not strictly increasing"));
                }
            }
        } else {
            let mut count = 0usize;
            for (w, word) in (0u32..).zip(r.records::<8>(1024)?) {
                let mut word = u64::from_le_bytes(word);
                while word != 0 {
                    let bit = word.trailing_zeros();
                    word &= word - 1;
                    let _appended = bm.push(base | (w << 6) | bit);
                    count += 1;
                }
            }
            if count != card {
                return Err(corrupt("bitmap container cardinality mismatch"));
            }
        }
    }
    if r.pos != bytes.len() {
        return Err(corrupt("trailing bytes"));
    }
    Ok(bm)
}

/// Reads a bitmap and requires its bytes to be in canonical form; any other
/// valid encoding of the same set is rejected as `corrupt`.
///
/// # Errors
///
/// [`NormaError::corrupt`] for malformed input or a non-canonical encoding.
pub fn deserialize_canonical_roaring(bytes: &[u8]) -> Result<RoaringBitmap> {
    let bm = deserialize_portable_roaring(bytes)?;
    if serialize_canonical_roaring(&bm) != bytes {
        return Err(corrupt("not in canonical form"));
    }
    Ok(bm)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Set equality. `RoaringBitmap`'s `PartialEq` also compares the internal
    /// container representation (array vs run), so compare values instead.
    fn same(a: &RoaringBitmap, b: &RoaringBitmap) -> bool {
        a.len() == b.len() && a.iter().eq(b.iter())
    }

    fn check(bm: &RoaringBitmap) -> Vec<u8> {
        let bytes = serialize_canonical_roaring(bm);
        assert!(same(&deserialize_canonical_roaring(&bytes).unwrap(), bm));
        assert!(same(
            &RoaringBitmap::deserialize_from(&bytes[..]).unwrap(),
            bm
        ));
        let mut roaring_crate_non_canonical_output = Vec::new();
        bm.serialize_into(&mut roaring_crate_non_canonical_output)
            .unwrap();
        assert!(same(
            &deserialize_portable_roaring(&roaring_crate_non_canonical_output).unwrap(),
            bm
        ));
        bytes
    }

    #[test]
    fn empty() {
        let bytes = check(&RoaringBitmap::new());
        assert_eq!(bytes, [0x3a, 0x30, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn small_array_golden() {
        let bm: RoaringBitmap = [1u32, 5, 0x0001_0002].into_iter().collect();
        let bytes = check(&bm);
        let key_0_cardinality_minus_one_is_1 = [0, 0, 1, 0];
        let key_1_cardinality_minus_one_is_0 = [1, 0, 0, 0];
        let expected: Vec<u8> = [
            &12346u32.to_le_bytes()[..],
            &2u32.to_le_bytes(),
            &key_0_cardinality_minus_one_is_1,
            &key_1_cardinality_minus_one_is_0,
            &24u32.to_le_bytes(),
            &28u32.to_le_bytes(),
            &[1, 0, 5, 0],
            &[2, 0],
        ]
        .concat();
        assert_eq!(bytes, expected);
        let mut roaring_crate_array_only_output = Vec::new();
        bm.serialize_into(&mut roaring_crate_array_only_output)
            .unwrap();
        assert_eq!(bytes, roaring_crate_array_only_output);
    }

    #[test]
    fn run_container_golden_one_run_10_to_19_beats_array_6_to_20_bytes() {
        let bm: RoaringBitmap = (10u32..20).collect();
        let bytes = check(&bm);
        let size_minus_one = 0u16.to_le_bytes();
        let run_flags = [0x01];
        let key_0_cardinality_minus_one_is_9 = [0, 0, 9, 0];
        let expected: Vec<u8> = [
            &12347u16.to_le_bytes()[..],
            &size_minus_one,
            &run_flags,
            &key_0_cardinality_minus_one_is_9,
            &1u16.to_le_bytes(),
            &10u16.to_le_bytes(),
            &9u16.to_le_bytes(),
        ]
        .concat();
        assert_eq!(bytes, expected);
    }

    #[test]
    fn two_values_one_run_stay_array_since_run_6_bytes_exceed_array_4() {
        assert_eq!(canonical_kind(2, 1), ContainerKind::Array);
    }

    #[test]
    fn three_values_one_run_stay_array_since_6_bytes_is_not_strictly_smaller() {
        assert_eq!(canonical_kind(3, 1), ContainerKind::Array);
    }

    #[test]
    fn bitmap_becomes_run_at_2047_runs_8190_bytes_but_not_2048_runs_8194_bytes() {
        assert_eq!(canonical_kind(5000, 2047), ContainerKind::Run);
        assert_eq!(canonical_kind(5000, 2048), ContainerKind::Bitmap);
    }

    #[test]
    fn run_decision_boundary() {
        assert_eq!(canonical_kind(4, 1), ContainerKind::Run);
        assert_eq!(canonical_kind(4096, 1023), ContainerKind::Run);
        assert_eq!(canonical_kind(4096, 2047), ContainerKind::Run);
        assert_eq!(canonical_kind(4096, 2048), ContainerKind::Array);
        assert_eq!(canonical_kind(4097, 2047), ContainerKind::Run);

        let three: RoaringBitmap = (0u32..3).collect();
        assert_eq!(
            &serialize_canonical_roaring(&three)[..4],
            &12346u32.to_le_bytes()
        );
        let four: RoaringBitmap = (0u32..4).collect();
        assert_eq!(
            &serialize_canonical_roaring(&four)[..2],
            &12347u16.to_le_bytes()
        );
    }

    #[test]
    fn bitmap_container_every_other_value_32768_values_32768_runs() {
        let bm: RoaringBitmap = (0u32..65536).step_by(2).collect();
        let bytes = check(&bm);
        assert_eq!(bytes.len(), 8 + 4 + 4 + 8192);
        let mut theirs = Vec::new();
        bm.serialize_into(&mut theirs).unwrap();
        assert_eq!(bytes, theirs);
    }

    #[test]
    fn mixed_with_offsets_five_containers_some_runs_have_offsets() {
        let mut bm = RoaringBitmap::new();
        let container_0_full_and_container_1_partial = 0..100_000;
        bm.insert_range(container_0_full_and_container_1_partial);
        bm.insert(3 << 16 | 7);
        bm.extend((5u32 << 16..6 << 16).step_by(3));
        bm.insert_range(9 << 16..(9 << 16) + 5000);
        let bytes = check(&bm);
        assert_eq!(&bytes[..2], &12347u16.to_le_bytes());
    }

    #[test]
    fn full_container_is_one_6_byte_run() {
        let full: RoaringBitmap = (0u32..65536).collect();
        assert_eq!(serialize_canonical_roaring(&full).len(), 4 + 1 + 4 + 6);
        check(&full);
        let max: RoaringBitmap = [u32::MAX, 0].into_iter().collect();
        check(&max);
    }

    #[test]
    fn several_full_containers_including_last_are_6_byte_runs_each() {
        let mut fulls = RoaringBitmap::new();
        fulls.insert_range(0..3 << 16);
        fulls.insert_range(0xFFFF_0000..=u32::MAX);
        let bytes = check(&fulls);
        assert_eq!(bytes.len(), 4 + 1 + 4 * 4 + 4 * 4 + 6 * 4);
    }

    #[test]
    fn rejects_non_canonical_and_corrupt() {
        let roaring_crate_stores_as_array_but_canonical_is_run = 0u32..10;
        let bm: RoaringBitmap = roaring_crate_stores_as_array_but_canonical_is_run.collect();
        let mut theirs = Vec::new();
        bm.serialize_into(&mut theirs).unwrap();
        assert_ne!(theirs, serialize_canonical_roaring(&bm));
        assert!(same(&deserialize_portable_roaring(&theirs).unwrap(), &bm));
        assert!(deserialize_canonical_roaring(&theirs).is_err());

        let good = serialize_canonical_roaring(&[1u32, 5, 70_000].into_iter().collect());
        for cut in 0..good.len() {
            assert!(
                deserialize_portable_roaring(&good[..cut]).is_err(),
                "cut {cut}"
            );
        }
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(deserialize_portable_roaring(&trailing).is_err());
        let mut bad_cookie = good.clone();
        bad_cookie[0] ^= 1;
        assert!(deserialize_portable_roaring(&bad_cookie).is_err());
        let mut unsorted = good;
        unsorted[24..28].copy_from_slice(&[5, 0, 1, 0]);
        assert!(deserialize_portable_roaring(&unsorted).is_err());
    }

    proptest::proptest! {
        #[test]
        fn round_trips(values in proptest::collection::vec(0u32..300_000, 0..3000),
                       ranges in proptest::collection::vec((0u32..400_000, 0u32..9000), 0..4)) {
            let mut bm: RoaringBitmap = values.into_iter().collect();
            for (s, l) in ranges {
                bm.insert_range(s..s + l);
            }
            check(&bm);
        }
    }
}
