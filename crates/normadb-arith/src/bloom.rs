//! The sidecar Bloom filter (spec 04 §2).
//!
//! * `m` bits: the smallest power of two not less than `10 × n` and not less
//!   than 64, for `n` keys; `k = 7` probes.
//! * For key bytes `b`: `h = xxHash64(b, seed 0)`, `h1 = h mod 2^32`,
//!   `h2 = h div 2^32`; probe `i` (0..7) sets bit `(h1 + i × h2) mod m`,
//!   computed exactly (in `u64`, where it cannot overflow).
//! * A `u32` key is its 4 little-endian bytes; a `u64` key its 8.
//!
//! **Byte layout** (the serialized section is exactly the bit array): bit `j`
//! is bit `j mod 8` (LSB first) of byte `j div 8`, so the filter is `m / 8`
//! bytes. The same convention is used by builders and readers.

use normadb_types::{NormaError, Result};

use crate::hash::xxhash64_seed0;

/// Number of probes per key.
pub const NUM_HASHES: u32 = 7;
/// Minimum number of bits.
pub const MIN_BITS: u64 = 64;
/// Bits per key before rounding up to a power of two.
pub const BITS_PER_KEY: u64 = 10;

/// A Bloom filter with the canonical parameters of spec 04 §2.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BloomFilter {
    /// Number of bits `m`: a power of two, at least 64.
    num_bits: u64,
    /// `m / 8` bytes, LSB-first bit order.
    bits: Vec<u8>,
}

/// The number of bits `m` for `n` keys.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `10 × n` or its next power of two
/// overflows `u64`.
pub fn bloom_bits_for(n: u64) -> Result<u64> {
    n.checked_mul(BITS_PER_KEY)
        .and_then(u64::checked_next_power_of_two)
        .map(|m| m.max(MIN_BITS))
        .ok_or_else(|| too_many_keys(n))
}

#[cold]
#[inline(never)]
fn too_many_keys(n: u64) -> NormaError {
    NormaError::arithmetic(format!("bloom filter for {n} keys is too large"))
}

/// The `k` probe positions of a key with hash `h` in a filter of `num_bits`
/// bits, lazily, in probe order `i = 0..k`.
///
/// Each position is exactly `(h1 + i × h2) mod num_bits`. When `num_bits` is
/// a power of two (always true for a [`BloomFilter`]) the reduction is done
/// with a mask, which is the same value for every input but avoids a 64-bit
/// division per probe.
///
/// # Panics
///
/// Panics if `num_bits` is 0 (division by zero).
#[inline]
fn probe_positions(h: u64, num_bits: u64) -> impl Iterator<Item = u64> {
    let h1 = h & 0xFFFF_FFFF;
    let h2 = h >> 32;
    let mask = num_bits.is_power_of_two().then(|| num_bits - 1);
    (0..u64::from(NUM_HASHES)).map(move |i| {
        let x = h1 + i * h2;
        match mask {
            Some(mask) => x & mask,
            None => x % num_bits,
        }
    })
}

/// The `k` bit positions probed for a key.
///
/// # Panics
///
/// Panics if `num_bits` is 0.
#[must_use]
pub fn bloom_probes(key: &[u8], num_bits: u64) -> [u64; NUM_HASHES as usize] {
    let mut out = [0u64; NUM_HASHES as usize];
    for (slot, bit) in out
        .iter_mut()
        .zip(probe_positions(xxhash64_seed0(key), num_bits))
    {
        *slot = bit;
    }
    out
}

impl BloomFilter {
    /// An empty filter sized for `n` keys.
    ///
    /// # Errors
    ///
    /// [`NormaError::arithmetic`] if the filter would not fit in `u64` bits
    /// or in the address space.
    pub fn with_capacity(n: u64) -> Result<Self> {
        let num_bits = bloom_bits_for(n)?;
        let len = usize::try_from(num_bits / 8)
            .map_err(|_| NormaError::arithmetic("bloom filter exceeds address space"))?;
        Ok(Self {
            num_bits,
            bits: vec![0; len],
        })
    }

    /// Builds a filter over a set of keys (`n` is the number of keys given).
    ///
    /// # Errors
    ///
    /// As [`Self::with_capacity`].
    pub fn from_keys<K: AsRef<[u8]>>(keys: &[K]) -> Result<Self> {
        let n =
            u64::try_from(keys.len()).map_err(|_| NormaError::arithmetic("too many bloom keys"))?;
        let mut f = Self::with_capacity(n)?;
        for k in keys {
            f.insert_bytes(k.as_ref());
        }
        Ok(f)
    }

    /// Reads a serialized filter. Its length must be `m / 8` bytes for a
    /// power-of-two `m ≥ 64`.
    ///
    /// # Errors
    ///
    /// [`NormaError::corrupt`] if the length does not describe a valid `m`.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let num_bits = u64::try_from(bytes.len())
            .ok()
            .and_then(|l| l.checked_mul(8))
            .ok_or_else(|| NormaError::corrupt("bloom filter too large"))?;
        if num_bits < MIN_BITS || !num_bits.is_power_of_two() {
            return Err(bad_length(bytes.len()));
        }
        Ok(Self {
            num_bits,
            bits: bytes.to_vec(),
        })
    }

    /// The serialized bit array.
    #[inline]
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }

    /// Consumes the filter, returning the serialized bit array.
    #[inline]
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.bits
    }

    /// The number of bits `m`.
    #[inline]
    #[must_use]
    pub fn num_bits(&self) -> u64 {
        self.num_bits
    }

    /// The probe positions of `key` in this filter.
    #[inline]
    fn probes(&self, key: &[u8]) -> impl Iterator<Item = u64> {
        probe_positions(xxhash64_seed0(key), self.num_bits)
    }

    #[inline]
    fn byte_and_mask(bit: u64) -> (usize, u8) {
        let idx = usize::try_from(bit / 8).unwrap_or(usize::MAX);
        (idx, 1u8 << (bit % 8))
    }

    /// Adds a key.
    pub fn insert_bytes(&mut self, key: &[u8]) {
        let num_bits = self.num_bits;
        for bit in probe_positions(xxhash64_seed0(key), num_bits) {
            let (i, mask) = Self::byte_and_mask(bit);
            self.bits[i] |= mask;
        }
    }

    /// Adds a `u32` key (4 little-endian bytes).
    #[inline]
    pub fn insert_u32(&mut self, key: u32) {
        self.insert_bytes(&key.to_le_bytes());
    }

    /// Adds a `u64` key (8 little-endian bytes).
    #[inline]
    pub fn insert_u64(&mut self, key: u64) {
        self.insert_bytes(&key.to_le_bytes());
    }

    /// False if the key was certainly never added.
    ///
    /// Probes are tested in order and the test stops at the first clear bit,
    /// so a definite miss usually costs one or two probes, not seven.
    #[must_use]
    pub fn may_contain_bytes(&self, key: &[u8]) -> bool {
        self.probes(key).all(|bit| {
            let (i, mask) = Self::byte_and_mask(bit);
            self.bits[i] & mask != 0
        })
    }

    /// [`Self::may_contain_bytes`] for a `u32` key.
    #[inline]
    #[must_use]
    pub fn may_contain_u32(&self, key: u32) -> bool {
        self.may_contain_bytes(&key.to_le_bytes())
    }

    /// [`Self::may_contain_bytes`] for a `u64` key.
    #[inline]
    #[must_use]
    pub fn may_contain_u64(&self, key: u64) -> bool {
        self.may_contain_bytes(&key.to_le_bytes())
    }
}

#[cold]
#[inline(never)]
fn bad_length(len: usize) -> NormaError {
    NormaError::corrupt(format!(
        "bloom filter of {len} bytes: bit count must be a power of two >= 64"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizing() {
        assert_eq!(bloom_bits_for(0).unwrap(), 64);
        assert_eq!(bloom_bits_for(6).unwrap(), 64);
        assert_eq!(bloom_bits_for(7).unwrap(), 128);
        assert_eq!(bloom_bits_for(100).unwrap(), 1024);
        assert_eq!(bloom_bits_for(1000).unwrap(), 16384);
        assert!(bloom_bits_for(u64::MAX).is_err());
        assert_eq!(
            BloomFilter::with_capacity(100).unwrap().as_bytes().len(),
            128
        );
    }

    #[test]
    fn probes_follow_spec_formula() {
        let key = b"abc";
        let h = xxhash64_seed0(key);
        let (h1, h2) = (h % (1 << 32), h / (1 << 32));
        let m = 1024u64;
        let expected: Vec<u64> = (0..7).map(|i| (h1 + i * h2) % m).collect();
        assert_eq!(bloom_probes(key, m).to_vec(), expected);
    }

    /// The mask fast path and the general modulo agree, and non-power-of-two
    /// sizes still use the exact spec formula.
    #[test]
    fn probes_mask_matches_modulo() {
        for key in [&b""[..], b"abc", b"\xff\x00\x13", &[7u8; 64]] {
            let h = xxhash64_seed0(key);
            let (h1, h2) = (h & 0xFFFF_FFFF, h >> 32);
            for m in [1u64, 2, 3, 64, 100, 1024, 1 << 40, (1 << 63) + 1, u64::MAX] {
                let expected: Vec<u64> = (0..7).map(|i| (h1 + i * h2) % m).collect();
                assert_eq!(bloom_probes(key, m).to_vec(), expected, "m = {m}");
            }
        }
    }

    #[test]
    fn empty_key_golden_probes_follow_from_its_xxh64_halves() {
        let h = xxhash64_seed0(b"");
        assert_eq!(h, 0xEF46_DB37_51D8_E999);
        assert_eq!(h & 0xFFFF_FFFF, 0x51D8_E999);
        assert_eq!(h >> 32, 0xEF46_DB37);
        assert_eq!((h & 0xFFFF_FFFF) % 64, 25);
        assert_eq!((h >> 32) % 64, 55);
        assert_eq!(bloom_probes(b"", 64), [25, 16, 7, 62, 53, 44, 35]);
    }

    #[test]
    fn layout_is_lsb_first() {
        let mut f = BloomFilter::with_capacity(0).unwrap();
        f.insert_bytes(b"");
        let mut expected = [0u8; 8];
        for bit in bloom_probes(b"", 64) {
            expected[usize::try_from(bit / 8).unwrap()] |= 1 << (bit % 8);
        }
        assert_eq!(f.as_bytes(), expected);
        assert_eq!(
            f.as_bytes(),
            [0x80, 0x00, 0x01, 0x02, 0x08, 0x10, 0x20, 0x40]
        );
    }

    #[test]
    fn membership_and_round_trip() {
        let keys: Vec<u64> = (0..1000).map(|i| i * 7919).collect();
        let mut f = BloomFilter::with_capacity(1000).unwrap();
        for &k in &keys {
            f.insert_u64(k);
        }
        assert!(keys.iter().all(|&k| f.may_contain_u64(k)));
        let fp = (1_000_000..1_010_000u64)
            .filter(|&k| f.may_contain_u64(k))
            .count();
        assert!(fp < 300, "false positives: {fp}");
        let g = BloomFilter::from_bytes(f.as_bytes()).unwrap();
        assert_eq!(g, f);

        let mut u = BloomFilter::with_capacity(1).unwrap();
        u.insert_u32(42);
        assert!(u.may_contain_u32(42));
        assert!(u.may_contain_bytes(&42u32.to_le_bytes()));
        let by_keys = BloomFilter::from_keys(&[42u32.to_le_bytes()]).unwrap();
        assert_eq!(by_keys, u);
    }

    #[test]
    fn rejects_bad_lengths() {
        assert!(BloomFilter::from_bytes(&[0; 4]).is_err());
        assert!(BloomFilter::from_bytes(&[0; 24]).is_err());
        assert!(BloomFilter::from_bytes(&[0; 8]).is_ok());
    }
}
