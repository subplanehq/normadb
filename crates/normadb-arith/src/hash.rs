//! Hash functions (spec 09 §2): SHA-256 for files, manifests, packs and
//! results; CRC32C (Castagnoli) for sidecar sections; xxHash64 with seed 0
//! for Bloom filters.

use normadb_types::Sha256;

/// SHA-256 of `bytes`.
#[inline]
#[must_use]
pub fn sha256(bytes: &[u8]) -> Sha256 {
    Sha256::digest(bytes)
}

/// CRC32C (Castagnoli) of `bytes`.
#[inline]
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

/// xxHash64 of `bytes` with seed 0.
#[inline]
#[must_use]
pub fn xxhash64_seed0(bytes: &[u8]) -> u64 {
    twox_hash::XxHash64::oneshot(0, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values() {
        assert_eq!(
            sha256(b"").to_hex(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256(b"abc").to_hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(xxhash64_seed0(b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(xxhash64_seed0(b"abc"), 0x44BC_2CF5_AD77_0999);
    }
}
