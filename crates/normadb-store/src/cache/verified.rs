//! Verified byte admission tokens: cache entries accept only bytes whose
//! length and SHA-256 matched an expected digest.

use bytes::Bytes;
use normadb_types::{NormaError, Result, Sha256};

/// Bytes whose length and SHA-256 matched an expected value.
#[derive(Clone)]
pub(crate) struct VerifiedBytes(Bytes);

impl std::fmt::Debug for VerifiedBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedBytes")
            .field("len", &self.0.len())
            .finish_non_exhaustive()
    }
}

impl VerifiedBytes {
    /// Consumes the token and returns the verified bytes.
    #[must_use]
    pub(crate) fn into_bytes(self) -> Bytes {
        self.0
    }

    /// Borrows the verified bytes.
    #[must_use]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Checks `bytes` against an expected size and SHA-256, returning them as
/// [`VerifiedBytes`].
///
/// # Errors
///
/// `corrupt` when the size or SHA-256 of `bytes` does not match.
pub(crate) fn verify_hash(
    rel_path: &str,
    expected_size: u64,
    expected: &Sha256,
    bytes: Bytes,
) -> Result<VerifiedBytes> {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: size {size} does not match the recorded size {expected_size}"
        )));
    }
    let actual = Sha256::digest(&bytes);
    if actual != *expected {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: sha256 {actual} does not match the recorded sha256 {expected}"
        )));
    }
    Ok(VerifiedBytes(bytes))
}
