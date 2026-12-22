//! Byte and file verification plus local-file reads.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use sha2::Digest as _;

use crate::multipart::part_ranges;
use crate::offload::hash_in_place;

/// Checks `bytes` against a recorded size and SHA-256; a mismatch is
/// `corrupt`.
///
/// # Errors
///
/// `corrupt` when the size or SHA-256 of `bytes` does not match.
pub fn verify_bytes(
    rel_path: &str,
    bytes: &[u8],
    expected_size: u64,
    expected_sha256: Sha256,
) -> Result<()> {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: size {size} does not match the recorded size {expected_size}"
        )));
    }
    let actual = hash_in_place(bytes, Sha256::digest);
    if actual != expected_sha256 {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: sha256 {actual} does not match the recorded sha256 {expected_sha256}"
        )));
    }
    Ok(())
}

const FILE_HASH_CHUNK: u64 = 8 * 1024 * 1024;

#[cold]
#[inline(never)]
pub(super) fn task_err(what: &str, e: &tokio::task::JoinError) -> NormaError {
    NormaError::new(ErrorCode::Unavailable, format!("{what}: {e}"))
}

/// Reads `range` of `source` on Tokio's blocking pool.
pub(crate) async fn read_source(
    source: &Arc<dyn ByteRangeReader>,
    range: Range<u64>,
) -> Result<Bytes> {
    let source = Arc::clone(source);
    tokio::task::spawn_blocking(move || Ok(source.read_range(range)?))
        .await
        .map_err(|e| task_err("local file read task failed", &e))?
}

/// Checks `source` against an expected size and SHA-256, hashed chunk by
/// chunk; a mismatch is `corrupt`.
pub(super) async fn verify_source(
    rel_path: &str,
    source: &Arc<dyn ByteRangeReader>,
    expected_size: u64,
    expected_sha256: Sha256,
) -> Result<()> {
    let size = source.len();
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: the source has {size} bytes, expected {expected_size}"
        )));
    }
    let source = Arc::clone(source);
    let actual = tokio::task::spawn_blocking(move || -> Result<Sha256> {
        let mut hasher = sha2::Sha256::new();
        for chunk in part_ranges(size, FILE_HASH_CHUNK) {
            hasher.update(&source.read_range(chunk)?);
        }
        Ok(Sha256(hasher.finalize().into()))
    })
    .await
    .map_err(|e| task_err("local file hashing task failed", &e))??;
    if actual != expected_sha256 {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: source sha256 {actual} does not match the expected sha256 \
             {expected_sha256}"
        )));
    }
    Ok(())
}
