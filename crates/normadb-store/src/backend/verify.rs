//! Byte and file verification plus local-file reads.

use std::fs::File;
use std::sync::Arc;

use bytes::Bytes;
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use sha2::Digest as _;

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
    let actual = Sha256::digest(bytes);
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

#[cold]
#[inline(never)]
fn file_err(what: &str, e: &std::io::Error) -> NormaError {
    NormaError::new(ErrorCode::Unavailable, format!("{what}: {e}"))
}

fn digest_file(file: &File) -> Result<(u64, Sha256)> {
    let len = file
        .metadata()
        .map_err(|e| file_err("cannot stat a local file", &e))?
        .len();
    let mut hasher = sha2::Sha256::new();
    let mut offset = 0u64;
    while offset < len {
        let end = offset.saturating_add(FILE_HASH_CHUNK).min(len);
        hasher.update(&file.read_range(offset..end)?);
        offset = end;
    }
    Ok((len, Sha256(hasher.finalize().into())))
}

pub(super) async fn verify_file(
    rel_path: &str,
    file: Arc<File>,
    expected_size: u64,
    expected_sha256: Sha256,
) -> Result<()> {
    let (size, actual) = tokio::task::spawn_blocking(move || digest_file(&file))
        .await
        .map_err(|e| task_err("local file hashing task failed", &e))??;
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: local file has {size} bytes, expected {expected_size}"
        )));
    }
    if actual != expected_sha256 {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: local file sha256 {actual} does not match the expected sha256 \
             {expected_sha256}"
        )));
    }
    Ok(())
}

pub(crate) async fn read_local_file(file: Arc<File>) -> Result<Bytes> {
    tokio::task::spawn_blocking(move || -> Result<Bytes> {
        let len = file
            .metadata()
            .map_err(|e| file_err("cannot stat a local file", &e))?
            .len();
        Ok(file.read_range(0..len)?)
    })
    .await
    .map_err(|e| task_err("local file read task failed", &e))?
}
