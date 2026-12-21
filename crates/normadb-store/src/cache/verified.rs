//! Verified byte admission tokens: cache entries accept only bytes whose
//! length and SHA-256 matched an expected digest, or that are part of bytes
//! that did.

use std::collections::BTreeSet;
use std::ops::Range;

use bytes::{Bytes, BytesMut};
use normadb_types::{NormaError, Result, Sha256};

use crate::manifest::FileRef;

use super::RangeVerifier;

/// Bytes whose length and SHA-256 matched an expected value, or a part of
/// such bytes, with their own SHA-256 when it is already known.
#[derive(Clone)]
pub(crate) struct VerifiedBytes {
    bytes: Bytes,
    digest: Option<Sha256>,
}

impl std::fmt::Debug for VerifiedBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedBytes")
            .field("len", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

impl VerifiedBytes {
    fn with_digest(bytes: Bytes, digest: Sha256) -> Self {
        Self {
            bytes,
            digest: Some(digest),
        }
    }

    /// Consumes the token and returns the verified bytes.
    #[must_use]
    pub(crate) fn into_bytes(self) -> Bytes {
        self.bytes
    }

    /// Borrows the verified bytes.
    #[must_use]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The SHA-256 of the bytes, hashed only when not already known.
    #[must_use]
    pub(crate) fn digest(&self) -> Sha256 {
        self.digest.unwrap_or_else(|| Sha256::digest(&self.bytes))
    }

    /// The part `range` of the verified bytes (zero-copy); the whole range
    /// keeps the known digest. `None` when `range` is out of bounds.
    #[must_use]
    pub(crate) fn slice(&self, range: Range<usize>) -> Option<Self> {
        if range == (0..self.bytes.len()) {
            return Some(self.clone());
        }
        (range.start <= range.end && range.end <= self.bytes.len()).then(|| Self {
            bytes: self.bytes.slice(range),
            digest: None,
        })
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
    Ok(VerifiedBytes::with_digest(bytes, actual))
}

/// Checks `bytes`, read from `range` of `file`, with a caller-supplied
/// verifier and returns them with their SHA-256 hashed once.
///
/// # Errors
///
/// The verifier's error.
pub(crate) fn verify_with(
    verifier: &dyn RangeVerifier,
    file: &FileRef,
    range: Range<u64>,
    bytes: Bytes,
) -> Result<VerifiedBytes> {
    verifier.verify(file, range, &bytes)?;
    let digest = Sha256::digest(&bytes);
    Ok(VerifiedBytes::with_digest(bytes, digest))
}

/// The per-block digests of a streamed file and its kept blocks.
pub(crate) type StreamedBlocks = (Vec<Sha256>, Vec<(u64, VerifiedBytes)>);

/// A file streamed in order, cut into blocks of `block_len` bytes. Every
/// byte is hashed once into the whole-file SHA-256 and once into its
/// block's; the kept blocks are handed out only when the whole file
/// matches.
pub(crate) struct StreamedFile {
    block_len: usize,
    wanted: BTreeSet<u64>,
    whole: sha2::Sha256,
    total: u64,
    pending: BytesMut,
    digests: Vec<Sha256>,
    kept: Vec<(u64, VerifiedBytes)>,
}

impl StreamedFile {
    /// An empty stream keeping the blocks in `wanted`, with room for
    /// `blocks` digests.
    #[must_use]
    pub(crate) fn new(block_len: usize, wanted: BTreeSet<u64>, blocks: usize) -> Self {
        use sha2::Digest as _;
        let kept = Vec::with_capacity(wanted.len());
        Self {
            block_len,
            wanted,
            whole: sha2::Sha256::new(),
            total: 0,
            pending: BytesMut::new(),
            digests: Vec::with_capacity(blocks),
            kept,
        }
    }

    /// Bytes pushed so far.
    #[must_use]
    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    fn finish_block(&mut self, data: Bytes) {
        let idx = u64::try_from(self.digests.len()).unwrap_or(u64::MAX);
        let digest = Sha256::digest(&data);
        self.digests.push(digest);
        if self.wanted.contains(&idx) {
            self.kept
                .push((idx, VerifiedBytes::with_digest(data, digest)));
        }
    }

    /// Adds the next chunk of the file.
    pub(crate) fn push(&mut self, mut chunk: Bytes) {
        use sha2::Digest as _;
        self.whole.update(&chunk);
        self.total = self
            .total
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        while !chunk.is_empty() {
            if self.pending.is_empty() && chunk.len() >= self.block_len {
                let block = chunk.split_to(self.block_len);
                self.finish_block(block);
                continue;
            }
            if self.pending.capacity() == 0 {
                self.pending.reserve(self.block_len);
            }
            let take = (self.block_len - self.pending.len()).min(chunk.len());
            self.pending.extend_from_slice(&chunk.split_to(take));
            if self.pending.len() == self.block_len {
                let block = self.pending.split().freeze();
                self.finish_block(block);
            }
        }
    }

    /// Checks the streamed size and SHA-256 against `file` and returns the
    /// per-block digests and the kept blocks.
    ///
    /// # Errors
    ///
    /// `corrupt` when the size or SHA-256 does not match.
    pub(crate) fn finish(mut self, file: &FileRef) -> Result<StreamedBlocks> {
        use sha2::Digest as _;
        if !self.pending.is_empty() {
            let block = std::mem::take(&mut self.pending).freeze();
            self.finish_block(block);
        }
        if self.total != file.size {
            return Err(NormaError::corrupt(format!(
                "{}: size {} does not match the recorded size {}",
                file.path, self.total, file.size
            )));
        }
        let actual = Sha256(self.whole.finalize().into());
        if actual != file.sha256 {
            return Err(NormaError::corrupt(format!(
                "{}: sha256 {actual} does not match the recorded sha256 {}",
                file.path, file.sha256
            )));
        }
        Ok((self.digests, self.kept))
    }
}
