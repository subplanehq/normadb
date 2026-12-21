//! [`CachedByteRangeReader`]: a synchronous
//! [`normadb_canonical::ByteRangeReader`] over a verified, cached object.
//!
//! `normadb-canonical` reads Parquet through a synchronous trait, while the
//! object store is async. The reader bridges the two without ever panicking:
//!
//! 1. bytes already cached (pinned tier, ring, or prefetched) are served
//!    with no I/O and no runtime;
//! 2. inside a multi-thread Tokio runtime, the fetch runs under
//!    `tokio::task::block_in_place`;
//! 3. outside any runtime, the fetch runs on the runtime handle captured
//!    when the reader was made (or given with
//!    [`CachedByteRangeReader::with_handle`]);
//! 4. inside a current-thread runtime, blocking would deadlock, so a cache
//!    miss fails with `unavailable`. Use [`CachedByteRangeReader::prefetch`]
//!    (async) first, or [`CachedByteRangeReader::read_range_async`].

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{ByteRangeReader, CanonicalError};
use normadb_types::{ErrorCode, ErrorDetail, NormaError, Result};
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::backend::ObjectStoreClient;
use crate::cache::{TwoTierCache, Verification};
use crate::manifest::FileRef;

/// A verified, cached, synchronous byte-range reader over one object.
#[derive(Clone)]
pub struct CachedByteRangeReader {
    cache: Arc<TwoTierCache>,
    client: ObjectStoreClient,
    file: FileRef,
    verification: Verification,
    handle: Option<Handle>,
    prefetched: Option<Bytes>,
}

impl std::fmt::Debug for CachedByteRangeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedByteRangeReader")
            .field("file", &self.file)
            .field("verification", &self.verification)
            .field("prefetched", &self.prefetched.is_some())
            .finish()
    }
}

impl CachedByteRangeReader {
    /// A reader for `file`. Captures the current Tokio runtime handle, if
    /// any, for use from threads outside the runtime.
    #[must_use]
    pub fn new(cache: Arc<TwoTierCache>, client: ObjectStoreClient, file: FileRef) -> Self {
        Self {
            cache,
            client,
            file,
            verification: Verification::FullFile,
            handle: Handle::try_current().ok(),
            prefetched: None,
        }
    }

    /// Uses `handle` to run fetches from threads outside any runtime.
    #[must_use]
    pub fn with_handle(mut self, handle: Handle) -> Self {
        self.handle = Some(handle);
        self
    }

    /// Sets how range reads are verified before admission.
    #[must_use]
    pub fn with_verification(mut self, verification: Verification) -> Self {
        self.verification = verification;
        self
    }

    /// Reads and verifies the whole file now, so every later synchronous
    /// read is served from memory. Safe in any runtime flavour.
    ///
    /// # Errors
    ///
    /// The errors of [`TwoTierCache::read_file`].
    pub async fn prefetch(mut self) -> Result<Self> {
        let bytes = self.cache.read_file(&self.client, &self.file).await?;
        self.prefetched = Some(bytes);
        Ok(self)
    }

    /// The file this reader serves.
    #[must_use]
    pub fn file(&self) -> &FileRef {
        &self.file
    }

    /// Reads `range`, verified, asynchronously.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a range outside the file, and the errors of
    /// [`TwoTierCache::read_range`].
    pub async fn read_range_async(&self, range: Range<u64>) -> Result<Bytes> {
        if let Some(b) = &self.prefetched {
            return slice_of(&self.file, b, range);
        }
        self.cache
            .read_range(&self.client, &self.file, range, &self.verification)
            .await
    }

    fn read_range_blocking(&self, range: Range<u64>) -> Result<Bytes> {
        if let Some(b) = &self.prefetched {
            return slice_of(&self.file, b, range);
        }
        if let Some(b) = self.cache.lookup_range(&self.file, range.clone())? {
            return Ok(b);
        }
        let fut = self
            .cache
            .read_range(&self.client, &self.file, range, &self.verification);
        block_on_safely(self.handle.as_ref(), fut)?
    }
}

/// A zero-copy slice of prefetched bytes (`Bytes::slice` shares the buffer).
fn slice_of(file: &FileRef, bytes: &Bytes, range: Range<u64>) -> Result<Bytes> {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if range.start > range.end || range.end > len {
        return Err(NormaError::invalid_request(format!(
            "byte range {range:?} outside {} ({len} bytes)",
            file.path
        )));
    }
    let s = usize::try_from(range.start).map_err(|_| NormaError::invalid_request("range"))?;
    let e = usize::try_from(range.end).map_err(|_| NormaError::invalid_request("range"))?;
    Ok(bytes.slice(s..e))
}

/// The rule of the `unavailable` error for object-store I/O blocked on
/// from a thread that cannot block (a current-thread Tokio runtime, or no
/// runtime and no fallback handle): a defect of the caller that retrying
/// never clears.
pub const BLOCKING_RUNTIME_RULE: &str = "blocking_runtime";

#[cold]
#[inline(never)]
fn cannot_block(message: &str) -> NormaError {
    NormaError::with_details(
        ErrorCode::Unavailable,
        message,
        vec![ErrorDetail::rule(BLOCKING_RUNTIME_RULE, message)],
    )
}

/// Runs `fut` to completion from synchronous code without panicking:
/// `block_in_place` in a multi-thread runtime, the fallback `handle` outside
/// any runtime, and an `unavailable` error in a current-thread runtime.
///
/// # Errors
///
/// `unavailable` (rule [`BLOCKING_RUNTIME_RULE`]) when called inside a
/// current-thread Tokio runtime, or outside any runtime without a fallback
/// `handle`.
pub fn block_on_safely<F: Future>(handle: Option<&Handle>, fut: F) -> Result<F::Output> {
    match Handle::try_current() {
        Ok(current) => match current.runtime_flavor() {
            RuntimeFlavor::MultiThread => Ok(tokio::task::block_in_place(|| current.block_on(fut))),
            _ => Err(cannot_block(
                "cannot block on object-store I/O inside a current-thread Tokio runtime; \
                 prefetch the file or use the async read path",
            )),
        },
        Err(_) => match handle {
            Some(h) => Ok(h.block_on(fut)),
            None => Err(cannot_block(
                "no Tokio runtime available for object-store I/O",
            )),
        },
    }
}

impl ByteRangeReader for CachedByteRangeReader {
    fn len(&self) -> u64 {
        self.file.size
    }

    fn read_range(&self, range: Range<u64>) -> normadb_canonical::Result<Bytes> {
        if range.start > range.end || range.end > self.file.size {
            return Err(CanonicalError::InvalidInput(format!(
                "byte range {range:?} outside a file of {} bytes",
                self.file.size
            )));
        }
        self.read_range_blocking(range)
            .map_err(CanonicalError::from)
    }

    fn read_ranges(&self, ranges: &[Range<u64>]) -> normadb_canonical::Result<Vec<Bytes>> {
        if let Some(bad) = ranges
            .iter()
            .find(|r| r.start > r.end || r.end > self.file.size)
        {
            return Err(CanonicalError::InvalidInput(format!(
                "byte range {bad:?} outside a file of {} bytes",
                self.file.size
            )));
        }
        self.read_ranges_blocking(ranges)
            .map_err(CanonicalError::from)
    }
}

/// Range fetches one [`CachedByteRangeReader::read_ranges`] call keeps in
/// flight at once.
const RANGE_FETCH_CONCURRENCY: usize = 8;

impl CachedByteRangeReader {
    fn read_ranges_blocking(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if let Some(b) = &self.prefetched {
            return ranges
                .iter()
                .map(|r| slice_of(&self.file, b, r.clone()))
                .collect();
        }
        let mut out = Vec::with_capacity(ranges.len());
        let mut misses = Vec::new();
        for (i, r) in ranges.iter().enumerate() {
            let hit = self.cache.lookup_range(&self.file, r.clone())?;
            if hit.is_none() {
                misses.push((i, r.clone()));
            }
            out.push(hit);
        }
        if !misses.is_empty() {
            let fetches = misses.into_iter().map(|(i, r)| async move {
                let b = self
                    .cache
                    .read_range(&self.client, &self.file, r, &self.verification)
                    .await?;
                Ok::<_, NormaError>((i, b))
            });
            let fetched: Vec<(usize, Bytes)> = block_on_safely(
                self.handle.as_ref(),
                futures::stream::iter(fetches)
                    .buffered(RANGE_FETCH_CONCURRENCY)
                    .try_collect(),
            )??;
            for (i, b) in fetched {
                if let Some(slot) = out.get_mut(i) {
                    *slot = Some(b);
                }
            }
        }
        out.into_iter()
            .map(|b| b.ok_or_else(|| NormaError::corrupt("a range read returned no bytes")))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn blocking_in_a_current_thread_runtime_is_a_defect_not_an_outage() {
        let e = block_on_safely(None, async {}).unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
        assert_eq!(e.rule(), Some(BLOCKING_RUNTIME_RULE));
    }

    #[test]
    fn blocking_without_a_runtime_or_handle_is_a_defect() {
        let e = block_on_safely(None, async {}).unwrap_err();
        assert_eq!(e.rule(), Some(BLOCKING_RUNTIME_RULE));
    }
}
