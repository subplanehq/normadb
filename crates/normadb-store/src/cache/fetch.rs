//! Async cache orchestration: verified object-store reads, single-flight
//! cold downloads, block fetching, and pinned-tier warming.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use normadb_types::{NormaError, Result, Sha256};

use crate::backend::ObjectStoreClient;
use crate::manifest::FileRef;

use super::flight::{await_cold_fetch, ColdFetch, ColdFetchRole};
use super::verified::verify_hash;
use super::{
    assemble, block_capacity, block_count, block_range, covering_blocks, len_u64, usize_of,
    BlockKey, FileKey, RangeVerifier, TwoTierCache, Verification, BLOCK_SIZE, COLD_FILL_MAX_BYTES,
    COLD_FILL_RING_DIVISOR,
};

fn slice_blocks(file: &FileRef, bytes: &Bytes, blocks: &[u64]) -> Result<Vec<(u64, Bytes)>> {
    if len_u64(bytes) != file.size {
        return Err(NormaError::corrupt(format!(
            "{}: {} bytes do not match the recorded size {}",
            file.path,
            bytes.len(),
            file.size
        )));
    }
    blocks
        .iter()
        .map(|&b| {
            let r = block_range(b, file.size);
            Ok((b, bytes.slice(usize_of(r.start)?..usize_of(r.end)?)))
        })
        .collect()
}

impl TwoTierCache {
    /// Loads `file` into the pinned tier for `holder` (verified), or adds the
    /// holder if already pinned. Concurrent cold loads of one file share a
    /// single download.
    ///
    /// # Errors
    ///
    /// The errors of [`ObjectStoreClient::get_verified`].
    pub async fn load_pinned(
        &self,
        client: &ObjectStoreClient,
        holder: Sha256,
        file: &FileRef,
    ) -> Result<Bytes> {
        let key = FileKey::of(file);
        if let Some(verified) = self.get_pinned_verified(&key) {
            self.pin_key(holder, &key);
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(verified.into_bytes());
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        loop {
            match self.join_cold_fetch(&key) {
                ColdFetchRole::Leader(guard) => {
                    if let Some(verified) = self.get_pinned_verified(&key) {
                        self.pin_key(holder, &key);
                        guard.publish(Ok(ColdFetch::Whole(verified.clone())));
                        return Ok(verified.into_bytes());
                    }
                    let fetched = client
                        .get(&file.path)
                        .await
                        .and_then(|bytes| verify_hash(&file.path, file.size, &file.sha256, bytes));
                    guard.publish(fetched.clone().map(ColdFetch::Whole));
                    let verified = fetched?;
                    let bytes = verified.clone().into_bytes();
                    self.admit_pinned(holder, key, verified);
                    drop(guard);
                    return Ok(bytes);
                }
                ColdFetchRole::Waiter(mut rx) => match await_cold_fetch(&mut rx).await {
                    Some(Ok(ColdFetch::Whole(verified))) => {
                        let bytes = verified.clone().into_bytes();
                        self.admit_pinned(holder, key, verified);
                        return Ok(bytes);
                    }
                    Some(Err(e)) => return Err(e),
                    Some(Ok(ColdFetch::Streamed)) | None => {
                        if let Some(verified) = self.get_pinned_verified(&key) {
                            self.pin_key(holder, &key);
                            return Ok(verified.into_bytes());
                        }
                    }
                },
            }
        }
    }

    /// Reads a whole file, verified (size and SHA-256). Served from the
    /// pinned tier or the ring when possible; otherwise read from the store,
    /// verified, and (when small enough) admitted to the ring. Concurrent
    /// cold reads of one file share a single download.
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail verification, `not_found` when the object
    /// is missing, and store errors.
    pub async fn read_file(&self, client: &ObjectStoreClient, file: &FileRef) -> Result<Bytes> {
        if file.size == 0 {
            verify_hash(&file.path, 0, &file.sha256, Bytes::new())?;
            client.head(&file.path).await?;
            return Ok(Bytes::new());
        }
        let whole = 0..file.size;
        if let Some(b) = self.lookup_range_async(file, &whole).await? {
            return Ok(b);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let key = FileKey::of(file);
        loop {
            match self.join_cold_fetch(&key) {
                ColdFetchRole::Leader(guard) => {
                    if let Some(b) = self.lookup_range_async(file, &whole).await? {
                        let sealed = verify_hash(&file.path, file.size, &file.sha256, b.clone())?;
                        guard.publish(Ok(ColdFetch::Whole(sealed)));
                        return Ok(b);
                    }
                    let fetched = client
                        .get(&file.path)
                        .await
                        .and_then(|bytes| verify_hash(&file.path, file.size, &file.sha256, bytes));
                    guard.publish(fetched.clone().map(ColdFetch::Whole));
                    let verified = fetched?;
                    let bytes = verified.clone().into_bytes();
                    self.admit_verified_file(file, verified).await?;
                    drop(guard);
                    return Ok(bytes);
                }
                ColdFetchRole::Waiter(mut rx) => match await_cold_fetch(&mut rx).await {
                    Some(Ok(ColdFetch::Whole(verified))) => return Ok(verified.into_bytes()),
                    Some(Err(e)) => return Err(e),
                    Some(Ok(ColdFetch::Streamed)) | None => {
                        if let Some(b) = self.lookup_range_async(file, &whole).await? {
                            return Ok(b);
                        }
                    }
                },
            }
        }
    }

    /// Reads `range` of `file`, verified as `verification` says before any
    /// byte is admitted or returned.
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail `verification`, `invalid_request` for a
    /// range outside the file, and store errors.
    pub async fn read_range(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        range: Range<u64>,
        verification: &Verification,
    ) -> Result<Bytes> {
        self.read_range_with(client, file, range, verification, false)
            .await
    }

    /// [`TwoTierCache::read_range`] with [`Verification::FullFile`], for a
    /// reader that will go on to read much of the file range by range (a
    /// lazily opened sidecar): when this read is the first touch of a large
    /// file, and so streams it whole to record its block digests, it admits
    /// every verified block to the ring instead of only those covering
    /// `range`, provided the file fits [`TwoTierCache::fills_whole_file`].
    /// The later range reads are then served from the ring rather than each
    /// paying an object-store round trip for one block. Otherwise it is
    /// exactly [`TwoTierCache::read_range`].
    ///
    /// # Errors
    ///
    /// As [`TwoTierCache::read_range`].
    pub async fn read_range_filling(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        range: Range<u64>,
    ) -> Result<Bytes> {
        self.read_range_with(client, file, range, &Verification::FullFile, true)
            .await
    }

    /// Whether a filling cold read ([`TwoTierCache::read_range_filling`])
    /// of a file of `size` bytes admits all of it: at most
    /// [`COLD_FILL_MAX_BYTES`], and at most `1 / COLD_FILL_RING_DIVISOR`
    /// of the ring's capacity.
    #[must_use]
    pub fn fills_whole_file(&self, size: u64) -> bool {
        let ring_share =
            u64::try_from(self.config.ring_blocks / COLD_FILL_RING_DIVISOR).unwrap_or(u64::MAX);
        size <= COLD_FILL_MAX_BYTES && block_count(size) <= ring_share
    }

    async fn read_range_with(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        range: Range<u64>,
        verification: &Verification,
        fill: bool,
    ) -> Result<Bytes> {
        if let Some(b) = self.lookup_range_async(file, &range).await? {
            return Ok(b);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let key = FileKey::of(file);
        loop {
            let (mut parts, missing) = self.ring_parts(&key, &range).await?;
            if !missing.is_empty() {
                let fetched = match verification {
                    Verification::Caller(v) => {
                        self.fetch_blocks_caller(client, file, &missing, v).await?
                    }
                    Verification::FullFile => {
                        match self.fetch_blocks_full(client, file, &missing, fill).await? {
                            Some(fetched) => fetched,
                            None => continue,
                        }
                    }
                };
                parts.extend(fetched);
            }
            parts.sort_unstable_by_key(|(b, _)| *b);
            return assemble(&range, &parts);
        }
    }

    async fn ring_parts(
        &self,
        key: &FileKey,
        range: &Range<u64>,
    ) -> Result<(Vec<(u64, Bytes)>, Vec<u64>)> {
        let blocks = covering_blocks(range);
        let n_blocks = block_capacity(blocks.end - blocks.start);
        let mut parts: Vec<(u64, Bytes)> = Vec::with_capacity(n_blocks);
        let mut missing = Vec::with_capacity(n_blocks);
        for b in blocks {
            let bk = BlockKey {
                file: key.clone(),
                block: b,
            };
            match self.ring_get(&bk).await? {
                Some(d) => parts.push((b, d)),
                None => missing.push(b),
            }
        }
        Ok((parts, missing))
    }

    async fn fetch_blocks_caller(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        missing: &[u64],
        verifier: &Arc<dyn RangeVerifier>,
    ) -> Result<Vec<(u64, Bytes)>> {
        let key = FileKey::of(file);
        let fetched = futures::future::try_join_all(missing.iter().map(|&b| {
            let r = block_range(b, file.size);
            async move {
                let data = client.get_range(&file.path, r.clone()).await?;
                verifier.verify(file, r.clone(), &data)?;
                let digest = Sha256::digest(&data);
                let verified = verify_hash(&file.path, r.end - r.start, &digest, data)?;
                Ok::<_, NormaError>((b, verified, digest))
            }
        }))
        .await?;
        let mut out = Vec::with_capacity(fetched.len());
        for (b, verified, digest) in fetched {
            let data = verified.clone().into_bytes();
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: b,
                },
                verified,
                Some(digest),
            )
            .await;
            out.push((b, data));
        }
        Ok(out)
    }

    /// Fetches the `missing` blocks of `file`, verified against its
    /// whole-file SHA-256. On the first touch of a large file, `fill` asks
    /// to admit every block of the streamed file (see
    /// [`TwoTierCache::read_range_filling`]). `Ok(None)` asks the caller to
    /// look the blocks up again: another caller's first touch has just
    /// recorded the file's block digests and admitted blocks, or was
    /// cancelled.
    async fn fetch_blocks_full(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        missing: &[u64],
        fill: bool,
    ) -> Result<Option<Vec<(u64, Bytes)>>> {
        let key = FileKey::of(file);
        if let Some(digests) = self.block_digests(&key) {
            return self
                .fetch_blocks_by_digest(client, file, missing, &digests)
                .await
                .map(Some);
        }
        let guard = match self.join_cold_fetch(&key) {
            ColdFetchRole::Leader(guard) => guard,
            ColdFetchRole::Waiter(mut rx) => {
                return match await_cold_fetch(&mut rx).await {
                    Some(Ok(ColdFetch::Whole(verified))) => {
                        let bytes = verified.into_bytes();
                        slice_blocks(file, &bytes, missing).map(Some)
                    }
                    Some(Err(e)) => Err(e),
                    Some(Ok(ColdFetch::Streamed)) | None => Ok(None),
                };
            }
        };
        if self.block_digests(&key).is_some() {
            drop(guard);
            return Ok(None);
        }
        if file.size <= self.config.small_file_limit {
            let fetched = client
                .get(&file.path)
                .await
                .and_then(|bytes| verify_hash(&file.path, file.size, &file.sha256, bytes));
            guard.publish(fetched.clone().map(ColdFetch::Whole));
            let verified = fetched?;
            let bytes = verified.clone().into_bytes();
            self.admit_verified_file(file, verified).await?;
            drop(guard);
            return slice_blocks(file, &bytes, missing).map(Some);
        }
        let keep_all = fill && self.fills_whole_file(file.size);
        let streamed = if keep_all {
            let all: Vec<u64> = (0..block_count(file.size)).collect();
            stream_and_verify(client, file, &all).await
        } else {
            stream_and_verify(client, file, missing).await
        };
        let (digests, kept) = match streamed {
            Ok(streamed) => streamed,
            Err(e) => {
                guard.publish(Err(e.clone()));
                return Err(e);
            }
        };
        for (b, d) in &kept {
            let want = usize_of(*b)
                .ok()
                .and_then(|i| digests.get(i).copied())
                .ok_or_else(|| {
                    NormaError::corrupt(format!("{}: block {b} out of range", file.path))
                })?;
            let range = block_range(*b, file.size);
            let verified = verify_hash(&file.path, range.end - range.start, &want, d.clone())?;
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: *b,
                },
                verified,
                Some(want),
            )
            .await;
        }
        self.record_digests(key, digests);
        guard.publish(Ok(ColdFetch::Streamed));
        drop(guard);
        if keep_all {
            let wanted: BTreeSet<u64> = missing.iter().copied().collect();
            return Ok(Some(
                kept.into_iter()
                    .filter(|(b, _)| wanted.contains(b))
                    .collect(),
            ));
        }
        Ok(Some(kept))
    }

    async fn fetch_blocks_by_digest(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        missing: &[u64],
        digests: &Arc<[Sha256]>,
    ) -> Result<Vec<(u64, Bytes)>> {
        let key = FileKey::of(file);
        let fetched = futures::future::try_join_all(missing.iter().map(|&b| {
            let r = block_range(b, file.size);
            let digests = Arc::clone(digests);
            async move {
                let want = usize_of(b)
                    .ok()
                    .and_then(|i| digests.get(i).copied())
                    .ok_or_else(|| {
                        NormaError::corrupt(format!("{}: block {b} out of range", file.path))
                    })?;
                let data = client.get_range(&file.path, r.clone()).await?;
                let verified = verify_hash(
                    &format!("{}: block {b} ({r:?})", file.path),
                    r.end - r.start,
                    &want,
                    data,
                )?;
                Ok::<_, NormaError>((b, verified, want))
            }
        }))
        .await?;
        let mut out = Vec::with_capacity(fetched.len());
        for (b, verified, want) in fetched {
            let data = verified.clone().into_bytes();
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: b,
                },
                verified,
                Some(want),
            )
            .await;
            out.push((b, data));
        }
        Ok(out)
    }
}

/// Streams `file`, verifying its size and SHA-256, and returns the per-block
/// digests and the blocks in `wanted`. Nothing is returned unless the whole
/// file verifies.
async fn stream_and_verify(
    client: &ObjectStoreClient,
    file: &FileRef,
    wanted: &[u64],
) -> Result<(Vec<Sha256>, Vec<(u64, Bytes)>)> {
    use sha2::Digest as _;
    let wanted: BTreeSet<u64> = wanted.iter().copied().collect();
    let block_len = usize_of(BLOCK_SIZE)?;
    let mut whole = sha2::Sha256::new();
    let mut digests = Vec::with_capacity(block_capacity(block_count(file.size)));
    let mut kept = Vec::with_capacity(wanted.len());
    let mut chunk_straddling_block = BytesMut::new();
    let mut total = 0u64;
    let mut stream = client.get_stream(&file.path).await?;
    let mut finish_block = |data: Bytes| {
        let idx = u64::try_from(digests.len()).unwrap_or(u64::MAX);
        digests.push(Sha256::digest(&data));
        if wanted.contains(&idx) {
            kept.push((idx, data));
        }
    };
    while let Some(chunk) = stream.next().await {
        let mut chunk = chunk?;
        whole.update(&chunk);
        total = total.saturating_add(len_u64(&chunk));
        if total > file.size {
            return Err(NormaError::corrupt(format!(
                "{}: larger than the recorded size {}",
                file.path, file.size
            )));
        }
        while !chunk.is_empty() {
            if chunk_straddling_block.is_empty() && chunk.len() >= block_len {
                finish_block(chunk.split_to(block_len));
                continue;
            }
            if chunk_straddling_block.capacity() == 0 {
                chunk_straddling_block.reserve(block_len);
            }
            let take = (block_len - chunk_straddling_block.len()).min(chunk.len());
            chunk_straddling_block.extend_from_slice(&chunk.split_to(take));
            if chunk_straddling_block.len() == block_len {
                finish_block(chunk_straddling_block.split().freeze());
            }
        }
    }
    if !chunk_straddling_block.is_empty() {
        finish_block(chunk_straddling_block.freeze());
    }
    if total != file.size {
        return Err(NormaError::corrupt(format!(
            "{}: size {total} does not match the recorded size {}",
            file.path, file.size
        )));
    }
    let actual = Sha256(whole.finalize().into());
    if actual != file.sha256 {
        return Err(NormaError::corrupt(format!(
            "{}: sha256 {actual} does not match the recorded sha256 {}",
            file.path, file.sha256
        )));
    }
    Ok((digests, kept))
}

/// Collects a stream of verified reads; helper for callers that warm many
/// files at once.
///
/// # Errors
///
/// The first error of [`TwoTierCache::load_pinned`] among `files`.
pub async fn warm_pinned(
    cache: &TwoTierCache,
    client: &ObjectStoreClient,
    holder: Sha256,
    files: impl IntoIterator<Item = FileRef>,
    concurrency: usize,
) -> Result<usize> {
    let files: Vec<FileRef> = files.into_iter().collect();
    let n = files.len();
    futures::stream::iter(files)
        .map(|f| async move { cache.load_pinned(client, holder, &f).await.map(|_| ()) })
        .buffer_unordered(concurrency.max(1))
        .try_collect::<Vec<()>>()
        .await?;
    Ok(n)
}
