//! Async cache orchestration: verified object-store reads, single-flight
//! cold downloads, block fetching, and pinned-tier warming.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_types::{NormaError, Result, Sha256};

use crate::backend::ObjectStoreClient;
use crate::manifest::FileRef;

use super::flight::{await_cold_fetch, ColdFetch, ColdFetchRole};
use super::verified::{verify_hash, StreamedBlocks, StreamedFile};
use super::{
    assemble, block_capacity, block_count, block_range, covering_blocks, len_u64, usize_of,
    BlockKey, FileKey, TwoTierCache, BLOCK_SIZE, COLD_FILL_MAX_BYTES, COLD_FILL_RING_DIVISOR,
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

    /// Reads `range` of `file`, verified before any byte is admitted or
    /// returned: against persisted or recorded block digests, or against
    /// the whole-file SHA-256 (see the module docs).
    ///
    /// # Errors
    ///
    /// `corrupt` when the bytes fail verification, `invalid_request` for a
    /// range outside the file, and store errors.
    pub async fn read_range(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        range: Range<u64>,
    ) -> Result<Bytes> {
        self.read_range_with(client, file, range, false).await
    }

    /// [`TwoTierCache::read_range`] for a reader that will go on to read
    /// much of the file range by range (a lazily opened sidecar): when no
    /// block digests are known for a large file, so this read streams it
    /// whole to record them, it admits every verified block to the ring
    /// instead of only those covering `range`, provided the file fits
    /// [`TwoTierCache::fills_whole_file`]. The later range reads are then
    /// served from the ring rather than each paying an object-store round
    /// trip for one block. With block digests known (persisted, or
    /// recorded earlier), only the covering blocks are fetched, exactly as
    /// [`TwoTierCache::read_range`] does.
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
        self.read_range_with(client, file, range, true).await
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
        fill: bool,
    ) -> Result<Bytes> {
        if self.is_hot(file) {
            self.promote(file).await;
        }
        if let Some(b) = self.lookup_range_async(file, &range).await? {
            return Ok(b);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let key = FileKey::of(file);
        loop {
            let (mut parts, missing) = self.ring_parts(&key, &range).await?;
            if !missing.is_empty() {
                match self.fetch_blocks(client, file, &missing, fill).await? {
                    Some(fetched) => parts.extend(fetched),
                    None => continue,
                }
            }
            parts.sort_unstable_by_key(|(b, _)| *b);
            return assemble(&range, &parts);
        }
    }

    /// Counts a range read of `file` that the pinned and resident tiers do
    /// not hold; whether this is its [`RESIDENT_AFTER_READS`]th, which
    /// promotes it.
    ///
    /// [`RESIDENT_AFTER_READS`]: super::RESIDENT_AFTER_READS
    fn is_hot(&self, file: &FileRef) -> bool {
        let key = FileKey::of(file);
        !self.pinned.read().contains_key(&key) && self.resident.lock().note_read(&key, file.size)
    }

    /// Makes a hot file resident when every block of it is cached: its
    /// verified blocks are joined once and held under the resident budget.
    /// Promotion never fetches, so a file read only in part (a lazily
    /// searched sidecar) stays served block by block from the RAM tier and
    /// the ring. A failed promotion costs only latency; the range read goes
    /// on without it.
    async fn promote(&self, file: &FileRef) {
        match self.lookup_range_async(file, &(0..file.size)).await {
            Ok(Some(bytes)) => self.resident.lock().admit(FileKey::of(file), bytes),
            Ok(None) => {}
            Err(e) => {
                tracing::debug!(error = %e, path = %file.path, "cannot make a hot file resident");
            }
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

    /// Fetches the `missing` blocks of `file`, verified against its block
    /// digests when they are known, else against its whole-file SHA-256.
    /// On the first touch of a large file without digests, `fill` asks
    /// to admit every block of the streamed file (see
    /// [`TwoTierCache::read_range_filling`]). `Ok(None)` asks the caller to
    /// look the blocks up again: another caller's first touch has just
    /// recorded the file's block digests and admitted blocks, or was
    /// cancelled.
    async fn fetch_blocks(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        missing: &[u64],
        fill: bool,
    ) -> Result<Option<Vec<(u64, Bytes)>>> {
        let key = FileKey::of(file);
        if let Some(digests) = self.range_digests(file) {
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
        if self.range_digests(file).is_some() {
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
        for (b, verified) in &kept {
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: *b,
                },
                verified.clone(),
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
                    .map(|(b, v)| (b, v.into_bytes()))
                    .collect(),
            ));
        }
        Ok(Some(
            kept.into_iter().map(|(b, v)| (b, v.into_bytes())).collect(),
        ))
    }

    /// The block digests a range read of `file` is verified against: none
    /// for a file of one block, which is read whole in one request instead.
    fn range_digests(&self, file: &FileRef) -> Option<Arc<[Sha256]>> {
        (file.size > BLOCK_SIZE)
            .then(|| self.block_digests(&FileKey::of(file)))
            .flatten()
    }

    /// Fetches the `missing` blocks of `file` (sorted) and checks each
    /// against its digest in `digests`. A block whose digest names an
    /// orphan block file of a disk-backed ring is read back from it;
    /// every other run of adjacent blocks costs one ranged GET.
    async fn fetch_blocks_by_digest(
        &self,
        client: &ObjectStoreClient,
        file: &FileRef,
        missing: &[u64],
        digests: &Arc<[Sha256]>,
    ) -> Result<Vec<(u64, Bytes)>> {
        let key = FileKey::of(file);
        let want = |b: u64| {
            usize_of(b)
                .ok()
                .and_then(|i| digests.get(i).copied())
                .ok_or_else(|| {
                    NormaError::corrupt(format!("{}: block {b} has no digest", file.path))
                })
        };
        let mut out = Vec::with_capacity(missing.len());
        let mut to_fetch = Vec::with_capacity(missing.len());
        for &b in missing {
            let digest = want(b)?;
            let r = block_range(b, file.size);
            match self.adopt_orphan(&digest, r.end - r.start).await {
                Some(verified) => {
                    let block = BlockKey {
                        file: key.clone(),
                        block: b,
                    };
                    self.ring_admit(block, verified.clone()).await;
                    out.push((b, verified.into_bytes()));
                }
                None => to_fetch.push(b),
            }
        }
        let fetched = futures::future::try_join_all(block_runs(&to_fetch).into_iter().map(
            |run| async move {
                let first = block_range(run.start, file.size);
                let last = block_range(run.end - 1, file.size);
                let data = client.get_range(&file.path, first.start..last.end).await?;
                if len_u64(&data) != last.end - first.start {
                    return Err(NormaError::corrupt(format!(
                        "{}: ranged read returned {} bytes, expected {}",
                        file.path,
                        data.len(),
                        last.end - first.start
                    )));
                }
                let mut blocks = Vec::with_capacity(block_capacity(run.end - run.start));
                for b in run {
                    let r = block_range(b, file.size);
                    let at = usize_of(r.start - first.start)?..usize_of(r.end - first.start)?;
                    let verified = verify_hash(
                        &format!("{}: block {b} ({r:?})", file.path),
                        r.end - r.start,
                        &want(b)?,
                        data.slice(at),
                    )?;
                    blocks.push((b, verified));
                }
                Ok::<_, NormaError>(blocks)
            },
        ))
        .await?;
        for (b, verified) in fetched.into_iter().flatten() {
            let data = verified.clone().into_bytes();
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: b,
                },
                verified,
            )
            .await;
            out.push((b, data));
        }
        Ok(out)
    }
}

/// The runs of adjacent block indexes in sorted `blocks`.
fn block_runs(blocks: &[u64]) -> Vec<Range<u64>> {
    let mut runs: Vec<Range<u64>> = Vec::new();
    for &b in blocks {
        match runs.last_mut() {
            Some(run) if run.end == b => run.end = b + 1,
            _ => runs.push(b..b + 1),
        }
    }
    runs
}

/// Streams `file`, verifying its size and SHA-256, and returns the per-block
/// digests and the blocks in `wanted`. Nothing is returned unless the whole
/// file verifies.
async fn stream_and_verify(
    client: &ObjectStoreClient,
    file: &FileRef,
    wanted: &[u64],
) -> Result<StreamedBlocks> {
    let mut streamed = StreamedFile::new(
        usize_of(BLOCK_SIZE)?,
        wanted.iter().copied().collect(),
        block_capacity(block_count(file.size)),
    );
    let mut stream = client.get_stream(&file.path).await?;
    while let Some(chunk) = stream.next().await {
        streamed.push(chunk?);
        if streamed.total() > file.size {
            return Err(NormaError::corrupt(format!(
                "{}: larger than the recorded size {}",
                file.path, file.size
            )));
        }
    }
    streamed.finish(file)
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
