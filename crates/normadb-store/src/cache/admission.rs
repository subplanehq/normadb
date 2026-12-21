//! Ring admission and read-back: every admitted block arrives as
//! [`VerifiedBytes`], and disk blocks are re-checked against their digest on
//! every read.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{NormaError, Result, Sha256};

use crate::manifest::FileRef;

use super::disk::{
    block_path, read_block_file, remove_block_file, remove_block_files_async, run_blocking,
    write_block_file, DiskRead, RingBlock, RingState,
};
use super::verified::{verify_hash, VerifiedBytes};
use super::{block_count, block_range, len_u64, usize_of, BlockKey, FileKey, TwoTierCache};

impl TwoTierCache {
    /// Admits verified block bytes. Their SHA-256 names the block file of a
    /// disk-backed ring.
    ///
    /// The ring lock is never held across file-system I/O or an `.await`
    /// (`async-no-lock-await`): a disk-backed admission decides under the
    /// lock whether a block file must be written, writes it on the blocking
    /// pool with no lock held, then takes the lock again only to link the
    /// block in. Evicted files are deleted after the lock is released.
    pub(super) async fn ring_admit(&self, key: BlockKey, data: VerifiedBytes) {
        let Some(dir) = &self.ring_dir else {
            self.ring_insert_mem(key, data);
            return;
        };
        let len = len_u64(data.as_bytes());
        let digest = data.digest();
        let wrote_file = {
            let ring = self.ring.lock();
            if ring.clock.capacity() == 0 || ring.clock.contains(&key) {
                return;
            }
            ring.file_refs.get(&digest).copied().unwrap_or(0) == 0
                && !ring.orphans.contains_key(&digest)
        };
        if wrote_file {
            let bytes = data.into_bytes();
            let path = block_path(dir, &digest);
            let write = run_blocking(move || write_block_file(&path, &bytes)).await;
            if let Err(e) = write.and_then(|r| r) {
                tracing::warn!(error = %e, block = %digest, "cannot write ring block file");
                return;
            }
        }
        let doomed = self.ring_link_disk(key, digest, len, wrote_file);
        remove_block_files_async(doomed).await;
    }

    /// Admits an in-memory block (no I/O).
    fn ring_insert_mem(&self, key: BlockKey, data: VerifiedBytes) {
        let added = len_u64(data.as_bytes());
        let mut ring = self.ring.lock();
        if ring.clock.capacity() == 0 || ring.clock.contains(&key) {
            return;
        }
        if let Some((_, old)) = ring.clock.insert(key, RingBlock::Mem(data.into_bytes())) {
            self.ring_bytes.fetch_sub(old.len(), Ordering::Relaxed);
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
        self.ring_bytes.fetch_add(added, Ordering::Relaxed);
        drop(ring);
    }

    /// Links a disk block whose file exists (or, with `wrote_file` false,
    /// was referenced by another entry at phase 1) into the ring. Returns
    /// the block files to delete once the lock is released.
    fn ring_link_disk(
        &self,
        key: BlockKey,
        digest: Sha256,
        len: u64,
        wrote_file: bool,
    ) -> Vec<PathBuf> {
        let mut doomed = Vec::new();
        let mut ring = self.ring.lock();
        let refs = ring.file_refs.get(&digest).copied().unwrap_or(0);
        let adopted = refs == 0 && ring.orphans.remove(&digest).is_some();
        if ring.clock.capacity() == 0 || ring.clock.contains(&key) {
            if adopted {
                ring.orphans.insert(digest, len);
            }
            return doomed;
        }
        if refs == 0 && !wrote_file && !adopted {
            return doomed;
        }
        ring.file_refs.insert(digest, refs.saturating_add(1));
        if let Some(dir) = &self.ring_dir {
            while ring.file_refs.len() + ring.orphans.len() > ring.clock.capacity() {
                let Some((oldest, _)) = ring.orphans.pop_first() else {
                    break;
                };
                doomed.push(block_path(dir, &oldest));
            }
        }
        let block = RingBlock::Disk { digest, len };
        if let Some((_, old)) = ring.clock.insert(key, block) {
            self.ring_bytes.fetch_sub(old.len(), Ordering::Relaxed);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            doomed.extend(self.release_block(&mut ring, &old));
        }
        self.ring_bytes.fetch_add(len, Ordering::Relaxed);
        drop(ring);
        doomed
    }

    /// Drops one reference to a disk block's file. Returns the file to
    /// delete when no ring entry uses it any more; the caller deletes it
    /// after releasing the ring lock.
    fn release_block(&self, ring: &mut RingState, block: &RingBlock) -> Option<PathBuf> {
        let (Some(dir), RingBlock::Disk { digest, .. }) = (&self.ring_dir, block) else {
            return None;
        };
        match ring.file_refs.get_mut(digest) {
            Some(n) if *n > 1 => {
                *n -= 1;
                None
            }
            _ => {
                ring.file_refs.remove(digest);
                Some(block_path(dir, digest))
            }
        }
    }

    /// Unlinks a block found damaged on disk, so a later read refetches it.
    /// Returns the file to delete after the lock is released.
    #[must_use]
    fn unlink_ring_block(&self, key: &BlockKey) -> Option<PathBuf> {
        let mut ring = self.ring.lock();
        let old = ring.clock.remove(key)?;
        self.ring_bytes.fetch_sub(old.len(), Ordering::Relaxed);
        let doomed = self.release_block(&mut ring, &old);
        drop(ring);
        doomed
    }

    /// Turns the outcome of reading a disk block back into a result: a hit
    /// is served, a missing or unreadable file is a miss (`Ok(None)`), and
    /// different bytes are `corrupt`. Every failure unlinks the block;
    /// the returned path, if any, is the file to delete (lock released).
    fn settle_disk_read(
        &self,
        key: &BlockKey,
        path: &Path,
        digest: Sha256,
        len: u64,
        read: DiskRead,
    ) -> (Result<Option<Bytes>>, Option<PathBuf>) {
        match read {
            DiskRead::Hit(b) => (Ok(Some(b)), None),
            DiskRead::Missing => (Ok(None), self.unlink_ring_block(key)),
            DiskRead::Unreadable(e) => {
                tracing::warn!(error = %e, path = %path.display(), "cannot read ring block file");
                (Ok(None), self.unlink_ring_block(key))
            }
            DiskRead::Mismatch { got, got_len } => (
                Err(NormaError::corrupt(format!(
                    "{}: ring block {} on local disk ({got_len} bytes, sha256 {got}) does not \
                     match its digest {digest} ({len} bytes)",
                    key.file.path, key.block,
                ))),
                self.unlink_ring_block(key),
            ),
        }
    }

    /// The bytes of a ring block, synchronously. A disk block is read back
    /// and verified against its digest: a missing file (evicted meanwhile)
    /// is a miss (`Ok(None)`), different bytes are `corrupt` and drop the
    /// block. Used only by the synchronous [`TwoTierCache::lookup_range`].
    pub(super) fn materialize(&self, key: &BlockKey, block: RingBlock) -> Result<Option<Bytes>> {
        let (digest, len) = match block {
            RingBlock::Mem(b) => return Ok(Some(b)),
            RingBlock::Disk { digest, len } => (digest, len),
        };
        let Some(dir) = &self.ring_dir else {
            return Ok(None);
        };
        let path = block_path(dir, &digest);
        let read = read_block_file(&path, &digest, len);
        let (res, doomed) = self.settle_disk_read(key, &path, digest, len, read);
        if let Some(p) = doomed {
            remove_block_file(&p);
        }
        res
    }

    /// [`TwoTierCache::materialize`] for async callers: the disk read,
    /// hashing and any file deletion run on the blocking pool.
    pub(super) async fn materialize_async(
        &self,
        key: &BlockKey,
        block: RingBlock,
    ) -> Result<Option<Bytes>> {
        let (digest, len) = match block {
            RingBlock::Mem(b) => return Ok(Some(b)),
            RingBlock::Disk { digest, len } => (digest, len),
        };
        let Some(dir) = &self.ring_dir else {
            return Ok(None);
        };
        let path = block_path(dir, &digest);
        let read_path = path.clone();
        let read = run_blocking(move || read_block_file(&read_path, &digest, len))
            .await
            .unwrap_or_else(DiskRead::Unreadable);
        let (res, doomed) = self.settle_disk_read(key, &path, digest, len, read);
        remove_block_files_async(doomed.into_iter().collect()).await;
        res
    }

    pub(super) async fn ring_get(&self, key: &BlockKey) -> Result<Option<Bytes>> {
        let block = self.ring.lock().clock.get(key).cloned();
        match block {
            Some(b) => self.materialize_async(key, b).await,
            None => Ok(None),
        }
    }

    /// Whether a block is in the ring (does not touch its reference bit).
    #[must_use]
    pub fn ring_contains(&self, key: &BlockKey) -> bool {
        self.ring.lock().clock.contains(key)
    }

    /// The local file holding a ring block, when the ring is disk-backed
    /// and the block is admitted (for diagnostics and tests).
    #[must_use]
    pub fn ring_block_path(&self, key: &BlockKey) -> Option<PathBuf> {
        let dir = self.ring_dir.as_ref()?;
        match self.ring.lock().clock.index_get(key)? {
            RingBlock::Disk { digest, .. } => Some(block_path(dir, digest)),
            RingBlock::Mem(_) => None,
        }
    }

    /// The per-block digests of a file: pinned persisted digests, or those
    /// recorded by a verified whole-file read.
    #[must_use]
    pub fn block_digests(&self, key: &FileKey) -> Option<Arc<[Sha256]>> {
        if let Some(p) = self.pinned_digests.read().get(key) {
            return Some(Arc::clone(&p.digests));
        }
        self.digests.read().get(key)
    }

    /// The bytes of the orphan block file named by `digest`, read back on
    /// the blocking pool and verified against `digest` and `len`. A file
    /// that is gone or holds other bytes is forgotten (and deleted).
    pub(super) async fn adopt_orphan(&self, digest: &Sha256, len: u64) -> Option<VerifiedBytes> {
        let dir = self.ring_dir.as_ref()?;
        if self.ring.lock().orphans.get(digest) != Some(&len) {
            return None;
        }
        let path = block_path(dir, digest);
        let (want, read_path) = (*digest, path.clone());
        let read = run_blocking(move || read_block_file(&read_path, &want, len))
            .await
            .unwrap_or_else(DiskRead::Unreadable);
        match read {
            DiskRead::Hit(bytes) => {
                verify_hash(&path.display().to_string(), len, digest, bytes).ok()
            }
            DiskRead::Missing | DiskRead::Unreadable(_) | DiskRead::Mismatch { .. } => {
                let forgotten = self.ring.lock().orphans.remove(digest).is_some();
                if forgotten {
                    remove_block_files_async(vec![path]).await;
                }
                None
            }
        }
    }

    pub(super) fn record_digests(&self, key: FileKey, digests: Vec<Sha256>) {
        self.digests.write().insert(key, digests.into());
    }

    /// Admits every block of verified whole-file `bytes`, if the file is
    /// small enough, and records its block digests. Block slices share the
    /// file's buffer (`Bytes::slice` is zero-copy).
    pub(super) async fn admit_verified_file(
        &self,
        file: &FileRef,
        bytes: VerifiedBytes,
    ) -> Result<()> {
        let key = FileKey::of(file);
        let n = block_count(file.size);
        let mut digests = Vec::with_capacity(usize_of(n)?);
        let admit = file.size <= self.config.small_file_limit;
        for b in 0..n {
            let r = block_range(b, file.size);
            let data = bytes
                .slice(usize_of(r.start)?..usize_of(r.end)?)
                .ok_or_else(|| {
                    NormaError::corrupt(format!("{}: block {b} out of range", file.path))
                })?;
            digests.push(data.digest());
            if admit {
                self.ring_admit(
                    BlockKey {
                        file: key.clone(),
                        block: b,
                    },
                    data,
                )
                .await;
            }
        }
        self.record_digests(key, digests);
        Ok(())
    }
}
