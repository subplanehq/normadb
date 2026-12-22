//! Ring admission and promotion: every admitted block arrives as
//! [`VerifiedBytes`] and enters the RAM tier; a block found only in a
//! disk-backed ring is read back and verified against its digest once, as
//! it is promoted to the RAM tier.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{NormaError, Result, Sha256};

use crate::manifest::FileRef;

use super::disk::{
    read_block_file, remove_block_file, remove_block_files_async, run_blocking, write_block_file,
    DiskBlock, DiskRead, DiskRing,
};
use super::verified::VerifiedBytes;
use super::{block_count, block_range, len_u64, usize_of, BlockKey, FileKey, TwoTierCache};

/// Where a ring block was found, before a disk block is promoted.
pub(super) enum Found<'a> {
    /// In the RAM tier.
    Ram(Bytes),
    /// Only in the disk-backed ring.
    Disk(&'a DiskRing, DiskBlock),
}

fn disk_label(key: &BlockKey) -> String {
    format!("{}: ring block {} on local disk", key.file.path, key.block)
}

impl TwoTierCache {
    /// Admits verified block bytes from the store to the RAM tier and, when
    /// the ring is disk-backed, to the disk ring. Their SHA-256 names the
    /// block file. The RAM tier gets its own copy: the bytes are usually a
    /// slice of a whole file or of a ranged GET, which one cached block
    /// would keep alive.
    ///
    /// The ring locks are never held across file-system I/O or an `.await`
    /// (`async-no-lock-await`): a disk-backed admission decides under the
    /// lock whether a block file must be written, writes it on the blocking
    /// pool with no lock held, then takes the lock again only to link the
    /// block in. Evicted files are deleted after the lock is released. An
    /// orphan with the block's name is unread, so it is overwritten here;
    /// only [`TwoTierCache::adopt_orphan`] links one.
    pub(super) async fn ring_admit(&self, key: BlockKey, data: VerifiedBytes) {
        let copy = data.detached();
        let evicted = self.ram.lock().insert(key.clone(), copy);
        let Some(disk) = &self.disk else {
            if evicted {
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
            return;
        };
        let block = DiskBlock {
            digest: data.digest(),
            len: len_u64(data.as_bytes()),
        };
        let wrote_file = {
            let state = disk.state.lock();
            if state.clock.capacity() == 0 || state.clock.contains(&key) {
                return;
            }
            state.file_refs.get(&block.digest).copied().unwrap_or(0) == 0
        };
        if wrote_file {
            let bytes = data.into_bytes();
            let path = disk.path(&block.digest);
            let write = run_blocking(move || write_block_file(&path, &bytes)).await;
            if let Err(e) = write.and_then(|r| r) {
                tracing::warn!(error = %e, block = %block.digest, "cannot write ring block file");
                return;
            }
        }
        let doomed = self.ring_link_disk(disk, key, block, wrote_file);
        remove_block_files_async(doomed).await;
    }

    /// Links a disk block whose file holds its bytes into the disk ring:
    /// just written, or, with `wrote_file` false, referenced by another
    /// entry or read back from an orphan a moment ago.
    /// Returns the block files to delete once the lock is released.
    fn ring_link_disk(
        &self,
        disk: &DiskRing,
        key: BlockKey,
        block: DiskBlock,
        wrote_file: bool,
    ) -> Vec<PathBuf> {
        let mut doomed = Vec::new();
        let mut state = disk.state.lock();
        let refs = state.file_refs.get(&block.digest).copied().unwrap_or(0);
        let adopted = refs == 0 && state.orphans.remove(&block.digest);
        if state.clock.capacity() == 0 || state.clock.contains(&key) {
            if adopted {
                state.orphans.insert(block.digest);
            }
            return doomed;
        }
        if refs == 0 && !wrote_file && !adopted {
            return doomed;
        }
        state.file_refs.insert(block.digest, refs.saturating_add(1));
        while state.file_refs.len() + state.orphans.len() > state.clock.capacity() {
            let Some(oldest) = state.orphans.pop_first() else {
                break;
            };
            doomed.push(disk.path(&oldest));
        }
        if let Some((_, old)) = state.clock.insert(key, block) {
            state.bytes = state.bytes.saturating_sub(old.len);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            doomed.extend(disk.release(&mut state, &old));
        }
        state.bytes = state.bytes.saturating_add(block.len);
        drop(state);
        doomed
    }

    /// Finds a block in the RAM tier, else in the disk ring, setting its
    /// reference bit in both, so a block hot in RAM also stays on disk.
    pub(super) fn find_block(&self, key: &BlockKey) -> Option<Found<'_>> {
        let hit = self.ram.lock().get(key);
        let Some(disk) = &self.disk else {
            return hit.map(Found::Ram);
        };
        let block = disk.state.lock().clock.get(key).copied();
        match (hit, block) {
            (Some(b), _) => Some(Found::Ram(b)),
            (None, Some(block)) => Some(Found::Disk(disk, block)),
            (None, None) => None,
        }
    }

    /// Turns the outcome of reading a disk block back into a result: a hit
    /// is promoted to the RAM tier and served, a missing or unreadable file
    /// is a miss (`Ok(None)`), and different bytes are `corrupt`. Every
    /// failure unlinks the block; the returned path, if any, is the file to
    /// delete (lock released).
    fn settle_disk_read(
        &self,
        disk: &DiskRing,
        key: &BlockKey,
        read: DiskRead,
    ) -> (Result<Option<Bytes>>, Option<PathBuf>) {
        match read {
            DiskRead::Hit(v) => {
                self.ram.lock().insert(key.clone(), v.clone());
                (Ok(Some(v.into_bytes())), None)
            }
            DiskRead::Missing => (Ok(None), disk.unlink(key)),
            DiskRead::Unreadable(e) => {
                tracing::warn!(error = %e, block = %disk_label(key), "cannot read ring block file");
                (Ok(None), disk.unlink(key))
            }
            DiskRead::Mismatch(e) => (Err(e), disk.unlink(key)),
        }
    }

    /// Reads a disk block file back and verifies it, on the calling thread.
    fn read_disk_block(&self, disk: &DiskRing, block: DiskBlock, label: &str) -> DiskRead {
        self.disk_reads.fetch_add(1, Ordering::Relaxed);
        read_block_file(&disk.path(&block.digest), block, label)
    }

    /// [`Self::read_disk_block`] on the blocking pool.
    async fn read_disk_block_async(
        &self,
        disk: &DiskRing,
        block: DiskBlock,
        label: String,
    ) -> DiskRead {
        self.disk_reads.fetch_add(1, Ordering::Relaxed);
        let path = disk.path(&block.digest);
        run_blocking(move || read_block_file(&path, block, &label))
            .await
            .unwrap_or_else(DiskRead::Unreadable)
    }

    /// The bytes of a found block, synchronously: a disk block is promoted
    /// (read back and verified on the calling thread). Used only by the
    /// synchronous [`TwoTierCache::lookup_range`].
    pub(super) fn materialize(&self, key: &BlockKey, found: Found<'_>) -> Result<Option<Bytes>> {
        let (disk, block) = match found {
            Found::Ram(b) => return Ok(Some(b)),
            Found::Disk(disk, block) => (disk, block),
        };
        let read = self.read_disk_block(disk, block, &disk_label(key));
        let (res, doomed) = self.settle_disk_read(disk, key, read);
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
        found: Found<'_>,
    ) -> Result<Option<Bytes>> {
        let (disk, block) = match found {
            Found::Ram(b) => return Ok(Some(b)),
            Found::Disk(disk, block) => (disk, block),
        };
        let read = self
            .read_disk_block_async(disk, block, disk_label(key))
            .await;
        let (res, doomed) = self.settle_disk_read(disk, key, read);
        remove_block_files_async(doomed.into_iter().collect()).await;
        res
    }

    pub(super) async fn ring_get(&self, key: &BlockKey) -> Result<Option<Bytes>> {
        match self.find_block(key) {
            Some(found) => self.materialize_async(key, found).await,
            None => Ok(None),
        }
    }

    /// Whether a block is in the ring: the disk ring when there is one,
    /// else the RAM tier (does not touch its reference bit).
    #[doc(hidden)]
    #[must_use]
    pub fn ring_contains(&self, key: &BlockKey) -> bool {
        match &self.disk {
            Some(disk) => disk.state.lock().clock.contains(key),
            None => self.ram.lock().contains(key),
        }
    }

    /// The local file holding a ring block, when the ring is disk-backed
    /// and the block is admitted (for diagnostics and tests).
    #[doc(hidden)]
    #[must_use]
    pub fn ring_block_path(&self, key: &BlockKey) -> Option<PathBuf> {
        let disk = self.disk.as_ref()?;
        let block = disk.state.lock().clock.index_get(key).copied()?;
        Some(disk.path(&block.digest))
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

    /// Admits `key` from the orphan block file `digest` names, if there is
    /// one: read back on the blocking pool, verified against `digest` and
    /// `len`, and linked without being rewritten. A file that is gone or
    /// holds other bytes is forgotten (and deleted).
    pub(super) async fn adopt_orphan(
        &self,
        key: BlockKey,
        digest: Sha256,
        len: u64,
    ) -> Option<Bytes> {
        let disk = self.disk.as_ref()?;
        if !disk.state.lock().orphans.contains(&digest) {
            return None;
        }
        let block = DiskBlock { digest, len };
        let label = format!("orphan ring block {digest}");
        let (adopted, doomed) = match self.read_disk_block_async(disk, block, label).await {
            DiskRead::Hit(verified) => {
                self.ram.lock().insert(key.clone(), verified.clone());
                let doomed = self.ring_link_disk(disk, key, block, false);
                (Some(verified.into_bytes()), doomed)
            }
            DiskRead::Missing | DiskRead::Unreadable(_) | DiskRead::Mismatch(_) => {
                let forgotten = disk.state.lock().orphans.remove(&digest);
                let doomed = forgotten.then(|| disk.path(&digest));
                (None, doomed.into_iter().collect())
            }
        };
        remove_block_files_async(doomed).await;
        adopted
    }

    pub(super) fn record_digests(&self, key: FileKey, digests: Vec<Sha256>) {
        self.digests.write().insert(key, digests.into());
    }

    /// Admits every block of verified whole-file `bytes`, if the file is
    /// small enough, and records its block digests.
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
