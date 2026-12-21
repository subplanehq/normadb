//! The two-tier cache state: pinned entries, counters, lifecycle, and
//! verified admission into the pinned tier.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use parking_lot::{Mutex, RwLock};

use crate::manifest::FileRef;

use super::aged::{AgedIndex, DIGEST_BLOCKS_MAX};
use super::disk::{prepare_ring_dir, remove_block_file, DiskRing};
use super::flight::FlightMap;
use super::ram::RamRing;
use super::resident::ResidentTier;
use super::verified::{verify_hash, VerifiedBytes};
use super::{len_u64, CacheConfig, CacheMetrics, FileKey};

/// One pinned file: verified bytes and the holders keeping them alive.
pub(super) struct PinnedEntry {
    bytes: VerifiedBytes,
    holders: BTreeSet<Sha256>,
}

/// The persisted block digests of one file and the holders keeping them.
pub(super) struct PinnedDigests {
    pub(super) digests: Arc<[Sha256]>,
    holders: BTreeSet<Sha256>,
}

/// The two-tier cache. Thread-safe; share it behind an `Arc`.
#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
pub struct TwoTierCache {
    pub(super) config: CacheConfig,
    /// The disk-backed ring (`None`: the ring is the RAM tier).
    pub(super) disk: Option<DiskRing>,
    /// Lock order: `ram` before `disk.state`; `resident` is never held
    /// with either.
    pub(super) ram: Mutex<RamRing>,
    pub(super) resident: Mutex<ResidentTier>,
    pub(super) pinned: RwLock<HashMap<FileKey, PinnedEntry>>,
    pub(super) pinned_digests: RwLock<BTreeMap<FileKey, PinnedDigests>>,
    pub(super) digests: RwLock<AgedIndex<Arc<[Sha256]>>>,
    pub(super) flights: FlightMap,
    pub(super) flight_seq: AtomicU64,
    pub(super) pinned_bytes: AtomicU64,
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) evictions: AtomicU64,
    pub(super) disk_reads: AtomicU64,
}

impl std::fmt::Debug for TwoTierCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TwoTierCache")
            .field("config", &self.config)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl Default for TwoTierCache {
    fn default() -> Self {
        Self::new(CacheConfig::default())
    }
}

impl Drop for TwoTierCache {
    /// An in-memory ring is simply freed. A disk-backed ring keeps its
    /// block files: the next cache opened on the directory adopts them.
    fn drop(&mut self) {
        if self.disk.is_none() {
            self.clear_ring();
        }
    }
}

impl TwoTierCache {
    /// An empty cache. If the ring directory cannot be prepared, the ring
    /// falls back to memory (logged); use [`TwoTierCache::try_new`] to get
    /// the error instead.
    pub fn new(config: CacheConfig) -> Self {
        match Self::try_new(config.clone()) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "ring directory unusable; keeping ring blocks in memory");
                Self::build(config, None)
            }
        }
    }

    /// An empty cache; fails when [`CacheConfig::ring_dir`] is set and the
    /// directory cannot be created or cleaned. Block files already in the
    /// directory are kept as orphans for adoption, at most
    /// [`CacheConfig::ring_blocks`] of them.
    ///
    /// # Errors
    ///
    /// `unavailable` when the ring directory cannot be created or cleaned.
    pub fn try_new(config: CacheConfig) -> Result<Self> {
        let disk = match &config.ring_dir {
            Some(d) => {
                let orphans = prepare_ring_dir(d, config.ring_blocks).map_err(|e| {
                    NormaError::new(
                        ErrorCode::Unavailable,
                        format!("ring directory {}: {e}", d.display()),
                    )
                })?;
                Some(DiskRing::new(d.clone(), config.ring_blocks, orphans))
            }
            None => None,
        };
        Ok(Self::build(config, disk))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "O(1) cache membership indexes; iteration order never affects output"
    )]
    fn build(config: CacheConfig, disk: Option<DiskRing>) -> Self {
        let ram_blocks = if disk.is_some() {
            config.ram_blocks
        } else {
            config.ring_blocks
        };
        Self {
            ram: Mutex::new(RamRing::new(ram_blocks)),
            resident: Mutex::new(ResidentTier::new(config.resident_bytes)),
            config,
            disk,
            pinned: RwLock::new(HashMap::new()),
            pinned_digests: RwLock::new(BTreeMap::new()),
            digests: RwLock::new(AgedIndex::new(DIGEST_BLOCKS_MAX)),
            flights: Mutex::new(BTreeMap::new()),
            flight_seq: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            disk_reads: AtomicU64::new(0),
        }
    }

    /// The configuration.
    #[must_use]
    pub fn config(&self) -> CacheConfig {
        self.config.clone()
    }

    /// The directory holding ring blocks, when the ring is disk-backed.
    #[must_use]
    pub fn ring_dir(&self) -> Option<&Path> {
        self.disk.as_ref().map(|d| d.dir.as_path())
    }

    /// Current counters.
    #[must_use]
    pub fn metrics(&self) -> CacheMetrics {
        let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let pinned_files = count(self.pinned.read().len());
        let (ram_blocks, ram_bytes) = {
            let ram = self.ram.lock();
            (count(ram.len()), ram.bytes())
        };
        let (ring_blocks, ring_bytes) = match &self.disk {
            Some(disk) => {
                let state = disk.state.lock();
                (count(state.clock.len()), state.bytes)
            }
            None => (ram_blocks, ram_bytes),
        };
        let (resident_files, resident_bytes) = {
            let resident = self.resident.lock();
            (count(resident.len()), resident.bytes())
        };
        CacheMetrics {
            pinned_bytes: self.pinned_bytes.load(Ordering::Relaxed),
            pinned_files,
            ring_bytes,
            ring_blocks,
            ram_bytes,
            ram_blocks,
            resident_bytes,
            resident_files,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            disk_reads: self.disk_reads.load(Ordering::Relaxed),
        }
    }

    /// Drops every unpinned entry (RAM and disk ring blocks, orphan block
    /// files, resident files and recorded block digests). Pinned entries
    /// and pinned block digests in use are kept.
    pub fn clear_ring(&self) {
        self.ram.lock().clear();
        self.resident.lock().clear();
        let doomed: Vec<PathBuf> = match &self.disk {
            Some(disk) => {
                let mut state = disk.state.lock();
                state.clock.clear();
                state.bytes = 0;
                let doomed = state
                    .file_refs
                    .keys()
                    .chain(state.orphans.keys())
                    .map(|d| disk.path(d))
                    .collect();
                state.file_refs.clear();
                state.orphans.clear();
                drop(state);
                doomed
            }
            None => Vec::new(),
        };
        self.digests.write().clear();
        for p in &doomed {
            remove_block_file(p);
        }
    }

    /// The pinned bytes of `key`, if held.
    #[must_use]
    pub fn get_pinned(&self, key: &FileKey) -> Option<Bytes> {
        self.get_pinned_verified(key).map(VerifiedBytes::into_bytes)
    }

    #[must_use]
    pub(super) fn get_pinned_verified(&self, key: &FileKey) -> Option<VerifiedBytes> {
        self.pinned.read().get(key).map(|e| e.bytes.clone())
    }

    /// Verifies `bytes` against `file` and admits them to the pinned tier on
    /// behalf of `holder` (the hash of the manifest that uses them).
    /// Corrupt bytes are refused and nothing is admitted.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` do not match `file`'s size and SHA-256.
    pub fn insert_pinned(&self, holder: Sha256, file: &FileRef, bytes: Bytes) -> Result<()> {
        let verified = verify_hash(&file.path, file.size, &file.sha256, bytes)?;
        self.admit_pinned(holder, FileKey::of(file), verified);
        Ok(())
    }

    pub(super) fn admit_pinned(&self, holder: Sha256, key: FileKey, bytes: VerifiedBytes) {
        let added = len_u64(bytes.as_bytes());
        let mut pinned = self.pinned.write();
        let entry = pinned.entry(key).or_insert_with(|| {
            self.pinned_bytes.fetch_add(added, Ordering::Relaxed);
            PinnedEntry {
                bytes,
                holders: BTreeSet::new(),
            }
        });
        entry.holders.insert(holder);
        drop(pinned);
    }

    /// Adds `holder` to an entry already pinned. Returns whether the entry
    /// was present.
    pub fn pin_key(&self, holder: Sha256, key: &FileKey) -> bool {
        match self.pinned.write().get_mut(key) {
            Some(e) => {
                e.holders.insert(holder);
                true
            }
            None => false,
        }
    }

    /// Pins the persisted block digests of `key` (one per [`BLOCK_SIZE`]
    /// block, from a verified block digests sidecar) on behalf of
    /// `holder`. Range reads of the file then fetch only the blocks they
    /// need and check each against its digest.
    ///
    /// [`BLOCK_SIZE`]: super::BLOCK_SIZE
    pub fn pin_block_digests(&self, holder: Sha256, key: FileKey, digests: Arc<[Sha256]>) {
        self.pinned_digests
            .write()
            .entry(key)
            .or_insert_with(|| PinnedDigests {
                digests,
                holders: BTreeSet::new(),
            })
            .holders
            .insert(holder);
    }

    /// Releases every entry held by `holder`, pinned files and pinned block
    /// digests; entries no longer held by anyone are dropped. Returns the
    /// number of pinned files dropped.
    pub fn unpin_manifest_set(&self, holder: Sha256) -> usize {
        self.pinned_digests.write().retain(|_, e| {
            e.holders.remove(&holder);
            !e.holders.is_empty()
        });
        let mut pinned = self.pinned.write();
        let mut freed = 0u64;
        let before = pinned.len();
        pinned.retain(|_, e| {
            e.holders.remove(&holder);
            if e.holders.is_empty() {
                freed = freed.saturating_add(len_u64(e.bytes.as_bytes()));
                false
            } else {
                true
            }
        });
        self.pinned_bytes.fetch_sub(freed, Ordering::Relaxed);
        before - pinned.len()
    }
}
