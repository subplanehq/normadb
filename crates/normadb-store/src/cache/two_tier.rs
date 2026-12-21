//! The two-tier cache state: pinned entries, counters, lifecycle, and
//! verified admission into the pinned tier.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use normadb_types::{ErrorCode, NormaError, Result, Sha256};
use parking_lot::{Mutex, RwLock};

use crate::manifest::FileRef;

use super::digests::{DigestIndex, DIGEST_BLOCKS_MAX};
use super::disk::{block_path, prepare_ring_dir, remove_block_file, RingState};
use super::flight::FlightMap;
use super::verified::{verify_hash, VerifiedBytes};
use super::{len_u64, CacheConfig, CacheMetrics, FileKey};

/// One pinned file: verified bytes and the holders keeping them alive.
pub(super) struct PinnedEntry {
    bytes: VerifiedBytes,
    holders: BTreeSet<Sha256>,
}

/// The two-tier cache. Thread-safe; share it behind an `Arc`.
#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
pub struct TwoTierCache {
    pub(super) config: CacheConfig,
    /// The ring directory in use (`None`: in-memory ring).
    pub(super) ring_dir: Option<PathBuf>,
    pub(super) pinned: RwLock<HashMap<FileKey, PinnedEntry>>,
    pub(super) ring: Mutex<RingState>,
    pub(super) digests: RwLock<DigestIndex>,
    pub(super) flights: FlightMap,
    pub(super) flight_seq: AtomicU64,
    pub(super) pinned_bytes: AtomicU64,
    pub(super) ring_bytes: AtomicU64,
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) evictions: AtomicU64,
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
    fn drop(&mut self) {
        self.clear_ring();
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
    /// directory cannot be created or cleaned.
    ///
    /// # Errors
    ///
    /// `unavailable` when the ring directory cannot be created or cleaned.
    pub fn try_new(config: CacheConfig) -> Result<Self> {
        let dir = match &config.ring_dir {
            Some(d) => {
                prepare_ring_dir(d).map_err(|e| {
                    NormaError::new(
                        ErrorCode::Unavailable,
                        format!("ring directory {}: {e}", d.display()),
                    )
                })?;
                Some(d.clone())
            }
            None => None,
        };
        Ok(Self::build(config, dir))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "O(1) cache membership indexes; iteration order never affects output"
    )]
    fn build(config: CacheConfig, ring_dir: Option<PathBuf>) -> Self {
        let ring_blocks = config.ring_blocks;
        Self {
            config,
            ring_dir,
            pinned: RwLock::new(HashMap::new()),
            ring: Mutex::new(RingState::new(ring_blocks)),
            digests: RwLock::new(DigestIndex::new(DIGEST_BLOCKS_MAX)),
            flights: Mutex::new(BTreeMap::new()),
            flight_seq: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            ring_bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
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
        self.ring_dir.as_deref()
    }

    /// Current counters.
    #[must_use]
    pub fn metrics(&self) -> CacheMetrics {
        let pinned_files = u64::try_from(self.pinned.read().len()).unwrap_or(u64::MAX);
        let ring_blocks = u64::try_from(self.ring.lock().clock.len()).unwrap_or(u64::MAX);
        CacheMetrics {
            pinned_bytes: self.pinned_bytes.load(Ordering::Relaxed),
            pinned_files,
            ring_bytes: self.ring_bytes.load(Ordering::Relaxed),
            ring_blocks,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    /// Drops every unpinned entry (ring blocks and block digests). Pinned
    /// entries in use are kept.
    pub fn clear_ring(&self) {
        let doomed: Vec<PathBuf> = {
            let mut ring = self.ring.lock();
            ring.clock.clear();
            let doomed = match &self.ring_dir {
                Some(dir) => ring.file_refs.keys().map(|d| block_path(dir, d)).collect(),
                None => Vec::new(),
            };
            ring.file_refs.clear();
            self.ring_bytes.store(0, Ordering::Relaxed);
            drop(ring);
            doomed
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

    /// Releases every entry held by `holder`; entries no longer held by
    /// anyone are dropped. Returns the number of entries dropped.
    pub fn unpin_manifest_set(&self, holder: Sha256) -> usize {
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
