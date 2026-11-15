//! The two-tier, content-addressed, verified cache (spec 07 §6).
//!
//! * **Keyed by content.** Every entry is keyed by the object key *and* the
//!   SHA-256 the manifest records for the file. Files are immutable, so an
//!   entry is never stale.
//! * **Verified on admission.** Bytes enter the cache only after a check:
//!   the whole-file SHA-256 (and size), a per-block digest derived from a
//!   verified whole-file read, or a caller-supplied check such as a sidecar
//!   section CRC32C ([`RangeVerifier`]). Unverified bytes are never served
//!   and never cached.
//! * **Never authoritative.** Dropping the cache changes latency only.
//!
//! Tiers:
//!
//! * **Pinned**: whole files held by one or more *holders* (the hash of an
//!   adopted manifest). An entry is never evicted while any holder uses it;
//!   [`TwoTierCache::unpin_manifest_set`] releases a holder and drops the
//!   entries no one holds any more.
//! * **Ring**: a fixed number of aligned 1 MiB blocks with CLOCK eviction
//!   ([`ClockRing`]). By default the blocks live in memory. With
//!   [`CacheConfig::ring_dir`] set, each admitted block is written to a
//!   content-addressed file `<dir>/<sha256>.blk` (named by the block's
//!   SHA-256) and only the block's key, length and digest stay in RAM. A hit
//!   reads the file back and checks its SHA-256 before serving it (a
//!   mismatch is `corrupt` and drops the block); CLOCK eviction deletes the
//!   file. Identical blocks of different files share one file (reference
//!   counted). The directory must not be shared with another cache.
//!
//! Block verification for files read by range: the first cold miss on a file
//! larger than the small-file limit streams the whole file once, checking its
//! SHA-256 and recording a SHA-256 per 1 MiB block. Later misses fetch only
//! the missing blocks and check each against its recorded digest. A file at
//! or below the small-file limit (4 MiB by default) is read whole and all its
//! blocks are admitted.
//!
//! Cold downloads are single-flight per [`FileKey`]: while one caller reads a
//! file whole from the store, concurrent callers for the same file wait for
//! its verified result instead of downloading it again. A leader that fails
//! hands its error to the callers waiting on it; a leader that is cancelled
//! or panics wakes them, and one of them takes over the download.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;
use std::io::Write as _;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use normadb_types::{NormaError, Result, Sha256};
use parking_lot::{Mutex, RwLock};
use tokio::sync::watch;

use crate::backend::{verify_bytes, ObjectStoreClient};
use crate::manifest::FileRef;

/// Ring block size: 1 MiB, aligned (spec 07 §6.2).
pub const BLOCK_SIZE: u64 = 1_048_576;

/// Files at or below this size are read and verified whole on a cold miss.
pub const DEFAULT_SMALL_FILE_LIMIT: u64 = 4 * BLOCK_SIZE;

/// Default ring capacity: 1024 blocks (1 GiB).
pub const DEFAULT_RING_BLOCKS: usize = 1024;

/// Largest file whose every block a filling cold read
/// ([`TwoTierCache::read_range_filling`]) admits to the ring: 64 MiB. The
/// blocks are held in memory until the whole-file hash verifies, so this
/// also bounds that buffer.
pub const COLD_FILL_MAX_BYTES: u64 = 64 * BLOCK_SIZE;

/// A filling cold read admits a whole file only when it takes at most
/// `1 / COLD_FILL_RING_DIVISOR` of the ring's capacity, so one file never
/// flushes the ring.
pub const COLD_FILL_RING_DIVISOR: usize = 4;

/// Upper bound on block-count based pre-allocation, so a bogus recorded
/// size or range never turns into a huge up-front allocation.
const PREALLOC_BLOCKS_MAX: usize = 1024;

/// A `Vec` capacity for `n` blocks, bounded by [`PREALLOC_BLOCKS_MAX`].
fn block_capacity(n: u64) -> usize {
    usize::try_from(n).map_or(PREALLOC_BLOCKS_MAX, |n| n.min(PREALLOC_BLOCKS_MAX))
}

/// The identity of a cached file: key plus recorded SHA-256.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileKey {
    /// Root-relative object key.
    pub path: String,
    /// The SHA-256 recorded for the file.
    pub sha256: Sha256,
}

impl FileKey {
    /// The key of a manifest file reference.
    #[must_use]
    pub fn of(file: &FileRef) -> Self {
        Self {
            path: file.path.clone(),
            sha256: file.sha256,
        }
    }
}

/// The identity of one ring block.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockKey {
    /// The file.
    pub file: FileKey,
    /// Block index: the block covers bytes
    /// `[block * BLOCK_SIZE, (block + 1) * BLOCK_SIZE)` of the file.
    pub block: u64,
}

/// The byte range of block `block` in a file of `size` bytes.
#[must_use]
#[inline]
pub fn block_range(block: u64, size: u64) -> Range<u64> {
    let start = block.saturating_mul(BLOCK_SIZE).min(size);
    let end = start.saturating_add(BLOCK_SIZE).min(size);
    start..end
}

/// The number of blocks of a file of `size` bytes.
#[must_use]
#[inline]
pub const fn block_count(size: u64) -> u64 {
    size.div_ceil(BLOCK_SIZE)
}

struct Slot<K, V> {
    key: K,
    value: V,
    referenced: bool,
}

/// A fixed-capacity map with CLOCK (second-chance) eviction.
///
/// Slots form a circular array swept by a hand. A hit sets the slot's
/// reference bit. To make room, the hand clears set bits as it passes and
/// evicts the first slot whose bit is already clear. Lookup is O(1) through
/// a hash map from key to slot; eviction is amortised O(1).
pub struct ClockRing<K, V> {
    slots: Vec<Slot<K, V>>,
    index: HashMap<K, usize>,
    hand: usize,
    capacity: usize,
}

impl<K, V> std::fmt::Debug for ClockRing<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClockRing")
            .field("len", &self.index.len())
            .field("capacity", &self.capacity)
            .field("hand", &self.hand)
            .finish_non_exhaustive()
    }
}

impl<K: Clone + Eq + Hash, V> ClockRing<K, V> {
    /// An empty ring holding at most `capacity` entries.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            slots: Vec::with_capacity(capacity.min(1 << 16)),
            index: HashMap::with_capacity(capacity.min(1 << 16)),
            hand: 0,
            capacity,
        }
    }

    /// The capacity in entries.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the ring is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Whether `key` is present (does not touch the reference bit).
    #[must_use]
    pub fn contains(&self, key: &K) -> bool {
        self.index.contains_key(key)
    }

    /// Looks up `key` without touching its reference bit.
    #[must_use]
    pub fn index_get(&self, key: &K) -> Option<&V> {
        self.index.get(key).map(|&i| &self.slots[i].value)
    }

    /// Looks up `key` and sets its reference bit.
    pub fn get(&mut self, key: &K) -> Option<&V> {
        let i = *self.index.get(key)?;
        let slot = &mut self.slots[i];
        slot.referenced = true;
        Some(&slot.value)
    }

    /// Inserts `key`, evicting by CLOCK when full. Returns the evicted entry.
    ///
    /// Inserting a key already present replaces its value and sets its
    /// reference bit. With capacity 0 nothing is stored and the entry itself
    /// is returned.
    pub fn insert(&mut self, key: K, value: V) -> Option<(K, V)> {
        if let Some(&i) = self.index.get(&key) {
            let slot = &mut self.slots[i];
            slot.value = value;
            slot.referenced = true;
            return None;
        }
        if self.capacity == 0 {
            return Some((key, value));
        }
        if self.slots.len() < self.capacity {
            self.index.insert(key.clone(), self.slots.len());
            self.slots.push(Slot {
                key,
                value,
                referenced: false,
            });
            return None;
        }
        loop {
            let i = self.hand;
            self.hand = (self.hand + 1) % self.slots.len();
            let slot = &mut self.slots[i];
            if slot.referenced {
                slot.referenced = false;
                continue;
            }
            let old = std::mem::replace(
                slot,
                Slot {
                    key: key.clone(),
                    value,
                    referenced: false,
                },
            );
            self.index.remove(&old.key);
            self.index.insert(key, i);
            return Some((old.key, old.value));
        }
    }

    /// Removes `key`, returning its value. The last slot moves into the
    /// freed one, so slot order (and the hand position) may change.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let i = self.index.remove(key)?;
        let last = self.slots.len() - 1;
        let slot = self.slots.swap_remove(i);
        if i != last {
            let moved = self.slots[i].key.clone();
            self.index.insert(moved, i);
        }
        if self.hand >= self.slots.len() {
            self.hand = 0;
        }
        Some(slot.value)
    }

    /// Removes every entry, returning them.
    pub fn drain(&mut self) -> Vec<(K, V)> {
        self.index.clear();
        self.hand = 0;
        self.slots.drain(..).map(|s| (s.key, s.value)).collect()
    }

    /// Removes every entry.
    pub fn clear(&mut self) {
        self.slots.clear();
        self.index.clear();
        self.hand = 0;
    }

    /// The keys in slot order (for tests and diagnostics).
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.slots.iter().map(|s| &s.key)
    }
}

/// A caller-supplied check of bytes read by range, for example a sidecar
/// section CRC32C.
pub trait RangeVerifier: Send + Sync {
    /// Verifies `bytes`, read from `range` of `file`. `range` is one aligned
    /// ring block. Return `corrupt` to refuse admission.
    ///
    /// # Errors
    ///
    /// `corrupt` to refuse the bytes.
    fn verify(&self, file: &FileRef, range: Range<u64>, bytes: &[u8]) -> Result<()>;
}

/// How bytes read by range are verified before admission.
#[derive(Clone, Default)]
pub enum Verification {
    /// Against the whole-file SHA-256 (directly for small files, through
    /// recorded per-block digests for large ones).
    #[default]
    FullFile,
    /// By a caller-supplied check of each block.
    Caller(Arc<dyn RangeVerifier>),
}

impl std::fmt::Debug for Verification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FullFile => f.write_str("FullFile"),
            Self::Caller(_) => f.write_str("Caller(..)"),
        }
    }
}

/// Cache sizing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheConfig {
    /// Ring capacity in 1 MiB blocks.
    pub ring_blocks: usize,
    /// Files at or below this size are verified whole on a cold miss.
    pub small_file_limit: u64,
    /// Where ring blocks are kept: `None` (the default) keeps them in
    /// memory; `Some(dir)` stores each block as a content-addressed file
    /// under `dir` (created if missing; local `NVMe` recommended), keeping
    /// only metadata and digests in RAM. The directory belongs to this
    /// cache: stale block files found there at start-up are removed.
    pub ring_dir: Option<PathBuf>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            ring_blocks: DEFAULT_RING_BLOCKS,
            small_file_limit: DEFAULT_SMALL_FILE_LIMIT,
            ring_dir: None,
        }
    }
}

/// A snapshot of cache counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheMetrics {
    /// Bytes held by the pinned tier.
    pub pinned_bytes: u64,
    /// Files held by the pinned tier.
    pub pinned_files: u64,
    /// Bytes held by the ring.
    pub ring_bytes: u64,
    /// Blocks held by the ring.
    pub ring_blocks: u64,
    /// Reads served entirely from the cache.
    pub hits: u64,
    /// Reads that needed the object store.
    pub misses: u64,
    /// Ring blocks evicted.
    pub evictions: u64,
}

struct PinnedEntry {
    bytes: Bytes,
    holders: BTreeSet<Sha256>,
}

/// One ring block: its bytes, or where they are on local disk.
#[derive(Clone, Debug)]
enum RingBlock {
    /// Held in memory.
    Mem(Bytes),
    /// Held in the content-addressed file named by `digest`.
    Disk { digest: Sha256, len: u64 },
}

impl RingBlock {
    fn len(&self) -> u64 {
        match self {
            Self::Mem(b) => len_u64(b),
            Self::Disk { len, .. } => *len,
        }
    }
}

/// The ring and, for a disk-backed ring, the reference count of every block
/// file (identical blocks share one file).
struct RingState {
    clock: ClockRing<BlockKey, RingBlock>,
    file_refs: HashMap<Sha256, usize>,
}

/// Extension of ring block files.
const BLOCK_EXT: &str = "blk";

fn block_path(dir: &Path, digest: &Sha256) -> PathBuf {
    dir.join(format!("{digest}.{BLOCK_EXT}"))
}

/// Whether `name` is a block file (or a temporary one) this cache wrote.
fn is_block_file_name(name: &str) -> bool {
    let stem = name
        .strip_suffix(".blk")
        .or_else(|| name.strip_suffix(".tmp"))
        .map(|s| s.split('.').next().unwrap_or(s));
    stem.is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Creates `dir` and removes block files left by an earlier process (their
/// metadata was in that process's memory).
fn prepare_ring_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_str().is_some_and(is_block_file_name) && entry.file_type()?.is_file() {
            remove_block_file(&entry.path());
        }
    }
    Ok(())
}

/// Deletes a block file. Failure only leaves a stray file behind (removed at
/// the next start-up), so it is logged, never propagated; a file that is
/// already gone is not an error.
fn remove_block_file(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            tracing::debug!(error = %e, path = %path.display(), "cannot remove ring block file");
        }
    }
}

/// Writes `data` to `path` atomically (temporary file, then rename).
fn write_block_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    static UNIQUE_ONLY_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let tmp = path.with_extension(format!(
        "{}.{}.tmp",
        std::process::id(),
        UNIQUE_ONLY_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let res = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(data)?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if res.is_err() {
        remove_block_file(&tmp);
    }
    res
}

/// What reading a disk block file back found.
enum DiskRead {
    /// The file holds exactly the recorded bytes.
    Hit(Bytes),
    /// The file is gone (evicted meanwhile, or removed behind our back).
    Missing,
    /// The file could not be read.
    Unreadable(std::io::Error),
    /// The file holds other bytes than recorded.
    Mismatch { got: Sha256, got_len: usize },
}

/// Reads a block file and checks it against its recorded digest and length.
/// Pure blocking I/O and hashing: takes no lock.
fn read_block_file(path: &Path, digest: &Sha256, len: u64) -> DiskRead {
    match std::fs::read(path) {
        Ok(data) => {
            let got = Sha256::digest(&data);
            if len_u64(&data) == len && got == *digest {
                DiskRead::Hit(Bytes::from(data))
            } else {
                DiskRead::Mismatch {
                    got,
                    got_len: data.len(),
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => DiskRead::Missing,
        Err(e) => DiskRead::Unreadable(e),
    }
}

/// Runs blocking file-system work on Tokio's blocking pool, so async worker
/// threads never stall on disk I/O (`async-tokio-fs`). Outside any runtime
/// the work runs inline. A panicked or cancelled task is an I/O error.
async fn run_blocking<T, F>(f: F) -> std::io::Result<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle
            .spawn_blocking(f)
            .await
            .map_err(|e| std::io::Error::other(format!("ring block I/O task failed: {e}"))),
        Err(_) => Ok(f()),
    }
}

/// Deletes block files off the async worker threads (see [`run_blocking`]).
async fn remove_block_files_async(paths: Vec<PathBuf>) {
    if paths.is_empty() {
        return;
    }
    if let Err(e) = run_blocking(move || paths.iter().for_each(|p| remove_block_file(p))).await {
        tracing::debug!(error = %e, "cannot remove ring block files");
    }
}

/// How a ring block was found, before its bytes are materialized.
enum Lookup {
    /// Settled without touching the ring (pinned hit or empty range).
    Done(Bytes),
    /// A covering block is not in the ring.
    Miss,
    /// Every covering block is in the ring, in block order.
    Blocks(Vec<(BlockKey, RingBlock)>),
}

#[derive(Clone)]
enum ColdFetch {
    Whole(Bytes),
    Streamed,
}

type ColdFetchState = Option<Result<ColdFetch>>;

struct InFlight {
    tx: watch::Sender<ColdFetchState>,
    id: u64,
}

type FlightMap = Mutex<BTreeMap<FileKey, InFlight>>;

enum ColdFetchRole<'a> {
    Leader(ColdFetchGuard<'a>),
    Waiter(watch::Receiver<ColdFetchState>),
}

struct ColdFetchGuard<'a> {
    flights: &'a FlightMap,
    key: FileKey,
    id: u64,
}

impl ColdFetchGuard<'_> {
    fn publish(&self, outcome: Result<ColdFetch>) {
        let flights = self.flights.lock();
        let Some(flight) = flights.get(&self.key).filter(|f| f.id == self.id) else {
            return;
        };
        flight.tx.send_replace(Some(outcome));
        drop(flights);
    }
}

impl Drop for ColdFetchGuard<'_> {
    fn drop(&mut self) {
        let removed = {
            let mut flights = self.flights.lock();
            if flights.get(&self.key).is_some_and(|f| f.id == self.id) {
                flights.remove(&self.key)
            } else {
                None
            }
        };
        drop(removed);
    }
}

async fn await_cold_fetch(rx: &mut watch::Receiver<ColdFetchState>) -> ColdFetchState {
    match rx.wait_for(Option::is_some).await {
        Ok(state) => state.clone(),
        Err(_) => None,
    }
}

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

/// The two-tier cache. Thread-safe; share it behind an `Arc`.
pub struct TwoTierCache {
    config: CacheConfig,
    /// The ring directory in use (`None`: in-memory ring).
    ring_dir: Option<PathBuf>,
    pinned: RwLock<HashMap<FileKey, PinnedEntry>>,
    ring: Mutex<RingState>,
    digests: RwLock<HashMap<FileKey, Arc<[Sha256]>>>,
    flights: FlightMap,
    flight_seq: AtomicU64,
    pinned_bytes: AtomicU64,
    ring_bytes: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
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

fn len_u64(b: &[u8]) -> u64 {
    u64::try_from(b.len()).unwrap_or(u64::MAX)
}

fn usize_of(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| NormaError::invalid_request("offset exceeds usize"))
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
                        normadb_types::ErrorCode::Unavailable,
                        format!("ring directory {}: {e}", d.display()),
                    )
                })?;
                Some(d.clone())
            }
            None => None,
        };
        Ok(Self::build(config, dir))
    }

    fn build(config: CacheConfig, ring_dir: Option<PathBuf>) -> Self {
        let ring_blocks = config.ring_blocks;
        Self {
            config,
            ring_dir,
            pinned: RwLock::new(HashMap::new()),
            ring: Mutex::new(RingState {
                clock: ClockRing::new(ring_blocks),
                file_refs: HashMap::new(),
            }),
            digests: RwLock::new(HashMap::new()),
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

    /// The number of callers waiting on the in-flight cold download of `key`,
    /// or `None` when no download of it is in flight (for diagnostics and
    /// tests).
    #[must_use]
    pub fn cold_fetch_waiters(&self, key: &FileKey) -> Option<usize> {
        self.flights.lock().get(key).map(|f| f.tx.receiver_count())
    }

    fn join_cold_fetch(&self, key: &FileKey) -> ColdFetchRole<'_> {
        let mut flights = self.flights.lock();
        if let Some(flight) = flights.get(key) {
            let rx = flight.tx.subscribe();
            drop(flights);
            return ColdFetchRole::Waiter(rx);
        }
        let id = self.flight_seq.fetch_add(1, Ordering::Relaxed);
        flights.insert(
            key.clone(),
            InFlight {
                tx: watch::Sender::new(None),
                id,
            },
        );
        drop(flights);
        ColdFetchRole::Leader(ColdFetchGuard {
            flights: &self.flights,
            key: key.clone(),
            id,
        })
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
        verify_bytes(&file.path, &bytes, file.size, file.sha256)?;
        self.admit_pinned(holder, FileKey::of(file), bytes);
        Ok(())
    }

    fn admit_pinned(&self, holder: Sha256, key: FileKey, bytes: Bytes) {
        let mut pinned = self.pinned.write();
        let entry = pinned.entry(key).or_insert_with(|| {
            self.pinned_bytes
                .fetch_add(len_u64(&bytes), Ordering::Relaxed);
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
                freed = freed.saturating_add(len_u64(&e.bytes));
                false
            } else {
                true
            }
        });
        self.pinned_bytes.fetch_sub(freed, Ordering::Relaxed);
        before - pinned.len()
    }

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
        if let Some(b) = self.get_pinned(&key) {
            self.pin_key(holder, &key);
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(b);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        loop {
            match self.join_cold_fetch(&key) {
                ColdFetchRole::Leader(guard) => {
                    if let Some(b) = self.get_pinned(&key) {
                        self.pin_key(holder, &key);
                        guard.publish(Ok(ColdFetch::Whole(b.clone())));
                        return Ok(b);
                    }
                    let fetched = client
                        .get_verified(&file.path, file.size, file.sha256)
                        .await;
                    guard.publish(fetched.clone().map(ColdFetch::Whole));
                    let bytes = fetched?;
                    self.admit_pinned(holder, key, bytes.clone());
                    drop(guard);
                    return Ok(bytes);
                }
                ColdFetchRole::Waiter(mut rx) => match await_cold_fetch(&mut rx).await {
                    Some(Ok(ColdFetch::Whole(bytes))) => {
                        self.admit_pinned(holder, key, bytes.clone());
                        return Ok(bytes);
                    }
                    Some(Err(e)) => return Err(e),
                    Some(Ok(ColdFetch::Streamed)) | None => {
                        if let Some(b) = self.get_pinned(&key) {
                            self.pin_key(holder, &key);
                            return Ok(b);
                        }
                    }
                },
            }
        }
    }

    /// Admits verified block bytes. `digest`, when known, is the block's
    /// SHA-256 (it names the block file of a disk-backed ring).
    ///
    /// The ring lock is never held across file-system I/O or an `.await`
    /// (`async-no-lock-await`): a disk-backed admission decides under the
    /// lock whether a block file must be written, writes it on the blocking
    /// pool with no lock held, then takes the lock again only to link the
    /// block in. Evicted files are deleted after the lock is released.
    async fn ring_admit(&self, key: BlockKey, data: Bytes, digest: Option<Sha256>) {
        let Some(dir) = &self.ring_dir else {
            self.ring_insert_mem(key, data);
            return;
        };
        let len = len_u64(&data);
        let digest = digest.unwrap_or_else(|| Sha256::digest(&data));
        let wrote_file = {
            let ring = self.ring.lock();
            if ring.clock.capacity() == 0 || ring.clock.contains(&key) {
                return;
            }
            ring.file_refs.get(&digest).copied().unwrap_or(0) == 0
        };
        if wrote_file {
            let path = block_path(dir, &digest);
            let write = run_blocking(move || write_block_file(&path, &data)).await;
            if let Err(e) = write.and_then(|r| r) {
                tracing::warn!(error = %e, block = %digest, "cannot write ring block file");
                return;
            }
        }
        let doomed = self.ring_link_disk(key, digest, len, wrote_file);
        remove_block_files_async(doomed).await;
    }

    /// Admits an in-memory block (no I/O).
    fn ring_insert_mem(&self, key: BlockKey, data: Bytes) {
        let added = len_u64(&data);
        let mut ring = self.ring.lock();
        if ring.clock.capacity() == 0 || ring.clock.contains(&key) {
            return;
        }
        if let Some((_, old)) = ring.clock.insert(key, RingBlock::Mem(data)) {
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
        if ring.clock.capacity() == 0 || ring.clock.contains(&key) || (refs == 0 && !wrote_file) {
            return doomed;
        }
        ring.file_refs.insert(digest, refs.saturating_add(1));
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
    fn materialize(&self, key: &BlockKey, block: RingBlock) -> Result<Option<Bytes>> {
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
    async fn materialize_async(&self, key: &BlockKey, block: RingBlock) -> Result<Option<Bytes>> {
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

    async fn ring_get(&self, key: &BlockKey) -> Result<Option<Bytes>> {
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

    /// The recorded per-block digests of a file, if a verified whole-file
    /// read has happened.
    #[must_use]
    pub fn block_digests(&self, key: &FileKey) -> Option<Arc<[Sha256]>> {
        self.digests.read().get(key).cloned()
    }

    fn record_digests(&self, key: FileKey, digests: Vec<Sha256>) {
        self.digests.write().insert(key, digests.into());
    }

    /// Admits every block of verified whole-file `bytes`, if the file is
    /// small enough, and records its block digests. Block slices share the
    /// file's buffer (`Bytes::slice` is zero-copy).
    async fn admit_verified_file(&self, file: &FileRef, bytes: &Bytes) -> Result<()> {
        let key = FileKey::of(file);
        let n = block_count(file.size);
        let mut digests = Vec::with_capacity(usize_of(n)?);
        let admit = file.size <= self.config.small_file_limit;
        for b in 0..n {
            let r = block_range(b, file.size);
            let data = bytes.slice(usize_of(r.start)?..usize_of(r.end)?);
            let d = Sha256::digest(&data);
            digests.push(d);
            if admit {
                self.ring_admit(
                    BlockKey {
                        file: key.clone(),
                        block: b,
                    },
                    data,
                    Some(d),
                )
                .await;
            }
        }
        self.record_digests(key, digests);
        Ok(())
    }

    /// Finds `range` of `file` in the cache without materializing ring
    /// blocks. Sets the reference bit of every covering block it finds.
    fn plan_lookup(&self, file: &FileRef, range: &Range<u64>) -> Result<Lookup> {
        check_range(file, range)?;
        if range.is_empty() {
            return Ok(Lookup::Done(Bytes::new()));
        }
        let key = FileKey::of(file);
        if let Some(b) = self.get_pinned(&key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Lookup::Done(
                b.slice(usize_of(range.start)?..usize_of(range.end)?),
            ));
        }
        let blocks = covering_blocks(range);
        let mut found = Vec::with_capacity(block_capacity(blocks.end - blocks.start));
        let mut ring = self.ring.lock();
        for b in blocks {
            let bk = BlockKey {
                file: key.clone(),
                block: b,
            };
            match ring.clock.get(&bk) {
                Some(d) => {
                    let d = d.clone();
                    found.push((bk, d));
                }
                None => return Ok(Lookup::Miss),
            }
        }
        Ok(Lookup::Blocks(found))
    }

    /// Serves `range` of `file` from the cache only, without object-store
    /// I/O: from the pinned tier, or when every covering block is in the
    /// ring. A disk-backed ring reads its block files synchronously here;
    /// async code goes through [`TwoTierCache::read_range`], which keeps
    /// that I/O off the runtime's worker threads.
    ///
    /// # Errors
    ///
    /// `corrupt` when a cached block fails to assemble into `range`,
    /// `invalid_request` for a range outside the file, and I/O errors reading a
    /// disk-backed block.
    pub fn lookup_range(&self, file: &FileRef, range: Range<u64>) -> Result<Option<Bytes>> {
        let found = match self.plan_lookup(file, &range)? {
            Lookup::Done(b) => return Ok(Some(b)),
            Lookup::Miss => return Ok(None),
            Lookup::Blocks(found) => found,
        };
        let mut parts = Vec::with_capacity(found.len());
        for (bk, block) in found {
            match self.materialize(&bk, block)? {
                Some(d) => parts.push((bk.block, d)),
                None => return Ok(None),
            }
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(Some(assemble(&range, &parts)?))
    }

    /// [`TwoTierCache::lookup_range`] for async callers: disk blocks are
    /// read back on the blocking pool.
    async fn lookup_range_async(
        &self,
        file: &FileRef,
        range: &Range<u64>,
    ) -> Result<Option<Bytes>> {
        let found = match self.plan_lookup(file, range)? {
            Lookup::Done(b) => return Ok(Some(b)),
            Lookup::Miss => return Ok(None),
            Lookup::Blocks(found) => found,
        };
        let mut parts = Vec::with_capacity(found.len());
        for (bk, block) in found {
            match self.materialize_async(&bk, block).await? {
                Some(d) => parts.push((bk.block, d)),
                None => return Ok(None),
            }
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(Some(assemble(range, &parts)?))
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
            verify_bytes(&file.path, &[], 0, file.sha256)?;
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
                        guard.publish(Ok(ColdFetch::Whole(b.clone())));
                        return Ok(b);
                    }
                    let fetched = client
                        .get_verified(&file.path, file.size, file.sha256)
                        .await;
                    guard.publish(fetched.clone().map(ColdFetch::Whole));
                    let bytes = fetched?;
                    self.admit_verified_file(file, &bytes).await?;
                    drop(guard);
                    return Ok(bytes);
                }
                ColdFetchRole::Waiter(mut rx) => match await_cold_fetch(&mut rx).await {
                    Some(Ok(ColdFetch::Whole(bytes))) => return Ok(bytes),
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
                verifier.verify(file, r, &data)?;
                Ok::<_, NormaError>((b, data))
            }
        }))
        .await?;
        for (b, d) in &fetched {
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: *b,
                },
                d.clone(),
                None,
            )
            .await;
        }
        Ok(fetched)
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
                    Some(Ok(ColdFetch::Whole(bytes))) => {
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
                .get_verified(&file.path, file.size, file.sha256)
                .await;
            guard.publish(fetched.clone().map(ColdFetch::Whole));
            let bytes = fetched?;
            self.admit_verified_file(file, &bytes).await?;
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
            let want = usize_of(*b).ok().and_then(|i| digests.get(i).copied());
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: *b,
                },
                d.clone(),
                want,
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
                let got = Sha256::digest(&data);
                if got != want {
                    return Err(NormaError::corrupt(format!(
                        "{}: block {b} ({r:?}) has sha256 {got}, expected {want}",
                        file.path
                    )));
                }
                Ok((b, data, want))
            }
        }))
        .await?;
        let mut out = Vec::with_capacity(fetched.len());
        for (b, d, want) in fetched {
            self.ring_admit(
                BlockKey {
                    file: key.clone(),
                    block: b,
                },
                d.clone(),
                Some(want),
            )
            .await;
            out.push((b, d));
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

fn check_range(file: &FileRef, range: &Range<u64>) -> Result<()> {
    if range.start > range.end || range.end > file.size {
        return Err(NormaError::invalid_request(format!(
            "byte range {range:?} outside {} ({} bytes)",
            file.path, file.size
        )));
    }
    Ok(())
}

fn covering_blocks(range: &Range<u64>) -> Range<u64> {
    if range.is_empty() {
        return 0..0;
    }
    (range.start / BLOCK_SIZE)..((range.end - 1) / BLOCK_SIZE + 1)
}

/// Cuts `range` out of consecutive blocks `parts` (sorted, covering it).
fn assemble(range: &Range<u64>, parts: &[(u64, Bytes)]) -> Result<Bytes> {
    if range.is_empty() {
        return Ok(Bytes::new());
    }
    let piece = |b: u64, data: &Bytes| -> Result<Bytes> {
        let base = b
            .checked_mul(BLOCK_SIZE)
            .ok_or_else(|| NormaError::corrupt("cache block index overflows"))?;
        let start = range.start.max(base) - base;
        let end = range
            .end
            .min(base.saturating_add(len_u64(data)))
            .saturating_sub(base);
        if start > end {
            return Err(NormaError::corrupt("short block in cache"));
        }
        Ok(data.slice(usize_of(start)?..usize_of(end)?))
    };
    if let [(b, data)] = parts {
        return piece(*b, data);
    }
    let mut out = BytesMut::with_capacity(usize_of(range.end - range.start)?);
    for (b, data) in parts {
        out.extend_from_slice(&piece(*b, data)?);
    }
    if len_u64(&out) != range.end - range.start {
        return Err(NormaError::corrupt("cache blocks do not cover the range"));
    }
    Ok(out.freeze())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_eviction_order() {
        let mut r: ClockRing<char, u32> = ClockRing::new(3);
        assert!(r.insert('a', 1).is_none());
        assert!(r.insert('b', 2).is_none());
        assert!(r.insert('c', 3).is_none());
        assert_eq!(r.get(&'a'), Some(&1));
        assert_eq!(r.insert('d', 4), Some(('b', 2)));
        assert_eq!(r.insert('e', 5), Some(('c', 3)));
        assert_eq!(r.insert('f', 6), Some(('a', 1)));
        assert_eq!(r.len(), 3);
        let mut keys: Vec<char> = r.keys().copied().collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!['d', 'e', 'f']);
        for k in ['d', 'e', 'f'] {
            r.get(&k);
        }
        let ev = r.insert('g', 7).unwrap();
        assert!(['d', 'e', 'f'].contains(&ev.0));
        assert_eq!(r.len(), 3);
        let mut z: ClockRing<u8, u8> = ClockRing::new(0);
        assert_eq!(z.insert(1, 1), Some((1, 1)));
        assert!(z.is_empty());
    }

    #[test]
    fn blocks_and_assembly() {
        assert_eq!(block_count(0), 0);
        assert_eq!(block_count(1), 1);
        assert_eq!(block_count(BLOCK_SIZE), 1);
        assert_eq!(block_count(BLOCK_SIZE + 1), 2);
        assert_eq!(block_range(1, BLOCK_SIZE + 10), BLOCK_SIZE..BLOCK_SIZE + 10);
        assert_eq!(covering_blocks(&(0..1)), 0..1);
        assert_eq!(covering_blocks(&(BLOCK_SIZE - 1..BLOCK_SIZE + 1)), 0..2);
        let b0 = Bytes::from(vec![0u8; usize::try_from(BLOCK_SIZE).unwrap()]);
        let b1 = Bytes::from(vec![1u8; 10]);
        let out = assemble(&(BLOCK_SIZE - 2..BLOCK_SIZE + 3), &[(0, b0), (1, b1)]).unwrap();
        assert_eq!(&out[..], &[0, 0, 1, 1, 1]);
    }
}
