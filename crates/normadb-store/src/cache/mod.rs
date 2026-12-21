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
//! the missing blocks and check each against its recorded digest. The
//! recorded digests are bounded and evicted oldest first; losing them only
//! makes the next cold miss on that file stream it whole again. A file at
//! or below the small-file limit (4 MiB by default) is read whole and all its
//! blocks are admitted.
//!
//! Cold downloads are single-flight per [`FileKey`]: while one caller reads a
//! file whole from the store, concurrent callers for the same file wait for
//! its verified result instead of downloading it again. A leader that fails
//! hands its error to the callers waiting on it; a leader that is cancelled
//! or panics wakes them, and one of them takes over the download.

mod admission;
mod digests;
mod disk;
mod fetch;
mod flight;
mod lookup;
mod ring;
mod two_tier;
mod verified;

#[cfg(test)]
mod tests;

use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use normadb_types::{NormaError, Result, Sha256};

use crate::manifest::FileRef;

pub use fetch::warm_pinned;
pub use ring::ClockRing;
pub use two_tier::TwoTierCache;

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

fn len_u64(b: &[u8]) -> u64 {
    u64::try_from(b.len()).unwrap_or(u64::MAX)
}

fn usize_of(v: u64) -> Result<usize> {
    usize::try_from(v).map_err(|_| NormaError::invalid_request("offset exceeds usize"))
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
