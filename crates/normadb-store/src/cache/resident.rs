//! The resident tier: whole files promoted after repeated reads and held
//! contiguously under a byte budget, so a range that crosses block
//! boundaries is a zero-copy slice instead of being assembled from ring
//! blocks on every read.

use bytes::Bytes;

use super::aged::AgedIndex;
use super::ring::ClockRing;
use super::FileKey;

/// A file is promoted on its eighth read that finds it not resident.
pub const RESIDENT_AFTER_READS: u32 = 8;

/// Only files of at most `1 / RESIDENT_FILE_DIVISOR` of the resident budget
/// are promoted, so one file never flushes the tier.
pub const RESIDENT_FILE_DIVISOR: u64 = 4;

/// Files whose read counts are tracked at once (CLOCK eviction); losing a
/// count only delays that file's promotion.
const HOT_FILES_TRACKED: usize = 1024;

/// Resident files, least recently used evicted first, and the read counts
/// of candidate files.
pub(super) struct ResidentTier {
    files: AgedIndex<Bytes>,
    reads: ClockRing<FileKey, u32>,
    budget: u64,
}

impl ResidentTier {
    pub(super) fn new(budget: u64) -> Self {
        Self {
            files: AgedIndex::new(budget),
            reads: ClockRing::new(HOT_FILES_TRACKED),
            budget,
        }
    }

    /// The bytes of a resident file.
    pub(super) fn get(&mut self, key: &FileKey) -> Option<Bytes> {
        self.files.touch(key)
    }

    /// Counts one read of a file of `size` bytes that was not resident.
    /// Returns whether this read promotes it (once, on the
    /// [`RESIDENT_AFTER_READS`]th count).
    pub(super) fn note_read(&mut self, key: &FileKey, size: u64) -> bool {
        if size == 0 || size > self.budget / RESIDENT_FILE_DIVISOR || self.files.contains(key) {
            return false;
        }
        let n = self.reads.get(key).copied().unwrap_or(0).saturating_add(1);
        if n >= RESIDENT_AFTER_READS {
            self.reads.remove(key);
            return true;
        }
        self.reads.insert(key.clone(), n);
        false
    }

    /// Holds verified whole-file `bytes`, evicting the least recently used
    /// files until they fit the budget.
    pub(super) fn admit(&mut self, key: FileKey, bytes: Bytes) {
        self.files.insert(key, bytes);
    }

    pub(super) fn clear(&mut self) {
        self.files.clear();
        self.reads.clear();
    }

    pub(super) fn bytes(&self) -> u64 {
        self.files.held()
    }

    pub(super) fn len(&self) -> usize {
        self.files.len()
    }
}
