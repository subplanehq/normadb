//! The RAM tier: verified blocks held in memory under CLOCK eviction. It is
//! the whole ring without a ring directory, and the hot tier above a
//! disk-backed ring otherwise. A hit hashes nothing: every block entered it
//! as [`VerifiedBytes`].

use bytes::Bytes;

use super::ring::ClockRing;
use super::verified::VerifiedBytes;
use super::{len_u64, BlockKey};

/// At most `capacity` blocks of at most [`BLOCK_SIZE`](super::BLOCK_SIZE)
/// bytes each, and the bytes they hold.
pub(super) struct RamRing {
    clock: ClockRing<BlockKey, Bytes>,
    bytes: u64,
}

impl RamRing {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            clock: ClockRing::new(capacity),
            bytes: 0,
        }
    }

    /// The bytes of `key`, setting its reference bit.
    pub(super) fn get(&mut self, key: &BlockKey) -> Option<Bytes> {
        self.clock.get(key).cloned()
    }

    pub(super) fn contains(&self, key: &BlockKey) -> bool {
        self.clock.contains(key)
    }

    /// Admits a verified block unless present. Returns whether a block was
    /// evicted to make room.
    pub(super) fn insert(&mut self, key: BlockKey, data: VerifiedBytes) -> bool {
        if self.clock.capacity() == 0 || self.clock.contains(&key) {
            return false;
        }
        let data = data.into_bytes();
        self.bytes = self.bytes.saturating_add(len_u64(&data));
        match self.clock.insert(key, data) {
            Some((_, old)) => {
                self.bytes = self.bytes.saturating_sub(len_u64(&old));
                true
            }
            None => false,
        }
    }

    pub(super) fn clear(&mut self) {
        self.clock.clear();
        self.bytes = 0;
    }

    pub(super) fn len(&self) -> usize {
        self.clock.len()
    }

    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }
}
