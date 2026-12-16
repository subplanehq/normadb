//! Synchronous and asynchronous cache-only range lookups.

use std::ops::Range;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use normadb_types::Result;

use crate::manifest::FileRef;

use super::disk::RingBlock;
use super::{
    assemble, block_capacity, check_range, covering_blocks, usize_of, BlockKey, FileKey,
    TwoTierCache,
};

/// How a ring block was found, before its bytes are materialized.
enum Lookup {
    /// Settled without touching the ring (pinned hit or empty range).
    Done(Bytes),
    /// A covering block is not in the ring.
    Miss,
    /// Every covering block is in the ring, in block order.
    Blocks(Vec<(BlockKey, RingBlock)>),
}

impl TwoTierCache {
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
    pub(super) async fn lookup_range_async(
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
}
