//! The recorded per-block digests of files read whole, bounded by the total
//! number of digests and evicted oldest first.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_types::Sha256;

use super::FileKey;

/// Most block digests the cache records: 32 MiB of digests, covering 1 TiB
/// of files.
pub(super) const DIGEST_BLOCKS_MAX: usize = 1 << 20;

/// Per-file block digests with a ceiling on the digests held. An evicted
/// entry only costs the next cold miss on that file a whole-file read.
#[derive(Debug)]
pub(super) struct DigestIndex {
    limit: usize,
    held: usize,
    next: u64,
    by_file: BTreeMap<FileKey, (u64, Arc<[Sha256]>)>,
    by_age: BTreeMap<u64, FileKey>,
}

impl DigestIndex {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            held: 0,
            next: 0,
            by_file: BTreeMap::new(),
            by_age: BTreeMap::new(),
        }
    }

    pub(super) fn get(&self, key: &FileKey) -> Option<Arc<[Sha256]>> {
        self.by_file.get(key).map(|(_, d)| Arc::clone(d))
    }

    /// Records `digests` for `key`, evicting the oldest entries until they
    /// fit; a list longer than the ceiling is not recorded.
    pub(super) fn insert(&mut self, key: FileKey, digests: Arc<[Sha256]>) {
        self.remove(&key);
        if digests.len() > self.limit {
            return;
        }
        while self.held + digests.len() > self.limit {
            let Some((_, oldest)) = self.by_age.pop_first() else {
                break;
            };
            if let Some((_, d)) = self.by_file.remove(&oldest) {
                self.held -= d.len();
            }
        }
        self.held += digests.len();
        self.by_age.insert(self.next, key.clone());
        self.by_file.insert(key, (self.next, digests));
        self.next += 1;
    }

    fn remove(&mut self, key: &FileKey) {
        if let Some((age, d)) = self.by_file.remove(key) {
            self.by_age.remove(&age);
            self.held -= d.len();
        }
    }

    pub(super) fn clear(&mut self) {
        self.by_file.clear();
        self.by_age.clear();
        self.held = 0;
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.held
    }
}
