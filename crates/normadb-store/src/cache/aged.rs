//! A weight-bounded map evicted least recently used first: the recorded
//! per-block digests of files read whole, and the resident files.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::Sha256;

use super::FileKey;

/// Most block digests the cache records: 32 MiB of digests, covering 1 TiB
/// of files.
pub(super) const DIGEST_BLOCKS_MAX: u64 = 1 << 20;

/// What an entry costs against an [`AgedIndex`]'s limit.
pub(super) trait Weight: Clone {
    fn weight(&self) -> u64;
}

impl Weight for Arc<[Sha256]> {
    fn weight(&self) -> u64 {
        u64::try_from(self.len()).unwrap_or(u64::MAX)
    }
}

impl Weight for Bytes {
    fn weight(&self) -> u64 {
        u64::try_from(self.len()).unwrap_or(u64::MAX)
    }
}

/// Per-file entries with a ceiling on their total weight, evicted least
/// recently inserted or touched first. An evicted entry costs only latency.
#[derive(Debug)]
pub(super) struct AgedIndex<V> {
    limit: u64,
    held: u64,
    next: u64,
    by_file: BTreeMap<FileKey, (u64, V)>,
    by_age: BTreeMap<u64, FileKey>,
}

impl<V: Weight> AgedIndex<V> {
    pub(super) fn new(limit: u64) -> Self {
        Self {
            limit,
            held: 0,
            next: 0,
            by_file: BTreeMap::new(),
            by_age: BTreeMap::new(),
        }
    }

    pub(super) fn get(&self, key: &FileKey) -> Option<V> {
        self.by_file.get(key).map(|(_, v)| v.clone())
    }

    /// [`Self::get`], making the entry the most recently used.
    pub(super) fn touch(&mut self, key: &FileKey) -> Option<V> {
        let (age, v) = self.by_file.get_mut(key)?;
        self.by_age.remove(age);
        *age = self.next;
        self.by_age.insert(self.next, key.clone());
        self.next += 1;
        Some(v.clone())
    }

    pub(super) fn contains(&self, key: &FileKey) -> bool {
        self.by_file.contains_key(key)
    }

    /// Records `value` for `key`, evicting the least recently used entries
    /// until it fits; a value heavier than the ceiling is not recorded.
    pub(super) fn insert(&mut self, key: FileKey, value: V) {
        self.remove(&key);
        let w = value.weight();
        if w > self.limit {
            return;
        }
        while self.held.saturating_add(w) > self.limit {
            let Some((_, oldest)) = self.by_age.pop_first() else {
                break;
            };
            if let Some((_, old)) = self.by_file.remove(&oldest) {
                self.held -= old.weight();
            }
        }
        self.held += w;
        self.by_age.insert(self.next, key.clone());
        self.by_file.insert(key, (self.next, value));
        self.next += 1;
    }

    fn remove(&mut self, key: &FileKey) {
        if let Some((age, old)) = self.by_file.remove(key) {
            self.by_age.remove(&age);
            self.held -= old.weight();
        }
    }

    pub(super) fn clear(&mut self) {
        self.by_file.clear();
        self.by_age.clear();
        self.held = 0;
    }

    /// The total weight held.
    pub(super) fn held(&self) -> u64 {
        self.held
    }

    /// The number of entries.
    pub(super) fn len(&self) -> usize {
        self.by_file.len()
    }
}
