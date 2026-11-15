//! [`ManifestCache`]: decoded manifests, keyed by database and commit,
//! held within a byte budget that one server shares across every database
//! it opens.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_types::{DbId, Sha256, Tx};
use parking_lot::Mutex;

use crate::manifest::Manifest;

/// The budget of the manifest cache a server shares across its databases.
pub const DEFAULT_MANIFEST_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// The budget of the manifest cache of a store opened on its own.
pub const DEFAULT_LOCAL_MANIFEST_CACHE_BYTES: usize = 16 * 1024 * 1024;

const DECODED_BYTES_PER_JSON_BYTE: usize = 2;

const ENTRY_OVERHEAD_BYTES: usize = 256;

/// The estimated memory of a decoded manifest whose stored JSON is
/// `json_len` bytes long.
#[must_use]
#[inline]
pub fn estimate_manifest_bytes(json_len: usize) -> usize {
    json_len
        .saturating_mul(DECODED_BYTES_PER_JSON_BYTE)
        .saturating_add(ENTRY_OVERHEAD_BYTES)
}

/// Counters of a [`ManifestCache`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ManifestCacheMetrics {
    /// Manifests held.
    pub entries: usize,
    /// Estimated bytes held.
    pub used_bytes: usize,
    /// The byte budget.
    pub budget_bytes: usize,
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups that found nothing.
    pub misses: u64,
    /// Manifests dropped to stay within the budget.
    pub evictions: u64,
}

#[derive(Debug)]
struct Entry {
    manifest: Arc<Manifest>,
    sha: Sha256,
    bytes: usize,
    used: u64,
}

#[derive(Debug, Default)]
struct Lru {
    entries: BTreeMap<(DbId, Tx), Entry>,
    order: BTreeMap<u64, (DbId, Tx)>,
    clock: u64,
    used: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl Lru {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn remove(&mut self, key: &(DbId, Tx)) -> Option<Entry> {
        let e = self.entries.remove(key)?;
        self.order.remove(&e.used);
        self.used = self.used.saturating_sub(e.bytes);
        Some(e)
    }
}

/// Decoded manifests with their stored hashes, keyed by `(DbId, Tx)` and
/// held within a byte budget, least recently used first out. Shared by any
/// number of stores (and databases): a manifest is immutable once
/// committed, so an entry stays valid for as long as it is held.
pub struct ManifestCache {
    budget: usize,
    lru: Mutex<Lru>,
}

impl std::fmt::Debug for ManifestCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let m = self.metrics();
        f.debug_struct("ManifestCache")
            .field("entries", &m.entries)
            .field("used_bytes", &m.used_bytes)
            .field("budget_bytes", &m.budget_bytes)
            .finish()
    }
}

impl Default for ManifestCache {
    fn default() -> Self {
        Self::new(DEFAULT_LOCAL_MANIFEST_CACHE_BYTES)
    }
}

impl ManifestCache {
    /// An empty cache holding at most `budget_bytes` estimated bytes.
    #[must_use]
    pub fn new(budget_bytes: usize) -> Self {
        Self {
            budget: budget_bytes,
            lru: Mutex::new(Lru::default()),
        }
    }

    /// The byte budget.
    #[must_use]
    pub fn budget_bytes(&self) -> usize {
        self.budget
    }

    /// The estimated bytes held.
    #[must_use]
    pub fn used_bytes(&self) -> usize {
        self.lru.lock().used
    }

    /// The number of manifests held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lru.lock().entries.len()
    }

    /// Whether no manifest is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lru.lock().entries.is_empty()
    }

    /// The counters.
    #[must_use]
    pub fn metrics(&self) -> ManifestCacheMetrics {
        let lru = self.lru.lock();
        let m = ManifestCacheMetrics {
            entries: lru.entries.len(),
            used_bytes: lru.used,
            budget_bytes: self.budget,
            hits: lru.hits,
            misses: lru.misses,
            evictions: lru.evictions,
        };
        drop(lru);
        m
    }

    /// Manifest `tx` of database `db_id` and its stored hash, marked most
    /// recently used.
    pub fn get(&self, db_id: DbId, tx: Tx) -> Option<(Arc<Manifest>, Sha256)> {
        let mut lru = self.lru.lock();
        let now = lru.tick();
        let found = lru.entries.get_mut(&(db_id, tx)).map(|e| {
            let before = std::mem::replace(&mut e.used, now);
            (before, Arc::clone(&e.manifest), e.sha)
        });
        let out = match found {
            Some((before, manifest, sha)) => {
                lru.order.remove(&before);
                lru.order.insert(now, (db_id, tx));
                lru.hits += 1;
                Some((manifest, sha))
            }
            None => {
                lru.misses += 1;
                None
            }
        };
        drop(lru);
        out
    }

    /// Holds `manifest` (stored hash `sha`, estimated at `bytes` in memory)
    /// as manifest `tx` of database `db_id`, then drops the least recently
    /// used manifests beyond the budget. A manifest larger than the whole
    /// budget is not held.
    pub fn insert(&self, db_id: DbId, tx: Tx, manifest: Arc<Manifest>, sha: Sha256, bytes: usize) {
        let mut evicted = Vec::new();
        let mut lru = self.lru.lock();
        evicted.extend(lru.remove(&(db_id, tx)));
        if bytes <= self.budget {
            let used = lru.tick();
            lru.entries.insert(
                (db_id, tx),
                Entry {
                    manifest,
                    sha,
                    bytes,
                    used,
                },
            );
            lru.order.insert(used, (db_id, tx));
            lru.used = lru.used.saturating_add(bytes);
        }
        while lru.used > self.budget {
            let Some((_, key)) = lru.order.pop_first() else {
                break;
            };
            if let Some(e) = lru.entries.remove(&key) {
                lru.used = lru.used.saturating_sub(e.bytes);
                lru.evictions += 1;
                evicted.push(e);
            }
        }
        drop(lru);
        drop(evicted);
    }

    /// Drops every manifest.
    pub fn clear(&self) {
        let dropped = {
            let mut lru = self.lru.lock();
            lru.order.clear();
            lru.used = 0;
            std::mem::take(&mut lru.entries)
        };
        drop(dropped);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::tests::sample;

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    fn manifest(db_id: DbId, n: u64) -> Arc<Manifest> {
        let mut m = sample(n, None);
        m.db_id = db_id;
        Arc::new(m)
    }

    #[test]
    fn the_least_recently_used_manifests_leave_beyond_the_byte_budget() {
        let db = DbId::generate();
        let cache = ManifestCache::new(1_000);
        for n in 1..=3 {
            cache.insert(db, tx(n), manifest(db, n), Sha256::digest(b"m"), 300);
        }
        assert_eq!((cache.len(), cache.used_bytes()), (3, 900));
        assert!(cache.get(db, tx(1)).is_some());
        cache.insert(db, tx(4), manifest(db, 4), Sha256::digest(b"m"), 300);
        assert_eq!((cache.len(), cache.used_bytes()), (3, 900));
        assert!(cache.get(db, tx(2)).is_none(), "least recently used");
        assert!(cache.get(db, tx(1)).is_some());
        assert!(cache.get(db, tx(3)).is_some());
        assert!(cache.get(db, tx(4)).is_some());

        cache.insert(db, tx(3), manifest(db, 3), Sha256::digest(b"m"), 500);
        assert_eq!(cache.used_bytes(), 800, "replaced, not added");
        assert!(cache.get(db, tx(1)).is_none());

        cache.insert(db, tx(9), manifest(db, 9), Sha256::digest(b"m"), 2_000);
        assert!(cache.get(db, tx(9)).is_none(), "larger than the budget");
        assert!(cache.used_bytes() <= cache.budget_bytes());

        let m = cache.metrics();
        assert_eq!(m.entries, cache.len());
        assert_eq!(m.budget_bytes, 1_000);
        assert!(m.hits >= 4 && m.misses >= 3 && m.evictions >= 2);
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.used_bytes(), 0);
    }

    #[test]
    fn one_budget_is_shared_by_several_databases() {
        let (a, b) = (DbId::generate(), DbId::generate());
        let cache = Arc::new(ManifestCache::new(1_000));
        let sha_a = Sha256::digest(b"a");
        let sha_b = Sha256::digest(b"b");
        cache.insert(a, tx(1), manifest(a, 1), sha_a, 400);
        cache.insert(b, tx(1), manifest(b, 1), sha_b, 400);
        let (ma, ha) = cache.get(a, tx(1)).unwrap();
        let (mb, hb) = cache.get(b, tx(1)).unwrap();
        assert_eq!((ma.db_id, ha), (a, sha_a));
        assert_eq!((mb.db_id, hb), (b, sha_b));
        assert_eq!(cache.used_bytes(), 800);

        cache.insert(b, tx(2), manifest(b, 2), sha_b, 400);
        assert!(
            cache.get(a, tx(1)).is_none(),
            "evicted by the other database"
        );
        assert!(cache.get(b, tx(1)).is_some());
        assert!(cache.get(b, tx(2)).is_some());
        assert_eq!(cache.len(), 2);
    }
}
