use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_types::Sha256;
use parking_lot::Mutex;

/// The decoded size [`RowCache::default`] holds at most.
pub const ROW_CACHE_BYTES: u64 = 64 * 1024 * 1024;

type RowKey = (Sha256, TypeId, u64);
type Row = Arc<dyn Any + Send + Sync>;

/// Decoded canonical rows kept across requests and commits, keyed by the
/// SHA-256 of their canonical file, their type and their row position.
/// Canonical files are immutable and content-addressed, so a key always
/// names the same raw row: an entry can never be stale, and callers filter
/// the rows it returns exactly as rows they read themselves. The node IDs
/// of a `nodes` file, which find a node's row, are one entry of their own
/// type.
///
/// Bounded by an estimate of the decoded bytes: inserting past the bound
/// evicts the least recently used rows first, and a row larger than the
/// bound is never kept.
pub struct RowCache {
    capacity: u64,
    inner: Mutex<Lru>,
}

#[derive(Default)]
struct Lru {
    rows: BTreeMap<RowKey, Entry>,
    order: BTreeMap<u64, RowKey>,
    bytes: u64,
    tick: u64,
}

struct Entry {
    row: Row,
    bytes: u64,
    tick: u64,
}

impl Default for RowCache {
    fn default() -> Self {
        Self::new(ROW_CACHE_BYTES)
    }
}

impl std::fmt::Debug for RowCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.inner.lock();
        f.debug_struct("RowCache")
            .field("capacity", &self.capacity)
            .field("rows", &inner.rows.len())
            .field("bytes", &inner.bytes)
            .finish()
    }
}

impl Lru {
    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    fn touch(&mut self, key: RowKey) -> Option<Row> {
        let tick = self.next_tick();
        let e = self.rows.get_mut(&key)?;
        self.order.remove(&e.tick);
        e.tick = tick;
        self.order.insert(tick, key);
        Some(Arc::clone(&e.row))
    }

    fn remove(&mut self, key: &RowKey) {
        if let Some(e) = self.rows.remove(key) {
            self.order.remove(&e.tick);
            self.bytes = self.bytes.saturating_sub(e.bytes);
        }
    }
}

impl RowCache {
    /// A cache holding at most `capacity` estimated decoded bytes.
    #[must_use]
    pub fn new(capacity: u64) -> Self {
        Self {
            capacity,
            inner: Mutex::new(Lru::default()),
        }
    }

    /// The estimated decoded bytes held.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.inner.lock().bytes
    }

    /// The cached rows of `file` at `positions`, in order; `None` where a
    /// row is not cached.
    pub(crate) fn get<R: Send + Sync + 'static>(
        &self,
        file: Sha256,
        positions: &[u64],
    ) -> Vec<Option<Arc<R>>> {
        let mut inner = self.inner.lock();
        positions
            .iter()
            .map(|&p| {
                inner
                    .touch((file, TypeId::of::<R>(), p))
                    .and_then(|r| r.downcast::<R>().ok())
            })
            .collect()
    }

    /// Keeps `rows` of `file`: `(position, row, estimated bytes)`.
    pub(crate) fn insert<R: Send + Sync + 'static>(
        &self,
        file: Sha256,
        rows: impl IntoIterator<Item = (u64, Arc<R>, u64)>,
    ) {
        let mut inner = self.inner.lock();
        for (pos, row, bytes) in rows {
            if bytes > self.capacity {
                continue;
            }
            let key = (file, TypeId::of::<R>(), pos);
            inner.remove(&key);
            while inner.bytes.saturating_add(bytes) > self.capacity {
                let Some((_, oldest)) = inner.order.pop_first() else {
                    break;
                };
                inner.remove(&oldest);
            }
            let tick = inner.next_tick();
            inner.order.insert(tick, key);
            inner.bytes = inner.bytes.saturating_add(bytes);
            let row: Row = row;
            inner.rows.insert(key, Entry { row, bytes, tick });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha(b: u8) -> Sha256 {
        Sha256([b; 32])
    }

    #[test]
    fn evicts_least_recently_used_within_the_byte_bound() {
        let cache = RowCache::new(100);
        cache.insert(sha(1), [(0, Arc::new(10u32), 40), (1, Arc::new(11u32), 40)]);
        assert_eq!(cache.get::<u32>(sha(1), &[0]), vec![Some(Arc::new(10))]);
        cache.insert(sha(1), [(2, Arc::new(12u32), 40)]);
        assert_eq!(
            cache.get::<u32>(sha(1), &[0, 1, 2]),
            vec![Some(Arc::new(10)), None, Some(Arc::new(12))]
        );
        assert_eq!(cache.bytes(), 80);
        cache.insert(sha(2), [(0, Arc::new(20u32), 101)]);
        assert_eq!(cache.get::<u32>(sha(2), &[0]), vec![None]);
        assert_eq!(cache.get::<u64>(sha(1), &[0]), vec![None]);
    }

    #[test]
    fn rows_of_two_types_at_one_position_are_two_entries() {
        let cache = RowCache::new(100);
        cache.insert(sha(1), [(0, Arc::new(1u8), 10)]);
        cache.insert(sha(1), [(0, Arc::new(2u32), 20)]);
        assert_eq!(cache.bytes(), 30);
        assert_eq!(cache.get::<u8>(sha(1), &[0]), vec![Some(Arc::new(1))]);
        assert_eq!(cache.get::<u32>(sha(1), &[0]), vec![Some(Arc::new(2))]);
    }

    #[test]
    fn reinserting_a_row_replaces_its_bytes() {
        let cache = RowCache::new(100);
        cache.insert(sha(1), [(0, Arc::new(1u8), 60)]);
        cache.insert(sha(1), [(0, Arc::new(1u8), 60)]);
        assert_eq!(cache.bytes(), 60);
        assert_eq!(cache.get::<u8>(sha(1), &[0]), vec![Some(Arc::new(1))]);
    }
}
