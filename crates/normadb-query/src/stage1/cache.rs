//! The engine's stage 1 cache: the eligibility of one segment under one
//! read, shared by every request and kept across commits for as long as
//! the segment is unchanged.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_types::{Result, Sha256};
use parking_lot::Mutex;
use roaring::RoaringBitmap;
use sha2::Digest;

use super::FilterNodes;
use crate::state::{LoadedSegment, SegmentKey};
use crate::types::QueryFilter;
use crate::view::{Mode, View};

/// The bytes an engine's stage 1 cache holds by default.
pub const DEFAULT_ELIGIBILITY_CACHE_BYTES: u64 = 64 << 20;

/// The bytes charged to every entry on top of its serialized bitmap: the
/// key, the slot and the recency index, so an entry with an empty bitmap
/// still counts against the bound.
const ENTRY_OVERHEAD_BYTES: u64 = 256;

/// What stage 1 yields for one unpruned segment and later stages read.
#[derive(Clone, Debug)]
pub(crate) struct Eligibility {
    /// The passages of the eligible versions.
    pub passages: Arc<RoaringBitmap>,
    /// The number of eligible versions.
    pub versions: u64,
    /// The versions excluded only because their `asserted_at` is unknown
    /// under a bounded cutoff.
    pub undated: u64,
}

impl Eligibility {
    fn cost(&self) -> u64 {
        (self.passages.serialized_size() as u64).saturating_add(ENTRY_OVERHEAD_BYTES)
    }
}

/// Everything a segment's eligibility depends on besides the segment, as
/// one digest: computed once per read.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ReadKey(Sha256);

impl ReadKey {
    /// The key of a stage 1 read, or `None` when its results must not be
    /// cached: an overlay view (whose patched segment wrappers and
    /// in-memory segments keep the keys of the segments they replace) and
    /// a reconstructed view (whose eligibility comes from a whole
    /// snapshot, not from the segment).
    ///
    /// The digest covers the pack, `as_of`, the assertion cutoff, the
    /// satisfied ACL sets (G-ACL), the lifecycle set, `min_tier`, the
    /// excluded flag mask, the fixed filter (kinds, scopes, variants,
    /// facets), the redirect-resolved node set and the erased nodes a node
    /// facet must not match.
    pub(crate) fn of(
        view: &View,
        filter: &QueryFilter,
        nodes: &FilterNodes,
        mask: u32,
    ) -> Option<Self> {
        if view.commit.overlay.is_some() || !matches!(view.mode, Mode::Index) {
            return None;
        }
        let ctx = &view.ctx;
        let mut h = Encoder(sha2::Sha256::new());
        h.bytes(b"normadb stage1 eligibility v1");
        h.bytes(&view.commit.pack.hash().0);
        h.i32(ctx.as_of.0);
        match ctx.assertion_cutoff {
            None => h.u64(0),
            Some(d) => {
                h.u64(1);
                h.i32(d.0);
            }
        }
        h.u64(view.satisfied.len());
        for id in &view.satisfied {
            h.u64(u64::from(id));
        }
        h.u64(ctx.lifecycle.len() as u64);
        for l in &ctx.lifecycle {
            h.u64(u64::from(l.as_u8()));
        }
        match &ctx.min_tier {
            None => h.u64(0),
            Some(_) => {
                h.u64(1);
                h.u64(u64::from(ctx.min_tier_rank));
            }
        }
        h.u64(u64::from(mask));
        h.strs(&filter.kinds);
        h.strs(&filter.scope);
        h.strs(&filter.variants);
        h.u64(filter.facets.len() as u64);
        for (facet, values) in &filter.facets {
            h.str(facet);
            h.strs(values);
        }
        h.u64(u64::from(nodes.named.is_some()));
        for set in nodes.named.iter().chain([&nodes.erased]) {
            h.u64(set.len() as u64);
            for n in set {
                h.u64(u64::from(n.get()));
            }
        }
        Some(Self(Sha256(h.0.finalize().into())))
    }
}

/// A length-prefixed encoding fed to SHA-256, so no two different reads
/// encode to the same bytes.
struct Encoder(sha2::Sha256);

impl Encoder {
    fn u64(&mut self, v: u64) {
        self.0.update(v.to_le_bytes());
    }

    fn i32(&mut self, v: i32) {
        self.0.update(v.to_le_bytes());
    }

    fn bytes(&mut self, b: &[u8]) {
        self.u64(b.len() as u64);
        self.0.update(b);
    }

    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    fn strs(&mut self, list: &[String]) {
        self.u64(list.len() as u64);
        for s in list {
            self.str(s);
        }
    }
}

/// The key of one cached eligibility: the segment (its reuse key, which
/// holds the state patch hash, and the write-ahead log delta patches
/// layered onto it) and the read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct EntryKey {
    segment: SegmentKey,
    layers: Vec<Sha256>,
    read: ReadKey,
}

#[derive(Debug)]
struct Slot {
    value: Eligibility,
    used: u64,
    cost: u64,
}

#[derive(Debug, Default)]
struct Inner {
    entries: BTreeMap<EntryKey, Slot>,
    recency: BTreeMap<u64, EntryKey>,
    clock: u64,
    bytes: u64,
    hits: u64,
    misses: u64,
}

impl Inner {
    fn get(&mut self, key: &EntryKey) -> Option<Eligibility> {
        self.clock += 1;
        let clock = self.clock;
        let Some(slot) = self.entries.get_mut(key) else {
            self.misses += 1;
            return None;
        };
        self.recency.remove(&slot.used);
        slot.used = clock;
        self.recency.insert(clock, key.clone());
        self.hits += 1;
        Some(slot.value.clone())
    }

    fn insert(&mut self, key: EntryKey, value: Eligibility, max_bytes: u64) {
        let cost = value.cost();
        if cost > max_bytes {
            return;
        }
        self.clock += 1;
        let used = self.clock;
        if let Some(old) = self.entries.remove(&key) {
            self.recency.remove(&old.used);
            self.bytes -= old.cost;
        }
        while self.bytes + cost > max_bytes {
            let Some((_, oldest)) = self.recency.pop_first() else {
                break;
            };
            if let Some(old) = self.entries.remove(&oldest) {
                self.bytes -= old.cost;
            }
        }
        self.recency.insert(used, key.clone());
        self.entries.insert(key, Slot { value, used, cost });
        self.bytes += cost;
    }
}

/// The counters of an engine's stage 1 cache.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct EligibilityCacheStats {
    /// Segment eligibilities served from the cache.
    pub hits: u64,
    /// Segment eligibilities computed because they were not cached.
    pub misses: u64,
    /// Entries kept.
    pub entries: u64,
    /// Bytes charged for the kept entries.
    pub bytes: u64,
    /// The bound on `bytes`.
    pub max_bytes: u64,
}

/// Segment eligibilities bounded by bytes (each entry's serialized
/// passage bitmap plus a fixed overhead), least recently used first out.
#[derive(Debug)]
pub(crate) struct EligibilityCache {
    inner: Mutex<Inner>,
    max_bytes: u64,
}

impl EligibilityCache {
    /// A cache holding at most `max_bytes` (zero disables it).
    #[must_use]
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            max_bytes,
        }
    }

    /// The eligibility of `seg` under `read`, from the cache or from
    /// `compute` (then kept). Without a read key, or with the cache
    /// disabled, `compute` runs and nothing is kept.
    pub(crate) fn get_or_compute(
        &self,
        read: Option<ReadKey>,
        seg: &LoadedSegment,
        compute: impl FnOnce() -> Result<Eligibility>,
    ) -> Result<Eligibility> {
        let Some(read) = read.filter(|_| self.max_bytes > 0) else {
            return compute();
        };
        let (segment, layers) = seg.eligibility_identity();
        let key = EntryKey {
            segment,
            layers,
            read,
        };
        let cached = self.inner.lock().get(&key);
        if let Some(e) = cached {
            return Ok(e);
        }
        let value = compute()?;
        self.inner.lock().insert(key, value.clone(), self.max_bytes);
        Ok(value)
    }

    /// The counters.
    #[must_use]
    pub(crate) fn stats(&self) -> EligibilityCacheStats {
        let inner = self.inner.lock();
        EligibilityCacheStats {
            hits: inner.hits,
            misses: inner.misses,
            entries: inner.entries.len() as u64,
            bytes: inner.bytes,
            max_bytes: self.max_bytes,
        }
    }

    /// Drops every entry (the counters are kept).
    pub(crate) fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.entries.clear();
        inner.recency.clear();
        inner.bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use normadb_types::{LayoutEpoch, SegmentId};

    use super::*;

    fn key(seg: u64) -> EntryKey {
        EntryKey {
            segment: (
                SegmentId::new(seg).unwrap(),
                None,
                LayoutEpoch::new(1).unwrap(),
            ),
            layers: Vec::new(),
            read: ReadKey(Sha256([0; 32])),
        }
    }

    fn value(passages: u32) -> Eligibility {
        let mut b = RoaringBitmap::new();
        b.insert_range(0..passages);
        Eligibility {
            passages: Arc::new(b),
            versions: u64::from(passages),
            undated: 0,
        }
    }

    #[test]
    fn evicts_least_recently_used_within_the_byte_bound() {
        let one = value(1).cost();
        let mut inner = Inner::default();
        let max = one * 3;
        for s in 1..=3 {
            inner.insert(key(s), value(1), max);
        }
        assert!(inner.get(&key(1)).is_some());
        inner.insert(key(4), value(1), max);
        assert!(inner.bytes <= max);
        assert!(inner.get(&key(2)).is_none());
        for s in [1, 3, 4] {
            assert!(inner.get(&key(s)).is_some(), "segment {s}");
        }
        inner.insert(key(5), value(1), one - 1);
        assert!(inner.get(&key(5)).is_none());
        assert_eq!(inner.entries.len(), inner.recency.len());
        let total: u64 = inner.entries.values().map(|s| s.cost).sum();
        assert_eq!(total, inner.bytes);
    }

    #[test]
    fn replacing_an_entry_keeps_the_accounting() {
        let mut inner = Inner::default();
        inner.insert(key(1), value(10), u64::MAX);
        inner.insert(key(1), value(100_000), u64::MAX);
        assert_eq!(inner.entries.len(), 1);
        assert_eq!(inner.recency.len(), 1);
        assert_eq!(inner.bytes, value(100_000).cost());
    }
}
