//! Pure CLOCK eviction state: no I/O, no async, no shared state.

#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
use std::collections::HashMap;
use std::hash::Hash;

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
#[expect(
    clippy::disallowed_types,
    reason = "O(1) cache membership indexes; iteration order never affects output"
)]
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
    #[expect(
        clippy::disallowed_types,
        reason = "O(1) cache membership indexes; iteration order never affects output"
    )]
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
