//! A two-level copy-on-write ordered map: a shared base and a private delta.
//!
//! [`LayeredMap`] is how a [`DatabaseSnapshot`](crate::build::DatabaseSnapshot)
//! (and the committer's adjacency index) is advanced by one batch without
//! copying the database: cloning a map clones an [`Arc`] (and the usually
//! empty delta), and every write after that lands in the delta, one entry
//! at a time. Reads check the delta first, then the base.
//!
//! * While the base is not shared, writes go straight to it (the delta is
//!   folded in first), so building or advancing a snapshot that nobody else
//!   holds costs exactly what a plain [`BTreeMap`] costs.
//! * [`LayeredMap::fold`] merges the delta into the base. When the base is
//!   not shared any more ([`Arc::make_mut`]), that is O(delta); otherwise the
//!   base is copied once.
//! * Iteration merges both levels in key order, so it is deterministic and
//!   equal to iterating the map a plain clone would have produced.
//!
//! Every map equals, entry for entry, the [`BTreeMap`] that the same writes
//! on a deep copy would produce; equality and `Debug` compare and show that
//! logical content, whatever its split between the levels.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::{btree_map, BTreeMap};
use std::fmt;
use std::iter::{FusedIterator, Peekable};
use std::ops::Bound;
use std::sync::Arc;

/// An ordered map made of a shared base and a private delta (see the
/// [module documentation](self)). In the delta, `Some(v)` overrides or adds
/// a key and `None` removes it.
pub struct LayeredMap<K, V> {
    base: Arc<BTreeMap<K, V>>,
    delta: BTreeMap<K, Option<V>>,
}

impl<K, V> Default for LayeredMap<K, V> {
    fn default() -> Self {
        Self {
            base: Arc::new(BTreeMap::new()),
            delta: BTreeMap::new(),
        }
    }
}

impl<K: Clone, V: Clone> Clone for LayeredMap<K, V> {
    /// A shallow copy: the base is shared, the delta copied.
    fn clone(&self) -> Self {
        Self {
            base: Arc::clone(&self.base),
            delta: self.delta.clone(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> From<BTreeMap<K, V>> for LayeredMap<K, V> {
    fn from(map: BTreeMap<K, V>) -> Self {
        Self {
            base: Arc::new(map),
            delta: BTreeMap::new(),
        }
    }
}

impl<K: Ord, V> LayeredMap<K, V> {
    /// The value of `key`.
    #[inline]
    #[must_use]
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        match self.delta.get(key) {
            Some(slot) => slot.as_ref(),
            None => self.base.get(key),
        }
    }

    /// Whether `key` has a value.
    #[inline]
    #[must_use]
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Ord + ?Sized,
    {
        self.get(key).is_some()
    }

    /// Every entry, in key order.
    #[must_use]
    pub fn iter(&self) -> Iter<'_, K, V> {
        Iter {
            base: self.base.iter().peekable(),
            delta: self.delta.iter().peekable(),
        }
    }

    /// Every entry with a key at or above `from`, in key order: a seek in
    /// both levels, then a merge (O(log n) before the first entry).
    #[must_use]
    pub fn range_from(&self, from: &K) -> Range<'_, K, V> {
        let bounds = (Bound::Included(from), Bound::Unbounded);
        Range {
            base: self.base.range::<K, _>(bounds).peekable(),
            delta: self.delta.range::<K, _>(bounds).peekable(),
        }
    }

    /// Every key, in order.
    pub fn keys(&self) -> impl Iterator<Item = &K> + '_ {
        self.iter().map(|(k, _)| k)
    }

    /// Every value, in key order.
    pub fn values(&self) -> impl Iterator<Item = &V> + '_ {
        self.iter().map(|(_, v)| v)
    }

    /// Whether the map has no entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    /// The number of entries (O(delta) on top of the base's length).
    #[must_use]
    pub fn len(&self) -> usize {
        let mut n = self.base.len();
        for (k, v) in &self.delta {
            match (self.base.contains_key(k), v.is_some()) {
                (true, false) => n -= 1,
                (false, true) => n += 1,
                _ => {}
            }
        }
        n
    }

    /// The number of entries held by the delta (overrides and removals).
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.delta.len()
    }

    /// Whether the base is shared with another map.
    #[must_use]
    pub fn is_shared(&self) -> bool {
        Arc::strong_count(&self.base) > 1
    }
}

impl<K: Ord + Clone, V: Clone> LayeredMap<K, V> {
    /// The base, writable in place, when no other map shares it; the delta
    /// is folded into it first.
    #[inline]
    fn direct(&mut self) -> Option<&mut BTreeMap<K, V>> {
        let base = Arc::get_mut(&mut self.base)?;
        if !self.delta.is_empty() {
            apply_delta(base, std::mem::take(&mut self.delta));
        }
        Some(base)
    }

    /// Merges the delta into the base. O(delta) when the base is not
    /// shared; otherwise the base is copied once ([`Arc::make_mut`]).
    pub fn fold(&mut self) {
        if self.delta.is_empty() {
            return;
        }
        let delta = std::mem::take(&mut self.delta);
        apply_delta(Arc::make_mut(&mut self.base), delta);
    }

    /// Merges the delta into the base only when that is cheap or due: when
    /// the base is not shared ([`fold`](Self::fold) is then O(delta)), or
    /// when the delta has reached `cap` entries. A shared base (another
    /// holder of the previous head) is otherwise left alone, so a commit
    /// never copies the database; the delta is folded by a later call.
    pub fn fold_if_unshared(&mut self, cap: usize) {
        if !self.delta.is_empty() && (!self.is_shared() || self.delta.len() >= cap) {
            self.fold();
        }
    }

    /// Removes every entry.
    pub fn clear(&mut self) {
        self.delta.clear();
        match Arc::get_mut(&mut self.base) {
            Some(b) => b.clear(),
            None => self.base = Arc::new(BTreeMap::new()),
        }
    }

    /// Sets `key` to `value`; returns the previous value.
    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(b) = self.direct() {
            return b.insert(key, value);
        }
        match self.delta.entry(key) {
            btree_map::Entry::Occupied(mut e) => e.insert(Some(value)),
            btree_map::Entry::Vacant(e) => {
                let old = self.base.get(e.key()).cloned();
                e.insert(Some(value));
                old
            }
        }
    }

    /// Removes `key`; returns its value.
    #[inline]
    pub fn remove(&mut self, key: &K) -> Option<V> {
        if let Some(b) = self.direct() {
            return b.remove(key);
        }
        if self.base.contains_key(key) {
            match self.delta.insert(key.clone(), None) {
                Some(slot) => slot,
                None => self.base.get(key).cloned(),
            }
        } else {
            self.delta.remove(key).flatten()
        }
    }

    /// The base, writable in place: a no-op [`Arc::make_mut`] when the
    /// caller has just seen it unshared. The delta is folded in first.
    #[inline]
    fn unshared_base(&mut self) -> &mut BTreeMap<K, V> {
        self.fold();
        Arc::make_mut(&mut self.base)
    }

    /// The value of `key`, writable. A value only in the base is copied
    /// into the delta first.
    #[inline]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if Arc::get_mut(&mut self.base).is_some() {
            return self.unshared_base().get_mut(key);
        }
        if !self.delta.contains_key(key) {
            let v = self.base.get(key)?.clone();
            self.delta.insert(key.clone(), Some(v));
        }
        self.delta.get_mut(key).and_then(Option::as_mut)
    }

    /// The value of `key`, writable, inserting `V::default()` when absent.
    #[inline]
    pub fn get_or_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        self.get_or_insert_with(key, V::default)
    }

    /// The value of `key`, writable, inserting `f()` when absent.
    #[inline]
    pub fn get_or_insert_with(&mut self, key: K, f: impl FnOnce() -> V) -> &mut V {
        if Arc::get_mut(&mut self.base).is_some() {
            return self.unshared_base().entry(key).or_insert_with(f);
        }
        let base = &self.base;
        let slot = self
            .delta
            .entry(key)
            .or_insert_with_key(|k| base.get(k).cloned());
        slot.get_or_insert_with(f)
    }
}

impl<K: Ord + Clone, V: Clone> FromIterator<(K, V)> for LayeredMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<BTreeMap<K, V>>())
    }
}

/// Applies a delta to a map.
fn apply_delta<K: Ord, V>(base: &mut BTreeMap<K, V>, delta: BTreeMap<K, Option<V>>) {
    for (k, v) in delta {
        match v {
            Some(v) => {
                base.insert(k, v);
            }
            None => {
                base.remove(&k);
            }
        }
    }
}

/// The entries of a [`LayeredMap`], in key order: the delta and the base
/// merged, removals skipped.
pub struct Iter<'a, K, V> {
    base: Peekable<btree_map::Iter<'a, K, V>>,
    delta: Peekable<btree_map::Iter<'a, K, Option<V>>>,
}

impl<K, V> fmt::Debug for Iter<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iter").finish_non_exhaustive()
    }
}

fn merge_next<'a, K: Ord + 'a, V: 'a, B, D>(
    base: &mut Peekable<B>,
    delta: &mut Peekable<D>,
) -> Option<(&'a K, &'a V)>
where
    B: Iterator<Item = (&'a K, &'a V)>,
    D: Iterator<Item = (&'a K, &'a Option<V>)>,
{
    loop {
        let order = match (base.peek(), delta.peek()) {
            (None, None) => return None,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some((bk, _)), Some((dk, _))) => bk.cmp(dk),
        };
        match order {
            Ordering::Less => return base.next(),
            Ordering::Equal => {
                base.next();
                if let Some((k, Some(v))) = delta.next() {
                    return Some((k, v));
                }
            }
            Ordering::Greater => {
                if let Some((k, Some(v))) = delta.next() {
                    return Some((k, v));
                }
            }
        }
    }
}

impl<'a, K: Ord, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        merge_next(&mut self.base, &mut self.delta)
    }
}

impl<K: Ord, V> FusedIterator for Iter<'_, K, V> {}

/// The entries of a [`LayeredMap`] from a key on, in key order (see
/// [`LayeredMap::range_from`]).
pub struct Range<'a, K, V> {
    base: Peekable<btree_map::Range<'a, K, V>>,
    delta: Peekable<btree_map::Range<'a, K, Option<V>>>,
}

impl<K, V> fmt::Debug for Range<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Range").finish_non_exhaustive()
    }
}

impl<'a, K: Ord, V> Iterator for Range<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        merge_next(&mut self.base, &mut self.delta)
    }
}

impl<K: Ord, V> FusedIterator for Range<'_, K, V> {}

impl<'a, K: Ord, V> IntoIterator for &'a LayeredMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<K: crate::build::compact::HeapSize, V: crate::build::compact::HeapSize> LayeredMap<K, V> {
    /// Estimated heap bytes of both levels (see [`crate::build::compact::heap`]).
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        use crate::build::compact::heap::{alloc_bytes, btree_bytes};
        use crate::build::compact::HeapSize;
        let base = alloc_bytes(16 + std::mem::size_of::<BTreeMap<K, V>>()) + self.base.heap_size();
        let delta = btree_bytes::<K, Option<V>>(self.delta.len())
            + self
                .delta
                .iter()
                .map(|(k, v)| k.heap_size() + v.heap_size())
                .sum::<usize>();
        base + delta
    }
}

impl<K: Ord, V: PartialEq> PartialEq for LayeredMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.base, &other.base) && self.delta.is_empty() && other.delta.is_empty() {
            return true;
        }
        self.iter().eq(other.iter())
    }
}

impl<K: Ord, V: PartialEq> PartialEq<BTreeMap<K, V>> for LayeredMap<K, V> {
    fn eq(&self, other: &BTreeMap<K, V>) -> bool {
        self.iter().eq(other.iter())
    }
}

impl<K: Ord + fmt::Debug, V: fmt::Debug> fmt::Debug for LayeredMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reference: the same operations on a plain map.
    fn check(m: &LayeredMap<u32, u32>, r: &BTreeMap<u32, u32>) {
        assert_eq!(m, r);
        assert_eq!(m.len(), r.len());
        assert_eq!(m.is_empty(), r.is_empty());
        for k in 0..20 {
            assert_eq!(m.get(&k), r.get(&k), "key {k}");
        }
    }

    #[test]
    fn writes_over_a_shared_base_stay_private() {
        let mut a: LayeredMap<u32, u32> = (0..10).map(|k| (k, k * 10)).collect();
        let snapshot: BTreeMap<u32, u32> = a.iter().map(|(k, v)| (*k, *v)).collect();
        let mut b = a.clone();
        let mut r = snapshot.clone();
        assert!(b.is_shared());
        assert_eq!(b.insert(3, 1), r.insert(3, 1));
        assert_eq!(b.insert(15, 2), r.insert(15, 2));
        assert_eq!(b.remove(&4), r.remove(&4));
        assert_eq!(b.remove(&15), r.remove(&15));
        assert_eq!(b.remove(&16), r.remove(&16));
        *b.get_mut(&5).unwrap() += 1;
        *r.get_mut(&5).unwrap() += 1;
        assert!(b.get_mut(&4).is_none());
        *b.get_or_default(4) += 7;
        *r.entry(4).or_default() += 7;
        *b.get_or_default(18) += 1;
        *r.entry(18).or_default() += 1;
        check(&b, &r);
        check(&a, &snapshot);
        assert!(b.delta_len() > 0);
        b.fold();
        assert_eq!(b.delta_len(), 0);
        check(&b, &r);
        check(&a, &snapshot);
        drop(b);
        a.insert(1, 99);
        assert_eq!(a.delta_len(), 0);
    }

    #[test]
    fn folding_an_unshared_base_keeps_it() {
        let a: LayeredMap<u32, u32> = (0..5).map(|k| (k, k)).collect();
        let mut b = a.clone();
        b.insert(7, 7);
        b.remove(&0);
        drop(a);
        let before = Arc::as_ptr(&b.base);
        b.fold();
        assert_eq!(Arc::as_ptr(&b.base), before, "no copy");
        let want: BTreeMap<u32, u32> = [(1, 1), (2, 2), (3, 3), (4, 4), (7, 7)].into();
        check(&b, &want);
    }

    #[test]
    fn folding_if_unshared_leaves_a_shared_base_until_the_cap() {
        let a: LayeredMap<u32, u32> = (0..5).map(|k| (k, k)).collect();
        let mut b = a.clone();
        b.insert(7, 7);
        b.remove(&0);
        let shared = Arc::as_ptr(&b.base);
        b.fold_if_unshared(3);
        assert_eq!(Arc::as_ptr(&b.base), shared, "shared base kept");
        assert_eq!(b.delta_len(), 2);
        b.insert(8, 8);
        b.fold_if_unshared(3);
        assert_eq!(b.delta_len(), 0, "folded at the cap");
        let want: BTreeMap<u32, u32> = [(1, 1), (2, 2), (3, 3), (4, 4), (7, 7), (8, 8)].into();
        check(&b, &want);
        assert_eq!(a.len(), 5);
        let mut c = b.clone();
        c.insert(9, 9);
        drop(b);
        let own = Arc::as_ptr(&c.base);
        c.fold_if_unshared(usize::MAX);
        assert_eq!(
            (Arc::as_ptr(&c.base), c.delta_len()),
            (own, 0),
            "unshared: folded in place"
        );
    }

    #[test]
    fn clearing_a_shared_map() {
        let a: LayeredMap<u32, u32> = (0..5).map(|k| (k, k)).collect();
        let mut b = a.clone();
        b.insert(9, 9);
        b.clear();
        check(&b, &BTreeMap::new());
        assert_eq!(a.len(), 5);
    }
}
