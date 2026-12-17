//! Map storage families a [`Snapshot`](crate::build::snapshot::Snapshot) is
//! generic over.
//!
//! * [`Layered`]: every map is a [`LayeredMap`] of owned values (the
//!   reference representation, [`DatabaseSnapshot`](crate::build::DatabaseSnapshot));
//! * [`Compact`]: every map is a [`CompactMap`] of encoded chunks
//!   ([`CompactSnapshot`](crate::build::CompactSnapshot)).
//!
//! Both run the same snapshot algorithm through [`MapStore`], so they hold
//! the same logical content after the same writes.

use std::borrow::{Borrow, Cow};
use std::fmt;

use crate::build::compact::{Codec, CompactMap, HeapSize, KeyCodec, Probe};
use crate::build::layered::LayeredMap;
use crate::build::view::ViewIter;

/// A value a snapshot map may hold.
pub trait Stored:
    Codec + HeapSize + Clone + fmt::Debug + PartialEq + Send + Sync + 'static
{
}

impl<T: Codec + HeapSize + Clone + fmt::Debug + PartialEq + Send + Sync + 'static> Stored for T {}

/// A key a snapshot map may use.
pub trait StoredKey: KeyCodec + Probe + HeapSize + fmt::Debug + Send + Sync + 'static {}

impl<T: KeyCodec + Probe + HeapSize + fmt::Debug + Send + Sync + 'static> StoredKey for T {}

/// The operations the snapshot algorithm performs on one of its maps.
pub trait MapStore<K: Clone, V: Clone>:
    Clone + Default + fmt::Debug + PartialEq + Send + Sync
{
    /// The value of `key`.
    fn get<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Cow<'_, V>>
    where
        K: Borrow<Q>;
    /// Whether `key` has a value.
    fn contains_key<Q: Probe + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>;
    /// The value of `key`, writable.
    fn get_mut(&mut self, key: &K) -> Option<&mut V>;
    /// The value of `key`, inserting the default first when absent.
    fn get_or_default(&mut self, key: K) -> &mut V
    where
        V: Default;
    /// Sets `key` to `value`; returns the previous value.
    fn insert(&mut self, key: K, value: V) -> Option<V>;
    /// Removes `key`; returns its value.
    fn remove(&mut self, key: &K) -> Option<V>;
    /// Removes every entry.
    fn clear(&mut self);
    /// Every entry, in key order.
    fn entries(&self) -> ViewIter<'_, (Cow<'_, K>, Cow<'_, V>)>;
    /// Every entry with a key at or above `from`, in key order.
    fn entries_from<'a>(&'a self, from: &K) -> ViewIter<'a, (Cow<'a, K>, Cow<'a, V>)>;
    /// Every key, in order.
    fn key_iter(&self) -> ViewIter<'_, Cow<'_, K>>;
    /// Merges pending changes into the shared representation.
    fn fold(&mut self);
    /// Folds private per-operation changes into the map's delta base.
    fn seal_delta(&mut self);
    /// [`fold`](Self::fold) when it is cheap or due (`cap` pending entries).
    fn fold_if_unshared(&mut self, cap: usize);
    /// Entries held in the private delta.
    fn delta_len(&self) -> usize;
    /// Estimated heap bytes (see [`crate::build::compact::heap`]).
    fn heap_bytes(&self) -> usize;
}

/// A family of maps: the storage of every map of a snapshot.
pub trait MapFamily:
    Clone + Copy + Default + fmt::Debug + PartialEq + Send + Sync + 'static
{
    /// The map type for keys `K` and values `V`.
    type Map<K: StoredKey, V: Stored>: MapStore<K, V>;
}

/// Owned values in [`LayeredMap`]s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Layered;

/// Encoded values in [`CompactMap`]s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Compact;

impl MapFamily for Layered {
    type Map<K: StoredKey, V: Stored> = LayeredMap<K, V>;
}

impl MapFamily for Compact {
    type Map<K: StoredKey, V: Stored> = CompactMap<K, V>;
}

impl<K: StoredKey, V: Stored> MapStore<K, V> for LayeredMap<K, V> {
    #[inline]
    fn get<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Cow<'_, V>>
    where
        K: Borrow<Q>,
    {
        Self::get(self, key).map(Cow::Borrowed)
    }
    #[inline]
    fn contains_key<Q: Probe + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        Self::contains_key(self, key)
    }
    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        Self::get_mut(self, key)
    }
    fn get_or_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        Self::get_or_default(self, key)
    }
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        Self::insert(self, key, value)
    }
    fn remove(&mut self, key: &K) -> Option<V> {
        Self::remove(self, key)
    }
    fn clear(&mut self) {
        Self::clear(self);
    }
    fn entries(&self) -> ViewIter<'_, (Cow<'_, K>, Cow<'_, V>)> {
        Box::new(
            self.iter()
                .map(|(k, v)| (Cow::Borrowed(k), Cow::Borrowed(v))),
        )
    }
    fn entries_from<'a>(&'a self, from: &K) -> ViewIter<'a, (Cow<'a, K>, Cow<'a, V>)> {
        Box::new(
            self.range_from(from)
                .map(|(k, v)| (Cow::Borrowed(k), Cow::Borrowed(v))),
        )
    }
    fn key_iter(&self) -> ViewIter<'_, Cow<'_, K>> {
        Box::new(self.keys().map(Cow::Borrowed))
    }
    fn fold(&mut self) {
        Self::fold(self);
    }
    fn seal_delta(&mut self) {}
    fn fold_if_unshared(&mut self, cap: usize) {
        Self::fold_if_unshared(self, cap);
    }
    fn delta_len(&self) -> usize {
        Self::delta_len(self)
    }
    fn heap_bytes(&self) -> usize {
        Self::heap_bytes(self)
    }
}

impl<K: StoredKey, V: Stored> MapStore<K, V> for CompactMap<K, V> {
    #[inline]
    fn get<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Cow<'_, V>>
    where
        K: Borrow<Q>,
    {
        Self::get(self, key)
    }
    #[inline]
    fn contains_key<Q: Probe + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        Self::contains_key(self, key)
    }
    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        Self::get_mut(self, key)
    }
    fn get_or_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        Self::get_or_default(self, key)
    }
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        Self::insert(self, key, value)
    }
    fn remove(&mut self, key: &K) -> Option<V> {
        Self::remove(self, key)
    }
    fn clear(&mut self) {
        Self::clear(self);
    }
    fn entries(&self) -> ViewIter<'_, (Cow<'_, K>, Cow<'_, V>)> {
        self.iter()
    }
    fn entries_from<'a>(&'a self, from: &K) -> ViewIter<'a, (Cow<'a, K>, Cow<'a, V>)> {
        self.range_from(from)
    }
    fn key_iter(&self) -> ViewIter<'_, Cow<'_, K>> {
        self.keys()
    }
    fn fold(&mut self) {
        Self::fold(self);
    }
    fn seal_delta(&mut self) {
        Self::seal_delta(self);
    }
    fn fold_if_unshared(&mut self, cap: usize) {
        Self::fold_if_unshared(self, cap);
    }
    fn delta_len(&self) -> usize {
        Self::delta_len(self)
    }
    fn heap_bytes(&self) -> usize {
        Self::heap_bytes(self)
    }
}
