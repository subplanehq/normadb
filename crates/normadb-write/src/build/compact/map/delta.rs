use std::borrow::{Borrow, Cow};
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::Arc;

use super::CompactMap;
use crate::build::compact::codec::{Codec, KeyCodec, Probe};

#[derive(Clone)]
pub(super) struct Delta<K, V> {
    pub(super) base: Arc<BTreeMap<K, Option<V>>>,
    pub(super) overlay: BTreeMap<K, Option<V>>,
}

impl<K, V> Delta<K, V> {
    pub(super) fn empty() -> Self {
        Self {
            base: Arc::new(BTreeMap::new()),
            overlay: BTreeMap::new(),
        }
    }
}

pub(super) fn merge_delta<'a, K, V, Ib, Io>(
    base: Ib,
    over: Io,
) -> impl Iterator<Item = (Cow<'a, K>, Option<&'a V>)> + 'a
where
    K: Ord + Clone + 'a,
    V: 'a,
    Ib: Iterator<Item = (&'a K, &'a Option<V>)> + 'a,
    Io: Iterator<Item = (&'a K, &'a Option<V>)> + 'a,
{
    let mut base = base.peekable();
    let mut over = over.peekable();
    std::iter::from_fn(move || {
        let order = match (base.peek(), over.peek()) {
            (None, None) => return None,
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some((bk, _)), Some((ok, _))) => bk.cmp(ok),
        };
        if order == std::cmp::Ordering::Less {
            let (k, v) = base.next()?;
            return Some((Cow::Borrowed(k), v.as_ref()));
        }
        if order == std::cmp::Ordering::Equal {
            base.next();
        }
        let (k, v) = over.next()?;
        Some((Cow::Borrowed(k), v.as_ref()))
    })
}

impl<K: KeyCodec, V: Codec + Clone> CompactMap<K, V> {
    pub(super) fn delta_lookup<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Option<&V>>
    where
        K: Borrow<Q>,
    {
        if let Some(slot) = self.delta.overlay.get(key) {
            return Some(slot.as_ref());
        }
        if let Some(slot) = self.delta.base.get(key) {
            return Some(slot.as_ref());
        }
        None
    }

    pub(super) fn delta_is_empty(&self) -> bool {
        self.delta.overlay.is_empty() && self.delta.base.is_empty()
    }

    pub(super) fn delta_len_total(&self) -> usize {
        self.delta
            .overlay
            .len()
            .saturating_add(self.delta.base.len())
    }

    pub(super) fn take_delta_flat(&mut self) -> BTreeMap<K, Option<V>> {
        let delta = std::mem::replace(&mut self.delta, Delta::empty());
        let mut out = match Arc::try_unwrap(delta.base) {
            Ok(base) => base,
            Err(shared) => (*shared).clone(),
        };
        for (k, v) in delta.overlay {
            out.insert(k, v);
        }
        out
    }

    pub(crate) fn seal_delta(&mut self) {
        if self.delta.overlay.is_empty() {
            return;
        }
        let overlay = std::mem::take(&mut self.delta.overlay);
        let base = Arc::make_mut(&mut self.delta.base);
        for (k, v) in overlay {
            base.insert(k, v);
        }
    }

    /// The value of `key`.
    #[must_use]
    pub fn get<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Cow<'_, V>>
    where
        K: Borrow<Q>,
    {
        if let Some(found) = self.delta_lookup(key) {
            return found.map(Cow::Borrowed);
        }
        self.base_value(key).map(Cow::Owned)
    }

    /// Whether `key` has a value.
    #[must_use]
    pub fn contains_key<Q: Probe + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        match self.delta_lookup(key) {
            Some(slot) => slot.is_some(),
            None => self.base_contains(key),
        }
    }

    /// The value of `key`, writable (moved into the delta).
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Probe,
    {
        if !self.delta.overlay.contains_key(key) {
            let value = match self.delta.base.get(key) {
                Some(Some(v)) => v.clone(),
                Some(None) => return None,
                None => self.base_value(key)?,
            };
            self.delta.overlay.insert(key.clone(), Some(value));
        }
        self.delta.overlay.get_mut(key).and_then(Option::as_mut)
    }

    /// The value of `key`, inserting the default first when absent.
    pub fn get_or_default(&mut self, key: K) -> &mut V
    where
        K: Probe,
        V: Default,
    {
        let current = if self.delta.overlay.contains_key(&key) {
            None
        } else {
            Some(match self.delta.base.get(&key) {
                Some(Some(v)) => v.clone(),
                Some(None) => V::default(),
                None => self.base_value(&key).unwrap_or_default(),
            })
        };
        match self.delta.overlay.entry(key) {
            Entry::Occupied(e) => e.into_mut().get_or_insert_with(V::default),
            Entry::Vacant(e) => e
                .insert(Some(current.unwrap_or_default()))
                .get_or_insert_with(V::default),
        }
    }

    /// Sets `key` to `value`; returns the previous value.
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Probe,
    {
        match self.delta.overlay.entry(key) {
            Entry::Occupied(mut e) => e.insert(Some(value)),
            Entry::Vacant(e) => {
                let old = match self.delta.base.get(e.key()) {
                    Some(slot) => slot.clone(),
                    None => super::base_value_in(&self.base, &self.patch, &self.pool, e.key()),
                };
                e.insert(Some(value));
                old
            }
        }
    }

    /// Removes `key`; returns its value.
    pub fn remove(&mut self, key: &K) -> Option<V>
    where
        K: Probe,
    {
        let overlay_old = self.delta.overlay.remove(key);
        let old = match overlay_old {
            Some(slot) => slot,
            None => match self.delta.base.get(key) {
                Some(slot) => slot.clone(),
                None => self.base_value(key),
            },
        };
        let underlying = match self.delta.base.get(key) {
            Some(Some(_)) => true,
            Some(None) => false,
            None => self.base_contains(key),
        };
        if underlying {
            self.delta.overlay.insert(key.clone(), None);
        }
        old
    }
}
