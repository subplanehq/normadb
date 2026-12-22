//! [`CompactMap`]: an ordered map over immutable encoded chunks, an
//! encoded patch and a private delta of owned values.

use std::borrow::{Borrow, Cow};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::iter::Peekable;
use std::ops::Bound;
use std::sync::Arc;

use super::codec::{decode_value, encode_value, Codec, KeyCodec, Probe, SymbolTable};

mod delta;

use delta::{merge_delta, Delta};

/// Rows per chunk: a dense ID `id` lives in chunk `id >> 16` at offset
/// `id & 0xffff`; a run of sorted keys holds at most this many entries.
pub const CHUNK_ROWS: usize = 1 << CHUNK_SHIFT;

const CHUNK_SHIFT: u32 = 16;

const OFFSET_MASK: u64 = (1 << CHUNK_SHIFT) - 1;

/// Pending patch entries below which a chunk is never rebuilt.
const PATCH_MIN: usize = 64;

/// A chunk is rebuilt once its pending patch entries reach this fraction
/// (as a divisor) of its rows.
const PATCH_FRACTION: usize = 16;

type EncodedPatch<K> = BTreeMap<K, Option<Box<[u8]>>>;

#[derive(Clone, Debug)]
struct Patch<K> {
    map: EncodedPatch<K>,
    counts: BTreeMap<usize, u32>,
}

impl<K> Default for Patch<K> {
    fn default() -> Self {
        Self {
            map: BTreeMap::new(),
            counts: BTreeMap::new(),
        }
    }
}

/// One immutable chunk of encoded entries.
///
/// * Dense by position: `slots` and `keys` are empty and `val_offs[o] ..
///   val_offs[o + 1]` is the value at offset `o` (empty when absent).
/// * Dense by slot: `slots` lists the present offsets, ascending, and
///   `val_offs` delimits their values.
/// * Sorted run: `key_offs` delimits the encoded keys, ascending, and
///   `val_offs` their values.
#[derive(Debug, Default)]
struct Chunk {
    slots: Vec<u16>,
    keys: Vec<u8>,
    key_offs: Vec<u32>,
    vals: Vec<u8>,
    val_offs: Vec<u32>,
    len: usize,
}

fn range(offs: &[u32], i: usize) -> Option<(usize, usize)> {
    let a = usize::try_from(*offs.get(i)?).ok()?;
    let b = usize::try_from(*offs.get(i + 1)?).ok()?;
    Some((a, b))
}

fn push_off(offs: &mut Vec<u32>, len: usize) {
    offs.push(u32::try_from(len).unwrap_or(u32::MAX));
}

impl Chunk {
    fn val(&self, i: usize) -> Option<&[u8]> {
        let (a, b) = range(&self.val_offs, i)?;
        (a < b).then(|| self.vals.get(a..b)).flatten()
    }

    fn key_bytes(&self, i: usize) -> Option<&[u8]> {
        let (a, b) = range(&self.key_offs, i)?;
        self.keys.get(a..b)
    }

    fn key_at<K: KeyCodec>(&self, i: usize) -> Option<K> {
        let mut b = self.key_bytes(i)?;
        K::decode_key(&mut b)
    }

    fn dense_get(&self, offset: u16) -> Option<&[u8]> {
        if self.slots.is_empty() {
            self.val(usize::from(offset))
        } else {
            let i = self.slots.binary_search(&offset).ok()?;
            self.val(i)
        }
    }

    fn dense_count(&self) -> usize {
        if self.slots.is_empty() {
            self.val_offs.len().saturating_sub(1)
        } else {
            self.slots.len()
        }
    }

    fn dense_offset(&self, i: usize) -> Option<u16> {
        if self.slots.is_empty() {
            u16::try_from(i).ok()
        } else {
            self.slots.get(i).copied()
        }
    }

    fn dense_entries(&self) -> impl Iterator<Item = (u16, &[u8])> + '_ {
        (0..self.dense_count()).filter_map(move |i| Some((self.dense_offset(i)?, self.val(i)?)))
    }

    fn sorted_find<K: KeyCodec + Borrow<Q>, Q: Ord + ?Sized>(&self, q: &Q) -> Result<usize, usize> {
        let (mut lo, mut hi) = (0usize, self.len);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let Some(k) = self.key_at::<K>(mid) else {
                return Err(lo);
            };
            match k.borrow().cmp(q) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    fn sorted_entries<K: KeyCodec>(&self, start: usize) -> impl Iterator<Item = (K, &[u8])> + '_ {
        (start.min(self.len)..self.len)
            .filter_map(move |i| Some((self.key_at::<K>(i)?, self.val(i)?)))
    }

    fn build_dense(entries: &[(u16, &[u8])]) -> Self {
        let n = entries.len();
        let span = entries.last().map_or(0, |(o, _)| usize::from(*o) + 1);
        let bytes: usize = entries.iter().map(|(_, v)| v.len()).sum();
        let mut c = Self {
            vals: Vec::with_capacity(bytes),
            len: n,
            ..Self::default()
        };
        if span * 4 <= n * 6 {
            c.val_offs.reserve_exact(span + 1);
            push_off(&mut c.val_offs, 0);
            let mut next = 0usize;
            for (o, v) in entries {
                while next < usize::from(*o) {
                    push_off(&mut c.val_offs, c.vals.len());
                    next += 1;
                }
                c.vals.extend_from_slice(v);
                push_off(&mut c.val_offs, c.vals.len());
                next += 1;
            }
        } else {
            c.slots.reserve_exact(n);
            c.val_offs.reserve_exact(n + 1);
            push_off(&mut c.val_offs, 0);
            for (o, v) in entries {
                c.slots.push(*o);
                c.vals.extend_from_slice(v);
                push_off(&mut c.val_offs, c.vals.len());
            }
        }
        c
    }

    fn build_sorted<K: KeyCodec>(entries: &[(Cow<'_, K>, &[u8])]) -> Self {
        let n = entries.len();
        let bytes: usize = entries.iter().map(|(_, v)| v.len()).sum();
        let mut c = Self {
            vals: Vec::with_capacity(bytes),
            key_offs: Vec::with_capacity(n + 1),
            val_offs: Vec::with_capacity(n + 1),
            len: n,
            ..Self::default()
        };
        push_off(&mut c.key_offs, 0);
        push_off(&mut c.val_offs, 0);
        for (k, v) in entries {
            k.encode_key(&mut c.keys);
            push_off(&mut c.key_offs, c.keys.len());
            c.vals.extend_from_slice(v);
            push_off(&mut c.val_offs, c.vals.len());
        }
        c.keys.shrink_to_fit();
        c
    }
}

type BaseEntries<'a, K> = Box<dyn Iterator<Item = (Cow<'a, K>, &'a [u8])> + 'a>;

fn dense_entries<'a, K: KeyCodec + 'a>(
    chunks: impl Iterator<Item = (&'a usize, &'a Arc<Chunk>)> + 'a,
) -> impl Iterator<Item = (Cow<'a, K>, &'a [u8])> + 'a {
    chunks.flat_map(|(c, chunk)| {
        let base = u64::try_from(*c).unwrap_or(u64::MAX) << CHUNK_SHIFT;
        chunk
            .dense_entries()
            .filter_map(move |(o, v)| Some((Cow::Owned(K::from_dense(base | u64::from(o))?), v)))
    })
}

#[derive(Clone, Debug)]
enum Base<K> {
    Dense(BTreeMap<usize, Arc<Chunk>>),
    Sorted {
        runs: Vec<Arc<Chunk>>,
        firsts: Vec<K>,
    },
}

impl<K: KeyCodec> Base<K> {
    fn new() -> Self {
        if K::DENSE {
            Self::Dense(BTreeMap::new())
        } else {
            Self::Sorted {
                runs: Vec::new(),
                firsts: Vec::new(),
            }
        }
    }

    fn split(index: u64) -> Option<(usize, u16)> {
        let chunk = usize::try_from(index >> CHUNK_SHIFT).ok()?;
        let offset = u16::try_from(index & OFFSET_MASK).ok()?;
        Some((chunk, offset))
    }

    fn run_of<Q: Ord + ?Sized>(firsts: &[K], q: &Q) -> usize
    where
        K: Borrow<Q>,
    {
        firsts
            .partition_point(|f| f.borrow() <= q)
            .saturating_sub(1)
    }

    fn value<Q: Probe + ?Sized>(&self, q: &Q) -> Option<&[u8]>
    where
        K: Borrow<Q>,
    {
        match self {
            Self::Dense(chunks) => {
                let (c, o) = Self::split(q.probe_index()?)?;
                chunks.get(&c)?.dense_get(o)
            }
            Self::Sorted { runs, firsts } => {
                let run = runs.get(Self::run_of(firsts, q))?;
                run.val(run.sorted_find::<K, Q>(q).ok()?)
            }
        }
    }

    fn entries(&self) -> BaseEntries<'_, K> {
        match self {
            Self::Dense(chunks) => Box::new(dense_entries(chunks.iter())),
            Self::Sorted { runs, .. } => Box::new(
                runs.iter()
                    .flat_map(|run| run.sorted_entries(0))
                    .map(|(k, v)| (Cow::Owned(k), v)),
            ),
        }
    }

    fn entries_from<'a>(&'a self, from: &K) -> BaseEntries<'a, K> {
        match self {
            Self::Dense(chunks) => {
                let Some((first, _)) = from.dense_index().and_then(Self::split) else {
                    return Box::new(std::iter::empty());
                };
                let from = from.clone();
                Box::new(dense_entries(chunks.range(first..)).skip_while(move |(k, _)| **k < from))
            }
            Self::Sorted { runs, firsts } => {
                let run = Self::run_of(firsts, from);
                let start = runs
                    .get(run)
                    .map_or(0, |run| match run.sorted_find::<K, K>(from) {
                        Ok(i) | Err(i) => i,
                    });
                let tail = runs.get(run..).unwrap_or_default();
                Box::new(tail.iter().enumerate().flat_map(move |(i, run)| {
                    run.sorted_entries(if i == 0 { start } else { 0 })
                        .map(|(k, v)| (Cow::Owned(k), v))
                }))
            }
        }
    }

    fn chunk(&self, c: usize) -> Option<&Arc<Chunk>> {
        match self {
            Self::Dense(chunks) => chunks.get(&c),
            Self::Sorted { runs, .. } => runs.get(c),
        }
    }

    fn chunk_of(&self, k: &K) -> Option<usize> {
        match self {
            Self::Dense(_) => Self::split(k.dense_index()?).map(|(c, _)| c),
            Self::Sorted { firsts, .. } => Some(Self::run_of(firsts, k)),
        }
    }

    fn chunk_bounds(&self, c: usize) -> (Bound<K>, Bound<K>) {
        match self {
            Self::Dense(_) => {
                let at = |c: usize| {
                    u64::try_from(c)
                        .ok()
                        .and_then(|c| c.checked_mul(1 << CHUNK_SHIFT))
                };
                let lo = at(c)
                    .and_then(K::from_dense)
                    .map_or(Bound::Unbounded, Bound::Included);
                let hi = c
                    .checked_add(1)
                    .and_then(at)
                    .and_then(K::from_dense)
                    .map_or(Bound::Unbounded, Bound::Excluded);
                (lo, hi)
            }
            Self::Sorted { firsts, .. } => {
                let lo = match c {
                    0 => Bound::Unbounded,
                    _ => firsts
                        .get(c)
                        .cloned()
                        .map_or(Bound::Unbounded, Bound::Included),
                };
                let hi = c
                    .checked_add(1)
                    .and_then(|n| firsts.get(n))
                    .cloned()
                    .map_or(Bound::Unbounded, Bound::Excluded);
                (lo, hi)
            }
        }
    }
}

/// An ordered map stored as immutable encoded chunks, an encoded patch of
/// recent changes and a private delta of owned values.
///
/// * The base is a list of `Arc`'d [`CHUNK_ROWS`]-row chunks: positional
///   for dense IDs, sorted runs otherwise. A clone shares every chunk.
/// * The patch holds encoded values of keys whose chunk has not been
///   rebuilt yet; it is shared copy-on-write.
/// * The delta holds the owned values written since the last
///   [`fold`](Self::fold); reads check it first, then the patch, then the
///   chunks.
///
/// [`fold`](Self::fold) encodes the delta into the patch and rebuilds only
/// the chunks whose pending patch entries reach a fraction of their rows,
/// so a fold costs O(delta) amortized and never copies an untouched chunk.
/// Equality and `Debug` follow the logical content.
pub struct CompactMap<K, V> {
    base: Base<K>,
    patch: Arc<Patch<K>>,
    delta: Delta<K, V>,
    pool: Arc<SymbolTable>,
}

impl<K: KeyCodec, V> Default for CompactMap<K, V> {
    fn default() -> Self {
        Self {
            base: Base::new(),
            patch: Arc::new(Patch::default()),
            delta: Delta::empty(),
            pool: Arc::new(SymbolTable::default()),
        }
    }
}

impl<K: Clone, V: Clone> Clone for CompactMap<K, V> {
    fn clone(&self) -> Self {
        Self {
            base: self.base.clone(),
            patch: Arc::clone(&self.patch),
            delta: self.delta.clone(),
            pool: Arc::clone(&self.pool),
        }
    }
}

type Entries<'a, K, V> = Box<dyn Iterator<Item = (Cow<'a, K>, Cow<'a, V>)> + 'a>;

enum Pick<A, B> {
    Base(A),
    Over(B),
}

fn merge<'a, K: Ord + Clone + 'a, A: 'a, B: 'a>(
    base: impl Iterator<Item = (Cow<'a, K>, A)> + 'a,
    over: impl Iterator<Item = (Cow<'a, K>, Option<B>)> + 'a,
) -> impl Iterator<Item = (Cow<'a, K>, Pick<A, B>)> + 'a {
    let mut base: Peekable<_> = base.peekable();
    let mut over: Peekable<_> = over.peekable();
    std::iter::from_fn(move || loop {
        let order = match (base.peek(), over.peek()) {
            (None, None) => return None,
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some((a, _)), Some((b, _))) => (**a).cmp(&**b),
        };
        match order {
            std::cmp::Ordering::Less => {
                return base.next().map(|(k, v)| (k, Pick::Base(v)));
            }
            std::cmp::Ordering::Equal => {
                base.next();
                if let Some((k, Some(v))) = over.next() {
                    return Some((k, Pick::Over(v)));
                }
            }
            std::cmp::Ordering::Greater => {
                if let Some((k, Some(v))) = over.next() {
                    return Some((k, Pick::Over(v)));
                }
            }
        }
    })
}

fn base_value_in<K, V, Q>(base: &Base<K>, patch: &Patch<K>, pool: &SymbolTable, q: &Q) -> Option<V>
where
    K: KeyCodec + Borrow<Q>,
    V: Codec + Clone,
    Q: Probe + ?Sized,
{
    match patch.map.get(q) {
        Some(slot) => decode_value(slot.as_deref()?, pool),
        None => decode_value(base.value(q)?, pool),
    }
}

impl<K: KeyCodec, V: Codec + Clone> CompactMap<K, V> {
    fn base_entries(&self) -> impl Iterator<Item = (Cow<'_, K>, &[u8])> + '_ {
        let patch = self
            .patch
            .map
            .iter()
            .map(|(k, v)| (Cow::Borrowed(k), v.as_deref()));
        merge(self.base.entries(), patch).map(|(k, p)| match p {
            Pick::Base(v) | Pick::Over(v) => (k, v),
        })
    }

    fn base_contains<Q: Probe + ?Sized>(&self, q: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        match self.patch.map.get(q) {
            Some(slot) => slot.is_some(),
            None => self.base.value(q).is_some(),
        }
    }

    fn base_value<Q: Probe + ?Sized>(&self, q: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        base_value_in(&self.base, &self.patch, &self.pool, q)
    }

    /// Removes every entry.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// Every entry, in key order.
    #[must_use]
    pub fn iter(&self) -> Entries<'_, K, V> {
        let delta = merge_delta(self.delta.base.iter(), self.delta.overlay.iter());
        let pool = &*self.pool;
        Box::new(
            merge(self.base_entries(), delta).filter_map(move |(k, p)| match p {
                Pick::Base(bytes) => decode_value(bytes, pool).map(|v| (k, Cow::Owned(v))),
                Pick::Over(v) => Some((k, Cow::Borrowed(v))),
            }),
        )
    }

    /// Every entry with a key at or above `from`, in key order: a seek in
    /// the chunks, the patch and the delta, then a merge (O(log n) before
    /// the first entry for sorted keys).
    #[must_use]
    pub fn range_from(&self, from: &K) -> Entries<'_, K, V> {
        let bounds = (Bound::Included(from), Bound::Unbounded);
        let patch = self
            .patch
            .map
            .range::<K, _>(bounds)
            .map(|(k, v)| (Cow::Borrowed(k), v.as_deref()));
        let base = merge(self.base.entries_from(from), patch).map(|(k, p)| match p {
            Pick::Base(v) | Pick::Over(v) => (k, v),
        });
        let delta = merge_delta(
            self.delta
                .base
                .range::<K, _>((Bound::Included(from), Bound::Unbounded)),
            self.delta
                .overlay
                .range::<K, _>((Bound::Included(from), Bound::Unbounded)),
        );
        let pool = &*self.pool;
        Box::new(merge(base, delta).filter_map(move |(k, p)| match p {
            Pick::Base(bytes) => decode_value(bytes, pool).map(|v| (k, Cow::Owned(v))),
            Pick::Over(v) => Some((k, Cow::Borrowed(v))),
        }))
    }

    /// Every key, in order.
    #[must_use]
    pub fn keys(&self) -> Box<dyn Iterator<Item = Cow<'_, K>> + '_> {
        let delta = merge_delta(self.delta.base.iter(), self.delta.overlay.iter());
        Box::new(merge(self.base_entries(), delta).map(|(k, _)| k))
    }

    /// The number of owned entries in the delta.
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.delta_len_total()
    }

    /// The number of encoded entries waiting in the patch.
    #[must_use]
    pub fn patch_len(&self) -> usize {
        self.patch.map.len()
    }

    /// Encodes the delta into the patch, then rebuilds every chunk whose
    /// pending patch entries reach `max(64, rows / 16)` (and every chunk
    /// that does not exist yet). Never changes what the map reads.
    pub fn fold(&mut self) {
        if self.delta_is_empty() {
            return;
        }
        let delta = self.take_delta_flat();
        let touched: BTreeSet<usize> = delta.keys().filter_map(|k| self.base.chunk_of(k)).collect();
        let pool = Arc::make_mut(&mut self.pool);
        let mut encoded: Vec<(K, Option<Box<[u8]>>)> = Vec::with_capacity(delta.len());
        for (k, v) in delta {
            let bytes = v.map(|v| encode_value(&v, pool).into_boxed_slice());
            encoded.push((k, bytes));
        }
        for (k, v) in encoded {
            let chunk = self.base.chunk_of(&k);
            let patch = Arc::make_mut(&mut self.patch);
            match v {
                Some(b) => {
                    if patch.map.insert(k, Some(b)).is_none() {
                        if let Some(c) = chunk {
                            *patch.counts.entry(c).or_insert(0) += 1;
                        }
                    }
                }
                None if self.base.value(&k).is_some() => {
                    if patch.map.insert(k, None).is_none() {
                        if let Some(c) = chunk {
                            *patch.counts.entry(c).or_insert(0) += 1;
                        }
                    }
                }
                None => {
                    if patch.map.remove(&k).is_some() {
                        if let Some(c) = chunk {
                            if let Some(n) = patch.counts.get_mut(&c) {
                                *n = n.saturating_sub(1);
                                if *n == 0 {
                                    patch.counts.remove(&c);
                                }
                            }
                        }
                    }
                }
            }
        }
        self.rebuild_due(touched);
    }

    /// [`fold`](Self::fold) unless another holder shares the patch or the
    /// symbol table and fewer than `cap` entries are pending.
    pub fn fold_if_unshared(&mut self, cap: usize) {
        let shared = Arc::strong_count(&self.patch) > 1 || Arc::strong_count(&self.pool) > 1;
        let len = self.delta_len_total();
        if len > 0 && (!shared || len >= cap) {
            self.fold();
        }
    }

    fn rebuild_due(&mut self, touched: BTreeSet<usize>) {
        let due: Vec<usize> = touched
            .into_iter()
            .filter(|c| {
                let rows = self.base.chunk(*c).map_or(0, |chunk| chunk.len);
                let pending = usize::try_from(self.patch.counts.get(c).copied().unwrap_or(0))
                    .unwrap_or(usize::MAX);
                pending > 0 && (rows == 0 || pending >= PATCH_MIN.max(rows / PATCH_FRACTION))
            })
            .collect();
        if due.is_empty() {
            return;
        }
        match &self.base {
            Base::Dense(_) => self.rebuild_dense(&due),
            Base::Sorted { .. } => self.rebuild_sorted(&due),
        }
        self.recount_patch();
    }

    fn recount_patch(&mut self) {
        let mut counts: BTreeMap<usize, u32> = BTreeMap::new();
        for k in self.patch.map.keys() {
            if let Some(c) = self.base.chunk_of(k) {
                *counts.entry(c).or_insert(0) += 1;
            }
        }
        Arc::make_mut(&mut self.patch).counts = counts;
    }

    fn take_patch_of(&mut self, chunk: usize) -> Vec<(K, Option<Box<[u8]>>)> {
        let keys: Vec<K> = self
            .patch
            .map
            .range(self.base.chunk_bounds(chunk))
            .map(|(k, _)| k.clone())
            .collect();
        let patch = Arc::make_mut(&mut self.patch);
        let taken: Vec<(K, Option<Box<[u8]>>)> = keys
            .into_iter()
            .filter_map(|k| patch.map.remove(&k).map(|v| (k, v)))
            .collect();
        patch.counts.remove(&chunk);
        taken
    }

    fn rebuild_dense(&mut self, due: &[usize]) {
        for &c in due {
            let old = self.base.chunk(c).cloned();
            let changes = self.take_patch_of(c);
            let Base::Dense(chunks) = &mut self.base else {
                return;
            };
            let mut merged: BTreeMap<u16, &[u8]> = old
                .as_deref()
                .map(|ch| ch.dense_entries().collect())
                .unwrap_or_default();
            for (k, v) in &changes {
                let Some((_, o)) = k.dense_index().and_then(Base::<K>::split) else {
                    continue;
                };
                match v {
                    Some(b) => {
                        merged.insert(o, b);
                    }
                    None => {
                        merged.remove(&o);
                    }
                }
            }
            let entries: Vec<(u16, &[u8])> = merged.into_iter().collect();
            if entries.is_empty() {
                chunks.remove(&c);
            } else {
                chunks.insert(c, Arc::new(Chunk::build_dense(&entries)));
            }
        }
    }

    fn rebuild_sorted(&mut self, due: &[usize]) {
        for &c in due.iter().rev() {
            let old = self.base.chunk(c).cloned();
            let changes = self.take_patch_of(c);
            let Base::Sorted { runs, firsts } = &mut self.base else {
                return;
            };
            let mut merged: BTreeMap<Cow<'_, K>, &[u8]> = match old.as_deref() {
                Some(run) => run
                    .sorted_entries::<K>(0)
                    .map(|(k, v)| (Cow::Owned(k), v))
                    .collect(),
                None => BTreeMap::new(),
            };
            for (k, v) in &changes {
                match v {
                    Some(b) => {
                        merged.insert(Cow::Borrowed(k), b);
                    }
                    None => {
                        merged.remove(k);
                    }
                }
            }
            let entries: Vec<(Cow<'_, K>, &[u8])> = merged.into_iter().collect();
            let pieces: Vec<&[(Cow<'_, K>, &[u8])]> = if entries.len() > CHUNK_ROWS {
                entries.chunks(CHUNK_ROWS / 2).collect()
            } else if entries.is_empty() {
                Vec::new()
            } else {
                vec![entries.as_slice()]
            };
            let mut new_runs = Vec::with_capacity(pieces.len());
            let mut new_firsts = Vec::with_capacity(pieces.len());
            for p in pieces {
                if let Some((k, _)) = p.first() {
                    new_firsts.push(k.clone().into_owned());
                    new_runs.push(Arc::new(Chunk::build_sorted(p)));
                }
            }
            let end = (c + 1).min(runs.len());
            let start = c.min(end);
            runs.splice(start..end, new_runs);
            firsts.splice(start..end, new_firsts);
        }
    }
}

impl<K: KeyCodec + fmt::Debug, V: Codec + Clone + fmt::Debug> fmt::Debug for CompactMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: KeyCodec, V: Codec + Clone + PartialEq> PartialEq for CompactMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

#[cfg(test)]
mod tests;
