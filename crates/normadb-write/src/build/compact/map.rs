//! [`CompactMap`]: an ordered map over immutable encoded chunks, an
//! encoded patch and a private delta of owned values.

use std::borrow::{Borrow, Cow};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::iter::Peekable;
use std::mem::size_of;
use std::ops::Bound;
use std::sync::Arc;

use normadb_types::NormaError;

use super::codec::{
    decode_value, encode_value, get_raw, put_raw, Codec, KeyCodec, Probe, SymbolTable,
};
use super::heap::{alloc_bytes, btree_bytes, HeapSize};
use super::spill::{
    get_len, put_len, take_byte, ChunkRef, ChunkSpillStore, SpillHandle, SpillStats,
};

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

/// One immutable chunk of encoded entries.
///
/// * Dense by position: `slots` and `keys` are empty and `val_offs[o] ..
///   val_offs[o + 1]` is the value at offset `o` (empty when absent).
/// * Dense by slot: `slots` lists the present offsets, ascending, and
///   `val_offs` delimits their values.
/// * Sorted run: `key_offs` delimits the encoded keys, ascending, and
///   `val_offs` their values.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Chunk {
    pub(super) slots: Vec<u16>,
    pub(super) keys: Vec<u8>,
    pub(super) key_offs: Vec<u32>,
    pub(super) vals: Vec<u8>,
    pub(super) val_offs: Vec<u32>,
    pub(super) len: usize,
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

    fn sorted_entries<K: KeyCodec>(&self) -> impl Iterator<Item = (K, &[u8])> + '_ {
        self.sorted_entries_from(0)
    }

    fn sorted_entries_from<K: KeyCodec>(
        &self,
        start: usize,
    ) -> impl Iterator<Item = (K, &[u8])> + '_ {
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

    pub(super) fn heap_bytes(&self) -> usize {
        alloc_bytes(size_of::<Self>() + 16)
            + alloc_bytes(self.slots.capacity() * 2)
            + alloc_bytes(self.keys.capacity())
            + alloc_bytes(self.key_offs.capacity() * 4)
            + alloc_bytes(self.vals.capacity())
            + alloc_bytes(self.val_offs.capacity() * 4)
    }
}

#[derive(Clone, Debug)]
enum Slot {
    Resident(Arc<Chunk>),
    Spilled(SpillHandle),
}

enum Held<'a> {
    Here(&'a Chunk),
    Loaded(Arc<Chunk>),
}

impl std::ops::Deref for Held<'_> {
    type Target = Chunk;

    fn deref(&self) -> &Chunk {
        match self {
            Self::Here(c) => c,
            Self::Loaded(c) => c,
        }
    }
}

enum Val<'a> {
    Borrowed(&'a [u8]),
    Shared(Arc<Chunk>, usize),
}

impl Val<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Borrowed(b) => b,
            Self::Shared(c, i) => c.val(*i).unwrap_or_default(),
        }
    }
}

enum Old {
    Absent,
    Present(Arc<Chunk>),
    Unreadable,
}

impl Slot {
    fn held(&self) -> Option<Held<'_>> {
        match self {
            Self::Resident(c) => Some(Held::Here(c)),
            Self::Spilled(h) => h.load().map(Held::Loaded),
        }
    }

    fn shared(&self) -> Option<Arc<Chunk>> {
        match self {
            Self::Resident(c) => Some(Arc::clone(c)),
            Self::Spilled(h) => h.load(),
        }
    }

    fn rows(&self) -> usize {
        match self {
            Self::Resident(c) => c.len,
            Self::Spilled(h) => h.rows(),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Resident(c) => c.heap_bytes(),
            Self::Spilled(h) => h.heap_bytes(),
        }
    }

    fn resident_bytes(&self) -> usize {
        match self {
            Self::Resident(c) => c.heap_bytes(),
            Self::Spilled(_) => 0,
        }
    }

    fn spill(
        &mut self,
        store: &Arc<ChunkSpillStore>,
        stats: &mut SpillStats,
    ) -> normadb_types::Result<()> {
        if let Self::Resident(chunk) = self {
            let handle = store.write_chunk(chunk)?;
            stats.chunks += 1;
            stats.bytes = stats.bytes.saturating_add(handle.chunk_ref().file_len);
            *self = Self::Spilled(handle);
        }
        Ok(())
    }

    fn spilled_ref(&self) -> normadb_types::Result<ChunkRef> {
        match self {
            Self::Spilled(h) => Ok(h.chunk_ref()),
            Self::Resident(_) => Err(NormaError::invalid_request(
                "a resident chunk has no spill record",
            )),
        }
    }

    fn handle(&self) -> Option<&SpillHandle> {
        match self {
            Self::Spilled(h) => Some(h),
            Self::Resident(_) => None,
        }
    }

    fn dense_vals(&self) -> Box<dyn Iterator<Item = (u16, Val<'_>)> + '_> {
        match self {
            Self::Resident(ch) => Box::new(ch.dense_entries().map(|(o, v)| (o, Val::Borrowed(v)))),
            Self::Spilled(h) => match h.load() {
                Some(ch) => Box::new((0..ch.dense_count()).filter_map(move |i| {
                    let o = ch.dense_offset(i)?;
                    ch.val(i).map(|_| (o, Val::Shared(Arc::clone(&ch), i)))
                })),
                None => Box::new(std::iter::empty()),
            },
        }
    }

    fn sorted_vals<'a, K: KeyCodec + 'a>(
        &'a self,
        start: usize,
    ) -> Box<dyn Iterator<Item = (K, Val<'a>)> + 'a> {
        match self {
            Self::Resident(ch) => Box::new(
                ch.sorted_entries_from::<K>(start)
                    .map(|(k, v)| (k, Val::Borrowed(v))),
            ),
            Self::Spilled(h) => match h.load() {
                Some(ch) => Box::new((start.min(ch.len)..ch.len).filter_map(move |i| {
                    let k = ch.key_at::<K>(i)?;
                    ch.val(i).map(|_| (k, Val::Shared(Arc::clone(&ch), i)))
                })),
                None => Box::new(std::iter::empty()),
            },
        }
    }
}

#[derive(Debug)]
enum Base<K> {
    Dense(BTreeMap<usize, Slot>),
    Sorted { runs: Vec<Slot>, firsts: Vec<K> },
}

impl<K: Clone> Clone for Base<K> {
    fn clone(&self) -> Self {
        match self {
            Self::Dense(c) => Self::Dense(c.clone()),
            Self::Sorted { runs, firsts } => Self::Sorted {
                runs: runs.clone(),
                firsts: firsts.clone(),
            },
        }
    }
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

    fn with_value<Q: Probe + ?Sized, R>(&self, q: &Q, f: impl FnOnce(&[u8]) -> R) -> Option<R>
    where
        K: Borrow<Q>,
    {
        match self {
            Self::Dense(chunks) => {
                let (c, o) = Self::split(q.probe_index()?)?;
                let chunk = chunks.get(&c)?.held()?;
                chunk.dense_get(o).map(f)
            }
            Self::Sorted { runs, firsts } => {
                let run = runs.get(Self::run_of(firsts, q))?.held()?;
                let i = run.sorted_find::<K, Q>(q).ok()?;
                run.val(i).map(f)
            }
        }
    }

    fn contains<Q: Probe + ?Sized>(&self, q: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.with_value(q, <[u8]>::len).is_some()
    }

    fn entries(&self) -> Box<dyn Iterator<Item = (Cow<'_, K>, Val<'_>)> + '_> {
        match self {
            Self::Dense(chunks) => Box::new(chunks.iter().flat_map(|(c, slot)| {
                let base = u64::try_from(*c).unwrap_or(u64::MAX) << CHUNK_SHIFT;
                slot.dense_vals().filter_map(move |(o, v)| {
                    K::from_dense(base | u64::from(o)).map(|k| (Cow::Owned(k), v))
                })
            })),
            Self::Sorted { runs, .. } => Box::new(
                runs.iter()
                    .flat_map(|r| r.sorted_vals::<K>(0).map(|(k, v)| (Cow::Owned(k), v))),
            ),
        }
    }

    fn entries_from<'a>(
        &'a self,
        from: &K,
    ) -> Box<dyn Iterator<Item = (Cow<'a, K>, Val<'a>)> + 'a> {
        match self {
            Self::Dense(chunks) => {
                let Some((first, _)) = from.dense_index().and_then(Self::split) else {
                    return Box::new(std::iter::empty());
                };
                let from = from.clone();
                Box::new(
                    chunks
                        .range(first..)
                        .flat_map(|(c, slot)| {
                            let base = u64::try_from(*c).unwrap_or(u64::MAX) << CHUNK_SHIFT;
                            slot.dense_vals().filter_map(move |(o, v)| {
                                K::from_dense(base | u64::from(o)).map(|k| (Cow::Owned(k), v))
                            })
                        })
                        .skip_while(move |(k, _)| **k < from),
                )
            }
            Self::Sorted { runs, firsts } => {
                let run = Self::run_of(firsts, from);
                let start = runs.get(run).and_then(Slot::held).map_or(0, |held| {
                    match held.sorted_find::<K, K>(from) {
                        Ok(i) | Err(i) => i,
                    }
                });
                let tail = runs.get(run..).unwrap_or_default();
                Box::new(tail.iter().enumerate().flat_map(move |(i, r)| {
                    let at = if i == 0 { start } else { 0 };
                    r.sorted_vals::<K>(at).map(|(k, v)| (Cow::Owned(k), v))
                }))
            }
        }
    }

    fn slots(&self) -> Box<dyn Iterator<Item = &Slot> + '_> {
        match self {
            Self::Dense(chunks) => Box::new(chunks.values()),
            Self::Sorted { runs, .. } => Box::new(runs.iter()),
        }
    }

    fn slots_mut(&mut self) -> Box<dyn Iterator<Item = &mut Slot> + '_> {
        match self {
            Self::Dense(chunks) => Box::new(chunks.values_mut()),
            Self::Sorted { runs, .. } => Box::new(runs.iter_mut()),
        }
    }

    fn slot(&self, c: usize) -> Option<&Slot> {
        match self {
            Self::Dense(chunks) => chunks.get(&c),
            Self::Sorted { runs, .. } => runs.get(c),
        }
    }

    fn old_chunk(&self, c: usize) -> Old {
        match self.slot(c) {
            None => Old::Absent,
            Some(s) => s.shared().map_or(Old::Unreadable, Old::Present),
        }
    }

    fn chunk_has(&self, chunk: &Chunk, k: &K) -> bool {
        match self {
            Self::Dense(_) => k
                .dense_index()
                .and_then(Self::split)
                .and_then(|(_, o)| chunk.dense_get(o))
                .is_some(),
            Self::Sorted { .. } => chunk
                .sorted_find::<K, K>(k)
                .ok()
                .and_then(|i| chunk.val(i))
                .is_some(),
        }
    }

    fn contains_each<'k>(&self, keys: impl Iterator<Item = &'k K>) -> Vec<bool>
    where
        K: 'k,
    {
        let mut current: Option<(usize, Option<Held<'_>>)> = None;
        let mut out = Vec::with_capacity(keys.size_hint().0);
        for k in keys {
            let Some(c) = self.chunk_of(k) else {
                out.push(false);
                continue;
            };
            if current.as_ref().map(|(at, _)| *at) != Some(c) {
                current = Some((c, self.slot(c).and_then(Slot::held)));
            }
            let chunk = current.as_ref().and_then(|(_, held)| held.as_deref());
            out.push(chunk.is_some_and(|chunk| self.chunk_has(chunk, k)));
        }
        out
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

    fn chunk_len(&self, c: usize) -> usize {
        match self {
            Self::Dense(chunks) => chunks.get(&c).map_or(0, Slot::rows),
            Self::Sorted { runs, .. } => runs.get(c).map_or(0, Slot::rows),
        }
    }

    fn heap_bytes(&self) -> usize
    where
        K: HeapSize,
    {
        match self {
            Self::Dense(chunks) => {
                btree_bytes::<usize, Slot>(chunks.len())
                    + chunks.values().map(Slot::heap_bytes).sum::<usize>()
            }
            Self::Sorted { runs, firsts } => {
                alloc_bytes(runs.capacity() * size_of::<Slot>())
                    + runs.iter().map(Slot::heap_bytes).sum::<usize>()
                    + alloc_bytes(firsts.capacity() * size_of::<K>())
                    + firsts.iter().map(HeapSize::heap_size).sum::<usize>()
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
    patch: Arc<EncodedPatch<K>>,
    delta: BTreeMap<K, Option<V>>,
    pool: Arc<SymbolTable>,
}

impl<K: KeyCodec, V> Default for CompactMap<K, V> {
    fn default() -> Self {
        Self {
            base: Base::new(),
            patch: Arc::new(BTreeMap::new()),
            delta: BTreeMap::new(),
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

impl<K: KeyCodec, V: Codec + Clone> CompactMap<K, V> {
    fn base_entries(&self) -> impl Iterator<Item = (Cow<'_, K>, Val<'_>)> + '_ {
        let patch = self
            .patch
            .iter()
            .map(|(k, v)| (Cow::Borrowed(k), v.as_deref()));
        merge(self.base.entries(), patch).map(|(k, p)| match p {
            Pick::Base(v) => (k, v),
            Pick::Over(v) => (k, Val::Borrowed(v)),
        })
    }

    fn base_contains<Q: Probe + ?Sized>(&self, q: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        match self.patch.get(q) {
            Some(slot) => slot.is_some(),
            None => self.base.contains(q),
        }
    }

    fn base_value<Q: Probe + ?Sized>(&self, q: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        match self.patch.get(q) {
            Some(slot) => decode_value(slot.as_deref()?, &self.pool),
            None => self
                .base
                .with_value(q, |bytes| decode_value(bytes, &self.pool))
                .flatten(),
        }
    }

    /// The value of `key`.
    #[must_use]
    pub fn get<Q: Probe + ?Sized>(&self, key: &Q) -> Option<Cow<'_, V>>
    where
        K: Borrow<Q>,
    {
        match self.delta.get(key) {
            Some(slot) => slot.as_ref().map(Cow::Borrowed),
            None => self.base_value(key).map(Cow::Owned),
        }
    }

    /// Whether `key` has a value.
    #[must_use]
    pub fn contains_key<Q: Probe + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        match self.delta.get(key) {
            Some(slot) => slot.is_some(),
            None => self.base_contains(key),
        }
    }

    /// The value of `key`, writable (moved into the delta).
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>
    where
        K: Probe,
    {
        if !self.delta.contains_key(key) {
            let v = self.base_value(key)?;
            self.delta.insert(key.clone(), Some(v));
        }
        self.delta.get_mut(key).and_then(Option::as_mut)
    }

    /// The value of `key`, inserting the default first when absent.
    pub fn get_or_default(&mut self, key: K) -> &mut V
    where
        K: Probe,
        V: Default,
    {
        let current = match self.delta.get(&key) {
            Some(Some(_)) => None,
            Some(None) => Some(V::default()),
            None => Some(self.base_value(&key).unwrap_or_default()),
        };
        let slot = self.delta.entry(key).or_insert(None);
        if let Some(v) = current {
            *slot = Some(v);
        }
        slot.get_or_insert_with(V::default)
    }

    /// Sets `key` to `value`; returns the previous value.
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Probe,
    {
        let base = if self.delta.contains_key(&key) {
            None
        } else {
            self.base_value(&key)
        };
        match self.delta.insert(key, Some(value)) {
            Some(old) => old,
            None => base,
        }
    }

    /// Removes `key`; returns its value.
    pub fn remove(&mut self, key: &K) -> Option<V>
    where
        K: Probe,
    {
        let in_base = self.base_contains(key);
        let old = match self.delta.remove(key) {
            Some(old) => old,
            None => self.base_value(key),
        };
        if in_base {
            self.delta.insert(key.clone(), None);
        }
        old
    }

    /// Removes every entry.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// Every entry, in key order.
    #[must_use]
    pub fn iter(&self) -> Entries<'_, K, V> {
        let delta = self
            .delta
            .iter()
            .map(|(k, v)| (Cow::Borrowed(k), v.as_ref()));
        let pool = &*self.pool;
        Box::new(
            merge(self.base_entries(), delta).filter_map(move |(k, p)| match p {
                Pick::Base(val) => decode_value(val.bytes(), pool).map(|v| (k, Cow::Owned(v))),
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
            .range::<K, _>(bounds)
            .map(|(k, v)| (Cow::Borrowed(k), v.as_deref()));
        let base = merge(self.base.entries_from(from), patch).map(|(k, p)| match p {
            Pick::Base(v) => (k, v),
            Pick::Over(v) => (k, Val::Borrowed(v)),
        });
        let delta = self
            .delta
            .range::<K, _>(bounds)
            .map(|(k, v)| (Cow::Borrowed(k), v.as_ref()));
        let pool = &*self.pool;
        Box::new(merge(base, delta).filter_map(move |(k, p)| match p {
            Pick::Base(val) => decode_value(val.bytes(), pool).map(|v| (k, Cow::Owned(v))),
            Pick::Over(v) => Some((k, Cow::Borrowed(v))),
        }))
    }

    /// Every key, in order.
    #[must_use]
    pub fn keys(&self) -> Box<dyn Iterator<Item = Cow<'_, K>> + '_> {
        let delta = self
            .delta
            .iter()
            .map(|(k, v)| (Cow::Borrowed(k), v.as_ref()));
        Box::new(merge(self.base_entries(), delta).map(|(k, _)| k))
    }

    /// The number of owned entries in the delta.
    #[must_use]
    pub fn delta_len(&self) -> usize {
        self.delta.len()
    }

    /// The number of encoded entries waiting in the patch.
    #[must_use]
    pub fn patch_len(&self) -> usize {
        self.patch.len()
    }

    /// Encodes the delta into the patch, then rebuilds every chunk whose
    /// pending patch entries reach `max(64, rows / 16)` (and every chunk
    /// that does not exist yet). Never changes what the map reads.
    pub fn fold(&mut self) {
        if self.delta.is_empty() {
            return;
        }
        let delta = std::mem::take(&mut self.delta);
        let touched: BTreeSet<usize> = delta.keys().filter_map(|k| self.base.chunk_of(k)).collect();
        let pool = Arc::make_mut(&mut self.pool);
        let mut encoded: Vec<(K, Option<Box<[u8]>>)> = Vec::with_capacity(delta.len());
        for (k, v) in delta {
            let bytes = v.map(|v| encode_value(&v, pool).into_boxed_slice());
            encoded.push((k, bytes));
        }
        let in_base = self.base.contains_each(encoded.iter().map(|(k, _)| k));
        let patch = Arc::make_mut(&mut self.patch);
        for ((k, v), base_has) in encoded.into_iter().zip(in_base) {
            match v {
                Some(b) => {
                    patch.insert(k, Some(b));
                }
                None if base_has => {
                    patch.insert(k, None);
                }
                None => {
                    patch.remove(&k);
                }
            }
        }
        self.rebuild_due(touched);
    }

    /// [`fold`](Self::fold) unless another holder shares the patch or the
    /// symbol table and fewer than `cap` entries are pending.
    pub fn fold_if_unshared(&mut self, cap: usize) {
        let shared = Arc::strong_count(&self.patch) > 1 || Arc::strong_count(&self.pool) > 1;
        if !self.delta.is_empty() && (!shared || self.delta.len() >= cap) {
            self.fold();
        }
    }

    fn rebuild_due(&mut self, touched: BTreeSet<usize>) {
        let due: Vec<usize> = touched
            .into_iter()
            .filter(|c| {
                let rows = self.base.chunk_len(*c);
                let pending = self.patch.range(self.base.chunk_bounds(*c)).count();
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
    }

    fn take_patch_of(&mut self, chunk: usize) -> Vec<(K, Option<Box<[u8]>>)> {
        let keys: Vec<K> = self
            .patch
            .range(self.base.chunk_bounds(chunk))
            .map(|(k, _)| k.clone())
            .collect();
        let patch = Arc::make_mut(&mut self.patch);
        keys.into_iter()
            .filter_map(|k| patch.remove(&k).map(|v| (k, v)))
            .collect()
    }

    fn rebuild_dense(&mut self, due: &[usize]) {
        for &c in due {
            let old = match self.base.old_chunk(c) {
                Old::Absent => None,
                Old::Present(chunk) => Some(chunk),
                Old::Unreadable => continue,
            };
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
                let built = Arc::new(Chunk::build_dense(&entries));
                chunks.insert(c, Slot::Resident(built));
            }
        }
    }

    fn rebuild_sorted(&mut self, due: &[usize]) {
        for &c in due.iter().rev() {
            let old = match self.base.old_chunk(c) {
                Old::Absent => None,
                Old::Present(chunk) => Some(chunk),
                Old::Unreadable => continue,
            };
            let changes = self.take_patch_of(c);
            let Base::Sorted { runs, firsts } = &mut self.base else {
                return;
            };
            let mut merged: BTreeMap<Cow<'_, K>, &[u8]> = match old.as_deref() {
                Some(run) => run
                    .sorted_entries::<K>()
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
                    new_runs.push(Slot::Resident(Arc::new(Chunk::build_sorted(p))));
                }
            }
            let end = (c + 1).min(runs.len());
            let start = c.min(end);
            runs.splice(start..end, new_runs);
            firsts.splice(start..end, new_firsts);
        }
    }

    /// Estimated heap bytes of the map (see [`super::heap`]); shared
    /// chunks are counted in full.
    #[must_use]
    pub fn heap_bytes(&self) -> usize
    where
        K: HeapSize,
        V: HeapSize,
    {
        let patch = btree_bytes::<K, Option<Box<[u8]>>>(self.patch.len())
            + self
                .patch
                .iter()
                .map(|(k, v)| k.heap_size() + v.as_ref().map_or(0, |b| alloc_bytes(b.len())))
                .sum::<usize>();
        let delta = btree_bytes::<K, Option<V>>(self.delta.len())
            + self
                .delta
                .iter()
                .map(|(k, v)| k.heap_size() + v.heap_size())
                .sum::<usize>();
        self.base.heap_bytes() + patch + delta + self.pool.heap_bytes()
    }
}

fn decode_whole_key<K: KeyCodec>(mut bytes: &[u8]) -> Option<K> {
    let key = K::decode_key(&mut bytes)?;
    bytes.is_empty().then_some(key)
}

impl<K: KeyCodec, V: Codec + Clone> CompactMap<K, V> {
    pub(super) fn spill_resident(
        &mut self,
        store: &Arc<ChunkSpillStore>,
        stats: &mut SpillStats,
    ) -> normadb_types::Result<()> {
        for slot in self.base.slots_mut() {
            slot.spill(store, stats)?;
        }
        Ok(())
    }

    pub(super) fn resident_chunk_bytes(&self) -> usize {
        self.base.slots().map(Slot::resident_bytes).sum()
    }

    pub(super) fn collect_spilled_ids(&self, out: &mut BTreeSet<u64>) {
        out.extend(
            self.base
                .slots()
                .filter_map(Slot::handle)
                .map(SpillHandle::id),
        );
    }

    pub(super) fn verify_spilled(&self) -> normadb_types::Result<usize> {
        let mut checked = 0usize;
        for handle in self.base.slots().filter_map(Slot::handle) {
            handle.verify()?;
            checked += 1;
        }
        Ok(checked)
    }

    pub(super) fn write_image(&self, out: &mut Vec<u8>) -> normadb_types::Result<()> {
        if !self.delta.is_empty() {
            return Err(NormaError::invalid_request(
                "a map with a pending delta has no spill image",
            ));
        }
        out.push(u8::from(K::DENSE));
        put_len(out, self.pool.len());
        for symbol in self.pool.symbols() {
            put_raw(out, symbol.as_bytes());
        }
        put_len(out, self.patch.len());
        let mut key = Vec::new();
        for (k, v) in &*self.patch {
            key.clear();
            k.encode_key(&mut key);
            put_raw(out, &key);
            match v {
                Some(bytes) => {
                    out.push(1);
                    put_raw(out, bytes);
                }
                None => out.push(0),
            }
        }
        match &self.base {
            Base::Dense(chunks) => {
                put_len(out, chunks.len());
                for (c, slot) in chunks {
                    put_len(out, *c);
                    slot.spilled_ref()?.write(out);
                }
            }
            Base::Sorted { runs, firsts } => {
                put_len(out, runs.len());
                for (slot, first) in runs.iter().zip(firsts) {
                    key.clear();
                    first.encode_key(&mut key);
                    put_raw(out, &key);
                    slot.spilled_ref()?.write(out);
                }
            }
        }
        Ok(())
    }

    pub(super) fn read_image(
        buf: &mut &[u8],
        store: &Arc<ChunkSpillStore>,
        seen: &mut BTreeSet<u64>,
    ) -> Option<Self> {
        if take_byte(buf)? != u8::from(K::DENSE) {
            return None;
        }
        let symbol_count = get_len(buf)?;
        let mut symbols = Vec::with_capacity(symbol_count.min(buf.len()));
        for _ in 0..symbol_count {
            symbols.push(std::str::from_utf8(get_raw(buf)?).ok()?.to_owned());
        }
        let pool = SymbolTable::from_symbols(symbols)?;
        let mut patch: EncodedPatch<K> = BTreeMap::new();
        for _ in 0..get_len(buf)? {
            let key = decode_whole_key::<K>(get_raw(buf)?)?;
            let value = match take_byte(buf)? {
                0 => None,
                1 => Some(Box::<[u8]>::from(get_raw(buf)?)),
                _ => return None,
            };
            if patch.insert(key, value).is_some() {
                return None;
            }
        }
        let base = if K::DENSE {
            let mut chunks = BTreeMap::new();
            for _ in 0..get_len(buf)? {
                let c = get_len(buf)?;
                let (handle, chunk) = store.adopt(ChunkRef::read(buf)?, seen)?;
                if chunk.len == 0 || chunks.insert(c, Slot::Spilled(handle)).is_some() {
                    return None;
                }
            }
            Base::Dense(chunks)
        } else {
            let run_count = get_len(buf)?;
            let mut runs = Vec::with_capacity(run_count.min(buf.len()));
            let mut firsts: Vec<K> = Vec::with_capacity(run_count.min(buf.len()));
            for _ in 0..run_count {
                let first = decode_whole_key::<K>(get_raw(buf)?)?;
                let (handle, chunk) = store.adopt(ChunkRef::read(buf)?, seen)?;
                let ordered = firsts.last().is_none_or(|last| *last < first);
                if !ordered || chunk.key_at::<K>(0).as_ref() != Some(&first) {
                    return None;
                }
                runs.push(Slot::Spilled(handle));
                firsts.push(first);
            }
            Base::Sorted { runs, firsts }
        };
        Some(Self {
            base,
            patch: Arc::new(patch),
            delta: BTreeMap::new(),
            pool: Arc::new(pool),
        })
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
mod tests {
    use std::collections::BTreeSet;

    use normadb_types::{SegmentId, VersionId};

    use super::*;

    fn vid(n: u64) -> VersionId {
        VersionId::new(n).unwrap()
    }

    fn check<K, V>(map: &CompactMap<K, V>, want: &BTreeMap<K, V>)
    where
        K: KeyCodec + Probe + fmt::Debug,
        V: Codec + Clone + PartialEq + fmt::Debug,
    {
        let got: Vec<(K, V)> = map
            .iter()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let exp: Vec<(K, V)> = want.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(got, exp);
        for (k, v) in want {
            assert_eq!(map.get(k).as_deref(), Some(v));
        }
    }

    #[test]
    fn dense_maps_follow_a_btreemap_across_folds() {
        let mut map: CompactMap<VersionId, BTreeSet<VersionId>> = CompactMap::default();
        let mut want: BTreeMap<VersionId, BTreeSet<VersionId>> = BTreeMap::new();
        let mut x = 7u64;
        for round in 0..40u64 {
            for _ in 0..500 {
                x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let id = vid(1 + (x >> 33) % 200_000);
                if x.is_multiple_of(7) {
                    assert_eq!(map.remove(&id), want.remove(&id));
                } else {
                    map.get_or_default(id).insert(vid(round + 1));
                    want.entry(id).or_default().insert(vid(round + 1));
                }
            }
            let shared = map.clone();
            map.fold();
            assert_eq!(map.delta_len(), 0);
            check(&map, &want);
            assert_eq!(shared, map);
        }
    }

    #[test]
    fn sorted_maps_split_runs_and_survive_removals() {
        let mut map: CompactMap<SegmentId, BTreeSet<VersionId>> = CompactMap::default();
        let mut want = BTreeMap::new();
        for i in 1..=(3 * CHUNK_ROWS as u64) {
            let s = SegmentId::new(i * 3).unwrap();
            let set = BTreeSet::from([vid(i)]);
            map.insert(s, set.clone());
            want.insert(s, set);
            if i % 50_000 == 0 {
                map.fold();
            }
        }
        map.fold();
        check(&map, &want);
        for i in (1..=(3 * CHUNK_ROWS as u64)).step_by(3) {
            let s = SegmentId::new(i * 3).unwrap();
            map.remove(&s);
            want.remove(&s);
        }
        map.fold();
        check(&map, &want);
        assert!(map.get(&SegmentId::new(4).unwrap()).is_none());
    }
}
