//! A deterministic model of heap usage, for comparing snapshot
//! representations.
//!
//! Allocations are charged like a 64-bit `malloc`: an 8-byte header,
//! 16-byte granularity and a 32-byte minimum. A [`BTreeMap`] is charged
//! [`BTREE_FILL`] entries per leaf node of 11 slots, plus internal nodes.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

use normadb_canonical::{
    Attrs, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow, NodeStateRow,
    ReviewRow, VersionRow, VersionStateRow, WithdrawalRow,
};
use normadb_types::{
    AclSet, AclSetId, EdgeId, MentionId, NodeId, SegmentId, ShadowRecord, Source, TargetType,
    VersionId, VersionKey,
};

use crate::build::snapshot::{ItemEntry, Located, NodeEntry};

/// Average entries per `BTreeMap` leaf node assumed by the model.
pub const BTREE_FILL: usize = 8;

const BTREE_CAPACITY: usize = 11;

/// The bytes `malloc` uses for a request of `n` bytes (0 for none).
#[must_use]
pub fn alloc_bytes(n: usize) -> usize {
    if n == 0 {
        0
    } else {
        (n + 8).max(32).next_multiple_of(16)
    }
}

/// The node bytes of a `BTreeMap<K, V>` holding `len` entries.
#[must_use]
pub fn btree_bytes<K, V>(len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let leaves = len.div_ceil(BTREE_FILL);
    let leaf = alloc_bytes(16 + BTREE_CAPACITY * (size_of::<K>() + size_of::<V>()));
    let internal_nodes = leaves.div_ceil(BTREE_FILL);
    let internal = alloc_bytes(
        16 + BTREE_CAPACITY * (size_of::<K>() + size_of::<V>()) + (BTREE_CAPACITY + 1) * 8,
    );
    leaves * leaf + internal_nodes * internal
}

/// Heap bytes owned by a value, beyond its inline size.
pub trait HeapSize {
    /// The heap bytes `self` owns.
    fn heap_size(&self) -> usize;
}

macro_rules! no_heap {
    ($($t:ty),* $(,)?) => {
        $(impl HeapSize for $t {
            #[inline]
            fn heap_size(&self) -> usize {
                0
            }
        })*
    };
}

no_heap!(
    NodeId,
    VersionId,
    EdgeId,
    MentionId,
    AclSetId,
    SegmentId,
    ShadowRecord,
    (TargetType, u64)
);

impl HeapSize for String {
    fn heap_size(&self) -> usize {
        alloc_bytes(self.capacity())
    }
}

impl<T: HeapSize> HeapSize for Option<T> {
    fn heap_size(&self) -> usize {
        self.as_ref().map_or(0, HeapSize::heap_size)
    }
}

impl<T: HeapSize> HeapSize for Vec<T> {
    fn heap_size(&self) -> usize {
        alloc_bytes(self.capacity() * size_of::<T>())
            + self.iter().map(HeapSize::heap_size).sum::<usize>()
    }
}

impl<T: HeapSize> HeapSize for BTreeSet<T> {
    fn heap_size(&self) -> usize {
        btree_bytes::<T, ()>(self.len()) + self.iter().map(HeapSize::heap_size).sum::<usize>()
    }
}

impl<K: HeapSize, V: HeapSize> HeapSize for BTreeMap<K, V> {
    fn heap_size(&self) -> usize {
        btree_bytes::<K, V>(self.len())
            + self
                .iter()
                .map(|(k, v)| k.heap_size() + v.heap_size())
                .sum::<usize>()
    }
}

fn attrs_heap(a: &Attrs) -> usize {
    a.heap_size()
}

impl HeapSize for Source {
    fn heap_size(&self) -> usize {
        self.uri.heap_size()
            + self.locator.heap_size()
            + self.producer.heap_size()
            + self.producer_version.heap_size()
    }
}

impl HeapSize for AclSet {
    fn heap_size(&self) -> usize {
        let list = |l: &[String]| {
            alloc_bytes(std::mem::size_of_val(l)) + l.iter().map(HeapSize::heap_size).sum::<usize>()
        };
        list(self.allow()) + list(self.deny())
    }
}

impl HeapSize for VersionKey {
    fn heap_size(&self) -> usize {
        self.variant.heap_size()
    }
}

impl HeapSize for NodeRow {
    fn heap_size(&self) -> usize {
        self.uri.heap_size()
            + self.kind.heap_size()
            + self.scope.heap_size()
            + attrs_heap(&self.attrs)
    }
}

impl HeapSize for NodeStateRow {
    fn heap_size(&self) -> usize {
        self.batch_id.heap_size()
    }
}

impl HeapSize for VersionRow {
    fn heap_size(&self) -> usize {
        self.variant.heap_size()
            + self.title.heap_size()
            + attrs_heap(&self.attrs)
            + alloc_bytes(self.evidence.capacity() * size_of::<normadb_types::Span>())
            + self.source.heap_size()
            + self.created_by.heap_size()
    }
}

impl HeapSize for VersionStateRow {
    fn heap_size(&self) -> usize {
        self.tier.heap_size() + self.correction.heap_size() + self.batch_id.heap_size()
    }
}

impl HeapSize for EdgeRow {
    fn heap_size(&self) -> usize {
        self.kind.heap_size()
            + attrs_heap(&self.attrs)
            + self.source.heap_size()
            + self.created_by.heap_size()
    }
}

impl HeapSize for EdgeStateRow {
    fn heap_size(&self) -> usize {
        self.tier.heap_size() + self.correction.heap_size() + self.batch_id.heap_size()
    }
}

impl HeapSize for MentionRow {
    fn heap_size(&self) -> usize {
        self.surface.heap_size()
            + self.expected_kind.heap_size()
            + self.source.heap_size()
            + self.created_by.heap_size()
    }
}

impl HeapSize for MentionStateRow {
    fn heap_size(&self) -> usize {
        self.batch_id.heap_size()
    }
}

impl HeapSize for ReviewRow {
    fn heap_size(&self) -> usize {
        self.target_type.heap_size()
            + self.principal.heap_size()
            + self.principal_class.heap_size()
            + self.verdict.heap_size()
            + self.tier.heap_size()
            + self.note.heap_size()
    }
}

impl HeapSize for ErasureRow {
    fn heap_size(&self) -> usize {
        self.target_type.heap_size() + self.reason.heap_size() + self.principal.heap_size()
    }
}

impl HeapSize for WithdrawalRow {
    fn heap_size(&self) -> usize {
        self.batch_id.heap_size() + self.principal.heap_size() + self.reason.heap_size()
    }
}

impl<T: HeapSize> HeapSize for Located<T> {
    fn heap_size(&self) -> usize {
        self.row.heap_size()
    }
}

impl<C: HeapSize, S: HeapSize> HeapSize for ItemEntry<C, S> {
    fn heap_size(&self) -> usize {
        self.content.heap_size() + self.states.heap_size()
    }
}

impl HeapSize for NodeEntry {
    fn heap_size(&self) -> usize {
        self.row.heap_size() + self.aliases.heap_size() + self.states.heap_size()
    }
}
