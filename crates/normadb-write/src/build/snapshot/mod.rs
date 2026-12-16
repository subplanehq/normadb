//! A read-only view of the head state of a database at one commit, built
//! from the canonical tables of its live segments.
//!
//! The builder uses it to resolve URIs and IDs and to complete state rows
//! (spec 03 §6 steps 2 and 4); the committer and maintenance reuse it to
//! validate a request against the head and to compute patches. Every map is
//! ordered, so iteration is deterministic.
//!
//! Only metadata tables are read: `text_blocks`, `passages` and vectors are
//! left on storage.
//!
//! # Resolution sets and shadow records
//!
//! The snapshot also keeps, for every version key of a kind that uses
//! supersession (per its [`SupersessionPolicy`]), the key's resolution set
//! (`verified && !withdrawn`, erased versions included) and the shadow
//! records of each member (spec 01 §5.6, spec 09 §3.1). They are derived
//! data: [`DatabaseSnapshot::apply_segment_data`] recomputes exactly the
//! keys a segment touches (a member created, a new state row, a withdrawal,
//! the node row arriving), and the result always equals a from-scratch
//! [`DatabaseSnapshot::recompute_derived`]. Erasure touches nothing here.

mod accessors;
mod apply;
mod io;
mod remap;
mod state;
mod types;
mod view;

#[cfg(test)]
mod behavior_tests;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use normadb_canonical::{ErasureRow, NodeStateRow, ReviewRow, WithdrawalRow};
use normadb_types::{
    AclSet, AclSetId, EdgeId, MentionId, NodeId, SegmentId, ShadowRecord, TargetType, Tx,
    VersionId, VersionKey,
};

use crate::build::family::{Compact, Layered, MapFamily};
use crate::build::resolution::SupersessionPolicy;

pub use types::{
    parse_target_type, target_type_name, EdgeEntry, ItemEntry, Located, MentionEntry, NodeEntry,
    VersionEntry,
};

/// The head state of a database at one commit, over the map storage `M`
/// (see [`crate::build::family`]).
///
/// A snapshot is a pure function of the metadata rows of its segments, taken
/// in order, and of `as_of`. [`Snapshot::apply_segment_data`] adds one
/// segment in place; [`Snapshot::load`] is exactly an empty snapshot with
/// every live segment applied in manifest order, so a snapshot advanced
/// commit by commit equals a freshly loaded one. Both storages run this one
/// algorithm, so a [`DatabaseSnapshot`] and a [`CompactSnapshot`] given the
/// same segments hold the same content.
///
/// `clone` is shallow: every map shares its base, and a clone advanced by
/// one segment keeps its changes in private deltas, so `pre.clone()` plus
/// one batch costs O(batch), not O(database). Reads check the delta first,
/// then the base; equality compares content. [`Snapshot::fold`] merges the
/// deltas back.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Snapshot<M: MapFamily> {
    as_of: Option<Tx>,
    uris: M::Map<String, NodeId>,
    uris_by_node: M::Map<NodeId, BTreeSet<String>>,
    nodes: M::Map<NodeId, NodeEntry>,
    orphan_node_states: M::Map<NodeId, Vec<Located<NodeStateRow>>>,
    versions: M::Map<VersionId, VersionEntry>,
    versions_by_node: M::Map<NodeId, BTreeSet<VersionId>>,
    edges: M::Map<EdgeId, EdgeEntry>,
    mentions: M::Map<MentionId, MentionEntry>,
    acl_sets: M::Map<AclSetId, AclSet>,
    acl_ids: M::Map<AclSet, AclSetId>,
    erasures: M::Map<(TargetType, u64), ErasureRow>,
    withdrawals: M::Map<String, WithdrawalRow>,
    reviews: M::Map<(TargetType, u64), Vec<ReviewRow>>,
    segment_versions: M::Map<SegmentId, BTreeSet<VersionId>>,
    segment_edges: M::Map<SegmentId, BTreeSet<EdgeId>>,
    policy: SupersessionPolicy,
    skip_resolution: bool,
    created_batches: M::Map<VersionId, String>,
    versions_by_batch: M::Map<String, BTreeSet<VersionId>>,
    version_keys: M::Map<VersionId, VersionKey>,
    key_versions: M::Map<VersionKey, BTreeSet<VersionId>>,
    resolution_sets: M::Map<VersionKey, BTreeSet<VersionId>>,
    shadows: M::Map<VersionId, Vec<ShadowRecord>>,
}

/// The reference snapshot: every map holds owned rows in a
/// [`LayeredMap`](crate::build::layered::LayeredMap).
pub type DatabaseSnapshot = Snapshot<Layered>;

/// The committer's compact snapshot: every map holds encoded rows in a
/// [`CompactMap`](crate::build::compact::CompactMap) of 64k-row chunks.
pub type CompactSnapshot = Snapshot<Compact>;
