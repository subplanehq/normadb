//! Compaction: the policy that picks input segments (spec 07 §2.1), the
//! procedure that rewrites them into one output segment (§2.2, §2.3), and
//! the rehome that moves vectors added to passages of another segment into
//! that segment (§2.4).
//!
//! # The output segment
//!
//! The output holds every row of its inputs, except:
//!
//! * content of erased items and of items withdrawn with `purge = true`
//!   (see the `content` module for exactly what is blanked or dropped);
//! * superseded state rows older than `state_history`.
//!
//! Its sidecars are built from scratch with the same build-context rule a
//! G-REBUILD rebuild uses ([`normadb_write::build::segment`]): the output's own
//! rows plus the rows of every *other* live segment with `tx` strictly
//! below the output's `tx_max`. This folds the inputs' state patches in,
//! keeps only the latest state of every edge in the graph sidecars, and
//! makes the output's sidecars rebuildable byte for byte from canonical
//! data (G-REBUILD, checked by `verify`).
//!
//! Folding includes the inputs' shadow lists (spec 07 §2.2): the build
//! context derives, for every key of an output version, its resolution set
//! at the build commit from the non-input segments **and** the output's own
//! rows, and the temporal sidecar carries the shadow records derived anew
//! from it under the pack's supersession policy (with `eto`, `frag`,
//! `vast` and `meta.assert_lo/hi`). The output's manifest zone map
//! (`min_asserted_at`, `has_undated`) comes from the same build. The
//! committer then writes the output's state patch for every override after
//! the output's `tx_max` (`normadb_write::commit::patches`), or none.
//!
//! The output's `tx_max` (call it `T`) is the latest commit `<= B` that no
//! row of a non-input segment carries, so that "rows below `T`" sees every
//! non-input row the output depends on. Any state change after `T` is
//! covered by the state patch the committer writes for the output.
//! When every candidate collides, the colliding segments join the inputs.
//!
//! # State history pruning
//!
//! With `state_history = Seconds(n)`, a state row is pruned when
//!
//! * a later state row of the same item exists (it is superseded),
//! * its commit is more than `n` seconds older than the base commit `B`,
//! * it is not the item's creation row (the row at the item's
//!   `created_tx`, which attributes the item to its batch for rollbacks and
//!   withdrawals, spec 03 §10), and
//! * no segment outside the inputs holds a row of the item (so the build
//!   context of every other segment, and therefore its G-REBUILD hash, is
//!   unchanged), and
//! * for a version state row: no segment outside the inputs holds a
//!   version row or a version state row of **any** version of the same
//!   version key `(node_id, variant)`. Shadow records of a version depend
//!   on the state of every member of its key, so a non-input segment whose
//!   sidecar (or state patch) was derived against an intermediate state of
//!   a sibling stays rebuildable byte for byte (spec 07 §2.2, "Protected
//!   state history").
//!
//! The latest state row of every item is always kept. IDs are never changed
//! or reused.

mod execute;
mod fold;
mod plan;
mod pressure;
mod prune;

#[cfg(test)]
mod tests;

pub use execute::{execute_compaction, CompactionOutcome};
pub use plan::{
    compact_all, compact_segments, effective_max_segment_passages, select_compaction_plan,
    CompactionPlan, CompactionReason,
};
