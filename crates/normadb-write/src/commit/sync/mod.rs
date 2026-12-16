//! Server-side declarative scoped sync (decision D47).
//!
//! [`plan_sync`] diffs a declarative [`SyncRequest`] against the head state
//! and returns the [`StagedBatch`](crate::build::StagedBatch) that brings the
//! database to the requested state, with the [`SyncCounts`] of what it
//! changes. An unchanged item emits no row, so a repeated sync commits
//! nothing and never grows a resolution set (K9). The batch then goes
//! through the planning, validation (K1–K15, pack invariants, review rules)
//! and triggers of any other batch: [`execute_sync_wal`] commits it through
//! the group committer, [`execute_sync_bulk`] through the staged segment
//! path, and a `dry_run` evaluates it on a discarded tentative state.
//!
//! Every map and set of the planner is ordered, and items, edges and scope
//! entries are visited in request or key order, so a plan is a pure
//! function of the request, the head state and the batch ID.

mod diff;
mod edges;
mod execute;
mod items;
mod plan;
mod reconcile;
mod types;

pub use execute::{execute_sync_bulk, execute_sync_bulk_with, execute_sync_wal};
pub use plan::{plan_sync, plan_sync_as};
pub use types::{
    sync_batch_id, sync_request_digest, MatchBy, MissingPolicy, NodeAttrsMismatch, StateHashMap,
    SyncCounts, SyncEdge, SyncItem, SyncMode, SyncOutcome, SyncPassage, SyncPlan, SyncRequest,
    SyncScopeFilter, UpdateStrategy, MAX_IDEMPOTENCY_KEY_BYTES, SYNC_KEY_ATTR,
};
