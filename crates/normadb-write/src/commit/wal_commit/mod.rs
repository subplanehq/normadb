//! The write-ahead log commit path (spec 03 §7.3, decision D44).
//!
//! A group of operations becomes one commit that adds one WAL entry:
//! every operation is planned, checked and validated on the state left by
//! the operations accepted before it, so a failing operation is dropped
//! alone. The accepted rows are sorted into one entry, encoded as
//! `wal/<id>.parquet`, and uploaded with the entry's delta patch in one
//! round trip; the manifest create is the second. IDs the group draws are
//! made durable by that manifest's `next` marks, without a `reserve`
//! commit. A WAL ID left behind by a lost round trip is never reused: the
//! committer raises its floor past it and retries.

mod attempt;
mod commit;
mod planning;
mod state;

pub(crate) use commit::Published;
pub(crate) use planning::WalInput;
pub use planning::{
    is_flush_removal_conflict, is_wal_flush_required, wal_flush_required, BACKPRESSURE_RULE,
    FLUSH_REMOVAL_RULE, GROUP_CONFLICT_RULE, MAX_WAL_ATTEMPTS, WAL_FLUSH_REQUIRED_RULE,
};
pub(crate) use state::prior_from_manifest;
pub use state::{
    batch_state_hashes, current_state_hash, edge_row_hash, recover_assigned_wal, version_row_hash,
    LexicalStatsDelta,
};
