//! Kernel invariants K1–K15 (spec 01 §12).
//!
//! The item-level rules are free functions over a [`crate::build::SnapshotView`],
//! shared by the batch driver (`Validator`, below) and the database driver
//! (`super::database`). K1–K3, K6 and K7 compare a commit with the head and
//! exist only in batch form.

mod graph;
mod identity;
mod schema;
mod temporal;

pub(super) use graph::{
    check_claim_evidence, check_vectors, check_version_key, check_void_version, redirect_cycle,
    redirect_cycle_error, ContentIndex,
};
pub(super) use schema::{
    check_edge_kind, check_node_kind, check_review_vocab, check_state_vocab, check_vector_space,
    check_version_kind, facet_distinct, facet_error,
};
pub(super) use temporal::{
    check_edge_assertion, check_interval, check_span, check_text, check_version_assertion,
};
