//! Validation (spec 03 §7 step 3, spec 01 §12, spec 05 §6): the kernel
//! invariants K1–K15 and the pack invariants.
//!
//! There are two entry points over one set of rules:
//!
//! * [`validate`] checks one commit's rows against the head. Every
//!   violation in the batch is collected; nothing stops at the first one.
//!   The result is `invariant_violation` with one detail per violation;
//!   else `conflict` (rule [`DUPLICATE_REVIEW_RULE`]) when a review repeats
//!   one already recorded; else `review_required` when the only failures
//!   are review rules (K7).
//! * [`validate_database_state`] (in `database`) checks the whole live state
//!   of a database: K1, K2, K4, K5, K8–K12, K14, K15 and every pack invariant of the
//!   given pack. K3, K6, K7 and K13 are properties of commits, not of a
//!   state.
//!
//! Both are thin drivers. The rules themselves live once, as item-level
//! functions over a [`SnapshotView`] and an [`Adjacency`]: kernel rules
//! in `kernel`, pack rules in `pack`. The batch driver applies them to the
//! items a commit adds or changes; the database driver to every item.
//!
//! The batch checks compare two snapshots: `pre`, the state at the head
//! `H`, and `post`, the state at `H + 1` with the commit's rows applied.
//! Only items the commit adds or changes are checked, so activating a
//! stricter pack never rejects a commit for violations already in the data
//! (spec 05 §6); [`validate_database_state`] is how such violations are
//! found.
//!
//! Interpretation choices:
//!
//! * "Verified" edges and versions for pack invariants are those whose
//!   latest state is `verified` and that are neither erased nor withdrawn.
//! * `acyclic` walks every edge of the listed kinds that is `proposed` or
//!   `verified` (an edge that may still become verified), ignoring valid
//!   time, so a cycle is rejected before it can be verified.
//! * `edge_valid_within` checks verified edges, against the hull `[min,
//!   max)` of the days on which a verified (neither erased nor withdrawn),
//!   non-void version of the endpoint is effective at unbounded cutoff; an
//!   endpoint of class `entity` or `container` without such days imposes no
//!   bound.
//! * K8's `assertion = "required"`, K13 and pack invariants are skipped on
//!   rollback commits; K9, K14 and K15 always apply (K9 not on erase
//!   commits, which change no resolution set).
//! * `required_attr` with `node_kind` is checked on new versions of that
//!   kind (the key may be on the version or on its node).
//! * A new item may be created `proposed` or `verified`; creating it
//!   `verified` is a transition into `verified` and needs approvals.

mod database;
mod kernel;
mod pack;

use std::collections::{BTreeMap, BTreeSet};

use crate::build::{IdReservation, SegmentData, SnapshotView};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_store::NextIds;
use normadb_types::{
    Day, EdgeId, ErrorCode, ErrorDetail, MentionId, NodeId, NormaError, Result, SegmentId,
    TargetType, Tx, VersionId,
};
use serde_json::{json, Value};

use crate::commit::attrs::AttrIndex;
use crate::commit::context::Adjacency;

#[cfg(test)]
pub(crate) use database::validate_snapshot_invariants_with;
pub use database::{validate_database_state, validate_snapshot_invariants, StateValidation};

/// Which checks apply to a commit.
/// The rule of a review that repeats one its principal already recorded on
/// the same target, with the same verdict and tier, since the target's last
/// state change, in a commit that changes nothing about the target.
pub const DUPLICATE_REVIEW_RULE: &str = "duplicate_review";

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum ValidationMode {
    /// Every kernel and pack invariant (ingest and state commits).
    Full,
    /// Full checks, with K7 also allowing new items to start `rejected`
    /// (explicit import batches).
    Import,
    /// A rollback restores earlier states: lifecycle transitions may run
    /// backwards, so K7, the pack invariants and the triggers are skipped.
    Rollback,
}

impl ValidationMode {
    /// The mode of a batch: `Import` for an explicit import, else `Full`.
    #[must_use]
    #[inline]
    pub(crate) const fn of_batch(import: bool) -> Self {
        if import {
            Self::Import
        } else {
            Self::Full
        }
    }

    /// Whether every kernel and pack invariant and the commit triggers run.
    #[must_use]
    #[inline]
    pub(crate) const fn full(self) -> bool {
        matches!(self, Self::Full | Self::Import)
    }

    /// Whether a new item may start `rejected`.
    #[must_use]
    #[inline]
    pub(crate) const fn allows_initial_rejected(self) -> bool {
        matches!(self, Self::Import)
    }
}

/// Everything validation reads.
pub(crate) struct ValidationInput<'a> {
    pub(crate) pack: &'a DomainPack,
    pub(crate) pre: &'a dyn SnapshotView,
    pub(crate) post: &'a dyn SnapshotView,
    pub(crate) adj: &'a Adjacency,
    /// The attribute index of `pre`.
    pub(crate) pre_attrs: &'a AttrIndex,
    /// The attribute index of `post`.
    pub(crate) attrs: &'a AttrIndex,
    /// Every row of the commit's main segment (including text, passages and
    /// vectors).
    pub(crate) data: &'a SegmentData,
    pub(crate) tx: Tx,
    pub(crate) head_next: &'a NextIds,
    /// The builder's reservation, when the rows come from a builder.
    pub(crate) reservation: Option<&'a IdReservation>,
    pub(crate) segment_id: SegmentId,
    /// Texts of older versions that the commit's spans point into.
    pub(crate) older_texts: &'a BTreeMap<VersionId, String>,
    /// The passages and vectors already stored for the versions the commit
    /// adds vectors to without holding them.
    pub(crate) existing: &'a crate::commit::context::ExistingPassages,
    pub(crate) mode: ValidationMode,
}

/// The JSON target of a detail.
#[inline]
pub(crate) fn tgt(t: &str, id: u64) -> Value {
    json!({"type": t, "id": id})
}

/// The target of a node.
#[inline]
pub(crate) fn tgt_node(n: NodeId) -> Value {
    tgt("node", u64::from(n.get()))
}

/// A day for messages (`∞` and `-∞` for the sentinels).
pub(crate) fn day(d: Day) -> String {
    d.to_iso_string().unwrap_or_else(|| {
        if d == normadb_types::DAY_MAX {
            "∞".to_owned()
        } else {
            "-∞".to_owned()
        }
    })
}

/// Records one violation.
pub(crate) fn push(
    errors: &mut Vec<ErrorDetail>,
    rule: &str,
    target: Value,
    msg: impl Into<String>,
) {
    errors.push(ErrorDetail::rule(rule, msg).with_target(target));
}

#[inline]
pub(crate) fn dir_name(d: Direction) -> &'static str {
    match d {
        Direction::In => "in",
        Direction::Out => "out",
    }
}

const INTERVAL_ENDS_BEFORE_STARTS_ON_SAME_DAY: i8 = -1;
const INTERVAL_STARTS: i8 = 1;

/// The largest number of half-open intervals covering one day.
pub(crate) fn max_overlap(iv: &[(Day, Day)]) -> usize {
    let mut events: Vec<(Day, i8)> = Vec::with_capacity(iv.len() * 2);
    for (a, b) in iv {
        events.push((*a, INTERVAL_STARTS));
        events.push((*b, INTERVAL_ENDS_BEFORE_STARTS_ON_SAME_DAY));
    }
    events.sort_by_key(|&(d, delta)| (d, delta));
    let (mut cur, mut best) = (0i64, 0i64);
    for (_, delta) in events {
        cur += i64::from(delta);
        best = best.max(cur);
    }
    usize::try_from(best).unwrap_or(0)
}

#[inline]
pub(crate) fn parse_tt(s: &str) -> Option<TargetType> {
    crate::build::snapshot::parse_target_type(s)
}

/// Validation state of one commit.
pub(super) struct Validator<'a> {
    pub(super) i: &'a ValidationInput<'a>,
    pub(super) errors: Vec<ErrorDetail>,
    pub(super) review_errors: Vec<ErrorDetail>,
    pub(super) duplicates: Vec<ErrorDetail>,
    pub(super) texts: BTreeMap<VersionId, String>,
    pub(super) new_versions: BTreeSet<VersionId>,
    pub(super) new_edges: BTreeSet<EdgeId>,
    pub(super) changed_versions: BTreeSet<VersionId>,
    pub(super) changed_edges: BTreeSet<EdgeId>,
    pub(super) changed_mentions: BTreeSet<MentionId>,
}

impl Validator<'_> {
    pub(super) fn err(&mut self, rule: &str, target: Value, msg: impl Into<String>) {
        push(&mut self.errors, rule, target, msg);
    }
}

/// Validates a commit; see the module documentation.
pub(crate) fn validate(i: &ValidationInput<'_>) -> Result<()> {
    let d = i.data;
    let texts = match d.version_texts() {
        Ok(t) => t,
        Err(e) => {
            return Err(NormaError::with_details(
                ErrorCode::InvariantViolation,
                "the commit's text blocks do not reassemble",
                vec![ErrorDetail::rule(
                    "K4",
                    NormaError::from(e).message().to_owned(),
                )],
            ))
        }
    };
    let mut v = Validator {
        i,
        errors: Vec::new(),
        review_errors: Vec::new(),
        duplicates: Vec::new(),
        texts,
        new_versions: d.versions.iter().map(|x| x.version_id).collect(),
        new_edges: d.edges.iter().map(|x| x.edge_id).collect(),
        changed_versions: d.version_state.iter().map(|x| x.version_id).collect(),
        changed_edges: d.edge_state.iter().map(|x| x.edge_id).collect(),
        changed_mentions: d.mention_state.iter().map(|x| x.mention_id).collect(),
    };
    v.k1();
    v.k2_k3();
    v.k4();
    v.k5_k6();
    if i.mode.full() {
        v.k7();
    }
    if i.mode == ValidationMode::Full {
        v.duplicate_reviews();
    }
    v.k8();
    v.k9();
    v.k10();
    v.k11();
    v.k12();
    if i.mode != ValidationMode::Rollback {
        v.k13();
    }
    v.k14();
    v.k15();
    if i.mode.full() {
        v.pack_invariants();
    }
    if !v.errors.is_empty() {
        let n = v.errors.len() + v.review_errors.len();
        let mut all = v.errors;
        all.extend(v.review_errors);
        return Err(NormaError::with_details(
            ErrorCode::InvariantViolation,
            format!("the commit violates {n} invariant(s)"),
            all,
        ));
    }
    if !v.duplicates.is_empty() {
        let n = v.duplicates.len();
        return Err(NormaError::with_details(
            ErrorCode::Conflict,
            format!("{n} review(s) repeat a review already recorded"),
            v.duplicates,
        ));
    }
    if !v.review_errors.is_empty() {
        let n = v.review_errors.len();
        return Err(NormaError::with_details(
            ErrorCode::ReviewRequired,
            format!("{n} lifecycle change(s) lack the required approvals"),
            v.review_errors,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlap_sweep() {
        let d = Day;
        assert_eq!(max_overlap(&[]), 0);
        assert_eq!(max_overlap(&[(d(0), d(10)), (d(10), d(20))]), 1);
        assert_eq!(
            max_overlap(&[(d(0), d(10)), (d(5), d(20)), (d(6), d(7))]),
            3
        );
        assert_eq!(max_overlap(&[(d(0), d(5)), (d(6), d(9)), (d(8), d(12))]), 2);
    }
}
