//! Who may stage what: the permissions a batch needs beyond `write`,
//! decided from the batch, the principal and the state at `base_tx`.
//!
//! * Erasures need `erase`; an import batch needs `admin`.
//! * Review decisions need `review`: a new item that does not start
//!   `proposed` (an import may also start it `rejected`), any review row,
//!   a state change that sets `verified` or a tier, and a state change that
//!   sets `rejected` on an item another principal created.
//! * A state change that sets `rejected` on an item the principal created
//!   is a withdrawal and needs only `write`. The creator is the item's
//!   `created_by`, or its `source.producer` for an item written before
//!   format 3 (the author review rules use too).
//! * A rejection of another principal's item is recorded as a `reject`
//!   review by the principal at the commit's `tx`, unless the batch
//!   already carries one for the item, so a reader tells it from a
//!   withdrawal by that review.

use std::collections::BTreeSet;

use normadb_types::{
    EdgeId, ErrorCode, ErrorDetail, Identity, Lifecycle, NormaError, Permission, Result,
    TargetType, Verdict, VersionId,
};
use serde_json::json;

use crate::build::snapshot::target_type_name;
use crate::build::staging::{ItemRef, StagedBatch, TargetId};
use crate::build::view::SnapshotView;

/// The rule of a state change that sets `rejected` on an item another
/// principal created, by a principal without the `review` permission.
pub const REJECT_NEEDS_REVIEW_RULE: &str = "reject_needs_review";

/// Whether `target` exists, is not yet `rejected` and was created by
/// someone other than `principal`.
fn rejects_foreign(snap: &dyn SnapshotView, target: TargetId, principal: &str) -> bool {
    let open = |l: Lifecycle| l != Lifecycle::Rejected;
    match target.target_type {
        TargetType::Version => VersionId::new(target.id).is_some_and(|id| {
            snap.version_state(id).is_some_and(|s| open(s.lifecycle))
                && snap
                    .version_content(id)
                    .is_some_and(|r| r.author() != principal)
        }),
        TargetType::Edge => EdgeId::new(target.id).is_some_and(|id| {
            snap.edge_state(id).is_some_and(|s| open(s.lifecycle))
                && snap
                    .edge_content(id)
                    .is_some_and(|r| r.author() != principal)
        }),
        TargetType::Mention | TargetType::Node | TargetType::NodeAttrs => false,
    }
}

/// The items the batch's state changes reject on behalf of `principal`
/// although another principal created them, each with the first state
/// change that does, in batch order.
pub(super) fn rejections(
    batch: &StagedBatch,
    snap: &dyn SnapshotView,
    principal: &Identity,
) -> Vec<(usize, TargetId)> {
    let mut seen = BTreeSet::new();
    batch
        .state_changes
        .iter()
        .enumerate()
        .filter(|(_, c)| c.set.lifecycle == Some(Lifecycle::Rejected))
        .filter(|(_, c)| rejects_foreign(snap, c.target, &principal.principal))
        .filter(|(_, c)| seen.insert(c.target))
        .map(|(i, c)| (i, c.target))
        .collect()
}

/// The `rejections` whose `reject` review the batch does not carry
/// already, so the planner records one for each.
pub(super) fn unrecorded(
    batch: &StagedBatch,
    rejections: Vec<(usize, TargetId)>,
) -> Vec<(usize, TargetId)> {
    let reviewed = |t: TargetId| {
        batch.reviews.iter().any(|r| {
            r.verdict == Verdict::Reject
                && r.target.target_type == t.target_type
                && r.target.item == ItemRef::Id(t.id)
        })
    };
    rejections
        .into_iter()
        .filter(|(_, t)| !reviewed(*t))
        .collect()
}

#[cold]
#[inline(never)]
fn forbidden(message: &str) -> NormaError {
    NormaError::new(ErrorCode::Forbidden, message)
}

#[cold]
#[inline(never)]
fn foreign_rejection(rejections: &[(usize, TargetId)]) -> NormaError {
    let details = rejections
        .iter()
        .map(|(_, t)| {
            let name = target_type_name(t.target_type);
            ErrorDetail::rule(
                REJECT_NEEDS_REVIEW_RULE,
                format!(
                    "{name} {} was created by another principal: rejecting it is a review \
                     and needs the review permission",
                    t.id
                ),
            )
            .with_target(json!({"type": name, "id": t.id}))
        })
        .collect();
    NormaError::with_details(
        ErrorCode::Forbidden,
        "only an item's creator may withdraw it with the write permission; rejecting another \
         principal's item needs the review permission",
        details,
    )
    .with_hint(
        "withdraw only items you created, or ask a principal with the review permission to \
         reject the item",
    )
}

/// Checks that `principal` holds every permission `batch` needs, where
/// `rejections` are the batch's rejections of other principals' items.
///
/// # Errors
///
/// `forbidden` naming the first missing permission; for rejections of
/// other principals' items, one detail per item (rule
/// [`REJECT_NEEDS_REVIEW_RULE`]).
pub(super) fn check_permissions(
    batch: &StagedBatch,
    rejections: &[(usize, TargetId)],
    principal: &Identity,
) -> Result<()> {
    if !batch.erasures.is_empty() && !principal.has_permission(Permission::Erase) {
        return Err(forbidden("erasure requests require the erase permission"));
    }
    if batch.meta.import && !principal.has_permission(Permission::Admin) {
        return Err(forbidden("import batches require the admin permission"));
    }
    if principal.has_permission(Permission::Review) {
        return Ok(());
    }
    let non_proposed = batch
        .versions
        .iter()
        .map(|v| v.state.lifecycle)
        .chain(batch.edges.iter().map(|e| e.state.lifecycle))
        .any(|l| l != Lifecycle::Proposed && !(batch.meta.import && l == Lifecycle::Rejected));
    if non_proposed {
        return Err(forbidden(
            "a writer without the review permission may only create proposed items",
        ));
    }
    if !batch.reviews.is_empty() {
        return Err(forbidden("reviews require the review permission"));
    }
    let verifies = batch
        .state_changes
        .iter()
        .any(|c| c.set.lifecycle == Some(Lifecycle::Verified) || c.set.tier.is_some());
    if verifies {
        return Err(forbidden(
            "verifying an item or changing its tier requires the review permission",
        ));
    }
    if !rejections.is_empty() {
        return Err(foreign_rejection(rejections));
    }
    Ok(())
}
