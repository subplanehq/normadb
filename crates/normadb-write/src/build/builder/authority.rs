//! Who may stage what: the permissions a batch needs beyond `write`,
//! decided from the batch, the principal and the state at `base_tx`.
//!
//! * Erasures need `erase`; an import batch needs `admin`.
//! * Review decisions need `review`: a new item that does not start
//!   `proposed` (an import may also start it `rejected`), any review row,
//!   a state change that sets `verified` or a tier, and a refusal: a state
//!   change or mention resolution that rejects a `proposed` item or
//!   retracts a `verified` one another principal created.
//! * The same move on an item the principal created is a withdrawal (or a
//!   retraction of its own item) and needs only `write`. The creator is the
//!   item's `created_by`, or its `source.producer` for an item written
//!   before format 3 (the author review rules use too).
//! * A refusal of another principal's item is recorded as a `reject`
//!   review by the principal at the commit's `tx`, unless the batch
//!   already carries one for the item, so a reader tells it from a
//!   withdrawal by that review.

use std::collections::BTreeSet;

use normadb_types::{
    EdgeId, ErrorCode, ErrorDetail, Identity, Lifecycle, MentionId, NormaError, Permission, Result,
    TargetType, Verdict, VersionId,
};
use serde_json::json;

use crate::build::snapshot::target_type_name;
use crate::build::staging::{InputTable, ItemRef, StagedBatch, TargetId};
use crate::build::view::SnapshotView;

/// The rule of a refusal of an item another principal created, by a
/// principal without the `review` permission.
pub const REJECT_NEEDS_REVIEW_RULE: &str = "reject_needs_review";

/// A staged row that ends an item another principal created: a state
/// change that rejects or retracts a version or edge, or a resolution that
/// rejects or retracts a mention.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Refusal {
    /// The staged table of the row.
    pub table: InputTable,
    /// The row within it.
    pub row: usize,
    /// The refused item.
    pub target: TargetId,
}

/// The creator and lifecycle of `target` at the snapshot.
fn creator_and_lifecycle(snap: &dyn SnapshotView, target: TargetId) -> Option<(String, Lifecycle)> {
    match target.target_type {
        TargetType::Version => {
            let id = VersionId::new(target.id)?;
            let lifecycle = snap.version_state(id)?.lifecycle;
            Some((snap.version_content(id)?.author().to_owned(), lifecycle))
        }
        TargetType::Edge => {
            let id = EdgeId::new(target.id)?;
            let lifecycle = snap.edge_state(id)?.lifecycle;
            Some((snap.edge_content(id)?.author().to_owned(), lifecycle))
        }
        TargetType::Mention => {
            let id = MentionId::new(target.id)?;
            let lifecycle = snap
                .mention_state(id)
                .map_or(Lifecycle::Proposed, |s| s.lifecycle);
            Some((snap.mention_content(id)?.author().to_owned(), lifecycle))
        }
        TargetType::Node | TargetType::NodeAttrs => None,
    }
}

/// Whether setting `to` on `target` ends an item someone other than
/// `principal` created: a legal move into `rejected` or `retracted`.
fn refuses_foreign(
    snap: &dyn SnapshotView,
    target: TargetId,
    to: Option<Lifecycle>,
    principal: &str,
) -> bool {
    to.is_some_and(|to| {
        to.is_terminal()
            && creator_and_lifecycle(snap, target)
                .is_some_and(|(creator, from)| creator != principal && from.can_transition_to(to))
    })
}

/// The items the batch rejects or retracts on behalf of `principal`
/// although another principal created them, each with the first row that
/// does, state changes before resolutions.
pub(super) fn refusals(
    batch: &StagedBatch,
    snap: &dyn SnapshotView,
    principal: &Identity,
) -> Vec<Refusal> {
    let changes = batch.state_changes.iter().enumerate().map(|(row, c)| {
        (
            Refusal {
                table: InputTable::StateChanges,
                row,
                target: c.target,
            },
            c.set.lifecycle,
        )
    });
    let resolutions = batch.resolutions.iter().enumerate().map(|(row, r)| {
        (
            Refusal {
                table: InputTable::Resolutions,
                row,
                target: TargetId {
                    target_type: TargetType::Mention,
                    id: r.mention,
                },
            },
            r.lifecycle,
        )
    });
    let mut seen = BTreeSet::new();
    changes
        .chain(resolutions)
        .filter(|(r, to)| refuses_foreign(snap, r.target, *to, &principal.principal))
        .filter(|(r, _)| seen.insert(r.target))
        .map(|(r, _)| r)
        .collect()
}

/// The `refusals` whose `reject` review the batch does not carry already,
/// so the planner records one for each.
pub(super) fn unrecorded(batch: &StagedBatch, refusals: Vec<Refusal>) -> Vec<Refusal> {
    let reviewed = |t: TargetId| {
        batch.reviews.iter().any(|r| {
            r.verdict == Verdict::Reject
                && r.target.target_type == t.target_type
                && r.target.item == ItemRef::Id(t.id)
        })
    };
    refusals
        .into_iter()
        .filter(|r| !reviewed(r.target))
        .collect()
}

#[cold]
#[inline(never)]
fn forbidden(message: &str) -> NormaError {
    NormaError::new(ErrorCode::Forbidden, message)
}

#[cold]
#[inline(never)]
fn foreign_refusal(refusals: &[Refusal]) -> NormaError {
    let details = refusals
        .iter()
        .map(|r| {
            let name = target_type_name(r.target.target_type);
            let id = r.target.id;
            ErrorDetail::rule(
                REJECT_NEEDS_REVIEW_RULE,
                format!(
                    "{name} {id} was created by another principal: rejecting or retracting it \
                     is a review and needs the review permission"
                ),
            )
            .with_target(json!({"table": r.table.name(), "row": r.row, "type": name, "id": id}))
        })
        .collect();
    NormaError::with_details(
        ErrorCode::Forbidden,
        "only an item's creator may withdraw or retract it with the write permission; \
         rejecting or retracting another principal's item needs the review permission",
        details,
    )
    .with_hint(
        "withdraw or retract only items you created, or ask a principal with the review \
         permission to reject or retract the item",
    )
}

/// Checks that `principal` holds every permission `batch` needs, where
/// `refusals` are the batch's rejections and retractions of other
/// principals' items.
///
/// # Errors
///
/// `forbidden` naming the first missing permission; for refusals of other
/// principals' items, one detail per item (rule
/// [`REJECT_NEEDS_REVIEW_RULE`]).
pub(super) fn check_permissions(
    batch: &StagedBatch,
    refusals: &[Refusal],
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
    if !refusals.is_empty() {
        return Err(foreign_refusal(refusals));
    }
    Ok(())
}
