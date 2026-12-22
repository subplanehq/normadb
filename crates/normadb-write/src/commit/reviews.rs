//! Review rules (spec 05 §8, spec 01 §7.4).
//!
//! A transition into `verified`, or a change of tier, is accepted only if
//! the approving reviews recorded for the item, in this commit or earlier
//! ones, satisfy **every** matching `[[review_rule]]`. If no rule matches,
//! one approval by any principal is required. Any `reject` review made
//! after the item's last state change blocks verification.
//!
//! Interpretation choices (documented here because the spec leaves them
//! open):
//!
//! * An approval counts toward granting tier `t` when it names no tier or
//!   a tier whose rank is at least the rank of `t`.
//! * A rule's `kinds` are matched against the node kind of a version, the
//!   edge kind of an edge and the `expected_kind` of a mention (a mention
//!   without one matches only rules without `kinds`).
//! * `forbid_self_review` excludes approvals whose principal equals the
//!   item's author: the principal that committed it (`created_by`), or
//!   `source.producer` for an item written before format 3.
//!
//! [`decide`] turns a review request (`POST /reviews`) into the batch it
//! commits: its reviews and, with [`ReviewMode::Apply`], the lifecycle
//! change they earn each target. The group commit calls it on the state
//! the request lands on.

use std::collections::btree_map::{BTreeMap, Entry};

use normadb_canonical::ReviewRow;
use normadb_pack::model::ReviewRuleDef;
use normadb_pack::DomainPack;
use normadb_types::{
    EdgeId, ErrorCode, ErrorDetail, Lifecycle, MentionId, NormaError, Result, ReviewId, TargetType,
    Tx, Verdict, VersionId,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::build::{
    builder::verdict_name, InputResolution, InputReview, InputStateChange, InputStatePatchSet,
    ItemRef, SnapshotView, StagedBatch, TargetId,
};
use crate::commit::context::{edge_alive, mention_created_batch, node_kind, version_alive};
use crate::commit::group::GroupOp;
use crate::commit::target_type_name;

/// What a review request does besides recording its reviews.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ReviewMode {
    /// Nothing.
    Record,
    /// Moves every target whose review rules are now satisfied to
    /// `verified`, and every other one it rejects to `rejected`.
    Apply,
}

/// What happened to one reviewed target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewTargetOutcome {
    /// The target type.
    pub target_type: TargetType,
    /// The target.
    pub target_id: u64,
    /// Whether the target is verified (at the requested tier) after the
    /// commit.
    pub verified: bool,
    /// Further approvals the review rules need (0 when satisfied).
    pub remaining_approvals: u32,
    /// Whether a reject after the last state change blocks verification.
    pub blocked_by_reject: bool,
}

/// What a review request did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewsOutcome {
    /// IDs of the recorded reviews, in request order.
    pub review_ids: Vec<ReviewId>,
    /// One entry per distinct target, in first-mention order.
    pub targets: Vec<ReviewTargetOutcome>,
    /// The targets that are `rejected` after the commit.
    pub rejected: Vec<TargetId>,
}

/// The item a review decision is about.
#[derive(Clone, Debug)]
pub(crate) struct ReviewSubject<'a> {
    pub(crate) target_type: TargetType,
    /// Node kind (versions), edge kind (edges) or expected kind (mentions).
    pub(crate) kind: Option<&'a str>,
    /// Version variant (versions only).
    pub(crate) variant: Option<&'a str>,
    /// The principal that committed the item, or its `source.producer` when
    /// none was recorded (items written before format 3).
    pub(crate) author: &'a str,
    /// The tier being granted.
    pub(crate) tier: &'a str,
    /// `tx` of the item's last state row before this decision (`None` for
    /// an item created in this commit).
    pub(crate) last_state_tx: Option<Tx>,
}

/// One review as the rules read it.
#[derive(Copy, Clone, Debug)]
pub(crate) struct Vote<'a> {
    verdict: &'a str,
    tier: Option<&'a str>,
    principal: &'a str,
    class: &'a str,
    tx: Tx,
}

impl<'a> From<&'a ReviewRow> for Vote<'a> {
    fn from(r: &'a ReviewRow) -> Self {
        Self {
            verdict: &r.verdict,
            tier: r.tier.as_deref(),
            principal: &r.principal,
            class: &r.principal_class,
            tx: r.tx,
        }
    }
}

/// The outcome of evaluating the review rules for one item.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReviewEval {
    /// Every matching rule (or the default rule) is satisfied and no reject
    /// blocks.
    pub(crate) satisfied: bool,
    /// A `reject` review after the last state change blocks verification.
    pub(crate) blocked_by_reject: bool,
    /// Further approvals needed by the most demanding unsatisfied rule.
    pub(crate) remaining: u32,
    /// One message per unsatisfied rule.
    pub(crate) failures: Vec<String>,
}

fn describe(rule: &ReviewRuleDef) -> String {
    let mut parts = vec![format!("entity={:?}", rule.entity)];
    if let Some(k) = &rule.kinds {
        parts.push(format!("kinds={k:?}"));
    }
    if let Some(v) = &rule.variants {
        parts.push(format!("variants={v:?}"));
    }
    if let Some(t) = &rule.tier {
        parts.push(format!("tier={t:?}"));
    }
    format!("review_rule[{}]", parts.join(", ")).to_lowercase()
}

/// Evaluates the pack's review rules for `subject` against `reviews` (every
/// review of the item, including those of the current commit).
pub(crate) fn evaluate(
    pack: &DomainPack,
    subject: &ReviewSubject<'_>,
    reviews: &[Vote<'_>],
) -> ReviewEval {
    let mut eval = ReviewEval::default();
    let after_last_change = |r: &Vote<'_>| subject.last_state_tx.is_none_or(|t| r.tx > t);
    if reviews
        .iter()
        .any(|r| r.verdict == "reject" && after_last_change(r))
    {
        eval.blocked_by_reject = true;
        eval.failures.push(
            "a reject review made after the item's last state change blocks verification".into(),
        );
    }
    let target_rank = pack.tier_by_name(subject.tier).unwrap_or(0);
    let approvals: Vec<&Vote<'_>> = reviews
        .iter()
        .filter(|r| r.verdict == "approve")
        .filter(|r| {
            r.tier
                .is_none_or(|t| pack.tier_by_name(t).unwrap_or(0) >= target_rank)
        })
        .collect();

    let matching = pack.review_rules_for(
        subject.target_type,
        subject.kind,
        subject.variant,
        subject.tier,
    );
    if matching.is_empty() {
        if approvals.is_empty() {
            eval.remaining = 1;
            eval.failures
                .push("no review rule matches; one approval by any principal is required".into());
        }
    } else {
        for rule in matching {
            let counted = approvals
                .iter()
                .filter(|r| {
                    rule.allowed_classes
                        .as_ref()
                        .is_none_or(|c| c.iter().any(|c| c == r.class))
                })
                .filter(|r| !(rule.forbid_self_review && r.principal == subject.author));
            let n = if rule.distinct_principals {
                let mut p: Vec<&str> = counted.map(|r| r.principal).collect();
                p.sort_unstable();
                p.dedup();
                p.len()
            } else {
                counted.count()
            };
            let n = u32::try_from(n).unwrap_or(u32::MAX);
            if n < rule.min_approvals {
                let missing = rule.min_approvals - n;
                eval.remaining = eval.remaining.max(missing);
                eval.failures.push(format!(
                    "{} needs {} qualifying approval(s){}{}, has {n}",
                    describe(rule),
                    rule.min_approvals,
                    if rule.distinct_principals {
                        " by distinct principals"
                    } else {
                        ""
                    },
                    match &rule.allowed_classes {
                        Some(c) => format!(" of class {c:?}"),
                        None => String::new(),
                    },
                ));
            }
        }
    }
    eval.satisfied = eval.failures.is_empty();
    eval
}

/// The current state of a reviewed item, and what the rules match on.
struct Item {
    lifecycle: Lifecycle,
    tier: String,
    author: String,
    kind: Option<String>,
    variant: Option<String>,
    state_tx: Tx,
}

/// The item `target` names, unless it is missing, erased or withdrawn or
/// cannot be reviewed.
fn item(snap: &dyn SnapshotView, target: TargetId) -> Option<Item> {
    match target.target_type {
        TargetType::Version => {
            let id = VersionId::new(target.id).filter(|v| version_alive(snap, *v))?;
            let (row, state) = (snap.version_content(id)?, snap.version_state(id)?);
            Some(Item {
                lifecycle: state.lifecycle,
                tier: state.tier.clone(),
                author: row.author().to_owned(),
                kind: node_kind(snap, row.node_id).map(Into::into),
                variant: Some(row.variant.clone()),
                state_tx: state.tx,
            })
        }
        TargetType::Edge => {
            let id = EdgeId::new(target.id).filter(|e| edge_alive(snap, *e))?;
            let (row, state) = (snap.edge_content(id)?, snap.edge_state(id)?);
            Some(Item {
                lifecycle: state.lifecycle,
                tier: state.tier.clone(),
                author: row.author().to_owned(),
                kind: Some(row.kind.clone()),
                variant: None,
                state_tx: state.tx,
            })
        }
        TargetType::Mention => {
            let id = MentionId::new(target.id)?;
            let withdrawn = mention_created_batch(snap, id).is_some_and(|b| snap.is_withdrawn(&b));
            if withdrawn || snap.is_erased(TargetType::Mention, target.id) {
                return None;
            }
            let (row, state) = (snap.mention_content(id)?, snap.mention_state(id)?);
            Some(Item {
                lifecycle: state.lifecycle,
                tier: String::new(),
                author: row.author().to_owned(),
                kind: row.expected_kind.clone(),
                variant: None,
                state_tx: state.tx,
            })
        }
        TargetType::Node | TargetType::NodeAttrs => None,
    }
}

/// Whether a tier of rank `have` satisfies a requested tier.
fn tier_ok(pack: &DomainPack, have: &str, want: &str) -> bool {
    match (pack.tier_by_name(have), pack.tier_by_name(want)) {
        (Some(h), Some(w)) => h >= w,
        _ => have == want,
    }
}

#[cold]
#[inline(never)]
fn missing(row: usize, target: TargetId) -> NormaError {
    let name = target_type_name(target.target_type);
    let message = format!("{name} {} does not exist", target.id);
    let detail = ErrorDetail::new(message.clone())
        .with_target(json!({"table": "reviews", "row": row, "type": name, "id": target.id}));
    NormaError::with_details(ErrorCode::NotFound, message, vec![detail])
}

/// Adds the move of `target` to `lifecycle` (at `tier`, when it changes)
/// to `batch`.
fn move_to(
    batch: &mut StagedBatch,
    snap: &dyn SnapshotView,
    target: TargetId,
    lifecycle: Lifecycle,
    tier: Option<String>,
) -> Result<()> {
    if target.target_type == TargetType::Mention {
        let node = MentionId::new(target.id)
            .and_then(|m| snap.mention_target(m))
            .map(|n| {
                snap.node_content(n)
                    .map(|row| row.uri.clone())
                    .ok_or_else(|| NormaError::corrupt(format!("node {n} has no row")))
            })
            .transpose()?;
        batch.resolutions.push(InputResolution {
            mention: target.id,
            node,
            confidence: None,
            lifecycle: Some(lifecycle),
        });
    } else {
        batch.state_changes.push(InputStateChange {
            target,
            set: InputStatePatchSet {
                lifecycle: Some(lifecycle),
                tier,
                ..InputStatePatchSet::default()
            },
            correction: None,
            state_note: None,
            expect_tx: None,
        });
    }
    Ok(())
}

/// A review request, decided on one state.
pub(crate) struct Decision {
    /// The request's batch with the lifecycle changes its reviews earn.
    pub(crate) batch: StagedBatch,
    /// One entry per distinct target, in first-mention order.
    pub(crate) targets: Vec<ReviewTargetOutcome>,
    /// The targets that are then `rejected`.
    pub(crate) rejected: Vec<TargetId>,
}

/// Decides the review request `op` on `snap`, for a commit at `tx`.
///
/// # Errors
///
/// `invalid_request` for a request without reviews or one that names an
/// item by `ref`; `not_found` for a target that is missing, erased or
/// withdrawn.
pub(crate) fn decide(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    op: &GroupOp,
    tx: Tx,
    mode: ReviewMode,
) -> Result<Decision> {
    if op.batch.reviews.is_empty() {
        return Err(NormaError::invalid_request("no reviews")
            .with_param("reviews")
            .with_hint("send at least one review"));
    }
    let mut order: Vec<(TargetId, Item)> = Vec::new();
    let mut given: BTreeMap<TargetId, Vec<&InputReview>> = BTreeMap::new();
    for (row, r) in op.batch.reviews.iter().enumerate() {
        let ItemRef::Id(id) = r.target.item else {
            return Err(NormaError::invalid_request(
                "a review request names its targets by id",
            ));
        };
        let target = TargetId {
            target_type: r.target.target_type,
            id,
        };
        match given.entry(target) {
            Entry::Occupied(mut e) => e.get_mut().push(r),
            Entry::Vacant(e) => {
                order.push((
                    target,
                    item(snap, target).ok_or_else(|| missing(row, target))?,
                ));
                e.insert(vec![r]);
            }
        }
    }
    let mut decision = Decision {
        batch: op.batch.clone(),
        targets: Vec::with_capacity(order.len()),
        rejected: Vec::new(),
    };
    for (target, item) in order {
        let TargetId { target_type, id } = target;
        let given = given.remove(&target).unwrap_or_default();
        let want = match target_type {
            TargetType::Mention => String::new(),
            _ => given
                .iter()
                .filter(|r| r.verdict == Verdict::Approve)
                .find_map(|r| r.tier.clone())
                .unwrap_or_else(|| item.tier.clone()),
        };
        let already = item.lifecycle == Lifecycle::Verified && tier_ok(pack, &item.tier, &want);
        let eval = if already {
            ReviewEval {
                satisfied: true,
                ..ReviewEval::default()
            }
        } else {
            let recorded = snap.reviews(target_type, id);
            let votes: Vec<Vote<'_>> = recorded
                .iter()
                .map(Vote::from)
                .chain(given.iter().map(|r| Vote {
                    verdict: verdict_name(r.verdict),
                    tier: r.tier.as_deref(),
                    principal: &op.identity.principal,
                    class: &op.identity.principal_class,
                    tx,
                }))
                .collect();
            let subject = ReviewSubject {
                target_type,
                kind: item.kind.as_deref(),
                variant: item.variant.as_deref(),
                author: &item.author,
                tier: &want,
                last_state_tx: Some(item.state_tx),
            };
            evaluate(pack, &subject, &votes)
        };
        let rejects = given.iter().any(|r| r.verdict == Verdict::Reject);
        let next = [
            (eval.satisfied, Lifecycle::Verified),
            (rejects, Lifecycle::Rejected),
        ]
        .into_iter()
        .filter(|_| mode == ReviewMode::Apply && !already)
        .find(|(due, to)| *due && item.lifecycle.can_transition_to(*to))
        .map(|(_, to)| to);
        if let Some(to) = next {
            let tier = (to == Lifecycle::Verified && want != item.tier).then_some(want);
            move_to(&mut decision.batch, snap, target, to, tier)?;
        }
        if next.unwrap_or(item.lifecycle) == Lifecycle::Rejected {
            decision.rejected.push(target);
        }
        decision.targets.push(ReviewTargetOutcome {
            target_type,
            target_id: id,
            verified: already || next == Some(Lifecycle::Verified),
            remaining_approvals: if eval.satisfied {
                0
            } else {
                eval.remaining.max(1)
            },
            blocked_by_reject: eval.blocked_by_reject,
        });
    }
    Ok(decision)
}

/// The IDs of the reviews `op` recorded when it committed at `tx`, in
/// request order.
pub(crate) fn recorded_ids(snap: &dyn SnapshotView, op: &GroupOp, tx: Tx) -> Vec<ReviewId> {
    let mut ids: Vec<ReviewId> = Vec::with_capacity(op.batch.reviews.len());
    for r in &op.batch.reviews {
        let ItemRef::Id(id) = r.target.item else {
            continue;
        };
        let rows = snap.reviews(r.target.target_type, id);
        let row = rows.iter().find(|x| {
            x.tx == tx
                && x.principal == op.identity.principal
                && x.verdict == verdict_name(r.verdict)
                && x.tier == r.tier
                && !ids.contains(&x.review_id)
        });
        ids.extend(row.map(|x| x.review_id));
    }
    ids
}
