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

use normadb_canonical::ReviewRow;
use normadb_pack::model::ReviewRuleDef;
use normadb_pack::DomainPack;
use normadb_types::{TargetType, Tx};

/// The item a review decision is about.
#[derive(Clone, Debug)]
pub(crate) struct ReviewSubject<'a> {
    pub(crate) target_type: TargetType,
    /// Node kind (versions), edge kind (edges) or expected kind (mentions).
    pub(crate) kind: Option<&'a str>,
    /// The principal that committed the item, or its `source.producer` when
    /// none was recorded (items written before format 3).
    pub(crate) author: &'a str,
    /// The tier being granted.
    pub(crate) tier: &'a str,
    /// `tx` of the item's last state row before this decision (`None` for
    /// an item created in this commit).
    pub(crate) last_state_tx: Option<Tx>,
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

fn rule_matches(rule: &ReviewRuleDef, s: &ReviewSubject<'_>) -> bool {
    if rule.entity != s.target_type {
        return false;
    }
    if let Some(kinds) = &rule.kinds {
        match s.kind {
            Some(k) if kinds.iter().any(|x| x == k) => {}
            _ => return false,
        }
    }
    if let Some(t) = &rule.tier {
        if t != s.tier {
            return false;
        }
    }
    true
}

fn describe(rule: &ReviewRuleDef) -> String {
    let mut parts = vec![format!("entity={:?}", rule.entity)];
    if let Some(k) = &rule.kinds {
        parts.push(format!("kinds={k:?}"));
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
    reviews: &[&ReviewRow],
) -> ReviewEval {
    let mut eval = ReviewEval::default();
    let after_last_change = |r: &ReviewRow| subject.last_state_tx.is_none_or(|t| r.tx > t);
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
    let approvals: Vec<&ReviewRow> = reviews
        .iter()
        .copied()
        .filter(|r| r.verdict == "approve")
        .filter(|r| {
            r.tier
                .as_deref()
                .is_none_or(|t| pack.tier_by_name(t).unwrap_or(0) >= target_rank)
        })
        .collect();

    let matching: Vec<&ReviewRuleDef> = pack
        .definition()
        .review_rule
        .iter()
        .filter(|r| rule_matches(r, subject))
        .collect();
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
                        .is_none_or(|c| c.contains(&r.principal_class))
                })
                .filter(|r| !(rule.forbid_self_review && r.principal == subject.author));
            let n = if rule.distinct_principals {
                let mut p: Vec<&str> = counted.map(|r| r.principal.as_str()).collect();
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
