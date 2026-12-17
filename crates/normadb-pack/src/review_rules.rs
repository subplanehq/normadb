//! Review-rule overlap checks (spec 05 §8).
//!
//! A variant-scoped rule (`variants` present) overrides unscoped rules for
//! its variants, so two variant-scoped rules that could both match the same
//! subject at the same specificity are rejected at pack validation instead
//! of being disambiguated by declaration order.

use crate::model::{ReviewRuleDef, TargetType};

/// Whether two review rules could both match one version subject.
///
/// Only variant-scoped version rules participate: two rules at the
/// unscoped specificity keep their existing conjunctive behaviour. Two
/// variant-scoped rules overlap when their `entity`, `kinds`, `variants`
/// and `tier` predicates have a common subject.
pub(crate) fn overlaps(a: &ReviewRuleDef, b: &ReviewRuleDef) -> bool {
    if a.entity != TargetType::Version || b.entity != TargetType::Version {
        return false;
    }
    let (Some(av), Some(bv)) = (&a.variants, &b.variants) else {
        return false;
    };
    let variants = av.iter().any(|v| bv.contains(v));
    let kinds = match (&a.kinds, &b.kinds) {
        (None, _) | (_, None) => true,
        (Some(ak), Some(bk)) => ak.iter().any(|k| bk.contains(k)),
    };
    let tiers = match (&a.tier, &b.tier) {
        (None, _) | (_, None) => true,
        (Some(at), Some(bt)) => at == bt,
    };
    variants && kinds && tiers
}

/// Validation errors for `rule`'s `variants` selector, with their pack paths.
pub(crate) fn variant_rule_errors(
    rule: &ReviewRuleDef,
    index: usize,
    prior: &[ReviewRuleDef],
) -> Vec<(String, String)> {
    let Some(variants) = &rule.variants else {
        return Vec::new();
    };
    let path = format!("review_rule[{index}].variants");
    let mut out = Vec::new();
    if rule.entity != TargetType::Version {
        out.push((
            path.clone(),
            "variants applies to version rules only".to_owned(),
        ));
    }
    if variants.is_empty() {
        out.push((
            path.clone(),
            "omit variants to match all; an empty list matches nothing".to_owned(),
        ));
    }
    for (j, prev) in prior.iter().enumerate() {
        if overlaps(prev, rule) {
            out.push((
                path.clone(),
                format!("conflicts with review_rule[{j}] on the same node kind and variant"),
            ));
        }
    }
    out
}
