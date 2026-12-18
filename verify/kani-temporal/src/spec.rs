//! Reference definitions the harnesses compare the implementation against.
//!
//! Each function restates a documented property directly from its prose,
//! pointwise over days, without reusing the code under test.

use normadb_types::{Assertion, Day, ResolutionMember, ShadowRecord};

/// `from ≤ day < to` on raw day counts.
#[must_use]
pub fn in_half_open(from: Day, to: Day, day: Day) -> bool {
    from.0 <= day.0 && day.0 < to.0
}

/// The known assertion day as a raw `i32`, or `None` when unknown.
#[must_use]
pub fn known_raw(a: Assertion) -> Option<i32> {
    if a.raw() == i32::MIN {
        None
    } else {
        Some(a.raw())
    }
}

/// The value the shadow records of `target` must carry on `day`: the least
/// assertion day among the members of `set` that cover `day` and are asserted
/// strictly after `target` (both known), or `None` when `target` does not
/// cover `day`, is undated, or no such member exists.
#[must_use]
pub fn pointwise_shadow(target: &ResolutionMember, set: &[ResolutionMember], day: Day) -> Option<i32> {
    let t = known_raw(target.asserted_at)?;
    if !in_half_open(target.valid_from, target.valid_to, day) {
        return None;
    }
    let mut least: Option<i32> = None;
    for w in set {
        let Some(a) = known_raw(w.asserted_at) else {
            continue;
        };
        if a > t && in_half_open(w.valid_from, w.valid_to, day) {
            least = Some(match least {
                Some(l) if l <= a => l,
                _ => a,
            });
        }
    }
    least
}

/// The `a` of the record containing `day`, found by linear search, or `None`
/// when no record contains it.
#[must_use]
pub fn record_at(records: &[ShadowRecord], day: Day) -> Option<i32> {
    let mut found = None;
    for r in records {
        if in_half_open(r.from, r.to, day) {
            found = Some(r.a.0);
        }
    }
    found
}

/// Whether some record containing `day` is active under `cutoff`, by linear
/// search: superseded on `day`.
#[must_use]
pub fn superseded_linear(records: &[ShadowRecord], day: Day, cutoff: Option<Day>) -> bool {
    let mut hit = false;
    for r in records {
        let active = match cutoff {
            None => true,
            Some(c) => r.a.0 <= c.0,
        };
        hit |= active && in_half_open(r.from, r.to, day);
    }
    hit
}

/// Whether a version is effective on `day` under `cutoff`, from first
/// principles: covers `day`, the assertion is known and `≤ cutoff` (or the
/// cutoff is unbounded), and no active record contains `day`.
#[must_use]
pub fn effective_spec(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    records: &[ShadowRecord],
    day: Day,
    cutoff: Option<Day>,
) -> bool {
    let passes = match cutoff {
        None => true,
        Some(c) => known_raw(asserted_at).is_some_and(|a| a <= c.0),
    };
    in_half_open(valid_from, valid_to, day) && passes && !superseded_linear(records, day, cutoff)
}

/// Records sorted by `from`, pairwise disjoint and non-empty: the shape
/// `is_superseded` and `effective_intervals` require.
#[must_use]
pub fn sorted_disjoint(records: &[ShadowRecord]) -> bool {
    let mut ok = true;
    for (i, r) in records.iter().enumerate() {
        ok &= r.from.0 < r.to.0;
        if let Some(next) = records.get(i + 1) {
            ok &= r.to.0 <= next.from.0;
        }
    }
    ok
}

/// The canonical shadow form of `target` (spec 09 §3.1): sorted, disjoint,
/// non-empty records inside `[valid_from, valid_to)`, each `a` strictly after
/// the target's known assertion day, and adjacent records never share `a`.
#[must_use]
pub fn canonical(target: &ResolutionMember, records: &[ShadowRecord]) -> bool {
    let mut ok = sorted_disjoint(records);
    for (i, r) in records.iter().enumerate() {
        ok &= target.valid_from.0 <= r.from.0 && r.to.0 <= target.valid_to.0;
        ok &= known_raw(target.asserted_at).is_some_and(|t| r.a.0 > t);
        if let Some(next) = records.get(i + 1) {
            ok &= !(r.to == next.from && r.a == next.a);
        }
    }
    ok
}

/// Whether two members share a day.
#[must_use]
pub fn overlap(a: &ResolutionMember, b: &ResolutionMember) -> bool {
    a.valid_from.0 < b.valid_to.0 && b.valid_from.0 < a.valid_to.0
}

/// The precondition the randomized test `random_sets_agree_with_brute_force`
/// generates: non-empty intervals, known assertion days pairwise distinct and
/// never sentinels, and undated members overlapping no other member.
#[must_use]
pub fn k9_as_random_set(set: &[ResolutionMember]) -> bool {
    let mut ok = true;
    for (i, a) in set.iter().enumerate() {
        ok &= a.valid_from.0 < a.valid_to.0;
        ok &= a.asserted_at.raw() != i32::MAX;
        for b in &set[i + 1..] {
            match (known_raw(a.asserted_at), known_raw(b.asserted_at)) {
                (Some(x), Some(y)) => ok &= x != y,
                _ => ok &= !overlap(a, b),
            }
        }
    }
    ok
}

/// K9 as the module documentation states it: overlapping members have
/// distinct, known assertion days. Weaker than [`k9_as_random_set`]: equal
/// days and empty or inverted intervals are allowed for disjoint members.
#[must_use]
pub fn k9_overlapping_distinct(set: &[ResolutionMember]) -> bool {
    let mut ok = true;
    for (i, a) in set.iter().enumerate() {
        ok &= a.asserted_at.raw() != i32::MAX;
        for b in &set[i + 1..] {
            if overlap(a, b) {
                ok &= match (known_raw(a.asserted_at), known_raw(b.asserted_at)) {
                    (Some(x), Some(y)) => x != y,
                    _ => false,
                };
            }
        }
    }
    ok
}

/// `effective_end_unbounded` from its documentation. `U` is the union of the
/// records; `s` its least day. Returns `None` for no record, otherwise
/// whether `U` is a single interval `[s, valid_to)`: no record ends before
/// `valid_to` on a day outside `U` (the first gap in `U` is always the end of
/// some record), together with `max(s, valid_from)`.
#[must_use]
pub fn end_unbounded_spec(valid_to: Day, records: &[ShadowRecord]) -> Option<(bool, Day)> {
    let first = records.first()?;
    let mut s = first.from;
    let mut single = true;
    for r in records {
        if r.from.0 < s.0 {
            s = r.from;
        }
        if r.to.0 < valid_to.0 && record_at(records, r.to).is_none() {
            single = false;
        }
    }
    let mut reaches_end = false;
    for r in records {
        reaches_end |= r.to.0 >= valid_to.0;
    }
    Some((single && reaches_end, s))
}

/// Whether `target` is effective on `day` under `cutoff` when its shadow is
/// the pointwise value [`pointwise_shadow`]: it covers `day`, its assertion
/// passes the cutoff, and no later member covering `day` is visible under the
/// cutoff.
#[must_use]
pub fn pointwise_effective(
    target: &ResolutionMember,
    set: &[ResolutionMember],
    day: Day,
    cutoff: Option<Day>,
) -> bool {
    let passes = match cutoff {
        None => true,
        Some(c) => known_raw(target.asserted_at).is_some_and(|a| a <= c.0),
    };
    let shadowed = match (pointwise_shadow(target, set, day), cutoff) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(a), Some(c)) => a <= c.0,
    };
    in_half_open(target.valid_from, target.valid_to, day) && passes && !shadowed
}
