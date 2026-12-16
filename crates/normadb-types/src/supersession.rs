//! Supersession and shadow records (spec 01 §5.6, spec 04 §4.1, spec 09 §3.1).
//!
//! For one version key of a kind with `supersession = true`, the
//! **resolution set** is every `verified` version not withdrawn by a
//! rollback (erased versions included). A member `w` supersedes a member `v`
//! on day `D` when both cover `D` and `w.asserted_at > v.asserted_at` (both
//! known). K9 guarantees that overlapping members have distinct, known
//! assertion days, so at most one member is effective at any `(D, A)`.
//!
//! Supersession is evaluated through each member's **shadow records**:
//! disjoint intervals `[from, to)` inside its valid interval, each with the
//! earliest assertion day `a` from which the member is superseded there.
//! This module is the single implementation shared by the builder, the
//! committer, the query engine, compaction, `verify` and the conformance
//! oracle. [`brute_force_winner`] is the reference definition the shadow
//! form is tested against.

use std::collections::BTreeMap;

use crate::id::VersionId;
use crate::time::{Assertion, Day};

/// The v0.1 kernel limit on the members of one resolution set (K9).
pub const MAX_RESOLUTION_SET_SIZE: usize = crate::limits::MAX_RESOLUTION_SET_SIZE;

/// One shadow record: the member is superseded on `from ≤ D < to` under
/// every cutoff `A ≥ a` (and under an unbounded cutoff).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShadowRecord {
    /// Inclusive start.
    pub from: Day,
    /// Exclusive end.
    pub to: Day,
    /// The earliest assertion day from which the piece is superseded.
    pub a: Day,
}

impl ShadowRecord {
    /// `from ≤ day < to`.
    #[must_use]
    #[inline]
    pub const fn contains(&self, day: Day) -> bool {
        self.from.0 <= day.0 && day.0 < self.to.0
    }

    /// Whether the record is active under `cutoff`: always when unbounded,
    /// otherwise when `a ≤ cutoff`.
    #[must_use]
    #[inline]
    pub const fn active(&self, cutoff: Option<Day>) -> bool {
        match cutoff {
            None => true,
            Some(c) => self.a.0 <= c.0,
        }
    }
}

/// A member of a resolution set, as needed to derive shadow records.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ResolutionMember {
    /// The version.
    pub version_id: VersionId,
    /// Inclusive start of the valid interval.
    pub valid_from: Day,
    /// Exclusive end of the valid interval.
    pub valid_to: Day,
    /// The assertion day.
    pub asserted_at: Assertion,
    /// True for a void version (spec 01 §5.7). Void members supersede like
    /// any other member; they are never eligible.
    pub void: bool,
}

impl ResolutionMember {
    /// `valid_from ≤ day < valid_to`.
    #[must_use]
    #[inline]
    pub const fn covers(&self, day: Day) -> bool {
        self.valid_from.0 <= day.0 && day.0 < self.valid_to.0
    }

    /// Whether `self` can supersede `other`: both assertion days known and
    /// `self`'s strictly later.
    #[inline]
    fn asserted_after(&self, other: &Self) -> bool {
        matches!(
            (self.asserted_at.as_day(), other.asserted_at.as_day()),
            (Some(w), Some(v)) if w > v
        )
    }
}

/// The canonical shadow records of `target` against the other members of
/// its resolution set (`others` may include `target` itself; it is ignored).
///
/// Considers only members `w` with `w.asserted_at > target.asserted_at`
/// (both known); an undated target has no records. The result is sorted by
/// `from`, disjoint, inside `[valid_from, valid_to)`, and adjacent records
/// never share `a`: the unique form of spec 09 §3.1.
#[must_use]
pub fn compute_member_shadows(
    target: &ResolutionMember,
    others: &[ResolutionMember],
) -> Vec<ShadowRecord> {
    let (vf, vt) = (target.valid_from, target.valid_to);
    if vf >= vt || target.asserted_at.is_unknown() {
        return Vec::new();
    }
    let mut clamped_events: Vec<(Day, bool, Day)> = Vec::new();
    for w in others {
        if !w.asserted_after(target) {
            continue;
        }
        let from = w.valid_from.max(vf);
        let to = w.valid_to.min(vt);
        if from >= to {
            continue;
        }
        let Some(a) = w.asserted_at.as_day() else {
            continue;
        };
        clamped_events.push((from, true, a));
        clamped_events.push((to, false, a));
    }
    if clamped_events.is_empty() {
        return Vec::new();
    }
    clamped_events.sort_unstable();

    let mut active_by_least_assertion: BTreeMap<Day, u32> = BTreeMap::new();
    let mut out: Vec<ShadowRecord> = Vec::new();
    let mut clamped_events = clamped_events.iter().copied().peekable();
    while let Some(&(p, _, _)) = clamped_events.peek() {
        while let Some((_, opens, a)) = clamped_events.next_if(|e| e.0 == p) {
            if opens {
                *active_by_least_assertion.entry(a).or_insert(0) += 1;
            } else if let Some(n) = active_by_least_assertion.get_mut(&a) {
                *n -= 1;
                if *n == 0 {
                    active_by_least_assertion.remove(&a);
                }
            }
        }
        let Some(&(next, _, _)) = clamped_events.peek() else {
            break;
        };
        if let Some((&a, _)) = active_by_least_assertion.first_key_value() {
            match out.last_mut() {
                Some(last) if last.to == p && last.a == a => last.to = next,
                _ => out.push(ShadowRecord {
                    from: p,
                    to: next,
                    a,
                }),
            }
        }
    }
    out
}

/// The shadow records of every member of one resolution set, in input
/// order, one entry per member (empty lists included).
///
/// Equal, record for record, to calling [`compute_member_shadows`] on each
/// member against the whole set, but in `O(N log N + output)`: members are
/// processed by descending assertion day while a coalesced piecewise map
/// holds, for every day, the least assertion day among the members already
/// processed (all asserted strictly later than the current group). Each
/// member of a group is first read against the map (its shadow records),
/// then the whole group is painted into it; querying before painting keeps
/// equal-day members (only possible in K9-violating input) from shadowing
/// one another, matching the strict `>` of [`compute_member_shadows`].
#[must_use]
pub fn compute_shadows(members: &[ResolutionMember]) -> Vec<(VersionId, Vec<ShadowRecord>)> {
    let mut out: Vec<(VersionId, Vec<ShadowRecord>)> =
        members.iter().map(|m| (m.version_id, Vec::new())).collect();
    let mut order: Vec<(Day, usize)> = members
        .iter()
        .enumerate()
        .filter(|(_, m)| m.valid_from < m.valid_to)
        .filter_map(|(i, m)| m.asserted_at.as_day().map(|a| (a, i)))
        .collect();
    if order.len() < 2 {
        return out;
    }
    order.sort_unstable_by(|x, y| y.0.cmp(&x.0).then(x.1.cmp(&y.1)));

    let mut cov: BTreeMap<Day, Option<Day>> = BTreeMap::new();
    cov.insert(Day(i32::MIN), None);

    for group in order.chunk_by(|x, y| x.0 == y.0) {
        let Some(&(a, _)) = group.first() else {
            continue;
        };
        for &(_, i) in group {
            let v = &members[i];
            out[i].1 = query_cover(&cov, v.valid_from, v.valid_to);
        }
        for &(_, i) in group {
            let v = &members[i];
            paint_cover(&mut cov, v.valid_from, v.valid_to, a);
        }
    }
    out
}

/// The value of the piecewise map `cov` at `day`.
fn cover_at(cov: &BTreeMap<Day, Option<Day>>, day: Day) -> Option<Day> {
    cov.range(..=day).next_back().and_then(|(_, &v)| v)
}

/// The canonical shadow records `cov` induces on `[vf, vt)`. Requires
/// `vf < vt` (`BTreeMap::range` panics on an empty excluded range).
fn query_cover(cov: &BTreeMap<Day, Option<Day>>, vf: Day, vt: Day) -> Vec<ShadowRecord> {
    use std::ops::Bound::Excluded;
    debug_assert!(vf < vt, "query_cover needs a non-empty interval");
    let mut out = Vec::new();
    let mut start = vf;
    let mut val = cover_at(cov, vf);
    for (&k, &next) in cov.range((Excluded(vf), Excluded(vt))) {
        if let Some(a) = val {
            out.push(ShadowRecord {
                from: start,
                to: k,
                a,
            });
        }
        start = k;
        val = next;
    }
    if let Some(a) = val {
        out.push(ShadowRecord {
            from: start,
            to: vt,
            a,
        });
    }
    out
}

/// Overwrite `[vf, vt)` of `cov` with `Some(a)`, keeping it coalesced.
/// Requires `vf < vt` (`BTreeMap::range` panics on a reversed range).
fn paint_cover(cov: &mut BTreeMap<Day, Option<Day>>, vf: Day, vt: Day, a: Day) {
    debug_assert!(vf < vt, "paint_cover needs a non-empty interval");
    let at_end = cover_at(cov, vt);
    let value_below_vf = cov.range(..vf).next_back().map(|(_, &v)| v);
    while let Some((&k, _)) = cov.range(vf..=vt).next() {
        cov.remove(&k);
    }
    if value_below_vf != Some(Some(a)) {
        cov.insert(vf, Some(a));
    }
    if at_end != Some(a) {
        cov.insert(vt, at_end);
    }
}

/// Whether a member with these (sorted, disjoint) shadow records is
/// superseded on `day` under `cutoff`.
#[must_use]
#[inline]
pub fn is_superseded(shadows: &[ShadowRecord], day: Day, cutoff: Option<Day>) -> bool {
    let i = shadows.partition_point(|r| r.to <= day);
    shadows
        .get(i)
        .is_some_and(|r| r.from <= day && r.active(cutoff))
}

/// Whether a version is effective on `day` under `cutoff`: it covers `day`,
/// its assertion passes the cutoff and no active shadow record contains
/// `day`. Versions outside every resolution set pass empty `shadows`.
#[must_use]
#[inline]
pub fn is_effective(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    shadows: &[ShadowRecord],
    day: Day,
    cutoff: Option<Day>,
) -> bool {
    valid_from <= day
        && day < valid_to
        && asserted_at.passes_cutoff(cutoff)
        && !is_superseded(shadows, day, cutoff)
}

/// The sorted, disjoint, non-empty, non-adjacent intervals `[f, t)` inside
/// `[valid_from, valid_to)` on which the version is effective under
/// `cutoff`. Empty when the assertion fails the cutoff.
#[must_use]
pub fn effective_intervals(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    shadows: &[ShadowRecord],
    cutoff: Option<Day>,
) -> Vec<(Day, Day)> {
    let mut out = Vec::new();
    if valid_from >= valid_to || !asserted_at.passes_cutoff(cutoff) {
        return out;
    }
    let mut cur = valid_from;
    for r in shadows.iter().filter(|r| r.active(cutoff)) {
        let (from, to) = (r.from.max(valid_from), r.to.min(valid_to));
        if from >= to {
            continue;
        }
        if from > cur {
            out.push((cur, from));
        }
        cur = cur.max(to);
    }
    if cur < valid_to {
        out.push((cur, valid_to));
    }
    out
}

/// The maximal interval containing `day` on which the version is effective
/// under `cutoff`, or `None` when it is not effective on `day`.
#[must_use]
pub fn effective_interval_around(
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    shadows: &[ShadowRecord],
    day: Day,
    cutoff: Option<Day>,
) -> Option<(Day, Day)> {
    if !is_effective(valid_from, valid_to, asserted_at, shadows, day, cutoff) {
        return None;
    }
    effective_intervals(valid_from, valid_to, asserted_at, shadows, cutoff)
        .into_iter()
        .find(|&(f, t)| f <= day && day < t)
}

/// The effective end at unbounded cutoff (`eto`, spec 04 §4) and whether the
/// version is fragmented (listed in `frag`).
///
/// Let `U` be the union of the shadow intervals (adjacent records coalesce
/// whatever their `a`):
///
/// * no record: `(valid_to, false)`;
/// * `U` is the single interval `[s, valid_to)`: `(s, false)`, including
///   `s = valid_from` when shadowed throughout;
/// * otherwise: `(valid_from, true)`.
///
/// When not fragmented, the version is effective at unbounded cutoff exactly
/// on `[valid_from, eto)`.
#[must_use]
pub fn effective_end_unbounded(
    valid_from: Day,
    valid_to: Day,
    shadows: &[ShadowRecord],
) -> (Day, bool) {
    let mut records = shadows.iter();
    let Some(first) = records.next() else {
        return (valid_to, false);
    };
    let (start, mut end) = (first.from, first.to);
    for r in records {
        if r.from > end {
            return (valid_from, true);
        }
        end = end.max(r.to);
    }
    if end >= valid_to {
        (start.max(valid_from), false)
    } else {
        (valid_from, true)
    }
}

/// The reference winner on `day` under `cutoff`, by brute force over the
/// resolution set: among members covering `day` whose assertion passes the
/// cutoff, the one with the greatest known `asserted_at`; if no dated member
/// qualifies, the single qualifying undated member (only possible under an
/// unbounded cutoff). The winner may be void.
///
/// Returns `None` when nothing qualifies, or when the set violates K9 on
/// `day` (a tie on the greatest day, or several undated members).
#[must_use]
pub fn brute_force_winner(
    members: &[ResolutionMember],
    day: Day,
    cutoff: Option<Day>,
) -> Option<VersionId> {
    let mut best: Option<(Day, VersionId)> = None;
    let mut tie = false;
    let mut sole_undated_qualifier: Option<Option<VersionId>> = None;
    for m in members
        .iter()
        .filter(|m| m.covers(day) && m.asserted_at.passes_cutoff(cutoff))
    {
        match m.asserted_at.as_day() {
            None => {
                sole_undated_qualifier = Some(match sole_undated_qualifier {
                    None => Some(m.version_id),
                    Some(_) => None,
                });
            }
            Some(a) => match best {
                Some((b, _)) if a < b => {}
                Some((b, _)) if a == b => tie = true,
                _ => {
                    best = Some((a, m.version_id));
                    tie = false;
                }
            },
        }
    }
    match (best, sole_undated_qualifier) {
        (Some(_), _) if tie => None,
        (Some((_, id)), _) => Some(id),
        (None, Some(Some(id))) => Some(id),
        (None, _) => None,
    }
}

/// [`brute_force_winner`], but `None` when the winner is void: the version
/// of the key that is eligible-by-time on `day`, if any.
#[must_use]
pub fn brute_force_eligible_winner(
    members: &[ResolutionMember],
    day: Day,
    cutoff: Option<Day>,
) -> Option<VersionId> {
    let id = brute_force_winner(members, day, cutoff)?;
    members
        .iter()
        .find(|m| m.version_id == id)
        .filter(|m| !m.void)
        .map(|m| m.version_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{DAY_MAX, DAY_MIN};

    fn vid(n: u64) -> VersionId {
        VersionId::new(n).unwrap()
    }

    fn m(id: u64, from: Day, to: Day, a: Option<i32>) -> ResolutionMember {
        ResolutionMember {
            version_id: vid(id),
            valid_from: from,
            valid_to: to,
            asserted_at: a.map_or(Assertion::UNKNOWN, |d| Assertion::known(Day(d))),
            void: false,
        }
    }

    fn rec(from: Day, to: Day, a: i32) -> ShadowRecord {
        ShadowRecord {
            from,
            to,
            a: Day(a),
        }
    }

    fn shadows_of(set: &[ResolutionMember], i: usize) -> Vec<ShadowRecord> {
        compute_member_shadows(&set[i], set)
    }

    /// Who is effective on `day` under `cutoff`, via shadow records.
    fn shadow_winners(
        set: &[ResolutionMember],
        sh: &[Vec<ShadowRecord>],
        day: Day,
        cutoff: Option<Day>,
    ) -> Vec<VersionId> {
        set.iter()
            .zip(sh)
            .filter(|(m, s)| is_effective(m.valid_from, m.valid_to, m.asserted_at, s, day, cutoff))
            .map(|(m, _)| m.version_id)
            .collect()
    }

    #[test]
    fn motivating_case() {
        let d = |s| Day::parse_iso(s).unwrap();
        let a = |s| d(s).0;
        let set = [
            m(1, d("2020-01-01"), DAY_MAX, Some(a("2019-12-01"))),
            m(2, d("2024-01-01"), DAY_MAX, Some(a("2024-12-01"))),
        ];
        let sh = [shadows_of(&set, 0), shadows_of(&set, 1)];
        assert_eq!(sh[0], [rec(d("2024-01-01"), DAY_MAX, a("2024-12-01"))]);
        assert!(sh[1].is_empty());
        assert_eq!(shadow_winners(&set, &sh, d("2024-05-01"), None), [vid(2)]);
        assert_eq!(
            shadow_winners(&set, &sh, d("2024-05-01"), Some(d("2024-05-01"))),
            [vid(1)]
        );
        let o = &set[0];
        assert_eq!(
            effective_interval_around(
                o.valid_from,
                o.valid_to,
                o.asserted_at,
                &sh[0],
                d("2024-05-01"),
                Some(d("2024-05-01"))
            ),
            Some((d("2020-01-01"), DAY_MAX))
        );
        assert_eq!(
            effective_interval_around(
                o.valid_from,
                o.valid_to,
                o.asserted_at,
                &sh[0],
                d("2023-06-01"),
                None
            ),
            Some((d("2020-01-01"), d("2024-01-01")))
        );
        assert_eq!(
            effective_end_unbounded(o.valid_from, o.valid_to, &sh[0]),
            (d("2024-01-01"), false)
        );
    }

    #[test]
    fn suspension_window_resumes() {
        let mut set = vec![
            m(1, Day(0), DAY_MAX, Some(1)),
            m(2, Day(10), Day(20), Some(5)),
        ];
        set[1].void = true;
        let sh0 = shadows_of(&set, 0);
        assert_eq!(sh0, [rec(Day(10), Day(20), 5)]);
        assert_eq!(
            effective_end_unbounded(Day(0), DAY_MAX, &sh0),
            (Day(0), true)
        );
        assert_eq!(
            effective_intervals(Day(0), DAY_MAX, set[0].asserted_at, &sh0, None),
            [(Day(0), Day(10)), (Day(20), DAY_MAX)]
        );
        assert_eq!(brute_force_winner(&set, Day(15), None), Some(vid(2)));
        assert_eq!(brute_force_eligible_winner(&set, Day(15), None), None);
        assert_eq!(
            brute_force_eligible_winner(&set, Day(25), None),
            Some(vid(1))
        );
        assert_eq!(
            brute_force_eligible_winner(&set, Day(15), Some(Day(4))),
            Some(vid(1))
        );
        assert!(is_effective(
            Day(0),
            DAY_MAX,
            set[0].asserted_at,
            &sh0,
            Day(15),
            Some(Day(4))
        ));
    }

    #[test]
    fn annulment_from_start_and_reenactment() {
        let mut set = vec![
            m(1, Day(0), DAY_MAX, Some(1)),
            m(2, Day(0), DAY_MAX, Some(10)),
            m(3, Day(30), DAY_MAX, Some(20)),
        ];
        set[1].void = true;
        let sh: Vec<_> = (0..3).map(|i| shadows_of(&set, i)).collect();
        assert_eq!(sh[0], [rec(Day(0), DAY_MAX, 10)]);
        assert_eq!(sh[1], [rec(Day(30), DAY_MAX, 20)]);
        assert!(sh[2].is_empty());
        assert_eq!(
            effective_end_unbounded(Day(0), DAY_MAX, &sh[0]),
            (Day(0), false)
        );
        assert_eq!(
            effective_end_unbounded(Day(0), DAY_MAX, &sh[1]),
            (Day(30), false)
        );
        assert_eq!(
            brute_force_eligible_winner(&set, Day(5), Some(Day(5))),
            Some(vid(1))
        );
        assert_eq!(brute_force_eligible_winner(&set, Day(5), None), None);
        assert_eq!(
            brute_force_eligible_winner(&set, Day(35), None),
            Some(vid(3))
        );
        assert_eq!(
            brute_force_eligible_winner(&set, Day(35), Some(Day(15))),
            None
        );
    }

    #[test]
    fn retroactive_amendments_merge_into_suffix() {
        let set = [
            m(1, Day(0), DAY_MAX, Some(1)),
            m(2, Day(10), Day(20), Some(3)),
            m(3, Day(20), DAY_MAX, Some(2)),
        ];
        let sh0 = shadows_of(&set, 0);
        assert_eq!(sh0, [rec(Day(10), Day(20), 3), rec(Day(20), DAY_MAX, 2)]);
        assert_eq!(
            effective_end_unbounded(Day(0), DAY_MAX, &sh0),
            (Day(10), false)
        );
        assert_eq!(
            effective_intervals(Day(0), DAY_MAX, set[0].asserted_at, &sh0, Some(Day(2))),
            [(Day(0), Day(20))]
        );
        assert!(shadows_of(&set, 2).is_empty());
    }

    #[test]
    fn min_a_over_overlapping_later_members() {
        let set = [
            m(1, Day(0), Day(100), Some(1)),
            m(2, Day(10), Day(50), Some(9)),
            m(3, Day(30), Day(70), Some(4)),
            m(4, Day(60), Day(80), Some(4 + 1)),
        ];
        assert_eq!(
            shadows_of(&set, 0),
            [
                rec(Day(10), Day(30), 9),
                rec(Day(30), Day(70), 4),
                rec(Day(70), Day(80), 5)
            ]
        );
        assert_eq!(
            shadows_of(&set, 2),
            [rec(Day(30), Day(50), 9), rec(Day(60), Day(70), 5)]
        );
        let (e, frag) = effective_end_unbounded(Day(30), Day(70), &shadows_of(&set, 2));
        assert_eq!((e, frag), (Day(30), true));
    }

    #[test]
    fn undated_and_degenerate() {
        let set = [m(1, Day(0), Day(10), None), m(2, Day(10), DAY_MAX, Some(5))];
        assert!(shadows_of(&set, 0).is_empty());
        assert!(shadows_of(&set, 1).is_empty());
        assert_eq!(brute_force_winner(&set, Day(3), None), Some(vid(1)));
        assert_eq!(brute_force_winner(&set, Day(3), Some(DAY_MAX)), None);
        assert_eq!(
            brute_force_winner(&set, Day(12), Some(Day(5))),
            Some(vid(2))
        );
        assert_eq!(brute_force_winner(&set, Day(12), Some(Day(4))), None);
        let tie = [
            m(1, Day(0), Day(10), Some(1)),
            m(2, Day(5), Day(15), Some(1)),
        ];
        assert_eq!(brute_force_winner(&tie, Day(7), None), None);
        let und = [m(1, Day(0), Day(10), None), m(2, Day(5), Day(15), None)];
        assert_eq!(brute_force_winner(&und, Day(7), None), None);
        let bad = m(1, Day(5), Day(5), Some(1));
        assert!(compute_member_shadows(&bad, &[m(2, Day(0), Day(10), Some(2))]).is_empty());
        assert!(effective_intervals(Day(5), Day(5), Assertion::UNKNOWN, &[], None).is_empty());
        assert_eq!(
            effective_end_unbounded(Day(0), Day(9), &[]),
            (Day(9), false)
        );
        let set = [
            m(1, DAY_MIN, DAY_MAX, Some(1)),
            m(2, DAY_MIN, Day(0), Some(2)),
        ];
        let sh = shadows_of(&set, 0);
        assert_eq!(sh, [rec(DAY_MIN, Day(0), 2)]);
        assert!(is_superseded(&sh, DAY_MIN, None));
        assert!(!is_superseded(&sh, Day(0), None));
        assert!(!is_superseded(&sh, DAY_MIN, Some(Day(1))));
        assert_eq!(
            effective_end_unbounded(DAY_MIN, DAY_MAX, &sh),
            (DAY_MIN, true)
        );
        let c = compute_shadows(&set);
        assert_eq!(c, vec![(vid(1), sh), (vid(2), Vec::new())]);
    }

    struct XorShift(u64);

    impl XorShift {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        fn day(&mut self, lo: i32, hi: i32) -> i32 {
            let span = u64::try_from(i64::from(hi) - i64::from(lo) + 1).unwrap();
            lo + i32::try_from(self.below(span)).unwrap()
        }
    }

    const SPAN: i32 = 40;

    fn overlaps(a: &ResolutionMember, b: &ResolutionMember) -> bool {
        a.valid_from < b.valid_to && b.valid_from < a.valid_to
    }

    /// A K9-valid resolution set over a small day range.
    fn random_set(rng: &mut XorShift) -> Vec<ResolutionMember> {
        let n = 1 + usize::try_from(rng.below(9)).unwrap();
        let mut days: Vec<i32> = (0..SPAN).collect();
        for i in (1..days.len()).rev() {
            let j = usize::try_from(rng.below(u64::try_from(i + 1).unwrap())).unwrap();
            days.swap(i, j);
        }
        let mut set: Vec<ResolutionMember> = Vec::new();
        let mut next_id = 1u64;
        for &ad in days.iter().take(n) {
            let from = if rng.below(6) == 0 {
                DAY_MIN
            } else {
                Day(rng.day(0, SPAN - 1))
            };
            let to = if rng.below(3) == 0 {
                DAY_MAX
            } else {
                let lo = if from == DAY_MIN { 0 } else { from.0 + 1 };
                Day(rng.day(lo, SPAN))
            };
            let undated = rng.below(7) == 0;
            let mut cand = ResolutionMember {
                version_id: vid(next_id),
                valid_from: from,
                valid_to: to,
                asserted_at: if undated {
                    Assertion::UNKNOWN
                } else {
                    Assertion::known(Day(ad))
                },
                void: rng.below(4) == 0,
            };
            if undated && set.iter().any(|o| overlaps(o, &cand)) {
                cand.asserted_at = Assertion::known(Day(ad));
            }
            if set
                .iter()
                .any(|o| o.asserted_at.is_unknown() && overlaps(o, &cand))
            {
                continue;
            }
            set.push(cand);
            next_id += 1;
        }
        set
    }

    fn sample_days() -> Vec<Day> {
        let mut v = vec![DAY_MIN, Day(i32::MAX - 1)];
        v.extend((-1..=SPAN + 1).map(Day));
        v
    }

    fn sample_cutoffs() -> Vec<Option<Day>> {
        let mut v = vec![None, Some(DAY_MIN), Some(Day(i32::MAX - 1))];
        v.extend((-1..=SPAN).map(|d| Some(Day(d))));
        v
    }

    fn check_canonical(m: &ResolutionMember, sh: &[ShadowRecord]) {
        for r in sh {
            assert!(r.from < r.to, "{m:?} {sh:?}");
            assert!(m.valid_from <= r.from && r.to <= m.valid_to, "{m:?} {sh:?}");
            assert!(Assertion::known(r.a) > m.asserted_at && m.asserted_at.is_known());
        }
        for w in sh.windows(2) {
            assert!(w[0].to <= w[1].from, "disjoint & sorted {sh:?}");
            assert!(!(w[0].to == w[1].from && w[0].a == w[1].a), "merged {sh:?}");
        }
    }

    #[test]
    fn random_sets_agree_with_brute_force() {
        let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
        let days = sample_days();
        let cutoffs = sample_cutoffs();
        for _ in 0..600 {
            let set = random_set(&mut rng);
            let sh: Vec<Vec<ShadowRecord>> = compute_shadows(&set)
                .into_iter()
                .zip(&set)
                .map(|((id, s), m)| {
                    assert_eq!(id, m.version_id);
                    check_canonical(m, &s);
                    s
                })
                .collect();
            let mut rev = set.clone();
            rev.reverse();
            for (i, m) in set.iter().enumerate() {
                assert_eq!(compute_member_shadows(m, &rev), sh[i]);
            }
            for &c in &cutoffs {
                for &d in &days {
                    let winners = shadow_winners(&set, &sh, d, c);
                    assert!(winners.len() <= 1, "{set:?} {d:?} {c:?} {winners:?}");
                    assert_eq!(
                        winners.first().copied(),
                        brute_force_winner(&set, d, c),
                        "{set:?} day {d:?} cutoff {c:?}"
                    );
                    let eligible = winners
                        .first()
                        .filter(|id| set.iter().any(|m| m.version_id == **id && !m.void))
                        .copied();
                    assert_eq!(eligible, brute_force_eligible_winner(&set, d, c));
                }
                for (m, s) in set.iter().zip(&sh) {
                    let iv = effective_intervals(m.valid_from, m.valid_to, m.asserted_at, s, c);
                    for w in iv.windows(2) {
                        assert!(w[0].1 < w[1].0, "non-adjacent {iv:?}");
                    }
                    for &d in &days {
                        let eff = is_effective(m.valid_from, m.valid_to, m.asserted_at, s, d, c);
                        let in_iv = iv.iter().any(|&(f, t)| f <= d && d < t);
                        assert_eq!(eff, in_iv, "{m:?} {s:?} {d:?} {c:?} {iv:?}");
                        let around = effective_interval_around(
                            m.valid_from,
                            m.valid_to,
                            m.asserted_at,
                            s,
                            d,
                            c,
                        );
                        assert_eq!(around.is_some(), eff);
                        if let Some((f, t)) = around {
                            assert!(f <= d && d < t);
                            assert!(iv.contains(&(f, t)));
                        }
                    }
                }
            }
            for (m, s) in set.iter().zip(&sh) {
                let (eto, frag) = effective_end_unbounded(m.valid_from, m.valid_to, s);
                assert!(m.valid_from <= eto && eto <= m.valid_to);
                for &d in &days {
                    let exact = is_effective(m.valid_from, m.valid_to, m.asserted_at, s, d, None);
                    let fast = if frag {
                        m.valid_from <= d && d < m.valid_to && !s.iter().any(|r| r.contains(d))
                    } else {
                        m.valid_from <= d && d < eto
                    };
                    assert_eq!(fast, exact, "{m:?} {s:?} eto {eto:?} frag {frag} day {d:?}");
                }
                if frag {
                    assert_eq!(eto, m.valid_from);
                }
            }
        }
    }

    /// Any set at all: overlapping equal assertion days, several undated
    /// members, empty and inverted intervals, sentinel bounds.
    fn random_wild_set(rng: &mut XorShift) -> Vec<ResolutionMember> {
        let n = usize::try_from(rng.below(12)).unwrap();
        let bound = |rng: &mut XorShift| match rng.below(10) {
            0 => DAY_MIN,
            1 => DAY_MAX,
            _ => Day(rng.day(-2, 20)),
        };
        (0..n)
            .map(|i| {
                let from = bound(rng);
                let to = bound(rng);
                let a = (rng.below(6) != 0).then(|| rng.day(0, 5));
                let mut mem = m(u64::try_from(i + 1).unwrap(), from, to, a);
                mem.void = rng.below(3) == 0;
                mem
            })
            .collect()
    }

    fn per_member(set: &[ResolutionMember]) -> Vec<(VersionId, Vec<ShadowRecord>)> {
        set.iter()
            .map(|m| (m.version_id, compute_member_shadows(m, set)))
            .collect()
    }

    #[test]
    fn compute_shadows_matches_per_member_sweep() {
        let mut rng = XorShift(0x2545_F491_4F6C_DD1D);
        for _ in 0..600 {
            let set = random_set(&mut rng);
            assert_eq!(compute_shadows(&set), per_member(&set), "{set:?}");
            let mut rev = set.clone();
            rev.reverse();
            assert_eq!(compute_shadows(&rev), per_member(&rev), "{rev:?}");
        }
        for _ in 0..5000 {
            let set = random_wild_set(&mut rng);
            let got = compute_shadows(&set);
            assert_eq!(got, per_member(&set), "{set:?}");
            for (m, (_, s)) in set.iter().zip(&got) {
                if m.valid_from < m.valid_to {
                    check_canonical(m, s);
                } else {
                    assert!(s.is_empty());
                }
            }
            let mut rev = set.clone();
            rev.reverse();
            assert_eq!(compute_shadows(&rev), per_member(&rev), "{rev:?}");
        }
    }

    /// The original `Vec`-building definition of `effective_end_unbounded`.
    fn effective_end_unbounded_reference(
        valid_from: Day,
        valid_to: Day,
        shadows: &[ShadowRecord],
    ) -> (Day, bool) {
        let mut union: Vec<(Day, Day)> = Vec::new();
        for r in shadows {
            match union.last_mut() {
                Some(last) if r.from <= last.1 => last.1 = last.1.max(r.to),
                _ => union.push((r.from, r.to)),
            }
        }
        match union.as_slice() {
            [] => (valid_to, false),
            [(s, e)] if *e >= valid_to => ((*s).max(valid_from), false),
            _ => (valid_from, true),
        }
    }

    #[test]
    fn effective_end_unbounded_matches_reference() {
        let mut rng = XorShift(0x1234_5678_9abc_def1);
        for _ in 0..5000 {
            let n = rng.below(5);
            let mut recs: Vec<ShadowRecord> = (0..n)
                .map(|_| {
                    let f = rng.day(0, 40);
                    rec(Day(f), Day(f + rng.day(1, 15)), rng.day(0, 9))
                })
                .collect();
            if rng.below(2) == 0 {
                recs.sort();
            }
            let (vf, vt) = (Day(rng.day(-5, 20)), Day(rng.day(20, 60)));
            assert_eq!(
                effective_end_unbounded(vf, vt, &recs),
                effective_end_unbounded_reference(vf, vt, &recs),
                "{recs:?}"
            );
        }
    }

    #[test]
    fn compute_shadows_edge_cases() {
        let cases: Vec<Vec<ResolutionMember>> = vec![
            vec![],
            vec![m(1, Day(0), Day(10), Some(1))],
            vec![
                m(1, Day(0), Day(10), Some(3)),
                m(2, Day(5), Day(15), Some(3)),
                m(3, Day(0), Day(20), Some(1)),
            ],
            vec![
                m(1, DAY_MIN, DAY_MAX, Some(1)),
                m(2, DAY_MIN, Day(0), Some(4)),
                m(3, Day(0), DAY_MAX, Some(4)),
                m(4, Day(-5), Day(5), Some(2)),
            ],
            vec![
                m(1, DAY_MIN, DAY_MAX, Some(9)),
                m(2, DAY_MIN, DAY_MAX, Some(1)),
                m(3, Day(3), Day(3), Some(0)),
                m(4, Day(9), Day(2), Some(0)),
                m(5, Day(0), Day(5), None),
                m(6, Day(1), Day(4), Some(0)),
            ],
        ];
        for set in cases {
            assert_eq!(compute_shadows(&set), per_member(&set), "{set:?}");
        }
        let set = [
            m(1, DAY_MIN, DAY_MAX, Some(1)),
            m(2, DAY_MIN, Day(0), Some(4)),
            m(3, Day(0), DAY_MAX, Some(4)),
        ];
        assert_eq!(compute_shadows(&set)[0].1, [rec(DAY_MIN, DAY_MAX, 4)]);
    }

    #[test]
    fn large_resolution_set_is_tractable() {
        let n = MAX_RESOLUTION_SET_SIZE;
        let set: Vec<ResolutionMember> = (0..n)
            .map(|i| {
                let i32_i = i32::try_from(i).unwrap();
                m(
                    u64::try_from(i + 1).unwrap(),
                    Day(i32_i),
                    DAY_MAX,
                    Some(i32_i),
                )
            })
            .collect();
        let start = std::time::Instant::now();
        let sh = compute_shadows(&set);
        let elapsed = start.elapsed();
        assert!(elapsed.as_secs_f64() < 1.0, "took {elapsed:?}");
        for (i, (_, s)) in sh.iter().enumerate() {
            let (eto, frag) = effective_end_unbounded(set[i].valid_from, DAY_MAX, s);
            assert!(!frag);
            let expect = if i + 1 < n {
                Day(i32::try_from(i + 1).unwrap())
            } else {
                DAY_MAX
            };
            assert_eq!(eto, expect);
        }
        let nested: Vec<ResolutionMember> = (0..n)
            .map(|i| {
                let k = i32::try_from(i).unwrap();
                m(u64::try_from(i + 1).unwrap(), Day(-k), Day(k + 1), Some(k))
            })
            .collect();
        let start = std::time::Instant::now();
        let sh = compute_shadows(&nested);
        let elapsed_nested = start.elapsed();
        assert!(
            elapsed_nested.as_secs_f64() < 1.0,
            "took {elapsed_nested:?}"
        );
        assert!(sh.iter().all(|(_, s)| s.len() <= 1));
    }
}
