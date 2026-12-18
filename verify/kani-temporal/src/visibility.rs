//! Visibility harnesses: `is_effective` against the brute-force winner, and
//! the interval helpers against pointwise effectiveness.

use normadb_types::{
    brute_force_eligible_winner, brute_force_winner, compute_shadows, effective_end_unbounded,
    effective_interval_around, effective_intervals, is_effective, is_superseded, Assertion, Day,
    ResolutionMember, ShadowRecord, VersionId,
};

use crate::arb;
use crate::spec;

fn agrees_with_brute_force(set: &[ResolutionMember]) {
    let shadows = compute_shadows(set);
    let day = arb::any_day();
    let cutoff = arb::any_cutoff();
    let mut winner: Option<VersionId> = None;
    let mut count = 0usize;
    for (m, (_, s)) in set.iter().zip(&shadows) {
        if is_effective(m.valid_from, m.valid_to, m.asserted_at, s, day, cutoff) {
            count += 1;
            winner = Some(m.version_id);
        }
    }
    assert!(count <= 1);
    assert_eq!(winner, brute_force_winner(set, day, cutoff));
    let eligible = winner.filter(|id| set.iter().any(|m| m.version_id == *id && !m.void));
    assert_eq!(eligible, brute_force_eligible_winner(set, day, cutoff));
}

fn pointwise_agrees_with_brute_force(set: &[ResolutionMember]) {
    let day = arb::any_day();
    let cutoff = arb::any_cutoff();
    let mut winner: Option<VersionId> = None;
    let mut count = 0usize;
    for m in set {
        if spec::pointwise_effective(m, set, day, cutoff) {
            count += 1;
            winner = Some(m.version_id);
        }
    }
    assert!(count <= 1);
    assert_eq!(winner, brute_force_winner(set, day, cutoff));
    let eligible = winner.filter(|id| set.iter().any(|m| m.version_id == *id && !m.void));
    assert_eq!(eligible, brute_force_eligible_winner(set, day, cutoff));
}

#[kani::proof]
#[kani::unwind(6)]
fn pointwise_matches_brute_force_4() {
    let (set, n) = arb::members::<4>(1, false);
    let set = &set[..n];
    kani::assume(spec::k9_as_random_set(set));
    pointwise_agrees_with_brute_force(set);
}

#[kani::proof]
#[kani::unwind(6)]
fn pointwise_matches_brute_force_k9_doc_4() {
    let (set, n) = arb::members::<4>(1, false);
    let set = &set[..n];
    kani::assume(spec::k9_overlapping_distinct(set));
    pointwise_agrees_with_brute_force(set);
}

#[kani::proof]
#[kani::unwind(8)]
fn effective_matches_brute_force_2() {
    let (set, n) = arb::members::<2>(1, false);
    let set = &set[..n];
    kani::assume(spec::k9_as_random_set(set));
    agrees_with_brute_force(set);
}

#[kani::proof]
#[kani::unwind(5)]
fn is_superseded_matches_linear_scan() {
    let (all, n) = arb::sorted_records::<4>();
    let records = &all[..n];
    let day = arb::any_day();
    let cutoff = arb::any_cutoff();
    assert_eq!(
        is_superseded(records, day, cutoff),
        spec::superseded_linear(records, day, cutoff)
    );
}

struct IntervalCase<'r> {
    records: &'r [ShadowRecord],
    vf: Day,
    vt: Day,
    asserted_at: Assertion,
    cutoff: Option<Day>,
}

impl IntervalCase<'_> {
    fn effective(&self, day: Day) -> bool {
        spec::effective_spec(self.vf, self.vt, self.asserted_at, self.records, day, self.cutoff)
    }

    fn intervals(&self) -> Vec<(Day, Day)> {
        effective_intervals(self.vf, self.vt, self.asserted_at, self.records, self.cutoff)
    }
}

fn interval_case(records: &[ShadowRecord]) -> IntervalCase<'_> {
    IntervalCase {
        records,
        vf: arb::any_day(),
        vt: arb::any_day(),
        asserted_at: Assertion::from_raw(kani::any()),
        cutoff: arb::any_cutoff(),
    }
}

fn check_intervals_shape<const N: usize>() {
    let (all, n) = arb::sorted_records::<N>();
    let case = interval_case(&all[..n]);
    let iv = case.intervals();
    assert!(iv.len() <= N + 1);
    let k: usize = kani::any();
    if let Some(&(f, t)) = iv.get(k) {
        assert!(case.vf.0 <= f.0 && f.0 < t.0 && t.0 <= case.vt.0);
        if let Some(&(next, _)) = iv.get(k + 1) {
            assert!(t.0 < next.0);
        }
    }
}

fn check_intervals_pointwise<const N: usize>() {
    let (all, n) = arb::sorted_records::<N>();
    let case = interval_case(&all[..n]);
    let iv = case.intervals();
    let day = arb::any_day();
    let mut inside = false;
    for &(f, t) in &iv {
        inside |= spec::in_half_open(f, t, day);
    }
    assert_eq!(inside, case.effective(day));
}

#[kani::proof]
#[kani::unwind(3)]
fn effective_intervals_shape_1() {
    check_intervals_shape::<1>();
}

#[kani::proof]
#[kani::unwind(3)]
fn effective_intervals_pointwise_1() {
    check_intervals_pointwise::<1>();
}

#[kani::proof]
#[kani::unwind(4)]
fn is_effective_pointwise() {
    let (all, n) = arb::sorted_records::<3>();
    let case = interval_case(&all[..n]);
    let day = arb::any_day();
    assert_eq!(
        is_effective(case.vf, case.vt, case.asserted_at, case.records, day, case.cutoff),
        case.effective(day)
    );
}

fn check_interval_around<const N: usize>() {
    let (all, n) = arb::sorted_records::<N>();
    let case = interval_case(&all[..n]);
    let day = arb::any_day();
    let got = effective_interval_around(
        case.vf,
        case.vt,
        case.asserted_at,
        case.records,
        day,
        case.cutoff,
    );
    match got {
        None => assert!(!case.effective(day)),
        Some((f, t)) => {
            assert!(spec::in_half_open(f, t, day));
            let e = arb::any_day();
            if spec::in_half_open(f, t, e) {
                assert!(case.effective(e));
            }
            assert!(f.0 == i32::MIN || !case.effective(Day(f.0 - 1)));
            assert!(!case.effective(t));
        }
    }
}

#[kani::proof]
#[kani::unwind(3)]
fn effective_interval_around_is_maximal_1() {
    check_interval_around::<1>();
}

#[kani::proof]
#[kani::unwind(6)]
fn effective_end_unbounded_matches_doc() {
    let (all, n) = arb::sorted_records::<4>();
    let records = &all[..n];
    let (vf, vt) = (arb::any_day(), arb::any_day());
    kani::assume(vf.0 < vt.0);
    for r in records {
        kani::assume(vf.0 <= r.from.0 && r.to.0 <= vt.0);
    }
    let (eto, frag) = effective_end_unbounded(vf, vt, records);
    match spec::end_unbounded_spec(vt, records) {
        None => assert!(eto == vt && !frag),
        Some((true, s)) => assert!(eto == s.max(vf) && !frag),
        Some((false, _)) => assert!(eto == vf && frag),
    }
    if !frag {
        let day = arb::any_day();
        let eff = spec::effective_spec(vf, vt, Assertion::UNKNOWN, records, day, None);
        assert_eq!(eff, spec::in_half_open(vf, eto, day));
    }
}
