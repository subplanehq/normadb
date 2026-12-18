use normadb_kani_temporal::spec;
use normadb_types::{
    brute_force_eligible_winner, brute_force_winner, compute_member_shadows, compute_shadows,
    is_effective, Assertion, Day, ResolutionMember, VersionId, DAY_MAX, DAY_MIN,
};

const BOUNDS: [Day; 5] = [DAY_MIN, Day(0), Day(1), Day(2), DAY_MAX];
const ASSERTIONS: [i32; 4] = [i32::MIN, 0, 1, 2];

fn member(i: usize, from: Day, to: Day, a: i32, void: bool) -> ResolutionMember {
    ResolutionMember {
        version_id: VersionId::new(u64::try_from(i).unwrap_or(0) + 1).unwrap_or(VersionId::MAX),
        valid_from: from,
        valid_to: to,
        asserted_at: Assertion::from_raw(a),
        void,
    }
}

fn all_members(i: usize) -> Vec<ResolutionMember> {
    let mut out = Vec::new();
    for &from in &BOUNDS {
        for &to in &BOUNDS {
            for &a in &ASSERTIONS {
                out.push(member(i, from, to, a, i % 2 == 1));
            }
        }
    }
    out
}

fn all_sets(n: usize) -> Vec<Vec<ResolutionMember>> {
    let mut sets = vec![Vec::new()];
    for i in 0..n {
        let choices = all_members(i);
        let mut next = Vec::with_capacity(sets.len() * choices.len());
        for s in &sets {
            for m in &choices {
                let mut t = s.clone();
                t.push(*m);
                next.push(t);
            }
        }
        sets = next;
    }
    sets
}

fn days() -> Vec<Day> {
    vec![DAY_MIN, Day(-1), Day(0), Day(1), Day(2), Day(3), Day(i32::MAX - 1)]
}

fn cutoffs() -> Vec<Option<Day>> {
    let mut v: Vec<Option<Day>> = days().into_iter().map(Some).collect();
    v.push(Some(DAY_MAX));
    v.push(None);
    v
}

#[test]
fn shadows_match_the_pointwise_spec_exhaustively() {
    for n in 1..=3 {
        for set in all_sets(n) {
            let batch = compute_shadows(&set);
            for (m, (_, records)) in set.iter().zip(&batch) {
                assert_eq!(*records, compute_member_shadows(m, &set), "{set:?}");
                assert!(spec::canonical(m, records), "{m:?} {records:?}");
                for d in days() {
                    assert_eq!(
                        spec::record_at(records, d),
                        spec::pointwise_shadow(m, &set, d),
                        "{set:?} {m:?} {d:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn pointwise_visibility_matches_brute_force_exhaustively() {
    for n in 1..=3 {
        for set in all_sets(n) {
            if !spec::k9_overlapping_distinct(&set) {
                continue;
            }
            let batch = compute_shadows(&set);
            for c in cutoffs() {
                for d in days() {
                    let mut winners = Vec::new();
                    for (m, (_, records)) in set.iter().zip(&batch) {
                        let fast = is_effective(m.valid_from, m.valid_to, m.asserted_at, records, d, c);
                        assert_eq!(fast, spec::pointwise_effective(m, &set, d, c), "{set:?} {d:?} {c:?}");
                        if fast {
                            winners.push(m.version_id);
                        }
                    }
                    assert!(winners.len() <= 1, "{set:?} {d:?} {c:?}");
                    assert_eq!(winners.first().copied(), brute_force_winner(&set, d, c), "{set:?} {d:?} {c:?}");
                    let eligible = winners
                        .first()
                        .filter(|id| set.iter().any(|m| m.version_id == **id && !m.void))
                        .copied();
                    assert_eq!(eligible, brute_force_eligible_winner(&set, d, c));
                }
            }
        }
    }
}
