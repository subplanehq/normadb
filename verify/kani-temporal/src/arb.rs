//! Symbolic inputs for the harnesses.

use normadb_types::{Assertion, Day, ResolutionMember, ShadowRecord, VersionId};

/// Inclusive lower end of the bounded day range.
pub const LO: i32 = 0;
/// Inclusive upper end of the bounded day range.
pub const HI: i32 = 7;

/// Any `i32` day, sentinels included.
pub fn any_day() -> Day {
    Day(kani::any())
}

/// A day in `LO..=HI`, or one of the two sentinels.
pub fn bounded_bound() -> Day {
    let raw: i32 = kani::any();
    kani::assume(raw == i32::MIN || raw == i32::MAX || (LO..=HI).contains(&raw));
    Day(raw)
}

/// Unknown, or a known day in `LO..=HI`.
pub fn bounded_assertion() -> Assertion {
    let raw: i32 = kani::any();
    kani::assume(raw == i32::MIN || (LO..=HI).contains(&raw));
    Assertion::from_raw(raw)
}

/// Unknown, a day in `LO..=HI`, or the invalid raw value `i32::MAX`.
pub fn wild_assertion() -> Assertion {
    let raw: i32 = kani::any();
    kani::assume(raw == i32::MIN || raw == i32::MAX || (LO..=HI).contains(&raw));
    Assertion::from_raw(raw)
}

/// An unbounded cutoff, or any `i32` day.
pub fn any_cutoff() -> Option<Day> {
    if kani::any() {
        None
    } else {
        Some(any_day())
    }
}

fn id(i: usize) -> VersionId {
    VersionId::new(u64::try_from(i).unwrap_or(0) + 1).unwrap_or(VersionId::MAX)
}

fn member(i: usize, wild: bool) -> ResolutionMember {
    ResolutionMember {
        version_id: id(i),
        valid_from: bounded_bound(),
        valid_to: bounded_bound(),
        asserted_at: if wild {
            wild_assertion()
        } else {
            bounded_assertion()
        },
        void: kani::any(),
    }
}

/// `N` symbolic members and a length `n`, `min ≤ n ≤ N`; the set is
/// `&members[..n]`. When `wild` an assertion may be the invalid raw
/// `i32::MAX`.
pub fn members<const N: usize>(min: usize, wild: bool) -> ([ResolutionMember; N], usize) {
    let n: usize = kani::any();
    kani::assume(min <= n && n <= N);
    (std::array::from_fn(|i| member(i, wild)), n)
}

/// `N` symbolic records and a length `n ≤ N`: `&records[..n]` is sorted by
/// `from`, pairwise disjoint and non-empty, with arbitrary `i32` endpoints
/// and `a`.
pub fn sorted_records<const N: usize>() -> ([ShadowRecord; N], usize) {
    let n: usize = kani::any();
    kani::assume(n <= N);
    let records: [ShadowRecord; N] = std::array::from_fn(|_| ShadowRecord {
        from: any_day(),
        to: any_day(),
        a: any_day(),
    });
    kani::assume(crate::spec::sorted_disjoint(&records[..n]));
    (records, n)
}
