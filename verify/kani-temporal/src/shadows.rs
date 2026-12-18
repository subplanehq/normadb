//! Shadow record harnesses: the batch sweep equals the per-member sweep, and
//! the per-member sweep is canonical and pointwise correct.

use normadb_types::{compute_member_shadows, compute_shadows, ResolutionMember};

use crate::arb;
use crate::spec;

fn batch_equals_per_member(set: &[ResolutionMember]) {
    let batch = compute_shadows(set);
    assert_eq!(batch.len(), set.len());
    for (m, (id, records)) in set.iter().zip(&batch) {
        assert_eq!(*id, m.version_id);
        assert!(*records == compute_member_shadows(m, set));
    }
}

#[kani::proof]
#[kani::unwind(8)]
fn compute_shadows_equals_per_member_2() {
    let (set, n) = arb::members::<2>(0, true);
    batch_equals_per_member(&set[..n]);
}

fn member_shadows_canonical_pointwise(set: &[ResolutionMember]) {
    let Some(target) = set.first() else {
        return;
    };
    let records = compute_member_shadows(target, set);
    assert!(spec::canonical(target, &records));
    let day = arb::any_day();
    assert_eq!(spec::record_at(&records, day), spec::pointwise_shadow(target, set, day));
}

#[kani::proof]
#[kani::unwind(6)]
fn member_shadows_canonical_pointwise_2() {
    let (set, n) = arb::members::<2>(1, true);
    member_shadows_canonical_pointwise(&set[..n]);
}
