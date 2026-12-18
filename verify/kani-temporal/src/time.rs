//! Harnesses for the `time` primitives over the whole `i32` range.

use std::cmp::Ordering;

use normadb_types::{edge_covers, Assertion, Day, ValidInterval};

use crate::arb;
use crate::spec;

fn assertion() -> Assertion {
    Assertion::from_raw(kani::any())
}

#[kani::proof]
fn passes_cutoff_spec() {
    let a = assertion();
    let c = arb::any_day();
    let later = arb::any_day();
    assert!(a.passes_cutoff(None));
    let bounded = a.passes_cutoff(Some(c));
    assert_eq!(bounded, spec::known_raw(a).is_some_and(|d| d <= c.0));
    if bounded && c.0 <= later.0 {
        assert!(a.passes_cutoff(Some(later)));
    }
    if a.raw() == i32::MIN {
        assert!(!bounded);
    }
}

fn nulls_last_key(a: Assertion, descending: bool) -> (bool, i64) {
    let day = i64::from(a.raw());
    (a.raw() == i32::MIN, if descending { -day } else { day })
}

#[kani::proof]
fn cmp_nulls_last_spec() {
    let (x, y) = (assertion(), assertion());
    for descending in [false, true] {
        let got = if descending {
            x.cmp_desc_nulls_last(y)
        } else {
            x.cmp_asc_nulls_last(y)
        };
        let back = if descending {
            y.cmp_desc_nulls_last(x)
        } else {
            y.cmp_asc_nulls_last(x)
        };
        assert_eq!(got, nulls_last_key(x, descending).cmp(&nulls_last_key(y, descending)));
        assert_eq!(back, got.reverse());
        assert_eq!(got == Ordering::Equal, x == y);
    }
}

fn format_stub(_: std::fmt::Arguments<'_>) -> String {
    String::new()
}

fn interval(from: Day, to: Day) -> Option<ValidInterval> {
    let made = ValidInterval::new(from, to);
    let out = made.as_ref().ok().copied();
    std::mem::forget(made);
    out
}

#[kani::proof]
#[kani::stub(std::fmt::format, format_stub)]
fn valid_interval_new_spec() {
    let (from, to) = (arb::any_day(), arb::any_day());
    assert_eq!(interval(from, to).is_some(), from.0 < to.0);
}

#[kani::proof]
#[kani::stub(std::fmt::format, format_stub)]
fn valid_interval_spec() {
    let (af, at, bf, bt) = (arb::any_day(), arb::any_day(), arb::any_day(), arb::any_day());
    kani::assume(af.0 < at.0 && bf.0 < bt.0);
    let (Some(a), Some(b)) = (interval(af, at), interval(bf, bt)) else {
        kani::assume(false);
        return;
    };
    assert!(a.valid_from() == af && a.valid_to() == at);
    let day = arb::any_day();
    let in_a = spec::in_half_open(af, at, day);
    let in_b = spec::in_half_open(bf, bt, day);
    assert_eq!(a.contains(day), in_a);
    let inter = a.intersection(&b);
    assert_eq!(inter.is_some(), a.overlaps(&b));
    assert_eq!(a.overlaps(&b), b.overlaps(&a));
    if a.overlaps(&b) {
        let witness = af.max(bf);
        assert!(a.contains(witness) && b.contains(witness));
    } else {
        assert!(!(in_a && in_b));
    }
    if let Some(i) = inter {
        assert_eq!(i.contains(day), in_a && in_b);
        assert!(i.valid_from() < i.valid_to());
    }
}

#[kani::proof]
fn edge_covers_spec() {
    let (vf, vt, as_of) = (arb::any_day(), arb::any_day(), arb::any_day());
    let (asserted_at, end_asserted_at) = (assertion(), assertion());
    let cutoff = arb::any_cutoff();
    let got = edge_covers(vf, vt, asserted_at, end_asserted_at, as_of, cutoff);
    let started = vf.0 <= as_of.0;
    let asserted_by_cutoff = match cutoff {
        None => true,
        Some(c) => spec::known_raw(asserted_at).is_some_and(|d| d <= c.0),
    };
    let still_valid = as_of.0 < vt.0;
    let end_unseen = match (cutoff, spec::known_raw(end_asserted_at)) {
        (Some(c), Some(e)) => e > c.0,
        _ => false,
    };
    assert_eq!(got, started && asserted_by_cutoff && (still_valid || end_unseen));
    if cutoff.is_none() {
        assert_eq!(got, spec::in_half_open(vf, vt, as_of));
    }
    if got {
        assert!(asserted_at.passes_cutoff(cutoff));
    }
}
