//! The graph priority order (spec 05 §5) shared by sidecar and query.

mod common;

use std::cmp::Ordering;

use common::{edit, LEGAL, MINIMAL};
use normadb_pack::model::GraphPriorityComponent;
use normadb_pack::{DomainPack, GraphPriorityInput};
use normadb_types::{Assertion, Day, Lifecycle};

fn entry(kind_id: u16) -> GraphPriorityInput {
    GraphPriorityInput {
        kind_id,
        lifecycle: Lifecycle::Verified,
        tier_rank: 10,
        severity: 0,
        authority: 50,
        valid_from: Day(0),
        asserted_at: Assertion::UNKNOWN,
    }
}

fn check_key_agrees(p: &DomainPack, entries: &[GraphPriorityInput]) {
    for a in entries {
        for b in entries {
            assert_eq!(
                p.compare_graph_priority(a, b),
                p.graph_priority_key(a).cmp(&p.graph_priority_key(b)),
                "{a:?} vs {b:?}"
            );
        }
    }
}

#[test]
fn legal_priority_order() {
    let p = DomainPack::parse(LEGAL).unwrap();
    let cites = entry(16);
    let overrules = entry(12);

    let proposed_neg = GraphPriorityInput {
        lifecycle: Lifecycle::Proposed,
        ..overrules
    };
    assert_eq!(
        p.compare_graph_priority(&cites, &proposed_neg),
        Ordering::Less
    );
    assert_eq!(p.compare_graph_priority(&overrules, &cites), Ordering::Less);

    let sev_hi = GraphPriorityInput {
        severity: 255,
        ..overrules
    };
    let sev_lo = GraphPriorityInput {
        severity: 120,
        kind_id: 13,
        ..overrules
    };
    assert_eq!(p.compare_graph_priority(&sev_hi, &sev_lo), Ordering::Less);

    let auth_hi = GraphPriorityInput {
        authority: 100,
        ..cites
    };
    assert_eq!(p.compare_graph_priority(&auth_hi, &cites), Ordering::Less);

    let later = GraphPriorityInput {
        valid_from: Day(100),
        ..cites
    };
    let earlier = GraphPriorityInput {
        valid_from: Day(-100),
        ..cites
    };
    assert_eq!(p.compare_graph_priority(&later, &earlier), Ordering::Less);

    let other_kind = GraphPriorityInput {
        kind_id: 1,
        tier_rank: 30,
        ..cites
    };
    assert_eq!(
        p.compare_graph_priority(&other_kind, &cites),
        Ordering::Equal
    );
    assert_eq!(
        p.compare_graph_entries(&other_kind, 5, &cites, 3),
        Ordering::Greater
    );

    let mut v = vec![cites, proposed_neg, sev_lo, sev_hi, auth_hi, later, earlier];
    check_key_agrees(&p, &v);
    v.sort_by(|a, b| p.compare_graph_priority(a, b));
    assert_eq!(v[0], sev_hi);
    assert_eq!(v[1], sev_lo);
    assert_eq!(*v.last().unwrap(), proposed_neg);
}

#[test]
fn every_component() {
    let tuple = "priority = [\"tier_desc\", \"kind\", \"valid_from_asc\"]";
    let text = edit(
        MINIMAL,
        "priority = [\"verified_first\", \"negative_first\", \"severity_desc\", \"authority_desc\", \"valid_from_desc\"]",
        tuple,
    );
    let p = DomainPack::parse(&text).unwrap();
    let base = entry(2);
    let hi_tier = GraphPriorityInput {
        tier_rank: 30,
        kind_id: 3,
        ..base
    };
    assert_eq!(p.compare_graph_priority(&hi_tier, &base), Ordering::Less);
    let k1 = GraphPriorityInput { kind_id: 1, ..base };
    assert_eq!(p.compare_graph_priority(&k1, &base), Ordering::Less);
    let early = GraphPriorityInput {
        valid_from: Day(i32::MIN),
        ..base
    };
    let late = GraphPriorityInput {
        valid_from: Day(i32::MAX),
        ..base
    };
    assert_eq!(p.compare_graph_priority(&early, &late), Ordering::Less);
    check_key_agrees(&p, &[base, hi_tier, k1, early, late]);
}

#[test]
fn empty_tuple_falls_back_to_edge_ord() {
    let text = edit(
        MINIMAL,
        "priority = [\"verified_first\", \"negative_first\", \"severity_desc\", \"authority_desc\", \"valid_from_desc\"]",
        "priority = []",
    );
    let p = DomainPack::parse(&text).unwrap();
    let a = entry(1);
    let b = GraphPriorityInput {
        severity: 9,
        ..entry(3)
    };
    assert_eq!(p.compare_graph_priority(&a, &b), Ordering::Equal);
    assert_eq!(p.compare_graph_entries(&a, 1, &b, 2), Ordering::Less);
}

#[test]
fn asserted_at_components_sort_unknown_last() {
    let base = entry(2);
    let early = GraphPriorityInput {
        asserted_at: Assertion::known(Day(-50)),
        ..base
    };
    let late = GraphPriorityInput {
        asserted_at: Assertion::known(Day(50)),
        ..base
    };
    let extreme_lo = GraphPriorityInput {
        asserted_at: Assertion::known(Day(i32::MIN + 1)),
        ..base
    };
    let extreme_hi = GraphPriorityInput {
        asserted_at: Assertion::known(Day(i32::MAX - 1)),
        ..base
    };
    let unknown = base;
    let all = [early, late, extreme_lo, extreme_hi, unknown];

    let desc = edit(
        MINIMAL,
        "priority = [\"verified_first\", \"negative_first\", \"severity_desc\", \"authority_desc\", \"valid_from_desc\"]",
        "priority = [\"asserted_at_desc\"]",
    );
    let p = DomainPack::parse(&desc).unwrap();
    assert_eq!(
        p.definition().graph.priority,
        &[GraphPriorityComponent::AssertedAtDesc]
    );
    let mut v = all.to_vec();
    v.sort_by(|a, b| p.compare_graph_priority(a, b));
    assert_eq!(v, vec![extreme_hi, late, early, extreme_lo, unknown]);
    check_key_agrees(&p, &all);

    let asc = edit(
        MINIMAL,
        "priority = [\"verified_first\", \"negative_first\", \"severity_desc\", \"authority_desc\", \"valid_from_desc\"]",
        "priority = [\"asserted_at_asc\"]",
    );
    let p = DomainPack::parse(&asc).unwrap();
    assert_eq!(
        p.definition().graph.priority,
        &[GraphPriorityComponent::AssertedAtAsc]
    );
    let mut v = all.to_vec();
    v.sort_by(|a, b| p.compare_graph_priority(a, b));
    assert_eq!(v, vec![extreme_lo, early, late, extreme_hi, unknown]);
    check_key_agrees(&p, &all);

    for a in &all {
        for b in &all {
            assert_eq!(
                p.compare_graph_priority(a, b),
                a.asserted_at.cmp_asc_nulls_last(b.asserted_at)
            );
        }
    }

    assert_eq!(p.compare_graph_priority(&unknown, &base), Ordering::Equal);
    assert_eq!(
        p.compare_graph_entries(&unknown, 1, &base, 2),
        Ordering::Less
    );
}
