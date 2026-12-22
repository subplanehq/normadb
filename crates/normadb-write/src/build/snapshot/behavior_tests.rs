use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::WithdrawalRow;
use normadb_types::{EdgeId, NodeId, SegmentId, TargetType, VersionId};

use crate::build::family::{Compact, Layered, MapFamily, MapStore};
use crate::build::layered::LayeredMap;
use crate::build::segment::SegmentData;
use crate::build::snapshot::{CompactSnapshot, DatabaseSnapshot, Snapshot};
use crate::build::view::SnapshotView;

use super::tests::{
    alias, blank, compaction_fixture, edge, eid, erasure, estate, mention, mid, mstate, nid, node,
    redirect, reference, review, rich_version, seg, tx, verified, version, vid, vstate,
};

#[test]
fn apply_segment_data_matches_the_two_phase_load() {
    let seg = |n: u64| SegmentId::new(n).unwrap();
    let a = SegmentData {
        nodes: vec![node(1, "/a", 1)],
        uri_aliases: vec![alias("/a1", 1, 1), alias("/early", 3, 1)],
        node_state: vec![redirect(2, Some(1), 1)],
        versions: vec![version(10, 1, 1)],
        version_state: vec![vstate(10, 3, "late"), vstate(10, 1, "first")],
        reviews: vec![review(7, 10, 1)],
        ..Default::default()
    };
    let b = SegmentData {
        nodes: vec![node(2, "/b", 2), node(3, "/c", 2)],
        uri_aliases: vec![alias("/b2", 2, 2), alias("/a2", 1, 2)],
        node_state: vec![redirect(1, None, 2)],
        version_state: vec![vstate(10, 2, "second"), vstate(11, 2, "orphan")],
        reviews: vec![review(3, 10, 2), review(5, 10, 9)],
        ..Default::default()
    };
    let c = SegmentData {
        nodes: vec![node(1, "/a-renamed", 3)],
        uri_aliases: vec![alias("/a1", 2, 3)],
        node_state: vec![redirect(2, None, 3)],
        versions: vec![version(11, 3, 3)],
        reviews: vec![review(4, 10, 3)],
        ..Default::default()
    };
    let segs = [(seg(1), &a), (seg(2), &b), (seg(3), &c)];
    for as_of in [None, Some(tx(2)), Some(tx(5))] {
        let want = reference(as_of, &segs);
        let mut got = DatabaseSnapshot::empty(as_of);
        for (id, d) in segs {
            got.apply_segment_data(id, d);
        }
        assert_eq!(got, want, "as_of {as_of:?}");
        assert_eq!(DatabaseSnapshot::from_segments(as_of, segs), want);
    }
    let s = DatabaseSnapshot::from_segments(Some(tx(5)), segs);
    assert_eq!(s.node(nid(1)).unwrap().aliases, ["/a", "/a2"]);
    assert_eq!(s.node(nid(2)).unwrap().aliases, ["/a1", "/b2"]);
    assert_eq!(s.node(nid(3)).unwrap().aliases, ["/early"]);
    assert_eq!(s.version_state(vid(10)).unwrap().tier, "late");
    let ids: Vec<u64> = s
        .reviews(TargetType::Version, 10)
        .iter()
        .map(|r| r.review_id.get())
        .collect();
    assert_eq!(ids, [3, 4, 7], "review 5 is above as_of");
}

fn check_remap<M: MapFamily>() {
    let [s1, s2, s3, s4, s21, out] = compaction_fixture();
    let as_of = Some(tx(5));
    let pre_segs = [
        (seg(1), &s1),
        (seg(2), &s2),
        (seg(3), &s3),
        (seg(4), &s4),
        (seg(21), &s21),
    ];
    let post_segs = [(seg(3), &s3), (seg(20), &out), (seg(21), &s21)];
    let pre = Snapshot::<M>::from_segments(as_of, pre_segs);
    let want = Snapshot::<M>::from_segments(as_of, post_segs);
    let removed: BTreeSet<SegmentId> = [seg(1), seg(2), seg(4)].into();

    let mut got = pre.clone();
    got.remap_compacted_segments(&removed, &[(seg(20), &out)]);
    assert_eq!(got, want, "a remap equals a fresh load of the new segments");
    assert!(got.delta_len() > 0, "the shared maps were not copied");
    assert_eq!(pre, Snapshot::<M>::from_segments(as_of, pre_segs));
    got.fold();
    assert_eq!(got, want);

    let versions: Vec<u64> = SnapshotView::segment_versions(&got, seg(20))
        .map(VersionId::get)
        .collect();
    assert_eq!(versions, [10, 11, 12]);
    assert!(SnapshotView::segment_versions(&got, seg(1))
        .next()
        .is_none());
    let edges: Vec<u64> = SnapshotView::segment_edges(&got, seg(20))
        .map(EdgeId::get)
        .collect();
    assert_eq!(edges, [100]);
    assert!(SnapshotView::segment_edges(&got, seg(4)).next().is_none());
    let v11 = SnapshotView::version_content(&got, vid(11)).unwrap();
    assert!(
        v11.attrs.is_empty() && v11.title.is_none(),
        "erased content is blanked"
    );
    assert!(SnapshotView::is_erased(&got, TargetType::Version, 11));
    assert!(SnapshotView::is_withdrawn(&got, "b2"));
    assert!(SnapshotView::version_withdrawn(&got, vid(12)));
    let m202 = SnapshotView::mention(&got, mid(202)).unwrap();
    assert!(m202.content.is_none(), "an erased mention's row is dropped");
    assert_eq!(m202.states.len(), 1, "its state rows stay");
    let e100 = SnapshotView::edge(&got, eid(100)).unwrap();
    let located: Vec<(u64, u64)> = e100
        .states
        .iter()
        .map(|s| (s.row.tx.get(), s.segment.get()))
        .collect();
    assert_eq!(located, [(1, 20), (4, 20), (5, 21)], "a pruned row is gone");
    let v10 = SnapshotView::version(&got, vid(10)).unwrap();
    assert_eq!(v10.segment(), Some(seg(20)));
    assert_eq!(v10.state_segment(), Some(seg(3)));
    assert_eq!(
        SnapshotView::node(&got, nid(2)).unwrap().states.len(),
        1,
        "a pruned node state is gone"
    );
    assert_eq!(SnapshotView::resolve_uri(&got, "/law/b2"), Some(nid(2)));
    assert_eq!(
        SnapshotView::reviews(&got, TargetType::Version, 10).len(),
        1,
        "reviews are kept"
    );
}

#[test]
fn remapping_a_compaction_equals_a_fresh_load() {
    check_remap::<Layered>();
    check_remap::<Compact>();
}

#[test]
fn remapping_matches_across_storages() {
    let [s1, s2, s3, s4, s21, out] = compaction_fixture();
    let as_of = Some(tx(5));
    let pre_segs = [
        (seg(1), &s1),
        (seg(2), &s2),
        (seg(3), &s3),
        (seg(4), &s4),
        (seg(21), &s21),
    ];
    let removed: BTreeSet<SegmentId> = [seg(1), seg(2), seg(4)].into();
    let mut layered = DatabaseSnapshot::from_segments(as_of, pre_segs);
    let mut compact = CompactSnapshot::from_segments(as_of, pre_segs);
    layered.remap_compacted_segments(&removed, &[(seg(20), &out)]);
    compact.remap_compacted_segments(&removed, &[(seg(20), &out)]);
    assert_eq!(compact.convert::<Layered>(), layered);
    let again = compact.clone();
    compact.remap_compacted_segments(&BTreeSet::from([seg(99)]), &[]);
    assert_eq!(
        compact, again,
        "removing an unknown segment changes nothing"
    );
}

fn check_rehome<M: MapFamily>() {
    let s1 = SegmentData {
        nodes: vec![node(1, "/law/a", 1), node(2, "/law/b", 1)],
        uri_aliases: vec![alias("/law/a-alias", 1, 1)],
        node_state: vec![
            redirect(9, None, 1),
            redirect(8, None, 1),
            redirect(3, None, 1),
        ],
        versions: vec![rich_version(10, 1, 1), rich_version(11, 2, 1)],
        version_state: vec![verified(10, 1, "first"), verified(11, 1, "first")],
        mentions: vec![mention(200, 10, 1), mention(201, 11, 1)],
        mention_state: vec![mstate(200, 2, 1), mstate(201, 1, 1)],
        ..Default::default()
    };
    let s2 = SegmentData {
        node_state: vec![redirect(9, None, 2), redirect(8, None, 2)],
        version_state: vec![verified(11, 2, "second"), verified(30, 2, "stray")],
        edges: vec![edge(100, 1, 2, 2), edge(101, 2, 1, 2)],
        edge_state: vec![estate(100, 2), estate(101, 2)],
        ..Default::default()
    };
    let kept = SegmentData {
        nodes: vec![node(3, "/law/c", 3)],
        versions: vec![version(12, 1, 3), version(30, 3, 3)],
        version_state: vec![verified(12, 3, "first"), verified(30, 3, "kept")],
        edge_state: vec![estate(101, 3)],
        ..Default::default()
    };
    let late = SegmentData {
        node_state: vec![redirect(9, None, 5)],
        version_state: vec![verified(10, 5, "late")],
        erasures: vec![
            erasure(TargetType::Node, 1, 5),
            erasure(TargetType::Mention, 200, 5),
            erasure(TargetType::Mention, 201, 4),
        ],
        withdrawals: vec![WithdrawalRow {
            batch_id: "b1".into(),
            tx: tx(5),
            principal: "p".into(),
            reason: "r".into(),
            purge: true,
        }],
        ..Default::default()
    };
    let out1 = SegmentData {
        node_state: vec![redirect(9, None, 1), redirect(3, None, 1)],
        versions: vec![rich_version(10, 1, 1), blank(rich_version(11, 2, 1))],
        version_state: vec![verified(10, 1, "first")],
        mentions: vec![mention(200, 10, 1)],
        ..s1.clone()
    };
    let as_of = Some(tx(5));
    let pre_segs = [
        (seg(1), &s1),
        (seg(2), &s2),
        (seg(3), &kept),
        (seg(21), &late),
    ];
    let post_segs = [
        (seg(3), &kept),
        (seg(19), &out1),
        (seg(20), &s2),
        (seg(21), &late),
    ];
    let removed: BTreeSet<SegmentId> = [seg(1), seg(2)].into();
    let mut got = Snapshot::<M>::from_segments(as_of, pre_segs);
    got.remap_compacted_segments(&removed, &[(seg(19), &out1), (seg(20), &s2)]);
    let states = |s: &Snapshot<M>, id: u32| -> Vec<(u64, u64)> {
        s.orphan_node_states
            .get(&nid(id))
            .iter()
            .flat_map(|v| v.iter())
            .map(|l| (l.row.tx.get(), l.segment.get()))
            .collect()
    };
    assert_eq!(states(&got, 9), [(1, 19), (2, 20), (5, 21)]);
    assert_eq!(states(&got, 8), [(2, 20)], "a pruned orphan row is gone");
    let n1 = SnapshotView::node(&got, nid(1)).unwrap();
    assert_eq!(n1.segment, seg(19));
    assert!(n1.aliases.is_empty() && n1.row.attrs.is_empty());
    assert_eq!(SnapshotView::resolve_uri(&got, "/law/a"), None);
    assert_eq!(SnapshotView::resolve_uri(&got, "/law/a-alias"), None);
    assert!(SnapshotView::mention(&got, mid(200))
        .unwrap()
        .content
        .is_some());
    assert!(SnapshotView::mention(&got, mid(201))
        .unwrap()
        .content
        .is_none());
    assert_eq!(
        SnapshotView::version(&got, vid(11)).unwrap().states.len(),
        1
    );
    assert_eq!(got, Snapshot::<M>::from_segments(as_of, post_segs));
}

#[test]
fn remapping_a_rehome_with_late_erasures_equals_a_fresh_load() {
    check_rehome::<Layered>();
    check_rehome::<Compact>();
}

fn prefix_scan<M: MapFamily>(s: &Snapshot<M>, prefix: &str) -> Vec<(String, u32)> {
    s.uris_with_prefix(prefix)
        .map(|(u, n)| (u, n.get()))
        .collect()
}

fn check_prefixes<M: MapFamily>() {
    let a = SegmentData {
        nodes: vec![
            node(1, "/law/a", 1),
            node(2, "/law/b", 1),
            node(3, "/lax", 1),
            node(4, "/z\u{10FFFF}", 1),
            node(5, "/z\u{10FFFF}\u{10FFFF}", 1),
            node(6, "/", 1),
        ],
        uri_aliases: vec![alias("/law/a-alias", 1, 1)],
        ..Default::default()
    };
    let b = SegmentData {
        nodes: vec![node(7, "/law/aa", 2)],
        uri_aliases: vec![alias("/law/b", 7, 2)],
        ..Default::default()
    };
    let base = Snapshot::<M>::from_segments(Some(tx(2)), [(seg(1), &a)]);
    let mut s = base.clone();
    s.advance_as_of(tx(2)).unwrap();
    s.apply_segment_data(seg(2), &b);
    assert!(s.delta_len() > 0, "the newer rows sit in deltas");
    let all: Vec<(String, u32)> = s
        .uris
        .entries()
        .map(|(u, n)| (u.into_owned(), n.get()))
        .collect();
    assert_eq!(prefix_scan(&s, ""), all, "an empty prefix lists every URI");
    assert_eq!(
        prefix_scan(&s, "/law/a"),
        [
            ("/law/a".to_owned(), 1),
            ("/law/a-alias".to_owned(), 1),
            ("/law/aa".to_owned(), 7)
        ]
    );
    assert_eq!(
        prefix_scan(&s, "/law/b"),
        [("/law/b".to_owned(), 7)],
        "the delta overrides the shared row"
    );
    assert_eq!(
        prefix_scan(&s, "/law/a-alias"),
        [("/law/a-alias".to_owned(), 1)]
    );
    assert!(prefix_scan(&s, "/nope").is_empty());
    assert!(prefix_scan(&s, "/law/c").is_empty());
    assert_eq!(prefix_scan(&s, "/z\u{10FFFF}").len(), 2);
    assert_eq!(prefix_scan(&s, "/z\u{10FFFF}\u{10FFFF}").len(), 1);
    assert!(prefix_scan(&s, "\u{10FFFF}").is_empty());
    assert_eq!(prefix_scan(&base, "/law/b"), [("/law/b".to_owned(), 2)]);
    s.fold();
    assert_eq!(prefix_scan(&s, ""), all);
}

#[test]
fn uris_with_prefix_scans_one_range() {
    check_prefixes::<Layered>();
    check_prefixes::<Compact>();
    let a = SegmentData {
        nodes: vec![node(1, "/law/a", 1), node(2, "/law/ab", 1)],
        ..Default::default()
    };
    let d = DatabaseSnapshot::from_segments(None, [(seg(1), &a)]);
    let c = CompactSnapshot::from_segments(None, [(seg(1), &a)]);
    for p in ["", "/", "/law/a", "/law/ab", "/law/abc", "~"] {
        assert_eq!(prefix_scan(&d, p), prefix_scan(&c, p), "prefix {p:?}");
    }
}

#[test]
fn range_scans_cross_chunks_patches_and_deltas() {
    use crate::build::compact::CompactMap;
    let key = |i: u32| format!("/n/{i:06}");
    let mut reference: BTreeMap<String, NodeId> = BTreeMap::new();
    let mut compact: CompactMap<String, NodeId> = CompactMap::default();
    for i in 0..150_000u32 {
        reference.insert(key(i), nid(i + 1));
        compact.insert(key(i), nid(i + 1));
    }
    compact.fold();
    let mut layered = LayeredMap::from(reference.clone());
    let shared = layered.clone();
    let edits: [(String, Option<u32>); 4] = [
        (format!("{}x", key(50_000)), Some(7)),
        (key(70_000), None),
        (key(100_000), Some(9)),
        (key(149_999), None),
    ];
    let check = |compact: &CompactMap<String, NodeId>,
                 layered: &LayeredMap<String, NodeId>,
                 reference: &BTreeMap<String, NodeId>| {
        let starts = [
            String::new(),
            key(0),
            key(32_768),
            key(49_999),
            format!("{}x", key(50_000)),
            "/n/07".to_owned(),
            key(99_999),
            key(149_999),
            "/o".to_owned(),
        ];
        for from in &starts {
            let want: Vec<(String, NodeId)> = reference
                .range(from.clone()..)
                .take(40_000)
                .map(|(k, v)| (k.clone(), *v))
                .collect();
            let got: Vec<(String, NodeId)> = compact
                .range_from(from)
                .take(40_000)
                .map(|(k, v)| (k.into_owned(), *v))
                .collect();
            assert_eq!(got, want, "compact from {from:?}");
            let got: Vec<(String, NodeId)> = layered
                .range_from(from)
                .take(40_000)
                .map(|(k, v)| (k.clone(), *v))
                .collect();
            assert_eq!(got, want, "layered from {from:?}");
        }
    };
    check(&compact, &layered, &reference);
    for (k, v) in &edits {
        match v {
            Some(n) => {
                reference.insert(k.clone(), nid(*n));
                compact.insert(k.clone(), nid(*n));
                layered.insert(k.clone(), nid(*n));
            }
            None => {
                reference.remove(k);
                compact.remove(k);
                layered.remove(k);
            }
        }
    }
    assert!(compact.delta_len() > 0 && layered.delta_len() > 0);
    check(&compact, &layered, &reference);
    compact.fold();
    assert!(compact.patch_len() > 0, "pending entries wait in the patch");
    check(&compact, &layered, &reference);
    assert_eq!(shared.len(), 150_000, "the shared base is untouched");
}

#[test]
fn advancing_as_of() {
    let mut s = DatabaseSnapshot::empty(Some(tx(3)));
    assert!(s.advance_as_of(tx(2)).is_err());
    s.advance_as_of(tx(4)).unwrap();
    assert_eq!(s.as_of(), Some(tx(4)));
    assert!(DatabaseSnapshot::empty(None).advance_as_of(tx(1)).is_err());
}
