use super::*;
use bytes::Bytes;
use normadb_arith::hash::sha256;
use normadb_pack::{DomainPack, GraphPriorityKey};
use normadb_types::{Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId};
use roaring::RoaringBitmap;

use crate::container::ContainerParams;
use crate::lazy::FetchedRanges;
use crate::le::to_u64;

use super::build::entry_for;

fn pack() -> DomainPack {
    DomainPack::parse(include_str!("../../../../packs/legal.pack.toml")).unwrap()
}

fn nid(x: u32) -> NodeId {
    NodeId::new(x).unwrap()
}

fn edge(id: u64, src: u32, dst: u32, kind: u16, l: Lifecycle, sev: u8) -> GraphEdgeInput {
    GraphEdgeInput {
        edge_id: EdgeId::new(id).unwrap(),
        src: nid(src),
        dst: NodeId::new(dst),
        mention_id: None,
        valid_from: Day(100 + (id % 7) as i32),
        valid_to: normadb_types::DAY_MAX,
        asserted_at: Assertion::known(Day(500 + (id % 5) as i32)),
        end_asserted_at: Assertion::UNKNOWN,
        acl_set_id: 1,
        flags: 0,
        kind,
        severity: sev,
        lifecycle: l,
        tier_rank: 0,
        src_authority: 10,
        dst_authority: 80,
    }
}

fn sample() -> Vec<GraphEdgeInput> {
    const CITES: u16 = 16;
    const OVERRULES_NEGATIVE: u16 = 12;
    const QUESTIONS: u16 = 13;
    let mut v = vec![
        edge(10, 1, 2, CITES, Lifecycle::Verified, 0),
        edge(11, 1, 3, OVERRULES_NEGATIVE, Lifecycle::Verified, 200),
        edge(12, 1, 4, OVERRULES_NEGATIVE, Lifecycle::Proposed, 255),
        edge(13, 2, 1, QUESTIONS, Lifecycle::Verified, 10),
        edge(14, 1, 3, OVERRULES_NEGATIVE, Lifecycle::Verified, 250),
    ];
    v.push(GraphEdgeInput {
        dst: None,
        mention_id: MentionId::new(77),
        ..edge(15, 1, 0, 16, Lifecycle::Verified, 0)
    });
    v.push(GraphEdgeInput {
        mention_id: MentionId::new(77),
        ..edge(16, 3, 2, 16, Lifecycle::Verified, 0)
    });
    v
}

#[test]
fn entry_layout() {
    let e = GraphEntry {
        neighbour: 0x0102_0304,
        edge_ord: 5,
        valid_from: Day(-1),
        valid_to: Day(i32::MAX),
        asserted_at: Assertion::known(Day(0x0A0B)),
        end_asserted_at: Assertion::UNKNOWN,
        acl_set_id: 9,
        flags: 3,
        kind: 12,
        authority: 80,
        severity: 255,
        lifecycle: 1,
        tier: 2,
    };
    let b = e.encode();
    assert_eq!(b.len(), 40);
    assert_eq!(&b[0..4], &[4, 3, 2, 1]);
    assert_eq!(&b[4..8], &[5, 0, 0, 0]);
    assert_eq!(&b[8..12], &[0xFF; 4]);
    assert_eq!(&b[12..16], &[0xFF, 0xFF, 0xFF, 0x7F]);
    assert_eq!(&b[16..20], &[0x0B, 0x0A, 0, 0]);
    assert_eq!(&b[20..24], &[0, 0, 0, 0x80]);
    assert_eq!(&b[24..28], &[9, 0, 0, 0]);
    assert_eq!(&b[28..32], &[3, 0, 0, 0]);
    assert_eq!(&b[32..34], &[12, 0]);
    assert_eq!(&b[34..36], &[80, 0]);
    assert_eq!(&b[36..40], &[255, 1, 2, 0]);
    assert_eq!(GraphEntry::decode(&b), e);
    assert!(e.covers(Day(0), None));
    assert!(e.covers(Day(0), Some(Day(0x0A0B))));
    assert!(!e.covers(Day(0), Some(Day(0x0A0A))));
    assert!(!e.covers(Day(-2), None));
    let ended = GraphEntry {
        valid_to: Day(10),
        end_asserted_at: Assertion::known(Day(0x0B00)),
        ..e
    };
    assert!(!ended.covers(Day(10), None));
    assert!(!ended.covers(Day(10), Some(Day(0x0B00))));
    assert!(ended.covers(Day(10), Some(Day(0x0AFF))));
}

fn pack_with_priority(priority: &str) -> DomainPack {
    let src = include_str!("../../../../packs/legal.pack.toml").replace(
        "priority = [\"verified_first\", \"negative_first\", \"severity_desc\",\n            \"authority_desc\", \"valid_from_desc\"]",
        &format!("priority = [{priority}]"),
    );
    assert!(src.contains(priority), "priority line not found");
    DomainPack::parse(&src).unwrap()
}

#[test]
fn asserted_at_priority_nulls_last() {
    let days = [Some(30), None, Some(10), Some(20), None];
    let edges: Vec<GraphEdgeInput> = days
        .iter()
        .enumerate()
        .map(|(i, d)| GraphEdgeInput {
            asserted_at: Assertion::from_option(d.map(Day)),
            ..edge(100 + i as u64, 1, 2 + i as u32, 16, Lifecycle::Verified, 0)
        })
        .collect();
    for (prio, want) in [
        ("\"asserted_at_asc\"", vec![2u32, 3, 0, 1, 4]),
        ("\"asserted_at_desc\"", vec![0u32, 3, 2, 1, 4]),
    ] {
        let p = pack_with_priority(prio);
        let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
        let out = GraphSidecar::open(files.out.clone()).unwrap();
        let s: Vec<GraphEntry> = out.node_entries(nid(1)).iter().collect();
        assert_eq!(
            s.iter().map(|e| e.edge_ord).collect::<Vec<_>>(),
            want,
            "{prio}"
        );
        for e in &s {
            assert_eq!(e.asserted_at, edges[e.edge_ord as usize].asserted_at);
        }
        let ids: Vec<EdgeId> = edges.iter().map(|e| e.edge_id).collect();
        let merged = merge_graph_slices(
            &p,
            vec![MergeSource {
                slice: out.node_entries(nid(1)),
                edge_ids: &ids,
                tombstones: None,
            }],
            usize::MAX,
        )
        .unwrap();
        assert_eq!(
            merged.iter().map(|m| m.entry.edge_ord).collect::<Vec<_>>(),
            want
        );
        let mut rev = edges.clone();
        rev.reverse();
        let again = build_graph(&p, ContainerParams::default(), &rev).unwrap();
        assert_eq!(sha256(&files.out), sha256(&again.out));
        assert_eq!(sha256(&files.inbound), sha256(&again.inbound));
    }
}

#[test]
fn rejects_day_max_assertion() {
    let p = pack();
    let mut e = edge(1, 1, 2, 16, Lifecycle::Verified, 0);
    e.asserted_at = Assertion::from_raw(i32::MAX);
    assert!(build_graph(&p, ContainerParams::default(), &[e]).is_err());
    e.asserted_at = Assertion::UNKNOWN;
    e.end_asserted_at = Assertion::from_raw(i32::MAX);
    assert!(build_graph(&p, ContainerParams::default(), &[e]).is_err());
}

#[test]
fn slices_are_in_priority_order() {
    let p = pack();
    let files = build_graph(&p, ContainerParams::default(), &sample()).unwrap();
    let out = GraphSidecar::open(files.out).unwrap();
    let s: Vec<GraphEntry> = out.node_entries(nid(1)).iter().collect();
    let ords: Vec<u32> = s.iter().map(|e| e.edge_ord).collect();
    assert_eq!(ords, vec![4, 1, 0, 5, 2]);
    let unresolved = s.iter().find(|e| e.edge_ord == 5).unwrap();
    assert_eq!(unresolved.neighbour, 0);
    assert_eq!(unresolved.authority, 0);
    assert_eq!(s[0].authority, 80);
    assert_eq!(
        out.mention_edges(MentionId::new(77).unwrap()),
        vec![EdgeOrd::new(5), EdgeOrd::new(6)]
    );
    assert!(out.mention_edges(MentionId::new(78).unwrap()).is_empty());
    assert!(out.node_entries(nid(99)).is_empty());

    let inb = GraphSidecar::open(files.inbound).unwrap();
    let s2: Vec<GraphEntry> = inb.node_entries(nid(2)).iter().collect();
    assert_eq!(s2.len(), 2);
    assert!(s2.iter().all(|e| e.authority == 10));
    assert_eq!(inb.entry_count(), 6);
    assert!(inb.mention_edges(MentionId::new(77).unwrap()).is_empty());
    let f = inb.node_entries_filtered(nid(3), &[12], &[Lifecycle::Verified]);
    assert_eq!(f.iter().map(|e| e.edge_ord).collect::<Vec<_>>(), vec![4, 1]);
}

#[test]
fn deterministic_rebuild_from_shuffled_input() {
    let p = pack();
    let a = build_graph(&p, ContainerParams::default(), &sample()).unwrap();
    let mut s = sample();
    s.reverse();
    s.swap(0, 3);
    let b = build_graph(&p, ContainerParams::default(), &s).unwrap();
    assert_eq!(sha256(&a.out), sha256(&b.out));
    assert_eq!(sha256(&a.inbound), sha256(&b.inbound));
}

/// A lazy graph read (`ents` range-read) returns exactly the
/// whole-file entries, unfiltered and filtered by kind (with and without
/// a skip table), reads only the node's slice (or matching runs), and
/// rejects a missing or invalid fetched entry as `corrupt`.
#[test]
fn lazy_entries_equal_whole_file_entries() {
    use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
    let p = pack();
    let mut edges = sample();
    let kinds = [16u16, 12, 13, 1];
    for i in 0..2400u64 {
        let k = kinds[(i % 4) as usize];
        let mut e = edge(1000 + i, 7, 2 + (i % 50) as u32, k, Lifecycle::Verified, 0);
        e.dst_authority = k;
        edges.push(e);
    }
    let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
    let mut skip_checked = 0;
    for f in [files.out, files.inbound] {
        let whole = GraphSidecar::open(f.clone()).unwrap();
        let lazy = LazyGraphSidecar::from_sections(&lazy_sections(&f)).unwrap();
        let resident = LazyGraphSidecar::open(f.clone()).unwrap();
        assert_eq!(lazy.entry_count(), whole.entry_count());
        assert!(lazy.resident_bytes() < to_u64(f.len()));
        for n in 0..60u32 {
            let Some(n) = NodeId::new(n) else { continue };
            for ks in [&[][..], &[12][..], &[16, 13][..], &[99][..]] {
                let want: Vec<GraphEntry> = if ks.is_empty() {
                    whole.node_entries(n).iter().collect()
                } else {
                    whole.node_entries_filtered(n, ks, &[])
                };
                assert_eq!(lazy.node_len(n), whole.node_entries(n).len());
                let ranges = lazy.node_fetch_ranges(n, ks, 0..usize::MAX).unwrap();
                let bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
                assert!(bytes <= to_u64(whole.node_entries(n).len() * ENTRY_LEN));
                let fetched = fetch(&f, ranges);
                assert_eq!(
                    lazy.node_entries(n, ks, 0..usize::MAX, &fetched).unwrap(),
                    want
                );
                let positions = lazy.node_run_len(n, ks);
                assert!(positions <= lazy.node_len(n));
                for step in [1usize, 3, 64] {
                    let mut windowed = Vec::new();
                    let mut window_bytes = 0u64;
                    for a in (0..positions).step_by(step) {
                        let w = a..a + step;
                        let ranges = lazy.node_fetch_ranges(n, ks, w.clone()).unwrap();
                        window_bytes += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
                        let fetched = fetch(&f, ranges);
                        windowed.extend(lazy.node_entries(n, ks, w, &fetched).unwrap());
                    }
                    assert_eq!(windowed, want, "step {step}");
                    assert_eq!(window_bytes, bytes);
                }
                assert!(resident
                    .node_fetch_ranges(n, ks, 0..usize::MAX)
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    resident
                        .node_entries(n, ks, 0..usize::MAX, &FetchedRanges::new())
                        .unwrap(),
                    want
                );
                if !want.is_empty() {
                    assert_unfetched(|| {
                        lazy.node_entries(n, ks, 0..usize::MAX, &FetchedRanges::new())
                    });
                    let pieces: Vec<_> = fetched
                        .pieces()
                        .map(|(s, b)| {
                            let mut b = b.to_vec();
                            b[39] = 1;
                            (s..s + to_u64(b.len()), Bytes::from(b))
                        })
                        .collect();
                    let bad = FetchedRanges::from_pieces(pieces).unwrap();
                    let err = lazy.node_entries(n, ks, 0..usize::MAX, &bad).unwrap_err();
                    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
                }
            }
        }
        if let Some(runs) = whole.skip_runs(nid(7)) {
            assert!(!runs.is_empty());
            let all: u64 = lazy
                .node_fetch_ranges(nid(7), &[], 0..usize::MAX)
                .unwrap()
                .iter()
                .map(|r| r.end - r.start)
                .sum();
            let one: u64 = lazy
                .node_fetch_ranges(nid(7), &[12], 0..usize::MAX)
                .unwrap()
                .iter()
                .map(|r| r.end - r.start)
                .sum();
            assert_eq!(one * 4, all);
            skip_checked += 1;
        }
        assert_eq!(
            lazy.mention_edges(MentionId::new(77).unwrap()),
            whole.mention_edges(MentionId::new(77).unwrap())
        );
    }
    assert_eq!(skip_checked, 1, "node 7 of graph.out has a skip table");
}

#[test]
fn skip_table() {
    let p = pack();
    let kinds = [16u16, 12, 13, 1];
    let lifes = [Lifecycle::Verified, Lifecycle::Proposed];
    let mut edges = Vec::new();
    for i in 0..2000u64 {
        let k = kinds[(i % 4) as usize];
        let l = lifes[((i / 4) % 2) as usize];
        let sev = match k {
            12 => 200,
            13 => 100,
            _ => 0,
        };
        let mut e = edge(1000 + i, 1, 2 + (i % 50) as u32, k, l, sev);
        e.dst_authority = k;
        edges.push(e);
    }
    for i in 0..1100u64 {
        let mut e = edge(
            10_000 + i,
            5,
            6,
            if i % 2 == 0 { 16 } else { 1 },
            Lifecycle::Proposed,
            0,
        );
        e.dst_authority = u16::try_from(i).unwrap();
        edges.push(e);
    }
    let files = build_graph(&p, ContainerParams::default(), &edges).unwrap();
    let g = GraphSidecar::open(files.out).unwrap();
    let runs = g.skip_runs(nid(1)).expect("node 1 has a skip table");
    assert_eq!(runs.len(), 8);
    assert_eq!(runs.iter().map(|r| r.count).sum::<u32>(), 2000);
    let slice = g.node_entries(nid(1));
    for r in &runs {
        for i in r.first..r.first + r.count {
            let e = slice.get(i as usize).unwrap();
            assert_eq!((e.kind, e.lifecycle), (r.kind, r.lifecycle));
        }
    }
    assert!(runs
        .windows(2)
        .all(|w| (w[0].kind, w[0].lifecycle) != (w[1].kind, w[1].lifecycle)));
    assert!(g.skip_runs(nid(5)).is_none());
    for node in [1u32, 5] {
        for (ks, ls) in [
            (vec![12u16], vec![Lifecycle::Verified]),
            (vec![16, 1], vec![]),
            (vec![], vec![Lifecycle::Proposed]),
            (vec![99], vec![]),
        ] {
            let got = g.node_entries_filtered(nid(node), &ks, &ls);
            let want: Vec<GraphEntry> = g
                .node_entries(nid(node))
                .iter()
                .filter(|e| ks.is_empty() || ks.contains(&e.kind))
                .filter(|e| ls.is_empty() || ls.iter().any(|l| l.as_u8() == e.lifecycle))
                .collect();
            assert_eq!(got, want);
        }
    }
}

#[test]
fn bounded_cross_segment_merge() {
    let p = pack();
    let mk = |range: std::ops::RangeInclusive<u64>| -> Vec<GraphEdgeInput> {
        range
            .map(|i| {
                let kind = if i % 3 == 0 { 12 } else { 16 };
                let l = if i % 5 == 0 {
                    Lifecycle::Proposed
                } else {
                    Lifecycle::Verified
                };
                edge(i, 1, 2 + (i % 4) as u32, kind, l, (i % 4) as u8 * 60)
            })
            .collect()
    };
    let segs = [mk(1..=40), mk(41..=80), mk(81..=90)];
    let files: Vec<GraphSidecar> = segs
        .iter()
        .map(|s| {
            GraphSidecar::open(build_graph(&p, ContainerParams::default(), s).unwrap().out).unwrap()
        })
        .collect();
    let ids: Vec<Vec<EdgeId>> = segs
        .iter()
        .map(|s| {
            let mut v: Vec<EdgeId> = s.iter().map(|e| e.edge_id).collect();
            v.sort_unstable();
            v
        })
        .collect();
    let tomb: RoaringBitmap = [0u32, 5].into_iter().collect();
    let sources = |limit_tomb: bool| -> Vec<MergeSource<'_>> {
        (0..3)
            .map(|i| MergeSource {
                slice: files[i].node_entries(nid(1)),
                edge_ids: &ids[i],
                tombstones: if i == 1 && limit_tomb {
                    Some(&tomb)
                } else {
                    None
                },
            })
            .collect()
    };
    let all: Vec<&GraphEdgeInput> = segs.iter().flatten().collect();
    let mut want: Vec<(GraphPriorityKey, EdgeId)> = all
        .iter()
        .filter(|e| ![41u64, 46].contains(&e.edge_id.get()))
        .map(|e| {
            let ge = entry_for(e, 0, GraphDirection::Out);
            (p.graph_priority_key(&ge.priority_input()), e.edge_id)
        })
        .collect();
    want.sort();
    let got = merge_graph_slices(&p, sources(true), usize::MAX).unwrap();
    assert_eq!(
        got.iter().map(|m| m.edge_id).collect::<Vec<_>>(),
        want.iter().map(|w| w.1).collect::<Vec<_>>()
    );
    for limit in [0usize, 1, 7, 30] {
        let pre = merge_graph_slices(&p, sources(true), limit).unwrap();
        assert_eq!(pre.len(), limit);
        assert_eq!(&got[..limit], &pre[..]);
    }
    let mut it = GraphMerge::new(&p, sources(false), 3).unwrap();
    assert!(it.heap.len() <= 3);
    assert_eq!(it.by_ref().count(), 3);
    assert!(it.next().is_none());
}

#[test]
fn array_decoders_agree_with_slice_decoder() {
    let e = GraphEntry {
        neighbour: 7,
        edge_ord: 0xDEAD_BEEF,
        valid_from: Day(-5),
        valid_to: Day(9_999),
        asserted_at: Assertion::from_raw(12),
        end_asserted_at: Assertion::UNKNOWN,
        acl_set_id: 3,
        flags: 0x8000_0001,
        kind: 0xABCD,
        authority: 77,
        severity: 2,
        lifecycle: 3,
        tier: 9,
    };
    let enc = e.encode();
    assert_eq!(GraphEntry::decode(&enc), e);
    assert_eq!(GraphEntry::decode_array(&enc), e);
    assert_eq!(GraphEntry::try_decode(&enc), Some(e));
    let mut long = enc.to_vec();
    long.extend_from_slice(&[0xFF; 5]);
    assert_eq!(GraphEntry::decode(&long), e);
    assert_eq!(GraphEntry::try_decode(&enc[..39]), None);
    let mut two = enc.to_vec();
    two.extend_from_slice(&enc);
    let s = GraphSlice { bytes: &two };
    assert_eq!(s.iter().collect::<Vec<_>>(), vec![e, e]);
    assert_eq!(s.get(1), Some(e));
    assert_eq!(s.get(2), None);
    assert_eq!(s.get(usize::MAX), None);
    assert_eq!(s.sub(1, 99).len(), 1);
}

#[test]
#[should_panic(expected = "GraphEntry::decode needs 40 bytes")]
fn short_slice_decode_panics_with_context() {
    let _ = GraphEntry::decode(&[0u8; 12]);
}
