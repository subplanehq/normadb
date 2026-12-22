//! Builds every sidecar of one synthetic segment and checks the container
//! invariants, range reads, cross-sidecar consistency and byte-identical
//! rebuilds.

#![expect(
    clippy::cast_possible_truncation,
    reason = "test fixtures use small literal casts"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use bytes::Bytes;
use normadb_arith::hash::sha256;
use normadb_pack::DomainPack;
use normadb_sidecar::*;
use normadb_types::{
    Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, PassageOrd, ShadowRecord, Tx,
    VersionId, VersionOrd, DAY_MAX,
};
use roaring::RoaringBitmap;

fn pack() -> DomainPack {
    DomainPack::parse(include_str!("../../../packs/legal.pack.toml")).unwrap()
}

fn params(pack: &DomainPack) -> ContainerParams {
    ContainerParams {
        layout_epoch: 2,
        segment_id: 0x1234,
        pack_sha256: pack.hash().0,
    }
}

const V: u32 = 40;

fn edges() -> Vec<GraphEdgeInput> {
    (1..=60u64)
        .map(|i| GraphEdgeInput {
            edge_id: EdgeId::new(1000 + i * 3).unwrap(),
            src: NodeId::new(1 + (i % 10) as u32).unwrap(),
            dst: if i % 13 == 0 {
                None
            } else {
                NodeId::new(1 + ((i * 7) % 10) as u32)
            },
            mention_id: (i % 13 == 0 || i % 17 == 0).then(|| MentionId::new(i).unwrap()),
            valid_from: Day(i as i32),
            valid_to: DAY_MAX,
            asserted_at: if i % 5 == 0 {
                Assertion::UNKNOWN
            } else {
                Assertion::known(Day(200 + i as i32))
            },
            end_asserted_at: Assertion::UNKNOWN,
            acl_set_id: 1,
            flags: 0,
            kind: [12u16, 13, 16, 9][(i % 4) as usize],
            severity: (i * 37 % 256) as u8,
            lifecycle: Lifecycle::ALL[(i % 4) as usize],
            tier_rank: 0,
            src_authority: 40,
            dst_authority: 80,
        })
        .collect()
}

/// Version `i`: valid from day `i`; every third open; every seventh
/// undated; versions `3k + 1` (dated) shadowed from `i + 2` by a member
/// asserted on `120 + i`.
fn temporal_input() -> Vec<TemporalVersion> {
    (0..V as i32)
        .map(|i| {
            let to = if i % 3 == 0 { DAY_MAX } else { Day(i + 5) };
            let asserted = if i % 7 == 6 {
                Assertion::UNKNOWN
            } else {
                Assertion::known(Day(100 + i))
            };
            let mut v = TemporalVersion::new(Day(i), to, asserted);
            if i % 3 == 1 && asserted.is_known() {
                v.shadows = vec![ShadowRecord {
                    from: Day(i + 2),
                    to,
                    a: Day(120 + i),
                }];
            }
            v
        })
        .collect()
}

/// Every sidecar of the segment, with the kind it must carry.
fn build_all() -> Vec<(SidecarKind, Vec<u8>)> {
    let p = pack();
    let prm = params(&p);
    let versions: Vec<RowsVersion> = (0..V)
        .map(|i| RowsVersion {
            version_id: VersionId::new(u64::from(i) * 11 + 5).unwrap(),
            node_id: NodeId::new(1 + i % 10).unwrap(),
            passage_count: 2,
            block_count: 1,
        })
        .collect();
    let es = edges();
    let rows = build_rows(
        prm,
        &RowsInput {
            versions,
            indexed_edges: es.iter().map(|e| e.edge_id).collect(),
            canonical_edges: es.iter().map(|e| e.edge_id).collect(),
            redirects: vec![],
        },
    )
    .unwrap();
    let temporal = build_temporal(prm, &temporal_input()).unwrap();
    let attrs: Vec<VersionAttrs> = (0..V)
        .map(|i| VersionAttrs {
            node_kind: "section".into(),
            node_class: "authority".into(),
            scope: format!("us/s{}", i % 3),
            variant: None,
            lifecycle: Lifecycle::Verified,
            tier: None,
            acl_set_id: 1 + i % 2,
            flags: vec![],
            authority: 80,
            facets: vec![],
            void: i % 11 == 10,
            asserted_at: temporal_input()[i as usize].asserted_at,
        })
        .collect();
    let bitmaps = build_bitmaps(prm, &attrs).unwrap();
    let graph = |dir| build_graph_direction(&p, prm, &es, dir).unwrap();
    let hints = build_hints(&p, prm, &es).unwrap();
    let vectors: Vec<(PassageOrd, Vec<i8>)> = (0..2 * V)
        .map(|i| (PassageOrd::new(i), vec![(i % 100) as i8, 1, -3, 7]))
        .collect();
    let vector = build_vector(
        prm,
        VectorSpaceParams {
            dim: 4,
            clip: 2.0,
            metric: VectorMetric::Dot,
        },
        2 * V,
        &vectors,
    )
    .unwrap();
    let passages: Vec<Vec<String>> = (0..2 * V)
        .map(|i| vec![format!("w{}", i % 7), "common".to_string()])
        .collect();
    let lexical = build_lexical(prm, &passages, LexicalFormat::Plain).unwrap();
    let uris: Vec<(String, NodeId)> = (1..=10u32)
        .map(|n| (format!("urn:node:{n}"), NodeId::new(n).unwrap()))
        .collect();
    let uri = build_uri(prm, &uris).unwrap();
    let tomb: RoaringBitmap = [3u32, 9].into_iter().collect();
    let patch = build_patch(
        prm,
        Tx::new(99).unwrap(),
        &[
            PatchOverride::new(
                VersionOrd::new(4),
                VersionStateOverride {
                    valid_from: Day(4),
                    valid_to: Day(6),
                    asserted_at: Assertion::known(Day(104)),
                    acl_set_id: 1,
                    flags: 0,
                    lifecycle: Lifecycle::Retracted,
                    tier: 0,
                    gone: false,
                },
            ),
            PatchOverride::new(
                VersionOrd::new(7),
                VersionStateOverride {
                    valid_from: Day(7),
                    valid_to: Day(12),
                    asserted_at: Assertion::known(Day(107)),
                    acl_set_id: 2,
                    flags: 0,
                    lifecycle: Lifecycle::Verified,
                    tier: 0,
                    gone: false,
                },
            )
            .with_shadows(vec![ShadowRecord {
                from: Day(9),
                to: Day(12),
                a: Day(150),
            }]),
        ],
        &tomb,
    )
    .unwrap();
    vec![
        (SidecarKind::Rows, rows),
        (SidecarKind::Temporal, temporal),
        (SidecarKind::Bitmaps, bitmaps),
        (SidecarKind::Graph, graph(GraphDirection::Out)),
        (SidecarKind::Graph, graph(GraphDirection::In)),
        (SidecarKind::Hints, hints),
        (SidecarKind::Vector, vector),
        (SidecarKind::Lexical, lexical),
        (SidecarKind::Uri, uri),
        (SidecarKind::StatePatch, patch),
    ]
}

#[test]
fn every_sidecar_has_a_valid_container() {
    let p = pack();
    for (kind, bytes) in build_all() {
        let r = NrmxReader::open(bytes.clone()).unwrap();
        assert_eq!(r.header().kind, kind);
        assert_eq!(r.header().params, params(&p));
        assert_eq!(bytes.len() % 64, 0);
        let names: Vec<&str> = r.layout().sections.iter().map(|e| e.name_str()).collect();
        assert_eq!(names, kind.section_names());
        for e in &r.layout().sections {
            assert_eq!(e.offset % 64, 0);
        }
        let header = NrmxLayout::parse_header(&bytes[..64]).unwrap();
        let layout = NrmxLayout::parse(&bytes[..NrmxLayout::prefix_len(&header)]).unwrap();
        let sections = layout
            .sections
            .iter()
            .map(|e| {
                let r = e.offset as usize..(e.offset + e.length) as usize;
                (e.name_str().to_owned(), Bytes::copy_from_slice(&bytes[r]))
            })
            .collect();
        let fetched = NrmxSections::new(layout, sections).unwrap();
        for name in names {
            assert_eq!(fetched.resident(name).unwrap(), r.section(name).unwrap());
        }
        if let Some(e) = r.layout().sections.iter().find(|e| e.length > 0) {
            let mut t = bytes.clone();
            t[e.offset as usize] ^= 0x40;
            assert!(NrmxReader::open(t).is_err(), "{kind:?}");
        }
    }
}

#[test]
fn rebuilds_are_byte_identical() {
    let a = build_all();
    let b = build_all();
    for ((k, x), (_, y)) in a.iter().zip(&b) {
        assert_eq!(sha256(x), sha256(y), "{k:?}");
    }
}

#[test]
fn sidecars_agree_with_each_other() {
    let all = build_all();
    let get = |i: usize| all[i].1.clone();
    let rows = RowsSidecar::open(get(0)).unwrap();
    let temporal = TemporalSidecar::open(get(1)).unwrap();
    let bitmaps = BitmapsSidecar::open(get(2)).unwrap();
    let out = LazyGraphSidecar::open(get(3)).unwrap();
    let inb = LazyGraphSidecar::open(get(4)).unwrap();
    let none = FetchedRanges::new();
    let hints = HintsSidecar::open(get(5)).unwrap();
    let vector = LazyVectorSidecar::open(get(6)).unwrap();
    let lexical = LazyLexicalSidecar::open(get(7)).unwrap();
    let uri = LazyUriSidecar::open(get(8)).unwrap();
    let patch = PatchSidecar::open(get(9)).unwrap();

    assert_eq!(rows.version_count(), temporal.version_count());
    assert_eq!(vector.passage_count(), lexical.docs() as usize);
    assert_eq!(
        rows.passage_range(VersionOrd::new(V - 1)).end as usize,
        vector.passage_count()
    );

    let mut live = temporal.in_force(Day(10), None).unwrap();
    live &= bitmaps.get("scope/us/s1").unwrap().unwrap();
    live -= patch.vord_bitmap();
    for v in &live {
        let (f, t) = temporal.validity(VersionOrd::new(v)).unwrap();
        assert!(f <= Day(10) && Day(10) < t);
        assert_eq!(v % 3, 1);
    }

    assert_eq!(temporal.undated(), &bitmaps.assertion_unknown().unwrap());
    let all: RoaringBitmap = (0..V).collect();
    let candidates = all - bitmaps.void_versions().unwrap() - patch.vord_bitmap();
    for day in [0, 3, 8, 10, 25, 50] {
        for cutoff in [
            None,
            Some(Day(90)),
            Some(Day(110)),
            Some(Day(130)),
            Some(Day(200)),
        ] {
            let r = temporal
                .in_force_detailed(Day(day), cutoff, Some(&candidates))
                .unwrap();
            for v in &candidates {
                assert_eq!(
                    r.in_force.contains(v),
                    temporal.is_in_force(v, Day(day), cutoff),
                    "day {day} cutoff {cutoff:?} v {v}"
                );
                let undated = cutoff.is_some()
                    && temporal.asserted_at(v).is_unknown()
                    && temporal.valid_from(v) <= Day(day)
                    && Day(day) < temporal.valid_to(v);
                assert_eq!(r.undated.contains(v), undated);
            }
            assert!(r.in_force.is_subset(&candidates));
            assert!(r.undated.is_subset(&candidates));
        }
    }
    let o = patch.get(VersionOrd::new(7)).unwrap();
    assert!(o.is_in_force(Day(10), Some(Day(149))));
    assert!(!o.is_in_force(Day(10), None));

    let es = edges();
    let pages = PageSet::new();
    for e in &es {
        let found = rows.find_edge_ords(&[e.edge_id], &none, 1).unwrap();
        let ord = found.done().unwrap()[0].unwrap();
        assert_eq!(rows.edge_id(ord, &pages).unwrap(), Some(e.edge_id));
    }
    let node = NodeId::new(2).unwrap();
    let outgoing = out.node_entries(node, &[], 0..usize::MAX, &none).unwrap();
    assert_eq!(outgoing.len(), es.iter().filter(|e| e.src == node).count());
    for g in &outgoing {
        let edge_id = rows.edge_id(g.edge_ord(), &pages).unwrap().unwrap();
        let e = es.iter().find(|e| e.edge_id == edge_id).unwrap();
        assert_eq!(e.src, node);
    }
    for ord in patch.tombstoned_edges() {
        assert!(rows.edge_id(EdgeOrd::new(ord), &pages).unwrap().is_some());
    }

    let p = pack();
    for n in 1..=10u32 {
        let nid = NodeId::new(n).unwrap();
        let neg: Vec<&GraphEdgeInput> = es
            .iter()
            .filter(|e| e.dst == Some(nid) && p.is_negative_kind_id(e.kind))
            .collect();
        match hints.lookup(nid) {
            None => assert!(neg.is_empty()),
            Some(h) => {
                assert_eq!(Some(h.hday), neg.iter().map(|e| e.valid_from).min());
                assert_eq!(
                    h.hast,
                    neg.iter()
                        .filter_map(|e| e.asserted_at.as_day())
                        .min()
                        .map_or(HAST_UNDATED, |d| d.0)
                );
            }
        }
        let incoming = es.iter().filter(|e| e.dst == Some(nid)).count();
        assert_eq!(inb.node_len(nid), incoming);
        let Search::Done(found) = uri.lookup(&format!("urn:node:{n}"), &none, 1).unwrap() else {
            panic!("a resident lookup asked for a fetch");
        };
        assert_eq!(found, Some(nid));
    }

    let info = lexical.lookup_term(b"common").unwrap().unwrap();
    assert_eq!(info.df, 2 * V);
}
