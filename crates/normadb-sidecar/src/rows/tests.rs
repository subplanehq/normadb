use bytes::Bytes;
use normadb_arith::hash::sha256;
use normadb_types::{EdgeId, EdgeOrd, ErrorCode, NodeId, Tx, VersionId, VersionOrd};

use super::{build_rows, RedirectRow, RowsInput, RowsSidecar, RowsVersion};
use crate::container::{ContainerParams, NrmxLayout};
use crate::lazy::testing::{drive, fetch, paged_lazy_sections};
use crate::lazy::FetchedRanges;
use crate::paged::PAGE_ENTRIES;

fn vid(x: u64) -> VersionId {
    VersionId::new(x).unwrap()
}
fn nid(x: u32) -> NodeId {
    NodeId::new(x).unwrap()
}
fn eid(x: u64) -> EdgeId {
    EdgeId::new(x).unwrap()
}

fn input() -> RowsInput {
    RowsInput {
        versions: vec![
            RowsVersion {
                version_id: vid(50),
                node_id: nid(7),
                passage_count: 2,
                block_count: 1,
            },
            RowsVersion {
                version_id: vid(10),
                node_id: nid(3),
                passage_count: 0,
                block_count: 2,
            },
            RowsVersion {
                version_id: vid(30),
                node_id: nid(7),
                passage_count: 3,
                block_count: 1,
            },
            RowsVersion {
                version_id: vid(20),
                node_id: nid(9),
                passage_count: 1,
                block_count: 0,
            },
        ],
        indexed_edges: vec![eid(900), eid(100), eid(500)],
        canonical_edges: vec![eid(100), eid(400), eid(500)],
        redirects: vec![
            RedirectRow {
                node_id: nid(4),
                redirect_to: Some(nid(5)),
                tx: Tx::new(2).unwrap(),
            },
            RedirectRow {
                node_id: nid(4),
                redirect_to: None,
                tx: Tx::new(8).unwrap(),
            },
            RedirectRow {
                node_id: nid(2),
                redirect_to: Some(nid(9)),
                tx: Tx::new(3).unwrap(),
            },
        ],
    }
}

#[test]
fn round_trip() {
    let f = build_rows(ContainerParams::default(), &input()).unwrap();
    let r = RowsSidecar::open(f).unwrap();
    assert_eq!(r.version_count(), 4);
    assert_eq!(r.version_id(VersionOrd::new(2)), Some(vid(30)));
    assert_eq!(r.version_id(VersionOrd::new(4)), None);
    assert_eq!(r.node_id(VersionOrd::new(3)), Some(nid(9)));
    assert_eq!(r.passage_range(VersionOrd::new(0)), 0..2);
    assert_eq!(r.passage_range(VersionOrd::new(1)), 2..2);
    assert_eq!(r.passage_range(VersionOrd::new(2)), 2..5);
    assert_eq!(r.block_range(VersionOrd::new(1)), 1..3);
    assert_eq!(r.version_of_passage(4), Some(VersionOrd::new(2)));
    assert_eq!(r.version_of_passage(5), Some(VersionOrd::new(3)));
    assert_eq!(r.version_of_passage(6), None);
    for (i, v) in [50u64, 10, 30, 20].into_iter().enumerate() {
        assert_eq!(r.find_version_ord(vid(v)), Some(VersionOrd::new(i as u32)));
    }
    assert_eq!(r.find_version_ord(vid(11)), None);
    assert_eq!(
        r.find_node_versions(nid(7)),
        vec![VersionOrd::new(0), VersionOrd::new(2)]
    );
    assert_eq!(r.find_node_versions(nid(3)), vec![VersionOrd::new(1)]);
    assert!(r.find_node_versions(nid(1000)).is_empty());
    let nothing = FetchedRanges::new();
    assert_eq!(
        r.edge_id(EdgeOrd::new(0), &nothing).unwrap(),
        Some(eid(100))
    );
    assert_eq!(
        r.edge_id(EdgeOrd::new(2), &nothing).unwrap(),
        Some(eid(900))
    );
    let ords = r
        .find_edge_ords(&[eid(500), eid(400)], &nothing, 1)
        .unwrap();
    assert_eq!(ords.done().unwrap(), [Some(EdgeOrd::new(1)), None]);
    let rows = r
        .find_canonical_edge_rows(&[eid(400), eid(900)], &nothing, 1)
        .unwrap();
    assert_eq!(rows.done().unwrap(), [Some(1), None]);
    let red = r.redirects();
    assert_eq!(red.len(), 2);
    assert_eq!(red[0].node_id, nid(2));
    assert_eq!(red[1].redirect_to, None);
    assert_eq!(red[1].tx.get(), 8);
    assert_eq!(r.find_redirect(nid(2)).unwrap().redirect_to, Some(nid(9)));
    assert!(r.find_redirect(nid(3)).is_none());
}

#[test]
fn deterministic_rebuild() {
    let a = build_rows(ContainerParams::default(), &input()).unwrap();
    let mut shuffled = input();
    shuffled.indexed_edges.reverse();
    shuffled.redirects.reverse();
    let b = build_rows(ContainerParams::default(), &shuffled).unwrap();
    assert_eq!(sha256(&a), sha256(&b));
}

#[test]
fn rejects_bad_input() {
    let mut i = input();
    i.versions[1].version_id = vid(50);
    assert!(build_rows(ContainerParams::default(), &i).is_err());
    let mut i = input();
    i.canonical_edges.reverse();
    assert!(build_rows(ContainerParams::default(), &i).is_err());
}

#[test]
fn empty_segment() {
    let f = build_rows(ContainerParams::default(), &RowsInput::default()).unwrap();
    let r = RowsSidecar::open(f).unwrap();
    assert_eq!(r.version_count(), 0);
    assert!(r.find_node_versions(nid(1)).is_empty());
    assert_eq!(r.version_of_passage(0), None);
}

fn many_edges() -> (Vec<u8>, Vec<u64>, Vec<u64>) {
    let indexed: Vec<u64> = (0..(2 * PAGE_ENTRIES + 123) as u64)
        .map(|i| 10 + i * 3)
        .collect();
    let canonical: Vec<u64> = (0..(3 * PAGE_ENTRIES + 5) as u64)
        .map(|i| 7 + i * 5)
        .collect();
    let mut i = input();
    i.indexed_edges = indexed.iter().rev().map(|&e| eid(e)).collect();
    i.canonical_edges = canonical.iter().map(|&e| eid(e)).collect();
    (
        build_rows(ContainerParams::default(), &i).unwrap(),
        indexed,
        canonical,
    )
}

fn paged(f: &[u8]) -> RowsSidecar {
    RowsSidecar::from_sections(&paged_lazy_sections(f)).unwrap()
}

fn eid_pages(r: &RowsSidecar, f: &[u8], ords: &[u32]) -> FetchedRanges {
    let pages = fetch(f, r.edge_id_ranges(ords.iter().map(|&o| EdgeOrd::new(o))));
    r.check_edge_id_pages(&pages).unwrap();
    pages
}

fn probes(sorted: &[u64]) -> Vec<EdgeId> {
    sorted
        .iter()
        .flat_map(|&x| [x - 1, x, x + 1])
        .chain([1, 2, u64::MAX])
        .map(eid)
        .collect()
}

fn position(sorted: &[u64], x: &EdgeId) -> Option<u32> {
    sorted.binary_search(&x.get()).ok().map(|i| i as u32)
}

#[test]
fn paged_rows_match_the_whole_file() {
    let (f, indexed, canonical) = many_edges();
    let resident = RowsSidecar::open(f.clone()).unwrap();
    assert!(!resident.is_paged());
    let r = paged(&f);
    assert!(r.is_paged());
    assert_eq!(r.edge_count(), indexed.len());
    assert_eq!(r.canonical_edge_count(), canonical.len());
    assert_eq!(r.version_count(), resident.version_count());
    assert_eq!(r.redirects(), resident.redirects());
    for v in 0..5u32 {
        let o = VersionOrd::new(v);
        assert_eq!(r.version_id(o), resident.version_id(o));
        assert_eq!(r.node_id(o), resident.node_id(o));
        assert_eq!(r.passage_range(o), resident.passage_range(o));
        assert_eq!(r.block_range(o), resident.block_range(o));
    }
    let e = indexed.len() as u32;
    let ords: Vec<u32> = (0..e + 3).collect();
    let pages = eid_pages(&r, &f, &ords);
    let ranges = r.edge_id_ranges(ords.iter().map(|&o| EdgeOrd::new(o)));
    assert_eq!(ranges.len(), 3);
    assert!(resident.edge_id_ranges([EdgeOrd::new(0)]).is_empty());
    for &o in &ords {
        let want = indexed.get(o as usize).copied().map(eid);
        let o = EdgeOrd::new(o);
        assert_eq!(r.edge_id(o, &pages).unwrap(), want);
        assert_eq!(resident.edge_id(o, &FetchedRanges::new()).unwrap(), want);
    }
    let section_bytes = 8 * (indexed.len() + canonical.len()) as u64;
    assert!(r.resident_bytes() + section_bytes <= resident.resident_bytes());
    let eids = probes(&indexed);
    let want: Vec<_> = eids
        .iter()
        .map(|x| position(&indexed, x).map(EdgeOrd::new))
        .collect();
    let ecks = probes(&canonical);
    let want_rows: Vec<_> = ecks.iter().map(|x| position(&canonical, x)).collect();
    for granule in [1, 100, 4096, 262_144] {
        let (got, rounds) = drive(&f, |k| r.find_edge_ords(&eids, k, granule)).unwrap();
        assert_eq!(got, want, "granule {granule}");
        assert!(rounds <= 16, "{rounds} rounds at granule {granule}");
        let unfetched = r.find_edge_ords(&eids, &FetchedRanges::new(), granule);
        assert!(unfetched.unwrap().done().is_err());
        let (got, _) = drive(&f, |k| r.find_canonical_edge_rows(&ecks, k, granule)).unwrap();
        assert_eq!(got, want_rows, "granule {granule}");
        let (got, rounds) = drive(&f, |k| resident.find_edge_ords(&eids, k, granule)).unwrap();
        assert_eq!((got, rounds), (want.clone(), 0));
    }
}

#[test]
fn a_key_search_fetches_only_the_granules_it_reads() {
    let (f, _, canonical) = many_edges();
    let r = paged(&f);
    let layout = NrmxLayout::parse(&f).unwrap();
    let eck = layout.section_range("eck").unwrap();
    let granule = 512;
    for x in [canonical[0], canonical[7777], *canonical.last().unwrap()] {
        let mut fetched = 0u64;
        let mut known = FetchedRanges::new();
        let row = loop {
            match r
                .find_canonical_edge_rows(&[eid(x)], &known, granule)
                .unwrap()
            {
                crate::paged::Search::Done(rows) => break rows[0],
                crate::paged::Search::Fetch(ranges) => {
                    for g in &ranges {
                        assert!(g.start >= eck.start && g.end <= eck.end, "{g:?}");
                        assert!(g.end - g.start <= 2 * granule, "{g:?}");
                        fetched += g.end - g.start;
                    }
                    known.merge(fetch(&f, ranges)).unwrap();
                }
            }
        };
        assert_eq!(
            row,
            canonical.iter().position(|&c| c == x).map(|i| i as u32)
        );
        assert!(
            fetched * 8 < eck.end - eck.start,
            "{fetched} bytes for one key"
        );
    }
}

#[test]
fn fetched_rows_pages_are_checked() {
    let (f, _, _) = many_edges();
    let r = paged(&f);
    let range = r.edge_id_ranges([EdgeOrd::new(5)])[0].clone();
    let mut b = f[range.start as usize..range.end as usize].to_vec();
    b[23] ^= 0x40;
    let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
    assert_eq!(
        r.check_edge_id_pages(&bad).unwrap_err().code(),
        ErrorCode::Corrupt
    );
    let err = r
        .edge_id(EdgeOrd::new(5), &FetchedRanges::new())
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Corrupt);
    let pages = eid_pages(&r, &f, &[0]);
    let missing = r.edge_id(EdgeOrd::new(PAGE_ENTRIES as u32), &pages);
    assert!(missing
        .unwrap_err()
        .to_string()
        .contains("internal planning error"));
    for (section, at) in [("eid", 8 * 9000 + 3), ("eck", 8 * 5000 + 7)] {
        let mut g = f.clone();
        let layout = NrmxLayout::parse(&g).unwrap();
        g[layout.section_range(section).unwrap().start as usize + at] ^= 0x01;
        let err = RowsSidecar::open(g).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Corrupt, "{section}");
    }
}

#[test]
fn empty_paged_rows() {
    let f = build_rows(ContainerParams::default(), &RowsInput::default()).unwrap();
    let r = paged(&f);
    assert_eq!(r.edge_count(), 0);
    assert!(r.edge_id_ranges([EdgeOrd::new(0)]).is_empty());
    assert_eq!(
        r.edge_id(EdgeOrd::new(0), &FetchedRanges::new()).unwrap(),
        None
    );
    let (rows, rounds) = drive(&f, |k| r.find_canonical_edge_rows(&[eid(1)], k, 64)).unwrap();
    assert_eq!((rows, rounds), (vec![None], 0));
}
