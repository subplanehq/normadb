use bytes::Bytes;
use normadb_types::{EdgeId, EdgeOrd, ErrorCode, VersionOrd};

use super::super::tests::input;
use super::super::{build_rows, RowsInput, RowsSidecar};
use super::LazyRowsSidecar;
use crate::container::{ContainerParams, NrmxLayout};
use crate::lazy::testing::{drive, fetch, paged_lazy_sections};
use crate::lazy::FetchedRanges;
use crate::paged::{PageSet, U64_PAGE_ENTRIES};

fn eid(x: u64) -> EdgeId {
    EdgeId::new(x).unwrap()
}

fn many_edges() -> (Vec<u8>, Vec<u64>, Vec<u64>) {
    let indexed: Vec<u64> = (0..(2 * U64_PAGE_ENTRIES + 123) as u64)
        .map(|i| 10 + i * 3)
        .collect();
    let canonical: Vec<u64> = (0..(3 * U64_PAGE_ENTRIES + 5) as u64)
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

fn paged(f: &[u8]) -> LazyRowsSidecar {
    LazyRowsSidecar::from_sections(&paged_lazy_sections(f)).unwrap()
}

fn eid_pages(r: &LazyRowsSidecar, f: &[u8], ords: &[u32]) -> PageSet {
    let plan = r.edge_id_pages(ords.iter().map(|&o| EdgeOrd::new(o)));
    r.load_eid_pages(&plan, &fetch(f, r.eid_fetch_ranges(&plan).unwrap()))
        .unwrap()
}

fn probes(sorted: &[u64]) -> Vec<EdgeId> {
    sorted
        .iter()
        .flat_map(|&x| [x - 1, x, x + 1])
        .chain([1, 2, u64::MAX])
        .map(eid)
        .collect()
}

#[test]
fn paged_rows_match_the_whole_file() {
    let (f, indexed, canonical) = many_edges();
    let whole = RowsSidecar::open(f.clone()).unwrap();
    let resident = LazyRowsSidecar::open(f.clone()).unwrap();
    assert!(!resident.is_paged());
    let r = paged(&f);
    assert!(r.is_paged());
    assert_eq!(r.edge_count(), whole.edge_count());
    assert_eq!(r.canonical_edge_count(), whole.canonical_edge_count());
    assert_eq!(r.version_count(), whole.version_count());
    assert_eq!(r.redirects(), whole.redirects());
    for v in 0..5u32 {
        let o = VersionOrd::new(v);
        assert_eq!(r.version_id(o), whole.version_id(o));
        assert_eq!(r.node_id(o), whole.node_id(o));
        assert_eq!(r.passage_range(o), whole.passage_range(o));
        assert_eq!(r.block_range(o), whole.block_range(o));
    }
    let e = indexed.len() as u32;
    let ords: Vec<u32> = (0..e + 3).collect();
    let pages = eid_pages(&r, &f, &ords);
    assert_eq!(pages.len(), 3);
    for &o in &ords {
        let o = EdgeOrd::new(o);
        assert_eq!(r.edge_id(o, &pages).unwrap(), whole.edge_id(o));
        assert_eq!(
            resident.edge_id(o, &PageSet::new()).unwrap(),
            whole.edge_id(o)
        );
    }
    let section_bytes = 8 * (indexed.len() + canonical.len()) as u64;
    assert!(r.resident_bytes() + section_bytes <= resident.resident_bytes());
    let eids = probes(&indexed);
    let want: Vec<_> = eids.iter().map(|&x| whole.find_edge_ord(x)).collect();
    let ecks = probes(&canonical);
    let want_rows: Vec<_> = ecks
        .iter()
        .map(|&x| whole.find_canonical_edge_row(x))
        .collect();
    for granule in [1, 100, 4096, 262_144] {
        let (got, rounds) = drive(&f, |k| r.find_edge_ords(&eids, k, granule)).unwrap();
        assert_eq!(got, want, "granule {granule}");
        assert!(rounds <= 16, "{rounds} rounds at granule {granule}");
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
fn rows_pages_are_checked_as_they_load() {
    let (f, _, _) = many_edges();
    let r = paged(&f);
    let plan = r.edge_id_pages([EdgeOrd::new(5)]);
    let range = r.eid_fetch_ranges(&plan).unwrap()[0].clone();
    let mut b = f[range.start as usize..range.end as usize].to_vec();
    b[23] ^= 0x40;
    let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
    assert_eq!(
        r.load_eid_pages(&plan, &bad).unwrap_err().code(),
        ErrorCode::Corrupt
    );
    let err = r.load_eid_pages(&plan, &FetchedRanges::new()).unwrap_err();
    assert_eq!(err.code(), ErrorCode::Corrupt);
    let pages = eid_pages(&r, &f, &[0]);
    let missing = r.edge_id(EdgeOrd::new(U64_PAGE_ENTRIES as u32), &pages);
    assert!(missing
        .unwrap_err()
        .to_string()
        .contains("internal planning error"));
    for (section, at) in [("eid", 8 * 9000 + 3), ("eck", 8 * 5000 + 7)] {
        let mut g = f.clone();
        let layout = NrmxLayout::parse(&g).unwrap();
        g[layout.section_range(section).unwrap().start as usize + at] ^= 0x01;
        let err = LazyRowsSidecar::open(g).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Corrupt, "{section}");
    }
}

#[test]
fn empty_paged_rows() {
    let f = build_rows(ContainerParams::default(), &RowsInput::default()).unwrap();
    let r = paged(&f);
    assert_eq!(r.edge_count(), 0);
    assert!(r.edge_id_pages([EdgeOrd::new(0)]).is_empty());
    assert_eq!(r.edge_id(EdgeOrd::new(0), &PageSet::new()).unwrap(), None);
    let (rows, rounds) = drive(&f, |k| r.find_canonical_edge_rows(&[eid(1)], k, 64)).unwrap();
    assert_eq!((rows, rounds), (vec![None], 0));
}
