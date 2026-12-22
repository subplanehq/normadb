use std::collections::BTreeMap;

use super::*;
use crate::lazy::testing::{drive, section, sections_without};
use crate::lazy::FetchedRanges;
use crate::paged::Search;
use normadb_arith::hash::sha256;

fn lookup(u: &LazyUriSidecar, uri: &str) -> Option<NodeId> {
    match u.lookup(uri, &FetchedRanges::new(), 1).unwrap() {
        Search::Done(n) => n,
        Search::Fetch(r) => panic!("a resident lookup asked for {r:?}"),
    }
}

/// Every `(uri, node)` stored in `ustr`, in file order.
fn entries(f: &[u8]) -> Vec<(String, NodeId)> {
    let ustr = section(f, "ustr");
    let (mut out, mut buf, mut pos) = (Vec::new(), Vec::new(), 0);
    while pos < ustr.len() {
        let d = decode(&ustr, pos, &mut buf).unwrap();
        let uri = String::from_utf8(buf.clone()).unwrap();
        out.push((uri, NodeId::new(d.node).unwrap()));
        pos = d.next;
    }
    out
}

/// Checks that `f` stores exactly `uris`, and that the reader lists their
/// nodes in URI order.
fn assert_stores(u: &LazyUriSidecar, f: &[u8], uris: &[(String, NodeId)]) {
    let mut want = uris.to_vec();
    want.sort();
    assert_eq!(entries(f), want);
    let nodes: Vec<NodeId> = want.iter().map(|(_, n)| *n).collect();
    assert_eq!(paged_prefix(u, f, "", 1), nodes);
}

fn sample() -> Vec<(String, NodeId)> {
    (1..=100u32)
        .map(|i| {
            (
                format!(
                    "https://law.example.org/us/usc/title-{:03}/section/{}",
                    i % 37,
                    i
                ),
                NodeId::new(i).unwrap(),
            )
        })
        .chain([
            ("a".to_string(), NodeId::new(500).unwrap()),
            ("ab".to_string(), NodeId::new(501).unwrap()),
            (
                "https://law.example.org/".to_string(),
                NodeId::new(502).unwrap(),
            ),
        ])
        .collect()
}

#[test]
fn lookup_every_uri() {
    let s = sample();
    let f = build_uri(ContainerParams::default(), &s).unwrap();
    let u = LazyUriSidecar::open(f.clone()).unwrap();
    assert_eq!(section(&f, "uidx").len() / 8, 103usize.div_ceil(32));
    for (uri, n) in &s {
        assert_eq!(lookup(&u, uri), Some(*n), "{uri}");
    }
    for miss in [
        "",
        "0",
        "aa",
        "https://law.example.org",
        "https://law.example.org/us/usc/title-001/section/1x",
        "zzz",
    ] {
        assert_eq!(lookup(&u, miss), None, "{miss}");
    }
    assert_stores(&u, &f, &s);
}

#[test]
fn front_coding_shares_prefixes() {
    let s = sample();
    let f = build_uri(ContainerParams::default(), &s).unwrap();
    let ustr = section(&f, "ustr");
    let raw: usize = s.iter().map(|(u, _)| u.len() + 8).sum();
    assert!(ustr.len() < raw / 2, "{} vs {}", ustr.len(), raw);
    let uidx = section(&f, "uidx");
    for b in 0..uidx.len() / 8 {
        let off = u64_at(&uidx, b) as usize;
        assert_eq!(rd_u16(&ustr, off), 0);
    }
}

#[test]
fn bloom_negative_short_circuits() {
    let f = build_uri(ContainerParams::default(), &sample()).unwrap();
    let ufilt = BloomFilter::from_bytes(&section(&f, "ufilt")).unwrap();
    let u = LazyUriSidecar::from_sections(&sections_without(&f, &["ustr"])).unwrap();
    assert!(u.is_paged());
    let miss = (0..1000)
        .map(|i| format!("urn:absent:{i}"))
        .find(|m| !ufilt.may_contain_bytes(m.as_bytes()))
        .unwrap();
    assert_eq!(lookup(&u, &miss), None);
}

#[test]
fn deterministic_and_rejects_duplicates() {
    let s = sample();
    let a = build_uri(ContainerParams::default(), &s).unwrap();
    let mut r = s.clone();
    r.reverse();
    let b = build_uri(ContainerParams::default(), &r).unwrap();
    assert_eq!(sha256(&a), sha256(&b));
    let mut d = s;
    d.push(("a".into(), NodeId::new(9).unwrap()));
    assert!(build_uri(ContainerParams::default(), &d).is_err());
}

#[test]
fn empty() {
    let f = build_uri(ContainerParams::default(), &[]).unwrap();
    let u = LazyUriSidecar::open(f).unwrap();
    assert_eq!(lookup(&u, "x"), None);
}

#[test]
fn zero_copy_block_search_over_many_blocks() {
    let uris: Vec<(String, NodeId)> = (0..1000u32)
        .map(|i| {
            (
                format!("urn:x:{:03}/{}", i % 97, i),
                NodeId::new(i + 1).unwrap(),
            )
        })
        .collect();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let s = LazyUriSidecar::open(f.clone()).unwrap();
    assert!(section(&f, "uidx").len() / 8 > 30);
    assert_stores(&s, &f, &uris);
    for (u, n) in &uris {
        assert_eq!(lookup(&s, u), Some(*n), "{u}");
        assert_eq!(lookup(&s, &format!("{u}~")), None);
    }
    assert_eq!(lookup(&s, ""), None);
    assert_eq!(lookup(&s, "urn:x:000/0!"), None);
}

fn many_uris() -> Vec<(String, NodeId)> {
    (0..5000u32)
        .map(|i| {
            let uri = match i % 4 {
                0 => format!("https://law.example.org/us/usc/t{:02}/s{i}", i % 53),
                1 => format!("urn:lex:fr:loi:{:04}-§{i}", i % 211),
                2 => format!("/de/bgb/§{i}/absatz-ü{}", i % 7),
                _ => format!("a{}", "b".repeat((i % 40) as usize) + &i.to_string()),
            };
            (uri, NodeId::new(i + 1).unwrap())
        })
        .collect()
}

fn paged(f: &[u8]) -> LazyUriSidecar {
    LazyUriSidecar::from_sections(&crate::lazy::testing::paged_lazy_sections(f)).unwrap()
}

fn paged_lookup(u: &LazyUriSidecar, f: &[u8], uri: &str, granule: u64) -> (Option<NodeId>, usize) {
    drive(f, |k| u.lookup(uri, k, granule)).unwrap()
}

const GRANULES: [u64; 4] = [1, 97, 4096, 262_144];

#[test]
fn paged_uri_lookups_match_resident_ones() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let resident = LazyUriSidecar::open(f.clone()).unwrap();
    assert!(!resident.is_paged());
    let by_uri: BTreeMap<&str, NodeId> = uris.iter().map(|(u, n)| (u.as_str(), *n)).collect();
    let mut sorted: Vec<String> = uris.iter().map(|(u, _)| u.clone()).collect();
    sorted.sort();
    let per_page = URI_BLOCK * URI_PAGE_BLOCKS;
    let mut probes: Vec<String> = Vec::new();
    for (i, u) in sorted.iter().enumerate() {
        if i % 7 == 0 || i % URI_BLOCK == 0 || i % per_page == per_page - 1 {
            probes.push(u.clone());
            probes.push(format!("{u}~"));
            probes.push(format!("{u}\u{0}"));
            let mut short = u.clone();
            short.pop();
            probes.push(short);
        }
    }
    probes.extend(
        [
            "",
            "\u{0}",
            "0",
            "a",
            "zzzz",
            "\u{10ffff}",
            "https://law.example.org",
        ]
        .map(String::from),
    );
    let u = paged(&f);
    assert!(u.is_paged());
    let ustr = section(&f, "ustr").len() as u64;
    assert!(
        u.resident_bytes() * 20 < ustr,
        "{} vs {ustr}",
        u.resident_bytes()
    );
    for granule in GRANULES {
        for p in &probes {
            let want = by_uri.get(p.as_str()).copied();
            assert_eq!(paged_lookup(&u, &f, p, granule).0, want, "{p:?} {granule}");
            assert_eq!(
                drive(&f, |k| resident.lookup(p, k, granule)).unwrap(),
                (want, 0),
                "{p:?}"
            );
        }
    }
    for (uri, n) in &uris {
        let (got, rounds) = paged_lookup(&u, &f, uri, 4096);
        assert_eq!(got, Some(*n));
        assert!(rounds <= 12, "{rounds} rounds for {uri}");
    }
}

#[test]
fn a_uri_lookup_fetches_only_the_granules_it_reads() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let u = paged(&f);
    let ustr = crate::container::NrmxLayout::parse(&f)
        .unwrap()
        .section_range("ustr")
        .unwrap();
    let granule = 2048;
    for (uri, n) in uris.iter().step_by(611) {
        let mut known = FetchedRanges::new();
        let mut fetched = 0u64;
        let got = loop {
            match u.lookup(uri, &known, granule).unwrap() {
                Search::Done(got) => break got,
                Search::Fetch(ranges) => {
                    for r in &ranges {
                        assert!(r.start >= ustr.start && r.end <= ustr.end, "{r:?}");
                        fetched += r.end - r.start;
                    }
                    known
                        .merge(crate::lazy::testing::fetch(&f, ranges))
                        .unwrap();
                }
            }
        };
        assert_eq!(got, Some(*n));
        assert!(
            fetched * 4 < ustr.end - ustr.start,
            "{fetched} bytes for {uri}"
        );
    }
}

fn paged_prefix(u: &LazyUriSidecar, f: &[u8], prefix: &str, granule: u64) -> Vec<NodeId> {
    drive(f, |k| u.prefix_nodes(prefix, k, granule)).unwrap().0
}

fn page_count(u: &LazyUriSidecar, f: &[u8], prefix: &str, granule: u64) -> usize {
    drive(f, |k| u.prefix_page_count(prefix, k, granule))
        .unwrap()
        .0
}

#[test]
fn prefix_reads_match_a_filter_of_every_uri() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let mut sorted = uris;
    sorted.sort();
    let resident = LazyUriSidecar::open(f.clone()).unwrap();
    let u = paged(&f);
    let per_page = URI_BLOCK * URI_PAGE_BLOCKS;
    let mut probes: Vec<String> = [
        "",
        "a",
        "ab",
        "abbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "https://law.example.org/us/usc/t0",
        "https://law.example.org/us/usc/t07/",
        "urn:lex:fr:loi:0",
        "/de/bgb/§1",
        "/",
        "0",
        "zzzz",
        "\u{10ffff}",
    ]
    .map(String::from)
    .to_vec();
    for (i, (uri, _)) in sorted.iter().enumerate() {
        if i % per_page == 0 || i % per_page == per_page - 1 || i % 211 == 0 {
            probes.push(uri.clone());
            probes.push(uri.chars().take(uri.chars().count() / 2).collect());
        }
    }
    for p in &probes {
        let want: Vec<NodeId> = sorted
            .iter()
            .filter(|(uri, _)| uri.starts_with(p.as_str()))
            .map(|(_, n)| *n)
            .collect();
        let pages = page_count(&resident, &f, p, 1);
        assert!(want.is_empty() || pages > 0, "{p:?}");
        assert!(pages <= sorted.len().div_ceil(per_page), "{p:?}");
        assert_eq!(paged_prefix(&resident, &f, p, 1), want, "{p:?}");
        for granule in GRANULES {
            assert_eq!(paged_prefix(&u, &f, p, granule), want, "{p:?} {granule}");
            assert_eq!(page_count(&u, &f, p, granule), pages, "{p:?} {granule}");
        }
    }
    assert_eq!(page_count(&u, &f, "zzzz", 64), 0);
    assert_eq!(page_count(&u, &f, "", 64), sorted.len().div_ceil(per_page));
    let empty = build_uri(ContainerParams::default(), &[]).unwrap();
    assert_eq!(page_count(&paged(&empty), &empty, "a", 1), 0);
}

#[test]
fn damaged_uri_blocks_are_corrupt() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let layout = crate::container::NrmxLayout::parse(&f).unwrap();
    let ustr = layout.section_range("ustr").unwrap();
    let mut g = f.clone();
    g[ustr.start as usize + 1] ^= 0x04;
    let u = paged(&g);
    let first = sorted_first(&uris);
    let err = drive(&g, |k| u.lookup(&first, k, 64)).unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
    for at in [0usize, 5, 40_000, 70_000] {
        let mut g = f.clone();
        g[ustr.start as usize + at] ^= 0x04;
        let err = LazyUriSidecar::open(g).unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{at}");
    }
}

fn sorted_first(uris: &[(String, NodeId)]) -> String {
    uris.iter().map(|(u, _)| u.clone()).min().unwrap()
}

#[test]
fn empty_and_tiny_paged_uri() {
    let f = build_uri(ContainerParams::default(), &[]).unwrap();
    let u = paged(&f);
    assert_eq!(paged_lookup(&u, &f, "x", 1), (None, 0));
    let s = sample();
    let f = build_uri(ContainerParams::default(), &s).unwrap();
    let u = paged(&f);
    for (uri, n) in &s {
        assert_eq!(paged_lookup(&u, &f, uri, 1).0, Some(*n));
    }
}
