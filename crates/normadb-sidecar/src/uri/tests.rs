use super::*;
use normadb_arith::hash::sha256;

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
    let u = UriSidecar::open(f).unwrap();
    assert_eq!(u.block_count(), 103usize.div_ceil(32));
    for (uri, n) in &s {
        assert_eq!(u.lookup(uri).unwrap(), Some(*n), "{uri}");
    }
    for miss in [
        "",
        "0",
        "aa",
        "https://law.example.org",
        "https://law.example.org/us/usc/title-001/section/1x",
        "zzz",
    ] {
        assert_eq!(u.lookup(miss).unwrap(), None, "{miss}");
    }
    let mut want: Vec<(String, NodeId)> = s;
    want.sort();
    assert_eq!(u.entries().unwrap(), want);
}

#[test]
fn front_coding_shares_prefixes() {
    let s = sample();
    let f = build_uri(ContainerParams::default(), &s).unwrap();
    let r = NrmxReader::open(f).unwrap();
    let ustr = r.section("ustr").unwrap();
    let raw: usize = s.iter().map(|(u, _)| u.len() + 8).sum();
    assert!(ustr.len() < raw / 2, "{} vs {}", ustr.len(), raw);
    let uidx = r.section("uidx").unwrap();
    for b in 0..uidx.len() / 8 {
        let off = u64_at(&uidx, b) as usize;
        assert_eq!(rd_u16(&ustr, off), 0);
    }
}

#[test]
fn bloom_negative_short_circuits() {
    let f = build_uri(ContainerParams::default(), &sample()).unwrap();
    let u = UriSidecar::open(f).unwrap();
    let miss = (0..1000)
        .map(|i| format!("urn:absent:{i}"))
        .find(|m| !u.ufilt.may_contain_bytes(m.as_bytes()))
        .unwrap();
    assert_eq!(u.lookup(&miss).unwrap(), None);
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
    let u = UriSidecar::open(f).unwrap();
    assert_eq!(u.lookup("x").unwrap(), None);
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
    let s = UriSidecar::open(f).unwrap();
    assert!(s.block_count() > 30);
    let mut sorted = uris.clone();
    sorted.sort();
    assert_eq!(s.entries().unwrap(), sorted);
    for (u, n) in &uris {
        assert_eq!(s.lookup(u).unwrap(), Some(*n), "{u}");
        assert_eq!(s.lookup(&format!("{u}~")).unwrap(), None);
    }
    assert_eq!(s.lookup("").unwrap(), None);
    assert_eq!(s.lookup("urn:x:000/0!").unwrap(), None);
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

fn paged(f: &[u8], chunk: u64) -> LazyUriSidecar {
    use crate::lazy::testing::{paged_lazy_sections, stream_open};
    stream_open(
        f,
        LazyUriSidecar::opener(&paged_lazy_sections(f)).unwrap(),
        chunk,
    )
    .unwrap()
}

fn paged_lookup(u: &LazyUriSidecar, f: &[u8], uri: &str) -> Option<NodeId> {
    let plan = u.lookup_pages(uri);
    assert!(plan.len() <= 1);
    let fetched = crate::lazy::testing::fetch(f, u.fetch_ranges(&plan).unwrap());
    let pages = u.load_pages(&plan, &fetched).unwrap();
    u.lookup(uri, &pages).unwrap()
}

#[test]
fn paged_uri_lookups_match_the_whole_file() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let whole = UriSidecar::open(f.clone()).unwrap();
    let resident = LazyUriSidecar::open(f.clone()).unwrap();
    assert!(!resident.is_paged());
    let mut sorted: Vec<String> = uris.iter().map(|(u, _)| u.clone()).collect();
    sorted.sort();
    let per_page = URI_BLOCK * URI_PAGE_BLOCKS;
    let mut probes: Vec<String> = Vec::new();
    for (i, u) in sorted.iter().enumerate() {
        probes.push(u.clone());
        if i % per_page == 0 || i % per_page == per_page - 1 || i % 97 == 0 {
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
    for chunk in [1, 50_000, u64::MAX] {
        let u = paged(&f, chunk);
        assert!(u.is_paged());
        assert_eq!(u.page_count(), sorted.len().div_ceil(per_page));
        for p in &probes {
            let want = whole.lookup(p).unwrap();
            assert_eq!(paged_lookup(&u, &f, p), want, "{p:?}");
            assert_eq!(resident.lookup(p, &PageSet::new()).unwrap(), want, "{p:?}");
        }
        let ustr = NrmxReader::open(f.clone())
            .unwrap()
            .section("ustr")
            .unwrap()
            .len() as u64;
        assert!(
            u.resident_bytes() * 50 < ustr,
            "{} vs {ustr}",
            u.resident_bytes()
        );
    }
    for (uri, n) in &uris {
        assert_eq!(paged_lookup(&paged(&f, u64::MAX), &f, uri), Some(*n));
    }
}

fn paged_prefix(u: &LazyUriSidecar, f: &[u8], prefix: &str) -> Vec<NodeId> {
    let plan = u.prefix_pages(prefix);
    let fetched = crate::lazy::testing::fetch(f, u.fetch_ranges(&plan).unwrap());
    let pages = u.load_pages(&plan, &fetched).unwrap();
    u.prefix_nodes(prefix, &pages).unwrap()
}

#[test]
fn prefix_reads_match_a_filter_of_every_uri() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let mut sorted = uris;
    sorted.sort();
    let resident = LazyUriSidecar::open(f.clone()).unwrap();
    let u = paged(&f, 50_000);
    let per_page = URI_BLOCK * URI_PAGE_BLOCKS;
    let mut probes: Vec<String> = [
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
        assert_eq!(paged_prefix(&u, &f, p), want, "{p:?}");
        let plan = resident.prefix_pages(p);
        assert_eq!(
            resident.prefix_nodes(p, &PageSet::new()).unwrap(),
            want,
            "{p:?}"
        );
        assert!(want.is_empty() || !plan.is_empty(), "{p:?}");
    }
    assert!(u.prefix_pages("zzzz").is_empty());
    let empty = build_uri(ContainerParams::default(), &[]).unwrap();
    assert!(paged(&empty, 1).prefix_pages("a").is_empty());
}

#[test]
fn damaged_uri_pages_are_corrupt() {
    let uris = many_uris();
    let f = build_uri(ContainerParams::default(), &uris).unwrap();
    let u = paged(&f, u64::MAX);
    let probe = &uris[1234].0;
    let plan = u.lookup_pages(probe);
    let range = u.fetch_ranges(&plan).unwrap()[0].clone();
    let mut b = f[range.start as usize..range.end as usize].to_vec();
    b[100] ^= 0x20;
    let bad = FetchedRanges::from_pieces(vec![(range, Bytes::from(b))]).unwrap();
    let err = u.load_pages(&plan, &bad).unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
    let err = u.lookup(probe, &PageSet::new()).unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);

    let layout = crate::container::NrmxLayout::parse(&f).unwrap();
    let start = layout.section_range("ustr").unwrap().start as usize;
    for at in [0usize, 5, 40_000, 70_000] {
        let mut g = f.clone();
        g[start + at] ^= 0x04;
        let sections = crate::lazy::testing::paged_lazy_sections(&g);
        let err = crate::lazy::testing::stream_open(
            &g,
            LazyUriSidecar::opener(&sections).unwrap(),
            50_000,
        )
        .unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt, "{at}");
    }
}

#[test]
fn empty_and_tiny_paged_uri() {
    let f = build_uri(ContainerParams::default(), &[]).unwrap();
    let u = paged(&f, 1);
    assert_eq!(u.page_count(), 0);
    assert!(u.lookup_pages("x").is_empty());
    assert_eq!(u.lookup("x", &PageSet::new()).unwrap(), None);
    let s = sample();
    let f = build_uri(ContainerParams::default(), &s).unwrap();
    let u = paged(&f, 1);
    assert_eq!(u.page_count(), 1);
    for (uri, n) in &s {
        assert_eq!(paged_lookup(&u, &f, uri), Some(*n));
    }
}
