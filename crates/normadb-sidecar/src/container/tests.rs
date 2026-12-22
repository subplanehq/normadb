use super::*;
use bytes::Bytes;
use normadb_arith::hash::crc32c;
use normadb_types::Sha256;

use crate::lazy::NrmxSections;
use crate::le::{rd_u16, rd_u32, rd_u64};
use crate::spool::{StreamedFile, TempLocation, IO_BUFFER_BYTES};

use super::types::{encode_name, HEADER_LEN, KIND_VERSION};

const ALL_KINDS: [SidecarKind; 10] = [
    SidecarKind::Rows,
    SidecarKind::Temporal,
    SidecarKind::Bitmaps,
    SidecarKind::Graph,
    SidecarKind::Hints,
    SidecarKind::Vector,
    SidecarKind::Lexical,
    SidecarKind::Uri,
    SidecarKind::StatePatch,
    SidecarKind::DeltaPatch,
];

fn params() -> ContainerParams {
    ContainerParams {
        layout_epoch: 3,
        segment_id: 0x0102_0304_0506_0708,
        pack_sha256: [0xAB; 32],
    }
}

fn hints_file(a: Vec<u8>, b: Vec<u8>, c: Vec<u8>) -> Vec<u8> {
    let mut w = NrmxWriter::new(SidecarKind::Hints, params());
    w.section("hnode", a).unwrap();
    w.section("hday", b).unwrap();
    w.section("hmask", c).unwrap();
    w.section("hast", vec![]).unwrap();
    w.finish().unwrap()
}

#[test]
fn header_and_table_bytes() {
    let f = hints_file(vec![1, 2, 3], vec![], vec![9; 70]);
    assert_eq!(&f[0..4], b"NRMX");
    assert_eq!(rd_u16(&f, 4), 1);
    assert_eq!(rd_u16(&f, 6), 5);
    assert_eq!(rd_u32(&f, 8), 1);
    assert_eq!(rd_u32(&f, 12), 3);
    assert_eq!(rd_u64(&f, 16), 0x0102_0304_0506_0708);
    assert_eq!(rd_u32(&f, 24), 4);
    assert_eq!(rd_u32(&f, 28), 0);
    assert_eq!(&f[32..64], &[0xAB; 32]);
    assert_eq!(&f[64..72], b"hnode\0\0\0");
    assert_eq!(rd_u64(&f, 72), 192);
    assert_eq!(rd_u64(&f, 80), 3);
    assert_eq!(rd_u32(&f, 88), crc32c(&[1, 2, 3]));
    assert_eq!(rd_u32(&f, 92), 0);
    assert_eq!(&f[96..104], b"hday\0\0\0\0");
    assert_eq!(rd_u64(&f, 104), 256);
    assert_eq!(rd_u64(&f, 112), 0);
    assert_eq!(rd_u32(&f, 120), crc32c(&[]));
    assert_eq!(rd_u64(&f, 136), 256);
    assert_eq!(rd_u64(&f, 144), 70);
    assert_eq!(f.len(), 384);
    assert_eq!(&f[160..168], b"hast\0\0\0\0");
    assert_eq!(rd_u64(&f, 176), 0);
    assert!(f[326..].iter().all(|&b| b == 0));

    let r = NrmxReader::open_kind(f.clone(), SidecarKind::Hints).unwrap();
    assert_eq!(r.header().params, params());
    assert_eq!(&r.section("hnode").unwrap()[..], &[1, 2, 3]);
    assert!(r.section("hday").unwrap().is_empty());
    assert_eq!(r.section("hmask").unwrap().len(), 70);
    assert!(NrmxReader::open_kind(f, SidecarKind::Rows).is_err());
}

#[test]
fn every_section_is_aligned() {
    let f = hints_file(vec![7; 1], vec![7; 64], vec![7; 65]);
    let layout = NrmxLayout::parse(&f).unwrap();
    for e in &layout.sections {
        assert_eq!(e.offset % 64, 0);
    }
    assert_eq!(f.len() % 64, 0);
}

#[test]
fn tamper_detection() {
    let f = hints_file(vec![1, 2, 3], vec![4; 8], vec![5; 8]);
    let mut t = f.clone();
    t[192] ^= 1;
    assert!(NrmxReader::open(t).is_err());
    let mut t = f.clone();
    t[200] = 1;
    assert!(NrmxReader::open(t).is_err());
    for (at, v) in [(0usize, b'X'), (4, 2), (6, 99), (8, 2), (28, 1), (92, 1)] {
        let mut t = f.clone();
        t[at] = v;
        assert!(NrmxReader::open(t).is_err(), "byte {at}");
    }
    let mut t = f.clone();
    t[72] = 193;
    assert!(NrmxReader::open(t).is_err());
    assert!(NrmxReader::open(f[..f.len() - 64].to_vec()).is_err());
    assert!(NrmxReader::open(f[..100].to_vec()).is_err());
    let mut t = f;
    t.extend_from_slice(&[0; 64]);
    assert!(NrmxReader::open(t).is_err());
}

#[test]
fn range_read() {
    let f = hints_file(vec![1, 2, 3], vec![], vec![9; 70]);
    let header = NrmxLayout::parse_header(&f[..64]).unwrap();
    let n = NrmxLayout::prefix_len(&header);
    let layout = NrmxLayout::parse(&f[..n]).unwrap();
    let fetch = |name: &str| {
        let r = layout.section_range(name).unwrap();
        Bytes::copy_from_slice(&f[r.start as usize..r.end as usize])
    };
    let mask = fetch("hmask");
    layout.verify_section("hmask", &mask).unwrap();
    assert!(layout.verify_section("hmask", &mask[1..]).is_err());
    let with_hnode = |hnode: Bytes| {
        let sections = vec![
            ("hnode".to_owned(), hnode),
            ("hday".to_owned(), fetch("hday")),
            ("hmask".to_owned(), mask.clone()),
            ("hast".to_owned(), fetch("hast")),
        ];
        NrmxSections::new(layout.clone(), sections)
    };
    let s = with_hnode(fetch("hnode")).unwrap();
    assert_eq!(&s.resident("hnode").unwrap()[..], &[1, 2, 3]);
    assert_eq!(s.resident("hmask").unwrap(), mask);
    assert!(with_hnode(Bytes::from_static(&[1, 2, 4])).is_err());
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

fn in_memory_file(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) -> Vec<u8> {
    let mut w = NrmxWriter::new(kind, params());
    for (name, bytes, _) in sections {
        w.section(name, bytes.clone()).unwrap();
    }
    w.finish().unwrap()
}

fn streamed_file(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) -> StreamedFile {
    let mut w = StreamingNrmxWriter::new(kind, params(), TempLocation::system());
    for (name, bytes, spooled) in sections {
        if *spooled {
            let mut s = w.spool().unwrap();
            assert_eq!(s.len(), 0);
            for chunk in bytes.chunks(7919) {
                s.write_bytes(chunk).unwrap();
            }
            assert_eq!(s.len(), bytes.len() as u64);
            assert_eq!(s.crc32c(), crc32c(bytes));
            w.section_spool(name, s).unwrap();
        } else {
            w.section(name, bytes.clone()).unwrap();
        }
    }
    w.finish().unwrap()
}

fn assert_streamed_equals_in_memory(kind: SidecarKind, sections: &[(&str, Vec<u8>, bool)]) {
    let want = in_memory_file(kind, sections);
    let got = streamed_file(kind, sections);
    assert_eq!(got.size(), want.len() as u64);
    assert_eq!(got.sha256(), Sha256::digest(&want));
    assert_eq!(got.read_to_vec().unwrap(), want);
    NrmxReader::open_kind(want, kind).unwrap();
}

#[test]
fn streaming_writer_is_byte_identical() {
    let large = 3 * IO_BUFFER_BYTES + 17;
    let cases: Vec<Vec<(&str, Vec<u8>, bool)>> = vec![
        vec![
            ("hnode", vec![1, 2, 3], true),
            ("hday", vec![], false),
            ("hmask", vec![9; 70], true),
            ("hast", vec![], true),
        ],
        vec![
            ("hnode", vec![], true),
            ("hday", vec![], true),
            ("hmask", vec![], true),
            ("hast", vec![], true),
        ],
        vec![
            ("hnode", pattern(64, 1), true),
            ("hday", pattern(128, 2), false),
            ("hmask", pattern(63, 3), true),
            ("hast", pattern(65, 4), false),
        ],
        vec![
            ("hnode", pattern(large, 5), true),
            ("hday", pattern(1, 6), true),
            ("hmask", pattern(large + 64, 7), false),
            ("hast", pattern(large - 1, 8), true),
        ],
    ];
    for sections in &cases {
        assert_streamed_equals_in_memory(SidecarKind::Hints, sections);
    }
    let vector = vec![
        ("meta", pattern(32, 9), false),
        ("pord", pattern(4 * 1000, 10), true),
        ("codes", pattern(1000 * 24, 11), true),
        ("slot", pattern(4 * 1300, 12), true),
        ("cent", vec![], false),
        ("loff", vec![], false),
    ];
    assert_streamed_equals_in_memory(SidecarKind::Vector, &vector);
}

#[test]
fn streaming_writer_rejects_wrong_sections() {
    let mut w = StreamingNrmxWriter::new(SidecarKind::Hints, params(), TempLocation::system());
    assert_eq!(w.location(), &TempLocation::system());
    w.section("hnode", vec![]).unwrap();
    assert!(w.section("hnode", vec![1]).is_err());
    let spool = w.spool().unwrap();
    assert!(w.section_spool("toolongname", spool).is_err());
    assert!(w.finish().is_err());
    let mut w = StreamingNrmxWriter::new(SidecarKind::Hints, params(), TempLocation::system());
    for name in ["hday", "hnode", "hmask", "hast"] {
        w.section(name, vec![]).unwrap();
    }
    assert!(w.finish().is_err());
}

#[test]
fn writer_rejects_wrong_sections() {
    let mut w = NrmxWriter::new(SidecarKind::Hints, params());
    w.section("hnode", vec![]).unwrap();
    assert!(w.finish().is_err());
    let mut w = NrmxWriter::new(SidecarKind::Hints, params());
    assert!(w.section("toolongname", vec![]).is_err());
}

#[test]
fn bitmap_directory_round_trip() {
    let mut b = BitmapDirectoryBuilder::new();
    b.insert("b", 5);
    b.insert("a", 1);
    b.insert("a", 70_000);
    b.insert("ab", 2);
    let (dir, data) = b.encode().unwrap();
    assert_eq!(rd_u32(&dir, 0), 3);
    assert_eq!(rd_u16(&dir, 4), 1);
    assert_eq!(dir[6], b'a');
    let d = BitmapDirectory::parse(Bytes::from(dir), Bytes::from(data)).unwrap();
    let keys: Vec<&[u8]> = d.keys().collect();
    assert_eq!(keys, vec![&b"a"[..], b"ab", b"b"]);
    let a = d.get(b"a").unwrap().unwrap();
    assert_eq!(a.iter().collect::<Vec<_>>(), vec![1, 70_000]);
    assert!(d.get(b"c").unwrap().is_none());
    assert!(d.get(b"").unwrap().is_none());
    for key in [&b"a"[..], b"ab", b"b", b"c", b""] {
        let first = d.decoded(key).unwrap().cloned();
        assert_eq!(first, d.get(key).unwrap());
        assert_eq!(d.clone().decoded(key).unwrap().cloned(), first);
    }
    let cached = d.decoded(b"a").unwrap().unwrap();
    assert!(std::ptr::eq(cached, d.decoded(b"a").unwrap().unwrap()));
}

#[test]
fn empty_bitmap_directory() {
    let (dir, data) = BitmapDirectoryBuilder::new().encode().unwrap();
    assert_eq!(dir, vec![0, 0, 0, 0]);
    assert!(data.is_empty());
    let d = BitmapDirectory::parse(Bytes::from(dir), Bytes::from(data)).unwrap();
    assert!(d.is_empty());
}

#[test]
fn exhaustive_from_code_matches_the_kind_table() {
    for code in 0..=u16::MAX {
        let linear = ALL_KINDS.into_iter().find(|k| k.code() == code);
        assert_eq!(SidecarKind::from_code(code).ok(), linear, "code {code}");
    }
}

#[test]
fn byte_name_match_equals_name_str_comparison() {
    let probes = [
        "", "v", "vi", "vid", "vidk", "vidkx", "dir", "data", "metaXXXX", "ufilt",
    ];
    for kind in ALL_KINDS {
        for name in kind.section_names() {
            let e = SectionEntry {
                name: encode_name(name).unwrap(),
                offset: 0,
                length: 0,
                crc32c: 0,
            };
            for probe in probes.iter().chain(kind.section_names()) {
                assert_eq!(
                    e.is_named(probe),
                    e.name_str() == *probe,
                    "{name} vs {probe}"
                );
            }
        }
    }
    let full = SectionEntry {
        name: *b"abcdefgh",
        offset: 0,
        length: 0,
        crc32c: 0,
    };
    assert!(full.is_named("abcdefgh"));
    assert!(!full.is_named("abcdefg"));
    assert!(!full.is_named("abcdefghi"));
}

#[test]
fn kind_versions_are_checked_per_kind() {
    for kind in ALL_KINDS {
        let accepted = kind.current_kind_versions();
        let expected: &[u32] = if kind == SidecarKind::Lexical {
            &[2, 3]
        } else {
            &[1]
        };
        assert_eq!(accepted, expected);
        assert!(accepted.contains(&kind.current_kind_version()));
        for &v in accepted {
            assert_eq!(kind.classify_kind_version(v), Some(KindVersion::Current));
            assert!(kind.sections_at(v).is_some());
        }
        assert_eq!(
            kind.sections_at(kind.current_kind_version()),
            Some(kind.section_names())
        );
    }
    assert_eq!(
        SidecarKind::Lexical.sections_at(LEXICAL_POSITIONS_KIND_VERSION),
        Some(&["meta", "dlen", "tidx", "tdir", "post", "pidx", "pos"][..])
    );
    assert_eq!(
        SidecarKind::Lexical.sections_at(1),
        Some(SidecarKind::Lexical.section_names())
    );
    assert_eq!(SidecarKind::Lexical.sections_at(4), None);
    assert_eq!(SidecarKind::Lexical.stale_kind_versions(), &[1]);
    assert_eq!(
        SidecarKind::Lexical.classify_kind_version(1),
        Some(KindVersion::Stale)
    );
    assert_eq!(SidecarKind::Lexical.classify_kind_version(0), None);
    assert_eq!(
        SidecarKind::Lexical.classify_kind_version(3),
        Some(KindVersion::Current)
    );
    assert_eq!(SidecarKind::Lexical.classify_kind_version(4), None);
    assert_eq!(SidecarKind::Rows.classify_kind_version(2), None);
    assert_eq!(
        SidecarKind::from_sidecar_name("lexical.body"),
        Some(SidecarKind::Lexical)
    );
    assert_eq!(
        SidecarKind::from_sidecar_name("vector.default"),
        Some(SidecarKind::Vector)
    );
    assert_eq!(
        SidecarKind::from_sidecar_name("graph.out"),
        Some(SidecarKind::Graph)
    );
    assert_eq!(SidecarKind::from_sidecar_name("unknown"), None);
    assert_eq!(SidecarKind::from_code(10).unwrap(), SidecarKind::DeltaPatch);
    assert_eq!(
        SidecarKind::DeltaPatch.section_names(),
        ["meta", "vseg", "vid", "vstate", "soff", "srec", "eseg", "eid"]
    );
    let mut f = hints_file(vec![1], vec![], vec![]);
    assert!(NrmxReader::open(f.clone()).is_ok());
    for bad in [0u32, 2, u32::MAX] {
        f[8..12].copy_from_slice(&bad.to_le_bytes());
        let e = NrmxReader::open(f.clone()).unwrap_err();
        assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt);
        assert!(NrmxLayout::parse_header(&f).is_err());
    }
}

#[test]
fn lexical_kind_version_one_is_stale_not_corrupt() {
    let f = crate::lexical::build_lexical(
        ContainerParams::default(),
        &[vec![b"a".to_vec()]],
        crate::LexicalFormat::Plain,
    )
    .unwrap();
    assert_eq!(rd_u32(&f, 8), LEXICAL_KIND_VERSION);
    assert!(NrmxReader::open(f.clone()).is_ok());
    let mut old = f.clone();
    old[8..12].copy_from_slice(&1u32.to_le_bytes());
    let header = NrmxLayout::parse_header(&old).unwrap();
    assert_eq!(header.kind_version, 1);
    assert_eq!(header.version_state(), KindVersion::Stale);
    assert_eq!(
        header.stale(),
        Some(StaleSidecar {
            kind: SidecarKind::Lexical,
            kind_version: 1,
            current_version: LEXICAL_KIND_VERSION,
        })
    );
    let layout = NrmxLayout::parse(&old).unwrap();
    assert_eq!(layout.header.stale(), header.stale());
    let e = NrmxReader::open(old.clone()).unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::Unavailable);
    assert!(is_stale_sidecar(&e), "{e:?}");
    assert!(e.message().contains("kind version 1"));
    assert!(e.message().contains("kind version 2"));
    let e = crate::LazyLexicalSidecar::open(old.clone()).unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::Unavailable);
    assert!(is_stale_sidecar(&e));
    let future = LEXICAL_POSITIONS_KIND_VERSION + 1;
    let mut unknown = f;
    unknown[8..12].copy_from_slice(&future.to_le_bytes());
    let e = NrmxReader::open(unknown.clone()).unwrap_err();
    assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt);
    assert!(!is_stale_sidecar(&e));
    assert!(NrmxLayout::parse_header(&unknown).is_err());
}

#[test]
fn lexical_positions_select_kind_version_three_and_back() {
    let passages = [vec![b"a".to_vec(), b"b".to_vec()]];
    let plain = crate::lexical::build_lexical(
        ContainerParams::default(),
        &passages,
        crate::LexicalFormat::Plain,
    )
    .unwrap();
    let with = crate::lexical::build_lexical(
        ContainerParams::default(),
        &passages,
        crate::LexicalFormat::Positions,
    )
    .unwrap();
    assert_eq!(rd_u32(&plain, 8), LEXICAL_KIND_VERSION);
    assert_eq!(rd_u32(&with, 8), LEXICAL_POSITIONS_KIND_VERSION);
    let r = NrmxReader::open(with.clone()).unwrap();
    assert_eq!(r.header().version_state(), KindVersion::Current);
    assert_eq!(r.header().stale(), None);
    let mut mislabelled = with;
    mislabelled[8..12].copy_from_slice(&LEXICAL_KIND_VERSION.to_le_bytes());
    assert_eq!(
        NrmxReader::open(mislabelled).unwrap_err().code(),
        normadb_types::ErrorCode::Corrupt
    );
    let mut w = NrmxWriter::new(SidecarKind::Lexical, ContainerParams::default());
    for name in ["meta", "dlen", "tidx", "tdir", "post", "pidx"] {
        w.section(name, Vec::new()).unwrap();
    }
    assert!(w.finish().is_err());
}

#[test]
fn untrusted_section_count_does_not_overflow_prefix_len() {
    assert!(NrmxLayout::parse_header(&[0u8; HEADER_LEN - 1]).is_err());
    let header = NrmxHeader {
        kind: SidecarKind::Rows,
        kind_version: KIND_VERSION,
        params: ContainerParams::default(),
        section_count: u32::MAX,
    };
    assert!(NrmxLayout::prefix_len(&header) >= HEADER_LEN);
    let e = SectionEntry {
        name: [0; 8],
        offset: u64::MAX - 1,
        length: 10,
        crc32c: 0,
    };
    assert_eq!(e.range().end, u64::MAX);
}
