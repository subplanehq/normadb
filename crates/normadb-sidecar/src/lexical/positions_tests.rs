use std::collections::BTreeMap;

use normadb_types::ErrorCode;
use roaring::RoaringBitmap;

use super::cursor::PostingsCursor;
use super::positions::{eligible_positions, PositionsIndex};
use super::*;
use crate::container::{ContainerParams, NrmxReader, NrmxWriter, SidecarKind};
use crate::lazy::testing::section;
use crate::lazy::FetchedRanges;

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

const VOCAB: [&str; 5] = ["a", "b", "c", "d", "e"];

fn corpus(seed: u64, passages: usize) -> Vec<Vec<Vec<u8>>> {
    let mut st = seed;
    (0..passages)
        .map(|_| {
            let n = usize::try_from(next(&mut st) % 12).unwrap();
            (0..n)
                .map(|_| {
                    let w = VOCAB[usize::try_from(next(&mut st) % 5).unwrap()];
                    w.as_bytes().to_vec()
                })
                .collect()
        })
        .collect()
}

fn brute_phrase(
    passages: &[Vec<Vec<u8>>],
    phrase: &[&str],
    eligible: &RoaringBitmap,
) -> RoaringBitmap {
    let mut out = RoaringBitmap::new();
    for (p, toks) in passages.iter().enumerate() {
        let p = u32::try_from(p).unwrap();
        if !eligible.contains(p) || phrase.is_empty() || toks.len() < phrase.len() {
            continue;
        }
        if toks.windows(phrase.len()).any(|w| {
            w.iter()
                .zip(phrase)
                .all(|(t, q)| t.as_slice() == q.as_bytes())
        }) {
            out.insert(p);
        }
    }
    out
}

fn sections(f: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let r = NrmxReader::open(f.to_vec()).unwrap();
    SidecarKind::Lexical
        .sections_at(r.header().kind_version)
        .unwrap()
        .iter()
        .map(|n| ((*n).to_owned(), r.section(n).unwrap().to_vec()))
        .collect()
}

fn rewrite(f: &[u8], name: &str, edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut s = sections(f);
    if let Some(b) = s.get_mut(name) {
        edit(b);
    }
    let mut w = NrmxWriter::new(SidecarKind::Lexical, ContainerParams::default());
    for n in SidecarKind::Lexical.sections_at(3).unwrap() {
        w.section(n, s.remove(*n).unwrap()).unwrap();
    }
    w.finish().unwrap()
}

/// The positions stored for every posting of a term.
fn read_positions(f: &[u8], terms: u32, info: &TermInfo) -> BTreeMap<u32, Vec<u32>> {
    let (post, pos) = (section(f, "post"), section(f, "pos"));
    let index = PositionsIndex::validate(section(f, "pidx"), terms, pos.len()).unwrap();
    let at = info.post_off as usize;
    let cursor = PostingsCursor::over(&post[at..at + info.post_len as usize], info);
    let mut every = RoaringBitmap::new();
    every.insert_range(0..100_000);
    eligible_positions(cursor, &pos[index.bounds(info).unwrap()], &every).unwrap()
}

#[test]
fn positions_add_two_sections_and_change_nothing_else() {
    let passages = corpus(7, 300);
    let plain = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let with = build_lexical(
        ContainerParams::default(),
        &passages,
        LexicalFormat::Positions,
    )
    .unwrap();
    let (p, w) = (sections(&plain), sections(&with));
    for name in SidecarKind::Lexical.section_names() {
        assert_eq!(p[*name], w[*name], "{name}");
    }
    assert!(!LazyLexicalSidecar::open(plain).unwrap().has_positions());
    let l = LazyLexicalSidecar::open(with.clone()).unwrap();
    assert!(l.has_positions());
    for word in VOCAB {
        let Some(info) = l.lookup_term(word.as_bytes()).unwrap() else {
            continue;
        };
        let mut want = BTreeMap::new();
        for (p, toks) in passages.iter().enumerate() {
            let at: Vec<u32> = toks
                .iter()
                .enumerate()
                .filter(|(_, t)| t.as_slice() == word.as_bytes())
                .map(|(i, _)| u32::try_from(i).unwrap())
                .collect();
            if !at.is_empty() {
                want.insert(u32::try_from(p).unwrap(), at);
            }
        }
        assert_eq!(read_positions(&with, l.term_count(), &info), want, "{word}");
    }
}

#[test]
fn phrase_passages_equal_a_brute_force_scan() {
    use crate::lazy::testing::{fetch, lazy_sections};
    let passages = corpus(11, 900);
    let f = build_lexical(
        ContainerParams::default(),
        &passages,
        LexicalFormat::Positions,
    )
    .unwrap();
    let resident = LazyLexicalSidecar::open(f.clone()).unwrap();
    let lazy = LazyLexicalSidecar::from_sections(&lazy_sections(&f)).unwrap();
    assert!(lazy.has_positions());
    let mut st = 99u64;
    for round in 0u32..200 {
        let len = 1 + usize::try_from(next(&mut st) % 4).unwrap();
        let phrase: Vec<&str> = (0..len)
            .map(|_| VOCAB[usize::try_from(next(&mut st) % 5).unwrap()])
            .collect();
        let eligible: RoaringBitmap = (0..900u32)
            .filter(|_| round.is_multiple_of(3) || !next(&mut st).is_multiple_of(3))
            .collect();
        let infos: Option<Vec<TermInfo>> = phrase
            .iter()
            .map(|t| resident.lookup_term(t.as_bytes()).unwrap())
            .collect();
        let want = brute_phrase(&passages, &phrase, &eligible);
        let Some(infos) = infos else {
            assert!(want.is_empty());
            continue;
        };
        assert_eq!(
            resident
                .phrase_passages(&infos, &eligible, &FetchedRanges::new())
                .unwrap(),
            want,
            "{phrase:?}"
        );
        let mut ranges = Vec::new();
        for info in &infos {
            ranges.extend(lazy.posting_fetch_range(info).unwrap());
            ranges.extend(lazy.positions_fetch_range(info).unwrap());
        }
        let fetched = fetch(&f, ranges);
        assert_eq!(
            lazy.phrase_passages(&infos, &eligible, &fetched).unwrap(),
            want,
            "{phrase:?}"
        );
    }
}

#[test]
fn phrase_matching_without_positions_is_corrupt() {
    let passages = corpus(3, 20);
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    let info = l.lookup_term(b"a").unwrap().unwrap();
    let all: RoaringBitmap = (0..20u32).collect();
    let e = l
        .phrase_passages(&[info], &all, &FetchedRanges::new())
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert!(e.message().contains("no token positions"));
    assert_eq!(
        l.positions_fetch_range(&info).unwrap_err().code(),
        ErrorCode::Corrupt
    );
}

#[test]
fn damaged_positions_are_rejected_without_panicking() {
    let passages = corpus(5, 200);
    let f = build_lexical(
        ContainerParams::default(),
        &passages,
        LexicalFormat::Positions,
    )
    .unwrap();
    let swapped = rewrite(&f, "pidx", |b| b[8] = 0);
    assert_eq!(
        LazyLexicalSidecar::open(swapped).unwrap_err().code(),
        ErrorCode::Corrupt
    );
    let short = rewrite(&f, "pos", Vec::clear);
    assert!(LazyLexicalSidecar::open(short).is_err());
    let all: RoaringBitmap = (0..200u32).collect();
    for at in 0..64usize {
        let damaged = rewrite(&f, "pos", |b| {
            if let Some(x) = b.get_mut(at) {
                *x = 0xff;
            }
        });
        let l = LazyLexicalSidecar::open(damaged).unwrap();
        for a in VOCAB {
            for b in VOCAB {
                let infos: Vec<TermInfo> = [a, b]
                    .iter()
                    .filter_map(|t| l.lookup_term(t.as_bytes()).unwrap())
                    .collect();
                let _ = l.phrase_passages(&infos, &all, &FetchedRanges::new());
            }
        }
    }
    let l = LazyLexicalSidecar::open(f).unwrap();
    let mut info = l.lookup_term(b"a").unwrap().unwrap();
    info.ordinal = u32::MAX;
    assert!(l
        .phrase_passages(&[info], &all, &FetchedRanges::new())
        .is_err());
}
