use super::*;
use bytes::Bytes;
use normadb_arith::bm25::bm25_score_q;
use normadb_arith::hash::sha256;
use normadb_types::{PassageOrd, Result};
use roaring::RoaringBitmap;

use super::cursor::PostingsCursor;
use super::dict::posting_bounds;
use crate::container::ContainerParams;
use crate::lazy::testing::section;
use crate::lazy::FetchedRanges;
use crate::le::{corrupt, to_u64};
use crate::paged::{PagePlan, PageSet, U32_PAGE_ENTRIES};

fn toks(s: &str) -> Vec<Vec<u8>> {
    s.split_whitespace()
        .map(|t| t.as_bytes().to_vec())
        .collect()
}

fn bm25_term_score(stats: Bm25Stats, params: Bm25Params, tf: u32, dl: u32) -> Result<u64> {
    bm25_score_q(
        stats.docs,
        stats.total_len,
        stats.df,
        tf,
        dl,
        params.k1_milli,
        params.b_milli,
    )
}

static NOTHING_FETCHED: FetchedRanges = FetchedRanges::new();

fn doc_len(l: &LazyLexicalSidecar, p: u32) -> Option<u32> {
    l.doc_len(PassageOrd::new(p), &PageSet::new()).unwrap()
}

fn postings<'a>(l: &'a LazyLexicalSidecar, info: &TermInfo) -> PostingsCursor<'a> {
    let bounds = posting_bounds(info, l.post.len()).unwrap();
    PostingsCursor::over(l.post.get(bounds, &NOTHING_FETCHED).unwrap(), info)
}

fn eligible_pairs(
    l: &LazyLexicalSidecar,
    info: &TermInfo,
    g: &RoaringBitmap,
    fetched: &FetchedRanges,
) -> Vec<(PassageOrd, u32)> {
    let mut out = Vec::new();
    l.for_each_eligible_posting(info, g, fetched, |p, tf| {
        out.push((p, tf));
        Ok(())
    })
    .unwrap();
    out
}

fn read_postings(l: &LazyLexicalSidecar, info: &TermInfo) -> Vec<(PassageOrd, u32)> {
    let mut c = postings(l, info);
    let all: Vec<_> = std::iter::from_fn(|| c.next_posting().unwrap()).collect();
    assert_eq!(all.len(), info.df as usize);
    all
}

fn score_term(
    l: &LazyLexicalSidecar,
    info: &TermInfo,
    stats: Bm25Stats,
    params: Bm25Params,
) -> Vec<(PassageOrd, u64)> {
    let scorer = Bm25TermScorer::new(stats, params).unwrap();
    read_postings(l, info)
        .into_iter()
        .map(|(p, tf)| {
            let dl = doc_len(l, p.get()).unwrap();
            (p, scorer.score(tf, dl).unwrap())
        })
        .collect()
}

fn dictionary(l: &LazyLexicalSidecar) -> Vec<Vec<u8>> {
    let mut cur: Vec<u8> = Vec::new();
    let mut pos = 0;
    (0..l.term_count())
        .map(|i| {
            let e = l.dict.entry(pos, i).unwrap();
            cur.truncate(e.shared);
            cur.extend_from_slice(e.suffix);
            pos = e.next;
            cur.clone()
        })
        .collect()
}

#[test]
fn small_round_trip_and_block_layout() {
    let passages = vec![toks("a b a"), toks(""), toks("b c"), toks("a")];
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f.clone()).unwrap();
    assert_eq!(l.docs(), 4);
    assert_eq!(l.term_count(), 3);
    assert_eq!(l.dict.total_len, 6);
    assert_eq!(doc_len(&l, 0), Some(3));
    assert_eq!(doc_len(&l, 1), Some(0));
    assert_eq!(doc_len(&l, 4), None);
    let a = l.lookup_term(b"a").unwrap().unwrap();
    assert_eq!(a.df, 2);
    assert_eq!(
        read_postings(&l, &a),
        vec![(PassageOrd::new(0), 2), (PassageOrd::new(3), 1)]
    );
    let post = section(&f, "post");
    let blk = &post[a.post_off as usize..(a.post_off + u64::from(a.post_len)) as usize];
    assert_eq!(blk, &[3, 0, 0, 0, 1, 2, 1, 0, 0b1101, 0b01]);
    let c = l.lookup_term(b"c").unwrap().unwrap();
    let blk = &post[c.post_off as usize..(c.post_off + u64::from(c.post_len)) as usize];
    assert_eq!(blk, &[2, 0, 0, 0, 0, 2, 0, 0, 3]);
    assert!(l.lookup_term(b"d").unwrap().is_none());
    assert!(l.lookup_term(b"").unwrap().is_none());
}

/// A lexical read that range-reads `post` visits exactly the postings of an
/// all-resident read, fetches only the term's posting list, and rejects a
/// missing or damaged posting list as `corrupt`.
#[test]
fn range_read_postings_equal_resident_postings() {
    use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
    let p_count = 700usize;
    let terms: Vec<String> = (0..150).map(|k| format!("t{k:03}")).collect();
    let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
        .map(|p| {
            terms
                .iter()
                .enumerate()
                .filter(|(k, _)| p % (k % 9 + 1) == 0)
                .flat_map(|(k, t)| std::iter::repeat_n(t.as_bytes().to_vec(), 1 + (p + k) % 3))
                .collect()
        })
        .collect();
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let lazy = LazyLexicalSidecar::from_sections(&lazy_sections(&f)).unwrap();
    let resident = LazyLexicalSidecar::open(f.clone()).unwrap();
    assert!(lazy.resident_bytes() < to_u64(f.len()));
    assert_eq!(lazy.docs() as usize, p_count);
    assert_eq!(resident.docs() as usize, p_count);
    for (p, tokens) in passages.iter().enumerate() {
        let want = Some(tokens.len() as u32);
        assert_eq!(doc_len(&lazy, p as u32), want);
        assert_eq!(doc_len(&resident, p as u32), want);
    }
    for (k, t) in terms.iter().enumerate() {
        let info = resident.lookup_term(t.as_bytes()).unwrap().unwrap();
        assert_eq!(lazy.lookup_term(t.as_bytes()).unwrap(), Some(info));
        let g: RoaringBitmap = (0..p_count as u32)
            .filter(|p| !(p + k as u32).is_multiple_of(4))
            .collect();
        let want: Vec<(PassageOrd, u32)> = (0..p_count)
            .filter(|p| p % (k % 9 + 1) == 0 && g.contains(*p as u32))
            .map(|p| (PassageOrd::new(p as u32), 1 + ((p + k) % 3) as u32))
            .collect();
        let r = lazy.posting_fetch_range(&info).unwrap().unwrap();
        assert_eq!(r.end - r.start, u64::from(info.post_len));
        let fetched = fetch(&f, vec![r.clone()]);
        assert_eq!(eligible_pairs(&lazy, &info, &g, &fetched), want, "{t}");
        assert_eq!(resident.posting_fetch_range(&info).unwrap(), None);
        assert_eq!(eligible_pairs(&resident, &info, &g, &NOTHING_FETCHED), want);
        assert_unfetched(|| {
            lazy.for_each_eligible_posting(&info, &g, &FetchedRanges::new(), |_, _| Ok(()))
        });
        let mut b = f[r.start as usize..r.end as usize].to_vec();
        b[7] = 1;
        let bad = FetchedRanges::from_pieces(vec![(r, Bytes::from(b))]).unwrap();
        let err = lazy
            .for_each_eligible_posting(&info, &g, &bad, |_, _| Ok(()))
            .unwrap_err();
        assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
    }
    assert_eq!(lazy.lookup_term(b"absent").unwrap(), None);
}

#[test]
fn many_terms_and_long_lists() {
    let p_count = 1000usize;
    let terms: Vec<String> = (0..300)
        .map(|k| format!("term{:04}x", k * 7 % 300))
        .collect();
    let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
        .map(|p| {
            let mut v = Vec::new();
            for (k, t) in terms.iter().enumerate() {
                if p % (k % 7 + 1) == 0 {
                    let tf = if k % 2 == 0 { 1 + p % 3 } else { 1 };
                    for _ in 0..tf {
                        v.push(t.as_bytes().to_vec());
                    }
                }
            }
            v
        })
        .collect();
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f.clone()).unwrap();
    assert_eq!(l.term_count(), 300);
    assert!(dictionary(&l).windows(2).all(|w| w[0] < w[1]));
    for (k, t) in terms.iter().enumerate() {
        let info = l.lookup_term(t.as_bytes()).unwrap().unwrap();
        let want: Vec<(PassageOrd, u32)> = (0..p_count)
            .filter(|p| p % (k % 7 + 1) == 0)
            .map(|p| {
                let tf = if k % 2 == 0 { 1 + p % 3 } else { 1 };
                (PassageOrd::new(p as u32), tf as u32)
            })
            .collect();
        assert!(want.len() > POSTING_BLOCK);
        assert_eq!(info.df as usize, want.len());
        assert_eq!(read_postings(&l, &info), want, "{t}");
        let mut c = postings(&l, &info);
        for target in [0u32, 1, 127, 128, 129, 500, 777, 998, 999] {
            let expect = want.iter().find(|x| x.0.get() >= target).copied();
            assert_eq!(c.advance_to(PassageOrd::new(target)).unwrap(), expect);
        }
        assert_eq!(c.advance_to(PassageOrd::new(1000)).unwrap(), None);
    }
    assert!(l.lookup_term(b"term").unwrap().is_none());
    assert!(l.lookup_term(b"term0000").unwrap().is_none());
    assert!(l.lookup_term(b"zzz").unwrap().is_none());
    let shuffled: Vec<Vec<Vec<u8>>> = passages
        .iter()
        .map(|v| {
            let mut v = v.clone();
            v.reverse();
            v
        })
        .collect();
    let g = build_lexical(ContainerParams::default(), &shuffled, LexicalFormat::Plain).unwrap();
    assert_eq!(sha256(&f), sha256(&g));
}

#[test]
fn advance_skips_blocks_without_decoding() {
    let passages: Vec<Vec<Vec<u8>>> = (0..1000).map(|_| toks("x")).collect();
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    let info = l.lookup_term(b"x").unwrap().unwrap();
    let mut c = postings(&l, &info);
    assert_eq!(
        c.advance_to(PassageOrd::new(900)).unwrap(),
        Some((PassageOrd::new(900), 1))
    );
    assert_eq!(c.docs.first().copied(), Some(896));
    assert_eq!(
        c.advance_to(PassageOrd::new(10)).unwrap(),
        Some((PassageOrd::new(900), 1))
    );
    assert_eq!(c.next_posting().unwrap(), Some((PassageOrd::new(900), 1)));
    assert_eq!(c.next_posting().unwrap(), Some((PassageOrd::new(901), 1)));
    let mut rest = 0;
    while c.next_posting().unwrap().is_some() {
        rest += 1;
    }
    assert_eq!(rest, 98);
}

#[test]
fn long_tokens_are_discarded() {
    let long = vec![b'a'; 256];
    let ok = vec![b'b'; 255];
    let passages = vec![vec![long.clone(), ok.clone(), b"c".to_vec()]];
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    assert_eq!(l.term_count(), 2);
    assert_eq!(doc_len(&l, 0), Some(2));
    assert!(l.lookup_term(&long).unwrap().is_none());
    assert_eq!(l.lookup_term(&ok).unwrap().unwrap().df, 1);
}

#[test]
fn bm25_matches_spec_vectors() {
    let stats = Bm25Stats {
        docs: 1_000_000,
        total_len: 80_000_000,
        df: 1000,
    };
    assert_eq!(
        bm25_term_score(stats, Bm25Params::default(), 3, 120).unwrap(),
        42_107_205_675
    );
    let passages = vec![toks("q q z"), toks("z")];
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    let info = l.lookup_term(b"z").unwrap().unwrap();
    let st = Bm25Stats {
        docs: 2,
        total_len: 4,
        df: 2,
    };
    let s = score_term(&l, &info, st, Bm25Params::default());
    assert_eq!(s.len(), 2);
    assert_eq!(
        s[0].1,
        bm25_term_score(st, Bm25Params::default(), 1, 3).unwrap()
    );
    assert!(s[1].1 > s[0].1);
}

#[test]
fn empty_field() {
    let f =
        build_lexical::<Vec<u8>>(ContainerParams::default(), &[], LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    assert!(l.lookup_term(b"a").unwrap().is_none());
}

#[test]
fn eligible_postings_match_filtered_read() {
    let p_count = 2000u32;
    let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
        .map(|p| {
            let mut v = toks("d");
            if p % 97 == 5 {
                v.extend(toks("s s"));
            }
            if p % 3 == 0 {
                for _ in 0..(1 + p % 4) {
                    v.extend(toks("m"));
                }
            }
            if p == 1999 {
                v.extend(toks("o"));
            }
            v
        })
        .collect();
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f).unwrap();
    let mut sets: Vec<RoaringBitmap> = vec![
        RoaringBitmap::new(),
        (0..p_count).collect(),
        (0..p_count).filter(|p| p % 2 == 1).collect(),
        (0..p_count).filter(|p| p % 500 == 7).collect(),
        [0u32, 127, 128, 129, 255, 256, 1999, 5000, u32::MAX]
            .into_iter()
            .collect(),
        (1500..1600).collect(),
        (p_count..p_count + 100).collect(),
    ];
    let mut s = 99u64;
    for density in [1u64, 10, 200] {
        let mut g = RoaringBitmap::new();
        for p in 0..p_count {
            s = s
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            if (s >> 33) % 1000 < density {
                g.insert(p);
            }
        }
        sets.push(g);
    }
    for term in [&b"d"[..], b"s", b"m", b"o"] {
        let info = l.lookup_term(term).unwrap().unwrap();
        let all = read_postings(&l, &info);
        for g in &sets {
            let want: Vec<(PassageOrd, u32)> = all
                .iter()
                .copied()
                .filter(|(p, _)| g.contains(p.get()))
                .collect();
            assert_eq!(eligible_pairs(&l, &info, g, &NOTHING_FETCHED), want);
        }
    }
    let info = l.lookup_term(b"d").unwrap().unwrap();
    let mut seen = 0;
    let r = l.for_each_eligible_posting(&info, &sets[1], &NOTHING_FETCHED, |_, _| {
        seen += 1;
        if seen == 3 {
            Err(corrupt("stop"))
        } else {
            Ok(())
        }
    });
    assert!(r.is_err());
    assert_eq!(seen, 3);
}

#[test]
fn term_scorer_is_bit_identical() {
    let params = [
        Bm25Params::default(),
        Bm25Params {
            k1_milli: 0,
            b_milli: 0,
        },
        Bm25Params {
            k1_milli: 10_000,
            b_milli: 1000,
        },
    ];
    let mut s = 7u64;
    let mut next = || {
        s = s
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        s >> 33
    };
    for i in 0..300 {
        let docs = next() % 1_000_000 + 1;
        let stats = Bm25Stats {
            docs,
            total_len: if i % 6 == 0 {
                0
            } else {
                docs * (next() % 300 + 1)
            },
            df: next() % docs + 1,
        };
        let p = params[i % 3];
        let scorer = Bm25TermScorer::new(stats, p).unwrap();
        assert_eq!(scorer.idf_q(), bm25_idf(stats).unwrap());
        for _ in 0..10 {
            let tf = u32::try_from(next() % 20 + 1).unwrap();
            let dl = u32::try_from(next() % 2000).unwrap();
            assert_eq!(
                scorer.score(tf, dl).ok(),
                bm25_term_score(stats, p, tf, dl).ok()
            );
        }
    }
    let stats = Bm25Stats {
        docs: 1_000_000,
        total_len: 80_000_000,
        df: 1000,
    };
    let scorer = Bm25TermScorer::new(stats, Bm25Params::default()).unwrap();
    assert_eq!(scorer.score(3, 120).unwrap(), 42_107_205_675);
    assert!(Bm25TermScorer::new(
        Bm25Stats {
            docs: 1,
            total_len: 1,
            df: 2
        },
        Bm25Params::default()
    )
    .is_err());
}

#[test]
fn a_failed_block_decode_is_not_left_half_loaded() {
    let passages: Vec<Vec<Vec<u8>>> = (0..300).map(|_| toks("t")).collect();
    let f = build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap();
    let l = LazyLexicalSidecar::open(f.clone()).unwrap();
    let info = l.lookup_term(b"t").unwrap().unwrap();
    let start = info.post_off as usize;
    let mut post = section(&f, "post")[start..start + info.post_len as usize].to_vec();
    post[0] ^= 1;
    let mut c = PostingsCursor {
        data: &post,
        pos: 0,
        prev: -1,
        docs: Vec::new(),
        tfs: Vec::new(),
        idx: 0,
        remaining: info.df,
    };
    assert!(c.next_posting().is_err());
    assert!(c.docs.is_empty() && c.tfs.is_empty());
    assert!(c.next_posting().is_err());
}

fn many_passages() -> (Vec<u8>, Vec<String>, usize) {
    let p_count = 2 * U32_PAGE_ENTRIES + 777;
    let terms: Vec<String> = (0..40).map(|k| format!("w{k:02}")).collect();
    let passages: Vec<Vec<Vec<u8>>> = (0..p_count)
        .map(|p| {
            terms
                .iter()
                .enumerate()
                .filter(|(k, _)| p % (k * 37 % 101 + 1) == 0)
                .flat_map(|(k, t)| std::iter::repeat_n(t.as_bytes().to_vec(), 1 + (p + k) % 4))
                .chain(std::iter::repeat_n(b"pad".to_vec(), p % 13))
                .collect()
        })
        .collect();
    (
        build_lexical(ContainerParams::default(), &passages, LexicalFormat::Plain).unwrap(),
        terms,
        p_count,
    )
}

fn paged_lexical(f: &[u8]) -> LazyLexicalSidecar {
    LazyLexicalSidecar::from_sections(&crate::lazy::testing::paged_lazy_sections(f)).unwrap()
}

#[test]
fn paged_doc_lengths_score_exactly_like_resident_ones() {
    use crate::lazy::testing::fetch;
    let (f, terms, p_count) = many_passages();
    let resident = LazyLexicalSidecar::open(f.clone()).unwrap();
    let stats = Bm25Stats {
        docs: u64::from(resident.docs()),
        total_len: resident.dict.total_len,
        df: 1,
    };
    let params = Bm25Params::default();
    {
        let lazy = paged_lexical(&f);
        assert!(lazy.is_dlen_paged());
        let dlen_bytes = 4 * p_count as u64;
        assert!(lazy.resident_bytes() + dlen_bytes / 2 < resident.resident_bytes());
        let (plan, walks) = lazy.doc_len_pages(&[], &RoaringBitmap::new(), &FetchedRanges::new());
        assert!(plan.is_empty() && walks.is_empty());
        for (k, t) in terms.iter().enumerate() {
            let Some(info) = resident.lookup_term(t.as_bytes()).unwrap() else {
                continue;
            };
            let st = Bm25Stats {
                df: u64::from(info.df),
                ..stats
            };
            let eligible: RoaringBitmap = (0..p_count as u32)
                .filter(|p| !(p + k as u32).is_multiple_of(5))
                .collect();
            let want: Vec<(PassageOrd, u64)> = score_term(&resident, &info, st, params)
                .into_iter()
                .filter(|(p, _)| eligible.contains(p.get()))
                .collect();
            let post = lazy.posting_fetch_range(&info).unwrap().unwrap();
            let post = fetch(&f, vec![post]);
            let (plan, walks) = lazy.doc_len_pages(&[info], &eligible, &post);
            let dlen = fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap());
            let pages = lazy.load_dlen_pages(&plan, &dlen).unwrap();
            let scorer = Bm25TermScorer::new(st, params).unwrap();
            let mut got = Vec::new();
            lazy.for_each_eligible_posting(&info, &eligible, &post, |p, tf| {
                let dl = lazy.doc_len(p, &pages)?.unwrap();
                got.push((p, scorer.score(tf, dl)?));
                Ok(())
            })
            .unwrap();
            assert_eq!(got, want, "{t}");
            let mut replayed = Vec::new();
            walks[0]
                .replay(0..=u32::MAX, |p, tf| {
                    let dl = lazy.doc_len(p, &pages)?.unwrap();
                    replayed.push((p, scorer.score(tf, dl)?));
                    Ok(())
                })
                .unwrap();
            assert_eq!(replayed, want, "{t}");
        }
        for p in [0u32, 1, 4095, 4096, 8191, 8192, p_count as u32 - 1] {
            let p = PassageOrd::new(p);
            let mut plan = PagePlan::new();
            lazy.dlen.plan_index(&mut plan, p.index());
            let pages = lazy
                .load_dlen_pages(&plan, &fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap()))
                .unwrap();
            assert_eq!(
                lazy.doc_len(p, &pages).unwrap(),
                doc_len(&resident, p.get())
            );
        }
        assert_eq!(
            lazy.doc_len(PassageOrd::new(p_count as u32), &PageSet::new())
                .unwrap(),
            None
        );
    }
}

#[test]
fn doc_length_pages_must_be_fetched_and_resident_ones_checked() {
    use crate::lazy::testing::fetch;
    let (f, _, _) = many_passages();
    let lazy = paged_lexical(&f);
    let mut plan = PagePlan::new();
    lazy.dlen.plan_index(&mut plan, 5000);
    let err = lazy
        .load_dlen_pages(&plan, &FetchedRanges::new())
        .unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
    let err = lazy
        .doc_len(PassageOrd::new(5000), &PageSet::new())
        .unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
    let pages = lazy
        .load_dlen_pages(&plan, &fetch(&f, lazy.dlen_fetch_ranges(&plan).unwrap()))
        .unwrap();
    assert!(lazy.doc_len(PassageOrd::new(10), &pages).is_err());

    let layout = crate::container::NrmxLayout::parse(&f).unwrap();
    let dlen = layout.section_range("dlen").unwrap().start as usize;
    let mut g = f;
    g[dlen + 4 * 6000] ^= 0x02;
    let err = LazyLexicalSidecar::open(g).unwrap_err();
    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
}

#[test]
fn ranged_replays_in_turn_equal_one_whole_replay() {
    let postings: Vec<(PassageOrd, u32)> = [2u32, 3, 9, 40, 41, 77]
        .iter()
        .map(|&p| (PassageOrd::new(p), p % 4 + 1))
        .collect();
    let cuts: [&[u32]; 4] = [&[], &[3], &[9, 41], &[1, 2, 40, 78, 79]];
    for error in [
        None,
        Some(normadb_types::NormaError::corrupt("walk stopped")),
    ] {
        let walk = WalkedPostings {
            postings: postings.clone(),
            error,
        };
        let mut whole = Vec::new();
        let want = walk.replay(0..=u32::MAX, |p, tf| {
            whole.push((p, tf));
            Ok(())
        });
        assert_eq!(whole, postings);
        for cut in cuts {
            let mut bounds = vec![0u32];
            bounds.extend_from_slice(cut);
            let mut got = Vec::new();
            let mut errors = Vec::new();
            for (i, &from) in bounds.iter().enumerate() {
                let to = bounds.get(i + 1).map_or(u32::MAX, |&b| b - 1);
                if let Err(e) = walk.replay(from..=to, |p, tf| {
                    got.push((p, tf));
                    Ok(())
                }) {
                    errors.push(e.to_string());
                }
            }
            assert_eq!(got, postings, "{cut:?}");
            let want: Vec<String> = want
                .as_ref()
                .err()
                .map(ToString::to_string)
                .into_iter()
                .collect();
            assert_eq!(errors, want);
        }
    }
}
