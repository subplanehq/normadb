use super::*;
use bytes::Bytes;
use normadb_arith::hash::sha256;
use normadb_arith::vector::{auto_clip, bytes_as_i8, dot_i8};
use normadb_types::{PassageOrd, Result, VersionId};
use roaring::RoaringBitmap;

use crate::container::{ContainerParams, NrmxReader};
use crate::lazy::FetchedRanges;
use crate::le::{rd_u32, to_u64, u32_at};
use crate::spool::{StreamedFile, TempLocation};

use super::head::{hit_order, top_k_sorted};
use super::ivf::{best_centroid, gather_ivf_sample, ivf_k, ivf_sample_len, ivf_sample_position};
use super::stream::{collect_ivf_sample, stream_vector, CodeCheck, SPILL_BUCKET_BYTES};
use super::types::{IVF_SAMPLE_MAX, IVF_THRESHOLD};

fn space(dim: u32) -> VectorSpaceParams {
    VectorSpaceParams {
        dim,
        clip: auto_clip(dim),
        metric: VectorMetric::Cosine,
    }
}

fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *state >> 33
}

/// `n` random codes over `p` passages (every 5th passage has none).
fn data(n_passages: u32, dim: usize, seed: u64) -> Vec<(PassageOrd, Vec<i8>)> {
    let mut s = seed;
    (0..n_passages)
        .filter(|p| p % 5 != 3)
        .map(|p| {
            let c = (0..dim)
                .map(|_| i8::try_from(i64::try_from(lcg(&mut s) % 255).unwrap() - 127).unwrap())
                .collect();
            (PassageOrd::new(p), c)
        })
        .collect()
}

/// `version_id` = p / 3 + 1, seq = p % 3: ties exercise both keys.
fn ids(p: PassageOrd) -> (VersionId, u32) {
    (
        VersionId::new(u64::from(p.get() / 3) + 1).unwrap(),
        p.get() % 3,
    )
}

fn brute(v: &[(PassageOrd, Vec<i8>)], q: &[i8], g: &RoaringBitmap, c: usize) -> Vec<VectorHit> {
    let mut hits: Vec<VectorHit> = v
        .iter()
        .filter(|(p, _)| g.contains(p.get()))
        .map(|(p, code)| {
            let (version_id, seq) = ids(*p);
            VectorHit {
                passage: *p,
                version_id,
                seq,
                score: dot_i8(q, code),
            }
        })
        .collect();
    hits.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then(a.version_id.cmp(&b.version_id))
            .then(a.seq.cmp(&b.seq))
    });
    hits.truncate(c);
    hits
}

/// A search with every section resident: planned, then scored with
/// nothing fetched.
fn search(
    s: &LazyVectorSidecar,
    q: &[i8],
    g: &RoaringBitmap,
    c: usize,
    options: VectorSearchOptions,
) -> Result<VectorSearchResult> {
    let plan = s.plan(q, g, c, options)?;
    assert!(s.plan_fetch_ranges(&plan, g)?.is_empty());
    s.search_planned(&plan, q, g, &FetchedRanges::new(), ids)
}

fn passage_at(s: &LazyVectorSidecar, slot: usize) -> PassageOrd {
    PassageOrd::new(u32_at(&s.head.pord, slot))
}

fn code(s: &LazyVectorSidecar, p: PassageOrd) -> Vec<i8> {
    let range = s.head.code_range(s.head.slot_of(p).unwrap());
    let fetched = FetchedRanges::new();
    bytes_as_i8(s.codes.get(range, &fetched).unwrap()).to_vec()
}

fn centroids(s: &LazyVectorSidecar) -> Vec<i8> {
    bytes_as_i8(&s.head.cent).to_vec()
}

#[test]
fn k_rule() {
    assert_eq!(ivf_k(0), 64);
    assert_eq!(ivf_k(512), 64);
    assert_eq!(ivf_k(65_536), 256);
    assert_eq!(ivf_k(65_537), 256);
    assert_eq!(ivf_k(70_000), 512);
    assert_eq!(ivf_k(usize::MAX), 65_536);
}

#[test]
fn meta_layout_and_flat_mode() {
    let v = data(100, 16, 1);
    let f = build_vector(ContainerParams::default(), space(16), 100, &v).unwrap();
    let r = NrmxReader::open(f.clone()).unwrap();
    let meta = r.section("meta").unwrap();
    assert_eq!(meta.len(), 32);
    assert_eq!(rd_u32(&meta, 0), 16);
    assert_eq!(rd_u32(&meta, 4), 80);
    assert_eq!(rd_u32(&meta, 8), 0);
    assert_eq!(&meta[12..16], &auto_clip(16).to_le_bytes());
    assert_eq!(meta[16], 0);
    assert!(r.section("cent").unwrap().is_empty());
    assert!(r.section("loff").unwrap().is_empty());
    let s = LazyVectorSidecar::open(f).unwrap();
    assert_eq!(s.list_count(), 0);
    assert_eq!(s.head.slot_of(PassageOrd::new(3)), None);
    assert_eq!(s.head.slot_of(PassageOrd::new(4)), Some(3));
    assert_eq!(code(&s, PassageOrd::new(4)), v[3].1);
    assert!((1..s.head.n).all(|i| passage_at(&s, i - 1) < passage_at(&s, i)));
}

#[test]
fn flat_search_matches_brute_force_and_breaks_ties() {
    let mut v = data(300, 8, 2);
    for item in v.iter_mut().take(12) {
        item.1 = vec![127; 8];
    }
    let f = build_vector(ContainerParams::default(), space(8), 300, &v).unwrap();
    let s = LazyVectorSidecar::open(f).unwrap();
    let q = vec![127i8; 8];
    let mut g = RoaringBitmap::new();
    g.insert_range(0..300);
    let got = search(&s, &q, &g, 40, VectorSearchOptions::default())
        .unwrap()
        .hits;
    assert_eq!(got, brute(&v, &q, &g, 40));
    let ties: Vec<VectorHit> = got.iter().filter(|h| h.score == 129_032).copied().collect();
    assert_eq!(ties.len(), 12);
    assert!(ties
        .windows(2)
        .all(|w| (w[0].version_id, w[0].seq) < (w[1].version_id, w[1].seq)));
    let g2: RoaringBitmap = (0..300).filter(|p| p % 2 == 0).collect();
    let got2 = search(&s, &q, &g2, 1000, VectorSearchOptions::default())
        .unwrap()
        .hits;
    assert_eq!(got2, brute(&v, &q, &g2, 1000));
    assert!(got2.iter().all(|h| h.passage.get() % 2 == 0));
    assert!(search(&s, &q[..3], &g, 1, VectorSearchOptions::default()).is_err());
}

#[test]
fn ivf_training_is_deterministic() {
    let v = data(640, 8, 3);
    assert_eq!(v.len(), 512);
    let build = |v: &[(PassageOrd, Vec<i8>)]| {
        build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, v, 256).unwrap()
    };
    let a = build(&v);
    let mut shuffled = v.clone();
    shuffled.reverse();
    shuffled.swap(3, 100);
    assert_eq!(sha256(&a), sha256(&build(&shuffled)));
    let s = LazyVectorSidecar::open(a).unwrap();
    assert_eq!(s.list_count(), 64);
    let cent = centroids(&s);
    assert_eq!(
        cent,
        train_ivf(&v.iter().flat_map(|x| x.1.clone()).collect::<Vec<_>>(), 8).unwrap()
    );
    let mut total = 0;
    for j in 0..64 {
        let slots = s.head.list_slots(j);
        total += slots.len();
        let mut prev = None;
        for sl in slots {
            let p = passage_at(&s, sl);
            assert!(prev < Some(p));
            prev = Some(p);
            assert_eq!(best_centroid(&code(&s, p), &cent, 8), j);
        }
    }
    assert_eq!(total, 512);
    let flat = LazyVectorSidecar::open(
        build_vector(ContainerParams::default(), space(8), 640, &v).unwrap(),
    )
    .unwrap();
    assert_eq!(flat.list_count(), 0);
}

#[test]
fn ivf_search() {
    let v = data(640, 8, 4);
    let f =
        build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 1).unwrap();
    let s = LazyVectorSidecar::open(f).unwrap();
    let mut g = RoaringBitmap::new();
    g.insert_range(0..640);
    let q: Vec<i8> = v[17].1.clone();
    let want = brute(&v, &q, &g, 25);
    let exact = VectorSearchOptions {
        exact_mode: true,
        exact_threshold: 0,
        nprobe: None,
    };
    assert_eq!(search(&s, &q, &g, 25, exact).unwrap().hits, want);
    assert_eq!(
        search(&s, &q, &g, 25, VectorSearchOptions::default())
            .unwrap()
            .hits,
        want
    );
    let all = VectorSearchOptions {
        exact_mode: false,
        exact_threshold: 0,
        nprobe: Some(64),
    };
    assert_eq!(search(&s, &q, &g, 25, all).unwrap().hits, want);
    let approx = VectorSearchOptions {
        exact_mode: false,
        exact_threshold: 0,
        nprobe: None,
    };
    let a1 = search(&s, &q, &g, 25, approx).unwrap().hits;
    let a2 = search(&s, &q, &g, 25, approx).unwrap().hits;
    assert_eq!(a1, a2);
    assert!(a1.windows(2).all(|w| w[0].score >= w[1].score));
    let probed: usize = {
        let cent = centroids(&s);
        let mut l: Vec<(i32, usize)> = cent
            .chunks_exact(8)
            .enumerate()
            .map(|(j, c)| (dot_i8(&q, c), j))
            .collect();
        l.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        l.iter()
            .take(8)
            .map(|&(_, j)| s.head.list_slots(j).len())
            .sum()
    };
    assert_eq!(a1.len(), probed.min(25));
    let g2: RoaringBitmap = (0..640).filter(|p| p % 3 == 0).collect();
    let a3 = search(&s, &q, &g2, 1000, approx).unwrap().hits;
    assert!(a3.iter().all(|h| h.passage.get() % 3 == 0));
}

/// A search that range-reads `codes` returns exactly the hits of an
/// all-resident search, flat and IVF, for every option, eligibility and candidate
/// count; it reads only the codes it scores, and rejects a missing or
/// out-of-range fetched code as `corrupt`.
#[test]
fn range_read_search_equals_resident_search() {
    use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
    let v = data(900, 12, 7);
    for threshold in [1usize, IVF_THRESHOLD] {
        let f = build_vector_with_ivf_threshold(
            ContainerParams::default(),
            space(12),
            900,
            &v,
            threshold,
        )
        .unwrap();
        let lazy = LazyVectorSidecar::from_sections(&lazy_sections(&f)).unwrap();
        let resident = LazyVectorSidecar::open(f.clone()).unwrap();
        assert_eq!(lazy.list_count(), resident.list_count());
        assert!(lazy.resident_bytes() < to_u64(f.len()));
        let codes_len = to_u64(resident.head.n * 12);
        let mut seed = 11u64;
        let mut gap_bytes_checked = 0usize;
        for round in 0..40usize {
            let q: Vec<i8> = v[(lcg(&mut seed) as usize) % v.len()].1.clone();
            let g: RoaringBitmap = (0..900u32)
                .filter(|p| (u64::from(*p) + lcg(&mut seed)).is_multiple_of(to_u64(round) % 4 + 1))
                .collect();
            let options = VectorSearchOptions {
                exact_mode: round % 5 == 0,
                exact_threshold: [0, 50, 8192][round % 3],
                nprobe: [None, Some(1), Some(3), Some(1000)][round % 4],
            };
            let cand = [0usize, 1, 10, 2000][round % 4];
            let want = search(&resident, &q, &g, cand, options).unwrap();
            if want.lists_probed == 0 {
                assert_eq!(want.hits, brute(&v, &q, &g, cand));
            }
            let plan = lazy.plan(&q, &g, cand, options).unwrap();
            let ranges = lazy.plan_fetch_ranges(&plan, &g).unwrap();
            let fetched_bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
            assert!(fetched_bytes <= codes_len);
            if want.lists_probed > 0 && options.nprobe == Some(1) {
                assert!(fetched_bytes < codes_len, "round {round}");
            }
            let fetched = fetch(&f, ranges.clone());
            let got = lazy.search_planned(&plan, &q, &g, &fetched, ids).unwrap();
            assert_eq!(got, want, "threshold {threshold}, round {round}");
            if !want.hits.is_empty() {
                assert_unfetched(|| lazy.search_planned(&plan, &q, &g, &FetchedRanges::new(), ids));
                let pieces: Vec<_> = fetched
                    .pieces()
                    .enumerate()
                    .map(|(i, (s, b))| {
                        let mut b = b.to_vec();
                        if i == 0 {
                            b[0] = 0x80;
                        }
                        (s..s + to_u64(b.len()), Bytes::from(b))
                    })
                    .collect();
                let bad = FetchedRanges::from_pieces(pieces).unwrap();
                let err = lazy.search_planned(&plan, &q, &g, &bad, ids).unwrap_err();
                assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
                let filler = fetched.pieces().find_map(|(s, b)| {
                    (s..s + to_u64(b.len())).find(|x| !ranges.iter().any(|r| r.contains(x)))
                });
                if let Some(at) = filler {
                    let pieces: Vec<_> = fetched
                        .pieces()
                        .map(|(s, b)| {
                            let mut b = b.to_vec();
                            let r = s..s + to_u64(b.len());
                            if r.contains(&at) {
                                b[(at - s) as usize] = 0x80;
                            }
                            (r, Bytes::from(b))
                        })
                        .collect();
                    let gap = FetchedRanges::from_pieces(pieces).unwrap();
                    let got = lazy.search_planned(&plan, &q, &g, &gap, ids).unwrap();
                    assert_eq!(got, want, "threshold {threshold}, round {round}");
                    gap_bytes_checked += 1;
                }
            }
        }
        assert!(gap_bytes_checked > 0, "no coalescing gap exercised");
        let g: RoaringBitmap = (0..900).collect();
        let opts = VectorSearchOptions::default();
        assert_eq!(
            lazy.plan(&[1; 3], &g, 5, opts).unwrap_err().code(),
            normadb_types::ErrorCode::InvalidRequest
        );
        let plan = lazy.plan(&[1; 12], &g, 5, opts).unwrap();
        assert_eq!(
            lazy.search_planned(&plan, &[1; 3], &g, &FetchedRanges::new(), ids)
                .unwrap_err()
                .code(),
            normadb_types::ErrorCode::InvalidRequest
        );
    }
}

#[test]
fn rejects_bad_input() {
    let v = vec![
        (PassageOrd::new(0), vec![1i8; 4]),
        (PassageOrd::new(0), vec![2i8; 4]),
    ];
    assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
    let v = vec![(PassageOrd::new(5), vec![1i8; 4])];
    assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
    let v = vec![(PassageOrd::new(0), vec![1i8; 3])];
    assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
}

#[test]
fn empty_space() {
    let f = build_vector(ContainerParams::default(), space(4), 3, &[]).unwrap();
    let s = LazyVectorSidecar::open(f).unwrap();
    assert_eq!(s.head.n, 0);
    let g: RoaringBitmap = (0..3).collect();
    assert!(search(&s, &[0; 4], &g, 5, VectorSearchOptions::default())
        .unwrap()
        .hits
        .is_empty());
}

fn pool(threads: usize) -> rayon::ThreadPool {
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap()
}

#[test]
fn ivf_is_identical_across_thread_counts() {
    let v = data(2560, 24, 11);
    let codes: Vec<i8> = v.iter().flat_map(|x| x.1.clone()).collect();
    let run = |threads: usize| {
        pool(threads).install(|| {
            let cent = train_ivf(&codes, 24).unwrap();
            let file =
                build_vector_with_ivf_threshold(ContainerParams::default(), space(24), 2560, &v, 1)
                    .unwrap();
            (cent, file)
        })
    };
    let (c1, f1) = run(1);
    for threads in [2, 3, 8] {
        let (c, f) = run(threads);
        assert_eq!(c, c1, "{threads} threads");
        assert_eq!(f, f1, "{threads} threads");
    }
    assert_eq!(centroids(&LazyVectorSidecar::open(f1).unwrap()), c1);
}

#[test]
fn search_reports_lists_probed() {
    let v = data(640, 8, 4);
    let ivf = LazyVectorSidecar::open(
        build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 1).unwrap(),
    )
    .unwrap();
    let flat = LazyVectorSidecar::open(
        build_vector(ContainerParams::default(), space(8), 640, &v).unwrap(),
    )
    .unwrap();
    let q = v[17].1.clone();
    let all: RoaringBitmap = (0..640).collect();
    let few: RoaringBitmap = (0..10).collect();
    let opts = |exact_mode, exact_threshold, nprobe| VectorSearchOptions {
        exact_mode,
        exact_threshold,
        nprobe,
    };
    let probed = |s: &LazyVectorSidecar, g: &RoaringBitmap, o: VectorSearchOptions| {
        search(s, &q, g, 25, o).unwrap().lists_probed
    };
    assert_eq!(probed(&flat, &all, opts(false, 0, None)), 0);
    assert_eq!(probed(&ivf, &all, opts(true, 0, None)), 0);
    assert_eq!(probed(&ivf, &all, VectorSearchOptions::default()), 0);
    assert_eq!(probed(&ivf, &few, opts(false, 10, None)), 0);
    assert_eq!(probed(&ivf, &few, opts(false, 8, None)), 0);
    assert_eq!(probed(&ivf, &few, opts(false, 7, None)), 8);
    assert_eq!(probed(&ivf, &all, opts(false, 0, None)), 8);
    assert_eq!(probed(&ivf, &all, opts(false, 0, Some(3))), 3);
    assert_eq!(probed(&ivf, &all, opts(false, 0, Some(0))), 1);
    assert_eq!(probed(&ivf, &all, opts(false, 0, Some(1000))), 64);
    let r = search(&ivf, &q, &all, 0, opts(false, 0, None)).unwrap();
    assert_eq!((r.hits.len(), r.lists_probed), (0, 0));
}

#[test]
fn top_k_selection_equals_full_sort_and_truncate() {
    let mut st = 7u64;
    for n in [0usize, 1, 2, 5, 64, 300] {
        let hits: Vec<VectorHit> = (0..n)
            .map(|i| {
                let p = PassageOrd::new(i as u32);
                let (version_id, seq) = ids(p);
                VectorHit {
                    passage: p,
                    version_id,
                    seq,
                    score: (lcg(&mut st) % 7) as i32 - 3,
                }
            })
            .collect();
        for k in [0usize, 1, 2, 3, n / 2, n, n + 5] {
            let mut want = hits.clone();
            want.sort_unstable_by(hit_order);
            want.truncate(k);
            let mut got = hits.clone();
            top_k_sorted(&mut got, k, hit_order);
            assert_eq!(got, want, "n = {n}, k = {k}");
        }
    }
}

/// The bounded selection resolves ids only for slots at or above the
/// running `k`-th best score; on random codes with heavy score ties, flat
/// and IVF, it returns exactly what scoring every slot, sorting and
/// truncating returns.
#[test]
fn bounded_top_k_equals_scoring_every_slot() {
    let mut st = 11u64;
    for (n, dim, spread) in [(2000u32, 2usize, 3u64), (1500, 4, 5), (700, 8, 255)] {
        let v: Vec<(PassageOrd, Vec<i8>)> = (0..n)
            .filter(|p| p % 7 != 2)
            .map(|p| {
                let c = (0..dim)
                    .map(|_| {
                        let x = i64::try_from(lcg(&mut st) % spread).unwrap();
                        i8::try_from(x - i64::try_from(spread / 2).unwrap()).unwrap()
                    })
                    .collect();
                (PassageOrd::new(p), c)
            })
            .collect();
        let flat = LazyVectorSidecar::open(
            build_vector(
                ContainerParams::default(),
                space(u32::try_from(dim).unwrap()),
                n,
                &v,
            )
            .unwrap(),
        )
        .unwrap();
        let ivf = LazyVectorSidecar::open(
            build_vector_with_ivf_threshold(
                ContainerParams::default(),
                space(u32::try_from(dim).unwrap()),
                n,
                &v,
                1,
            )
            .unwrap(),
        )
        .unwrap();
        let approx = VectorSearchOptions {
            exact_mode: false,
            exact_threshold: 0,
            nprobe: Some(3),
        };
        for round in 0..6u32 {
            let q: Vec<i8> = v[usize::try_from(lcg(&mut st)).unwrap() % v.len()]
                .1
                .clone();
            let g: RoaringBitmap = (0..n)
                .filter(|p| (p + round).is_multiple_of(round + 1))
                .collect();
            for k in [1usize, 2, 3, 7, 31, 64, 65, 200, 5000] {
                for (s, opts) in [
                    (&flat, VectorSearchOptions::default()),
                    (&ivf, VectorSearchOptions::default()),
                    (&ivf, approx),
                ] {
                    let got = search(s, &q, &g, k, opts).unwrap().hits;
                    let mut every = search(s, &q, &g, usize::MAX, opts).unwrap().hits;
                    assert!(every.windows(2).all(|w| hit_order(&w[0], &w[1]).is_lt()));
                    every.truncate(k);
                    assert_eq!(got, every, "n = {n}, k = {k}, round = {round}");
                }
                assert_eq!(
                    search(&flat, &q, &g, k, VectorSearchOptions::default())
                        .unwrap()
                        .hits,
                    brute(&v, &q, &g, k)
                );
            }
        }
    }
}

fn assert_same_file(got: &StreamedFile, want: &[u8]) {
    assert_eq!(got.size(), want.len() as u64);
    assert_eq!(got.sha256(), sha256(want));
    assert_eq!(got.read_to_vec().unwrap(), want);
}

fn try_stream<S: VectorCodeSource + ?Sized>(
    source: &S,
    dim: u32,
    passages: u32,
    threshold: usize,
    bucket_bytes: usize,
) -> Result<StreamedFile> {
    stream_vector(
        ContainerParams::default(),
        space(dim),
        passages,
        source,
        &TempLocation::system(),
        threshold,
        bucket_bytes,
    )
}

#[test]
fn streaming_flat_build_is_byte_identical() {
    for (passages, dim, seed) in [(640u32, 8usize, 3u64), (1, 3, 5), (97, 17, 9)] {
        let mut v = data(passages, dim, seed);
        for trim in [0usize, 3] {
            v.truncate(v.len() - trim.min(v.len()));
            let want =
                build_vector(ContainerParams::default(), space(dim as u32), passages, &v).unwrap();
            let got = build_vector_streaming(
                ContainerParams::default(),
                space(dim as u32),
                passages,
                v.as_slice(),
                &TempLocation::system(),
            )
            .unwrap();
            assert_same_file(&got, &want);
        }
    }
    let none: Vec<(PassageOrd, Vec<i8>)> = Vec::new();
    for passages in [0u32, 5] {
        let want = build_vector(ContainerParams::default(), space(4), passages, &none).unwrap();
        let got = try_stream(
            none.as_slice(),
            4,
            passages,
            IVF_THRESHOLD,
            SPILL_BUCKET_BYTES,
        )
        .unwrap();
        assert_same_file(&got, &want);
    }
}

#[test]
fn streaming_ivf_build_is_byte_identical_across_threads_and_buckets() {
    let v = data(2560, 24, 11);
    let want = build_vector_with_ivf_threshold(ContainerParams::default(), space(24), 2560, &v, 1)
        .unwrap();
    for threads in [1, 8] {
        for bucket_bytes in [SPILL_BUCKET_BYTES, 4096, 1] {
            let got = pool(threads)
                .install(|| try_stream(v.as_slice(), 24, 2560, 1, bucket_bytes))
                .unwrap();
            assert_same_file(&got, &want);
        }
    }
    let mut tail = v;
    tail.truncate(tail.len() - 7);
    let want =
        build_vector_with_ivf_threshold(ContainerParams::default(), space(24), 2560, &tail, 1)
            .unwrap();
    let got = try_stream(tail.as_slice(), 24, 2560, 1, 512).unwrap();
    assert_same_file(&got, &want);
    let s = LazyVectorSidecar::open(got.read_to_vec().unwrap()).unwrap();
    assert_eq!(s.list_count(), 64);
    assert_eq!(s.head.n, tail.len());

    let v = data(640, 8, 3);
    let want = build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 256)
        .unwrap();
    let got = try_stream(v.as_slice(), 8, 640, 256, 2048).unwrap();
    assert_same_file(&got, &want);
}

#[test]
fn positional_ivf_sample_matches_the_spec_formula() {
    assert_eq!(ivf_sample_len(10), 10);
    assert_eq!(ivf_sample_len(IVF_SAMPLE_MAX), IVF_SAMPLE_MAX);
    assert_eq!(ivf_sample_len(IVF_SAMPLE_MAX + 1), IVF_SAMPLE_MAX);
    assert_eq!(ivf_sample_position(7, 100), 7);
    assert_eq!(ivf_sample_position(7, IVF_SAMPLE_MAX), 7);
    for n in [IVF_SAMPLE_MAX + 1, 1_000_003, 50_000_000] {
        let mut prev = None;
        for i in 0..IVF_SAMPLE_MAX {
            let p = ivf_sample_position(i, n);
            assert_eq!(
                p as u128,
                i as u128 * n as u128 / IVF_SAMPLE_MAX as u128,
                "i = {i}, n = {n}"
            );
            assert!(p < n);
            assert!(prev < Some(p));
            prev = Some(p);
        }
    }

    let n = IVF_SAMPLE_MAX + 12_345;
    let dim = 2;
    let v: Vec<(PassageOrd, Vec<i8>)> = (0..n)
        .map(|i| {
            let a = i8::try_from((i % 250) as i64 - 125).unwrap();
            let b = i8::try_from((i % 13) as i64).unwrap();
            (PassageOrd::new(i as u32), vec![a, b])
        })
        .collect();
    let codes: Vec<i8> = v.iter().flat_map(|x| x.1.clone()).collect();
    let want = gather_ivf_sample(&codes, dim).unwrap();
    assert_eq!(want.len(), IVF_SAMPLE_MAX * dim);
    let mut check = CodeCheck::new(dim, n as u32, n);
    let got = collect_ivf_sample(v.as_slice(), &mut check).unwrap();
    assert_eq!(got, want);
    for i in [0usize, 1, 77, 131_072, IVF_SAMPLE_MAX - 1] {
        let p = i * n / IVF_SAMPLE_MAX;
        assert_eq!(
            &got[i * dim..(i + 1) * dim],
            v[p].1.as_slice(),
            "sample {i}"
        );
    }
    let small: Vec<i8> = codes[..1000 * dim].to_vec();
    assert_eq!(gather_ivf_sample(&small, dim).unwrap(), small);
}

struct Lying<'a> {
    codes: &'a [(PassageOrd, Vec<i8>)],
    len: usize,
}

impl VectorCodeSource for Lying<'_> {
    fn len(&self) -> usize {
        self.len
    }

    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
        self.codes.scan(visit)
    }
}

#[test]
fn streaming_build_rejects_bad_sources() {
    let ok = data(64, 4, 1);
    for threshold in [1usize, IVF_THRESHOLD] {
        assert!(try_stream(ok.as_slice(), 4, 64, threshold, SPILL_BUCKET_BYTES).is_ok());
        let mut unsorted = ok.clone();
        unsorted.swap(0, 1);
        let mut duplicate = ok.clone();
        duplicate[1].0 = duplicate[0].0;
        let mut long = ok.clone();
        long[3].1.push(0);
        let mut min = ok.clone();
        min[2].1[0] = i8::MIN;
        for bad in [&unsorted, &duplicate, &long, &min] {
            assert!(try_stream(bad.as_slice(), 4, 64, threshold, SPILL_BUCKET_BYTES).is_err());
        }
        assert!(try_stream(ok.as_slice(), 4, 10, threshold, SPILL_BUCKET_BYTES).is_err());
        for len in [ok.len() - 1, ok.len() + 1] {
            let lying = Lying {
                codes: ok.as_slice(),
                len,
            };
            assert!(lying.len() != ok.len() && !lying.is_empty());
            assert!(try_stream(&lying, 4, 64, threshold, SPILL_BUCKET_BYTES).is_err());
        }
    }
    assert!(try_stream(ok.as_slice(), 0, 64, 1, SPILL_BUCKET_BYTES).is_err());
}

#[test]
fn split_plan_parts_score_exactly_the_whole_plan() {
    use crate::lazy::testing::{fetch, lazy_sections};
    let v = data(900, 12, 19);
    for threshold in [1usize, IVF_THRESHOLD] {
        let f = build_vector_with_ivf_threshold(
            ContainerParams::default(),
            space(12),
            900,
            &v,
            threshold,
        )
        .unwrap();
        let lazy = LazyVectorSidecar::from_sections(&lazy_sections(&f)).unwrap();
        let mut seed = 23u64;
        let mut cut = false;
        for round in 0..30usize {
            let q: Vec<i8> = v[(lcg(&mut seed) as usize) % v.len()].1.clone();
            let g: RoaringBitmap = (0..900u32)
                .filter(|p| (u64::from(*p) + lcg(&mut seed)).is_multiple_of(to_u64(round) % 3 + 1))
                .collect();
            let options = VectorSearchOptions {
                exact_mode: round % 3 == 0,
                exact_threshold: [0, 8192][round % 2],
                nprobe: [None, Some(1), Some(5)][round % 3],
            };
            let cand = [0usize, 1, 10, 2000][round % 4];
            let plan = lazy.plan(&q, &g, cand, options).unwrap();
            let fetched = fetch(&f, lazy.plan_fetch_ranges(&plan, &g).unwrap());
            let want = lazy.search_planned(&plan, &q, &g, &fetched, ids).unwrap();
            for per in [1u64, 7, 100, 1 << 20] {
                let parts = lazy.split_plan(&plan, &g, per);
                assert!(!parts.is_empty());
                if per == 1 << 20 {
                    assert_eq!(parts, vec![plan.clone()]);
                }
                cut |= parts.len() > 1;
                let mut hits = Vec::new();
                let mut probed = 0u64;
                for part in &parts {
                    let got = lazy.search_planned(part, &q, &g, &fetched, ids).unwrap();
                    probed += got.lists_probed;
                    hits.extend(got.hits);
                }
                top_k_sorted(&mut hits, cand, hit_order);
                assert_eq!(
                    hits, want.hits,
                    "threshold {threshold}, round {round}, per {per}"
                );
                assert_eq!(probed, want.lists_probed);
            }
        }
        assert!(cut);
    }
}
