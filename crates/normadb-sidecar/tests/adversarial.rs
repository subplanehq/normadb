//! Adversarial, fuzz-style batteries against every sidecar decoder.
//!
//! Valid reference files are built for all nine sidecar kinds (two graph
//! directions, a flat and an IVF vector file, a rows file with redirects).
//! Each one is then attacked with deterministic, seeded mutations:
//!
//! * truncation at every prefix length;
//! * random garbage of every size class up to 4 KiB, with and without a
//!   plausible header in front;
//! * raw bit flips (caught at the CRC layer);
//! * **section-level** mutations that are re-wrapped with a valid section
//!   table and valid CRC32Cs, so the per-kind section parsers (and every
//!   reader method of any file that still opens) see the corrupted payloads:
//!   bit flips, `u32::MAX` / `u64::MAX` counts and offsets, `DAY_MAX`
//!   assertions, unsorted arrays, bad lengths, swapped and emptied sections,
//!   invalid Roaring bytes and invalid lifecycle codes.
//!
//! Every input must either open cleanly or fail with a `NormaError`; no
//! input may panic, overflow, or allocate from an untrusted length. When a
//! mutated file does open, every reader method is exercised over a spread
//! of probe arguments and must not panic either.

#![expect(
    clippy::cast_possible_truncation,
    clippy::too_many_lines,
    reason = "test fixtures use small literal casts"
)]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::cell::Cell;
use std::ops::Range;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Once;

use bytes::Bytes;
use normadb_pack::DomainPack;
use normadb_sidecar::*;
use normadb_types::{
    Assertion, Day, EdgeId, EdgeOrd, Lifecycle, MentionId, NodeId, PassageOrd, ShadowRecord, Tx,
    VersionId, VersionOrd, DAY_MAX,
};
use roaring::RoaringBitmap;

thread_local! {
    static QUIET: Cell<bool> = const { Cell::new(false) };
}

/// Installs (once) a panic hook that stays silent while a battery runs, so
/// that thousands of expected-clean inputs do not flood the output; real
/// panics are still collected and reported by the battery itself.
fn install_quiet_hook() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let prev = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if !QUIET.with(Cell::get) {
                prev(info);
            }
        }));
    });
}

/// Runs `f`, returning the panic message if it panicked.
fn guarded(f: impl FnOnce()) -> Option<String> {
    install_quiet_hook();
    QUIET.with(|q| q.set(true));
    let r = panic::catch_unwind(AssertUnwindSafe(f));
    QUIET.with(|q| q.set(false));
    r.err().map(|e| {
        e.downcast_ref::<String>()
            .cloned()
            .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_string()))
            .unwrap_or_else(|| "<non-string panic>".into())
    })
}

/// `SplitMix64`: a tiny deterministic PRNG.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
}

/// Collects panics so a battery reports all of them at once.
#[derive(Default)]
struct Failures(Vec<String>);

impl Failures {
    fn check(&mut self, what: impl FnOnce() -> String, f: impl FnOnce()) {
        if let Some(msg) = guarded(f) {
            if self.0.len() < 40 {
                self.0.push(format!("{}: {msg}", what()));
            } else if self.0.len() == 40 {
                self.0.push("... (more)".into());
            }
        }
    }
    fn assert_none(self, battery: &str) {
        assert!(
            self.0.is_empty(),
            "{battery}: {} panic(s):\n{}",
            self.0.len(),
            self.0.join("\n")
        );
    }
}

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
            valid_to: if i % 4 == 0 {
                Day(i as i32 + 9)
            } else {
                DAY_MAX
            },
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

fn ivf_vectors() -> Vec<(PassageOrd, Vec<i8>)> {
    let mut rng = Rng(7);
    (0..300u32)
        .filter(|i| i % 9 != 4)
        .map(|i| {
            (
                PassageOrd::new(i),
                (0..8)
                    .map(|_| ((rng.next() % 255) as i16 - 127) as i8)
                    .collect(),
            )
        })
        .collect()
}

/// Every reference file, labelled.
fn build_all() -> Vec<(&'static str, SidecarKind, Vec<u8>)> {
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
            redirects: vec![
                RedirectRow {
                    node_id: NodeId::new(50).unwrap(),
                    redirect_to: NodeId::new(3),
                    tx: Tx::new(7).unwrap(),
                },
                RedirectRow {
                    node_id: NodeId::new(51).unwrap(),
                    redirect_to: None,
                    tx: Tx::new(8).unwrap(),
                },
            ],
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
    let space4 = VectorSpaceParams {
        dim: 4,
        clip: 2.0,
        metric: VectorMetric::Dot,
    };
    let vector = build_vector(prm, space4, 2 * V, &vectors).unwrap();
    let space8 = VectorSpaceParams {
        dim: 8,
        clip: 1.0,
        metric: VectorMetric::Cosine,
    };
    let ivf = build_vector_with_ivf_threshold(prm, space8, 300, &ivf_vectors(), 16).unwrap();
    let passages: Vec<Vec<String>> = (0..300)
        .map(|i| {
            vec![
                format!("w{}", i % 7),
                "common".to_string(),
                format!("t{}", i % 41),
            ]
        })
        .collect();
    let lexical = build_lexical(prm, &passages, LexicalFormat::Plain).unwrap();
    let uris: Vec<(String, NodeId)> = (1..=70u32)
        .map(|n| (format!("urn:node:{n}"), NodeId::new(n).unwrap()))
        .collect();
    let uri = build_uri(prm, &uris).unwrap();
    let tomb: RoaringBitmap = [3u32, 9].into_iter().collect();
    let state = |from: i32, to: i32, a: i32, l: Lifecycle| VersionStateOverride {
        valid_from: Day(from),
        valid_to: Day(to),
        asserted_at: Assertion::known(Day(a)),
        acl_set_id: 1,
        flags: 0,
        lifecycle: l,
        tier: 0,
        gone: false,
    };
    let patch = build_patch(
        prm,
        Tx::new(99).unwrap(),
        &[
            PatchOverride::new(VersionOrd::new(4), state(4, 6, 104, Lifecycle::Retracted)),
            PatchOverride::new(VersionOrd::new(7), state(7, 12, 107, Lifecycle::Verified))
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
        ("rows", SidecarKind::Rows, rows),
        ("temporal", SidecarKind::Temporal, temporal),
        ("bitmaps", SidecarKind::Bitmaps, bitmaps),
        ("graph.out", SidecarKind::Graph, graph(GraphDirection::Out)),
        ("graph.in", SidecarKind::Graph, graph(GraphDirection::In)),
        ("hints", SidecarKind::Hints, hints),
        ("vector.flat", SidecarKind::Vector, vector),
        ("vector.ivf", SidecarKind::Vector, ivf),
        ("lexical", SidecarKind::Lexical, lexical),
        ("uri", SidecarKind::Uri, uri),
        ("patch", SidecarKind::StatePatch, patch),
    ]
}

fn days() -> [Day; 7] {
    [
        Day(i32::MIN),
        Day(-1),
        Day(0),
        Day(10),
        Day(150),
        Day(i32::MAX - 1),
        DAY_MAX,
    ]
}

fn cutoffs() -> [Option<Day>; 5] {
    [
        None,
        Some(Day(0)),
        Some(Day(110)),
        Some(Day(300)),
        Some(Day(i32::MIN)),
    ]
}

/// Probe ordinals: a dense prefix, values around `n`, and extremes.
fn probes(n: usize) -> Vec<u32> {
    let mut v: Vec<u32> = (0..(n.min(48) as u32)).collect();
    for d in [0usize, 1, 2] {
        v.push(n.saturating_sub(d) as u32);
        v.push(n.saturating_add(d) as u32);
    }
    v.extend([u32::MAX, u32::MAX - 1, 1 << 31]);
    v
}

fn exercise_rows(s: &RowsSidecar, file: &[u8]) {
    let _ = (s.is_paged(), s.resident_bytes());
    let n = s.version_count();
    let _ = s.edge_count();
    let _ = s.canonical_edge_count();
    for o in probes(n) {
        let vo = VersionOrd::new(o);
        let _ = s.version_id(vo);
        let _ = s.node_id(vo);
        let _ = s.passage_range(vo);
        let _ = s.block_range(vo);
        let _ = s.version_of_passage(o);
    }
    let ords: Vec<EdgeOrd> = probes(s.edge_count())
        .into_iter()
        .map(EdgeOrd::new)
        .collect();
    let plan = s.edge_id_pages(ords.iter().copied());
    let eids = fetch(file, s.eid_fetch_ranges(&plan).unwrap());
    if let Ok(pages) = s.load_eid_pages(&plan, &eids) {
        for &o in &ords {
            let _ = s.edge_id(o, &pages).unwrap();
        }
    }
    for raw in [1u64, 5, 16, 1003, 1006, 1180, u64::MAX >> 1, u64::MAX] {
        if let Some(id) = VersionId::new(raw) {
            let _ = s.find_version_ord(id);
        }
        if let Some(id) = EdgeId::new(raw) {
            for granule in [1, 4096] {
                let _ = drive(file, |k| s.find_edge_ords(&[id], k, granule));
                let _ = drive(file, |k| s.find_canonical_edge_rows(&[id], k, granule));
            }
        }
    }
    for raw in [1u32, 3, 10, 50, 51, 99, u32::MAX] {
        let nid = NodeId::new(raw).unwrap();
        let _ = s.may_contain_node(nid);
        let _ = s.find_node_versions(nid);
        let _ = s.find_redirect(nid);
    }
    let _ = s.redirects();
}

fn exercise_temporal(s: &TemporalSidecar) {
    let n = s.version_count();
    let _ = s.shadow_record_count();
    let _ = (s.frag().len(), s.undated().len());
    let _ = (s.assert_lo(), s.assert_hi(), s.assert_bounds());
    for o in probes(n) {
        let _ = s.validity(VersionOrd::new(o));
        let _ = s.shadows(o);
        let _ = s.shadows_iter(o).count();
        if (o as usize) < n {
            let _ = (s.valid_from(o), s.valid_to(o), s.asserted_at(o));
            let _ = s.effective_to(o);
        }
        for d in [Day(0), Day(10), DAY_MAX] {
            for c in [None, Some(Day(110))] {
                let _ = s.is_in_force(o, d, c);
            }
        }
    }
    let all: RoaringBitmap = (0..(n as u32).saturating_add(3)).collect();
    for d in days() {
        let _ = s.vfrom_prefix(d);
        let _ = s.in_force_unbounded(d);
        for c in cutoffs() {
            let _ = s.cutoff_path(c);
            let _ = s.in_force(d, c);
            let _ = s.in_force_detailed(d, c, Some(&all));
        }
    }
}

fn exercise_bitmaps(s: &BitmapsSidecar) {
    let keys: Vec<String> = s.keys().map(str::to_string).collect();
    for k in &keys {
        let _ = s.get(k);
    }
    for k in ["", "scope/us/s1", "kind/section", "zzzz", "\u{0}"] {
        let _ = s.get(k);
        let _ = s.get_or_empty(k);
    }
    let _ = s.void_versions();
    let _ = s.assertion_unknown();
    let _ = s.directory().len();
}

/// The parts of `file` a caller fetches for `ranges`.
fn fetch(file: &[u8], ranges: impl IntoIterator<Item = Range<u64>>) -> FetchedRanges {
    let pieces = coalesce_ranges(ranges.into_iter().collect(), 0)
        .into_iter()
        .map(|r| {
            let b = Bytes::copy_from_slice(&file[r.start as usize..r.end as usize]);
            (r, b)
        })
        .collect();
    FetchedRanges::from_pieces(pieces).unwrap()
}

/// Runs a read by key to its end, fetching what it asks for from `file`.
fn drive<T>(
    file: &[u8],
    step: impl Fn(&FetchedRanges) -> normadb_types::Result<Search<T>>,
) -> normadb_types::Result<T> {
    let mut known = FetchedRanges::new();
    for _ in 0..64 {
        match step(&known)? {
            Search::Done(t) => return Ok(t),
            Search::Fetch(ranges) => known.merge(fetch(file, ranges))?,
        }
    }
    panic!("a read by key did not finish in 64 rounds")
}

/// The container with only the sections a query holds in memory; the others
/// are fetched from the file by range.
fn ranged(r: &NrmxReader) -> normadb_types::Result<NrmxSections> {
    let kind = r.header().kind;
    let resident = r
        .layout()
        .sections
        .iter()
        .map(SectionEntry::name_str)
        .filter(|n| !remote_sections(kind).contains(n) && !paged_sections(kind).contains(n))
        .map(|n| (n.to_owned(), r.section(n).unwrap()))
        .collect();
    NrmxSections::new(r.layout().clone(), resident)
}

fn exercise_graph(s: &LazyGraphSidecar, file: &[u8]) {
    let _ = (s.node_count(), s.entry_count(), s.resident_bytes());
    for (_, r) in s.node_slices().filter(|(_, r)| !r.is_empty()) {
        if let Ok(range) = s.entries_fetch_range(r.clone()) {
            let _ = s.entries(r, &fetch(file, range));
        }
    }
    for raw in [1u32, 2, 3, 5, 10, 11, u32::MAX] {
        let nid = NodeId::new(raw).unwrap();
        let _ = (s.may_contain_node(nid), s.node_len(nid));
        for kinds in [&[][..], &[12, 13]] {
            let _ = s.node_run_len(nid, kinds);
            for window in [0..usize::MAX, 1..3, usize::MAX - 1..usize::MAX] {
                let Ok(ranges) = s.node_fetch_ranges(nid, kinds, window.clone()) else {
                    continue;
                };
                let fetched = fetch(file, ranges);
                let entries = s.node_entries(nid, kinds, window, &fetched);
                for e in entries.unwrap_or_default() {
                    let _ = (e.neighbour_id(), e.edge_ord(), e.lifecycle_state());
                    let _ = e.priority_input();
                    for d in [Day(0), Day(30), DAY_MAX] {
                        for c in [None, Some(Day(230))] {
                            let _ = e.covers(d, c);
                        }
                    }
                }
            }
        }
    }
    let _ = s.mention_records().len();
    for raw in [1u64, 13, 17, 26, 34, u64::MAX] {
        let _ = s.mention_edges(MentionId::new(raw).unwrap());
    }
}

fn exercise_hints(s: &HintsSidecar) {
    let _ = (s.len(), s.is_empty(), s.iter().count());
    for raw in [1u32, 2, 5, 10, 11, u32::MAX] {
        let _ = s.lookup(NodeId::new(raw).unwrap());
    }
}

fn exercise_vector(s: &LazyVectorSidecar, file: &[u8]) {
    let space = s.space();
    let _ = (s.len(), s.is_empty(), s.list_count(), s.resident_bytes());
    let dim = space.dim as usize;
    if dim > 4096 {
        return;
    }
    let q: Vec<i8> = (0..dim).map(|i| (i as i8).wrapping_mul(37)).collect();
    let everything: RoaringBitmap = (0..(s.passage_count() as u32).saturating_add(5)).collect();
    let some: RoaringBitmap = (0..400u32).step_by(3).collect();
    for elig in [&everything, &some, &RoaringBitmap::new()] {
        for opts in [
            VectorSearchOptions::default(),
            VectorSearchOptions {
                exact_mode: true,
                exact_threshold: 0,
                nprobe: None,
            },
            VectorSearchOptions {
                exact_mode: false,
                exact_threshold: 0,
                nprobe: Some(usize::MAX),
            },
            VectorSearchOptions {
                exact_mode: false,
                exact_threshold: 0,
                nprobe: Some(0),
            },
        ] {
            let plan = s.plan(&q, elig, 10, opts).unwrap();
            let Ok(ranges) = s.plan_fetch_ranges(&plan, elig) else {
                continue;
            };
            let fetched = fetch(file, ranges);
            for part in s.split_plan(&plan, elig, 7).iter().chain([&plan]) {
                let _ = s.search_planned(part, &q, elig, &fetched, |p| {
                    (VersionId::new(u64::from(p.get()) + 1).unwrap(), 0)
                });
            }
        }
    }
    let opts = VectorSearchOptions::default();
    assert!(dim == 2 || s.plan(&[1, 2], &everything, 3, opts).is_err());
}

/// Every dictionary entry of a lexical file, as far as `tdir` decodes.
fn term_infos(file: &[u8]) -> Vec<TermInfo> {
    let tdir = NrmxReader::open(file.to_vec())
        .and_then(|r| r.section("tdir"))
        .unwrap();
    let mut out = Vec::new();
    let mut rest = &tdir[..];
    while let [_, len, tail @ ..] = rest {
        let Some(fixed) = tail.get(usize::from(*len)..usize::from(*len) + 16) else {
            break;
        };
        out.push(TermInfo {
            df: u32::from_le_bytes(fixed[..4].try_into().unwrap()),
            post_off: u64::from_le_bytes(fixed[4..12].try_into().unwrap()),
            post_len: u32::from_le_bytes(fixed[12..].try_into().unwrap()),
            ordinal: out.len() as u32,
        });
        rest = &tail[usize::from(*len) + 16..];
    }
    out
}

/// Reads a term as a scorer does: its postings, then the lengths of the
/// passages they name.
fn score_term(
    s: &LazyLexicalSidecar,
    file: &[u8],
    info: &TermInfo,
    eligible: &RoaringBitmap,
) -> normadb_types::Result<Vec<u64>> {
    let post = fetch(file, s.posting_fetch_range(info)?);
    let (plan, walks) = s.doc_len_pages(&[*info], eligible, &post);
    let dlen = fetch(file, s.dlen_fetch_ranges(&plan)?);
    let pages = s.load_dlen_pages(&plan, &dlen)?;
    let stats = Bm25Stats {
        docs: u64::from(s.docs()).max(1),
        total_len: 900,
        df: u64::from(info.df).max(1),
    };
    let scorer = Bm25TermScorer::new(stats, Bm25Params::default())?;
    for walk in &walks {
        let _ = walk.replay(0..=u32::MAX, |_, _| Ok(()));
    }
    let mut out = Vec::new();
    s.for_each_eligible_posting(info, eligible, &post, |p, tf| {
        if let Some(dl) = s.doc_len(p, &pages)? {
            out.push(scorer.score(tf, dl)?);
        }
        Ok(())
    })?;
    Ok(out)
}

fn exercise_lexical(s: &LazyLexicalSidecar, file: &[u8]) {
    let _ = (s.docs(), s.term_count(), s.resident_bytes());
    if !s.is_dlen_paged() {
        for o in probes(s.docs() as usize) {
            let _ = s.doc_len(PassageOrd::new(o), &PageSet::new());
        }
    }
    let mut every = RoaringBitmap::new();
    every.insert_range(0..100_000);
    let some: RoaringBitmap = (0..400u32).step_by(2).collect();
    let mut infos = term_infos(file);
    for t in [
        &b"common"[..],
        b"w3",
        b"t40",
        b"",
        b"\xff\xfe",
        &[b'a'; 300],
    ] {
        if let Ok(Some(i)) = s.lookup_term(t) {
            infos.push(i);
        }
    }
    for info in infos.iter().take(64) {
        for elig in [&every, &some] {
            let _ = score_term(s, file, info, elig);
        }
        let _ = s.positions_fetch_range(info);
        if let Ok(range) = s.posting_fetch_range(info) {
            assert!(s
                .phrase_passages(&[*info], &some, &fetch(file, range))
                .is_err());
        }
    }
}

fn exercise_uri(s: &LazyUriSidecar, file: &[u8]) {
    let _ = (s.is_paged(), s.resident_bytes());
    for u in [
        "urn:node:1",
        "urn:node:33",
        "urn:node:70",
        "urn:node:9999",
        "",
        "\u{10FFFF}",
        "a",
    ] {
        for granule in [1, 4096] {
            let _ = drive(file, |k| s.lookup(u, k, granule));
            let _ = drive(file, |k| s.prefix_page_count(u, k, granule));
            let _ = drive(file, |k| s.prefix_nodes(u, k, granule));
        }
    }
}

fn exercise_patch(s: &PatchSidecar) {
    let _ = (s.tx(), s.len(), s.is_empty(), s.vord_bitmap());
    let _ = s.tombstoned_edges().len();
    for o in probes(16) {
        let vo = VersionOrd::new(o);
        let _ = s.shadows(vo);
        if let Some(po) = s.get(vo) {
            for d in days() {
                for c in cutoffs() {
                    let _ = po.is_in_force(d, c);
                }
            }
        }
        let _ = s.is_edge_tombstoned(EdgeOrd::new(o));
    }
    let _ = s.iter().count();
    let _ = s.overrides().count();
}

/// Every rejection of untrusted bytes must be a `Corrupt` error.
fn expect_corrupt(e: &normadb_types::NormaError) {
    assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt, "{e:?}");
}

/// Opens `bytes` with every opener (the matching one first) and exercises
/// whatever opens, the lazy readers also over a container whose large
/// sections stay in the file. Returns whether the matching opener accepted
/// it.
fn open_all(bytes: &[u8]) -> bool {
    let b = Bytes::copy_from_slice(bytes);
    let mut opened = false;
    if let Ok(r) = NrmxReader::open(b.clone()) {
        let _ = r.header();
        for name in r.header().kind.section_names() {
            let _ = r.section(name);
        }
        let _ = r.section("nope");
        let n = NrmxLayout::prefix_len(r.header());
        assert_eq!(&NrmxLayout::parse(&bytes[..n]).unwrap(), r.layout());
        let part = ranged(&r).unwrap();
        if let Ok(s) = LazyGraphSidecar::from_sections(&part) {
            exercise_graph(&s, bytes);
        }
        if let Ok(s) = LazyVectorSidecar::from_sections(&part) {
            exercise_vector(&s, bytes);
        }
        if let Ok(s) = LazyLexicalSidecar::from_sections(&part) {
            exercise_lexical(&s, bytes);
        }
        if let Ok(s) = RowsSidecar::from_sections(&part) {
            exercise_rows(&s, bytes);
        }
        if let Ok(s) = LazyUriSidecar::from_sections(&part) {
            exercise_uri(&s, bytes);
        }
    }
    match RowsSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_rows(&s, bytes);
        }
        Err(e) => expect_corrupt(&e),
    }
    match TemporalSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_temporal(&s);
        }
        Err(e) => expect_corrupt(&e),
    }
    match BitmapsSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_bitmaps(&s);
        }
        Err(e) => expect_corrupt(&e),
    }
    match LazyGraphSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_graph(&s, bytes);
        }
        Err(e) => expect_corrupt(&e),
    }
    match HintsSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_hints(&s);
        }
        Err(e) => expect_corrupt(&e),
    }
    match LazyVectorSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_vector(&s, bytes);
        }
        Err(e) => expect_corrupt(&e),
    }
    match LazyLexicalSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_lexical(&s, bytes);
        }
        Err(e) => expect_corrupt(&e),
    }
    match LazyUriSidecar::open(b.clone()) {
        Ok(s) => {
            opened = true;
            exercise_uri(&s, bytes);
        }
        Err(e) => expect_corrupt(&e),
    }
    match PatchSidecar::open(b) {
        Ok(s) => {
            opened = true;
            exercise_patch(&s);
        }
        Err(e) => expect_corrupt(&e),
    }
    opened
}

/// Re-wraps (possibly mutated) section payloads in a container with a valid
/// header, canonical placement and valid CRC32Cs.
fn rewrap(kind: SidecarKind, prm: ContainerParams, sections: &[Vec<u8>]) -> Vec<u8> {
    let mut w = NrmxWriter::new(kind, prm);
    for (name, s) in kind.section_names().iter().zip(sections) {
        w.section(name, s.clone()).unwrap();
    }
    w.finish().unwrap()
}

fn sections_of(bytes: &[u8]) -> (SidecarKind, ContainerParams, Vec<Vec<u8>>) {
    let r = NrmxReader::open(bytes.to_vec()).unwrap();
    let kind = r.header().kind;
    let secs = kind
        .section_names()
        .iter()
        .map(|n| r.section(n).unwrap().to_vec())
        .collect();
    (kind, r.header().params, secs)
}

const SPECIAL_U32: [u32; 10] = [
    0,
    1,
    2,
    0x7FFF_FFFF,
    0x8000_0000,
    u32::MAX - 1,
    u32::MAX,
    0xFFFF,
    0x1_0000,
    64,
];
const SPECIAL_U64: [u64; 7] = [
    0,
    1,
    u64::MAX,
    u64::MAX - 63,
    1 << 63,
    u32::MAX as u64,
    (u32::MAX as u64) + 1,
];

/// Applies one random structural mutation to a section payload. `others`
/// are the sibling sections (for cross-section copies).
fn mutate_section(rng: &mut Rng, s: &mut Vec<u8>, others: &[Vec<u8>]) -> String {
    let len = s.len();
    match rng.below(16) {
        0 if len > 0 => {
            let flips = 1 + rng.below(4);
            for _ in 0..flips {
                let at = rng.below(len);
                s[at] ^= 1 << rng.below(8);
            }
            format!("flip {flips} bit(s)")
        }
        1 if len > 0 => {
            let at = rng.below(len);
            s[at] = rng.next() as u8;
            format!("set byte {at}")
        }
        2 if len >= 4 => {
            let at = rng.below(len / 4) * 4;
            let v = SPECIAL_U32[rng.below(SPECIAL_U32.len())];
            s[at..at + 4].copy_from_slice(&v.to_le_bytes());
            format!("u32@{at} = {v:#x}")
        }
        3 if len >= 8 => {
            let at = rng.below(len / 8) * 8;
            let v = SPECIAL_U64[rng.below(SPECIAL_U64.len())];
            s[at..at + 8].copy_from_slice(&v.to_le_bytes());
            format!("u64@{at} = {v:#x}")
        }
        4 if len >= 4 => {
            let at = rng.below(len - 3);
            let v = SPECIAL_U32[rng.below(SPECIAL_U32.len())];
            s[at..at + 4].copy_from_slice(&v.to_le_bytes());
            format!("unaligned u32@{at} = {v:#x}")
        }
        5 if len > 0 => {
            let n = rng.below(len);
            s.truncate(n);
            format!("truncate to {n}")
        }
        6 => {
            let n = [1usize, 2, 3, 4, 8, 12, 40, 64][rng.below(8)];
            let extra = if rng.below(2) == 0 {
                vec![0; n]
            } else {
                rng.bytes(n)
            };
            s.extend_from_slice(&extra);
            format!("extend by {n}")
        }
        7 => {
            s.clear();
            "empty".into()
        }
        8 => {
            let n = rng.below(512);
            *s = rng.bytes(n);
            format!("garbage {n}")
        }
        9 if len >= 8 => {
            let at = rng.below(len / 4 - 1) * 4;
            let (a, b) = s.split_at_mut(at + 4);
            a[at..at + 4].swap_with_slice(&mut b[..4]);
            format!("swap u32@{at}")
        }
        10 if len >= 8 => {
            let at = rng.below(len / 4 - 1) * 4;
            let w: [u8; 4] = s[at..at + 4].try_into().unwrap();
            s[at + 4..at + 8].copy_from_slice(&w);
            format!("dup u32@{at}")
        }
        11 if len >= 4 => {
            let at = rng.below(len / 4) * 4;
            let v = [i32::MAX, i32::MIN, i32::MAX - 1, -1][rng.below(4)];
            s[at..at + 4].copy_from_slice(&v.to_le_bytes());
            format!("i32@{at} = {v}")
        }
        12 if !others.is_empty() => {
            let i = rng.below(others.len());
            s.clone_from(&others[i]);
            format!("copy sibling {i}")
        }
        13 if len > 0 => {
            let at = rng.below(len);
            s[at] = [4u8, 5, 0x7F, 0xFF][rng.below(4)];
            format!("tag byte@{at}")
        }
        14 if len >= 2 => {
            let at = rng.below(len - 1);
            let v = [0u16, 1, 0x7FFF, 0xFFFF][rng.below(4)];
            s[at..at + 2].copy_from_slice(&v.to_le_bytes());
            format!("u16@{at} = {v:#x}")
        }
        15 if len > 0 => {
            let at = rng.below(len);
            s.insert(at, rng.next() as u8);
            format!("insert byte@{at}")
        }
        _ => {
            let n = rng.below(16);
            s.extend(rng.bytes(n));
            format!("append {n}")
        }
    }
}

#[test]
fn reference_files_open_and_exercise() {
    let mut f = Failures::default();
    for (label, kind, bytes) in build_all() {
        let r = NrmxReader::open(bytes.clone()).unwrap();
        assert_eq!(r.header().kind, kind);
        f.check(
            || label.to_string(),
            || assert!(open_all(&bytes), "{label} must open"),
        );
    }
    f.assert_none("reference");
}

#[test]
fn truncation_at_every_prefix_is_rejected() {
    let mut f = Failures::default();
    for (label, _, bytes) in build_all() {
        for n in 0..bytes.len() {
            let t = &bytes[..n];
            f.check(
                || format!("{label} truncated to {n}"),
                || assert!(!open_all(t), "a truncated file opened"),
            );
        }
        let table = bytes.len().min(1024);
        for n in 0..table {
            f.check(
                || format!("{label} layout prefix {n}"),
                || {
                    let _ = NrmxLayout::parse_header(&bytes[..n]);
                    let _ = NrmxLayout::parse(&bytes[..n]);
                },
            );
        }
    }
    f.assert_none("truncation");
}

#[test]
fn random_garbage_is_rejected() {
    let refs = build_all();
    let mut rng = Rng(0x5EED_0001);
    let mut f = Failures::default();
    let mut sizes: Vec<usize> = (0..=130).collect();
    sizes.extend([191, 192, 193, 255, 256, 511, 512, 1000, 2048, 4095, 4096]);
    for &n in &sizes {
        for _ in 0..4 {
            let g = rng.bytes(n);
            f.check(|| format!("garbage {n}"), || assert!(!open_all(&g)));
            let (_, _, base) = &refs[rng.below(refs.len())];
            let keep = [4usize, 8, 32, 64, 96, 192][rng.below(6)].min(base.len());
            let mut h = base[..keep].to_vec();
            h.extend_from_slice(&g);
            f.check(
                || format!("header {keep} + garbage {n}"),
                || {
                    let _ = open_all(&h);
                },
            );
        }
    }
    f.assert_none("garbage");
}

#[test]
fn raw_bit_flips_are_rejected() {
    let mut rng = Rng(0x5EED_0002);
    let mut f = Failures::default();
    for (label, _, bytes) in build_all() {
        let table_end = NrmxLayout::prefix_len(&NrmxLayout::parse_header(&bytes).unwrap());
        let mut positions: Vec<usize> = (0..table_end).collect();
        positions.extend((0..200).map(|_| rng.below(bytes.len())));
        for at in positions {
            for bit in [0u8, 7] {
                let mut t = bytes.clone();
                t[at] ^= 1 << bit;
                f.check(
                    || format!("{label} flip byte {at} bit {bit}"),
                    || {
                        let _ = open_all(&t);
                    },
                );
            }
        }
        let hdr = NrmxLayout::parse_header(&bytes).unwrap();
        for i in 0..hdr.section_count as usize {
            let at = 64 + i * 32;
            for v in SPECIAL_U64 {
                for field in [8usize, 16] {
                    let mut t = bytes.clone();
                    t[at + field..at + field + 8].copy_from_slice(&v.to_le_bytes());
                    f.check(
                        || format!("{label} section {i} field {field} = {v:#x}"),
                        || assert!(!open_all(&t) || v == 0),
                    );
                }
            }
        }
        for v in [0u32, 1, 100, u32::MAX] {
            let mut t = bytes.clone();
            t[24..28].copy_from_slice(&v.to_le_bytes());
            f.check(
                || format!("{label} section_count {v}"),
                || assert!(!open_all(&t)),
            );
        }
    }
    f.assert_none("raw flips");
}

/// Number of re-wrapped mutations per section of every reference file.
const PER_SECTION: usize = 220;

#[test]
fn section_mutations_with_valid_crcs_never_panic() {
    let mut f = Failures::default();
    let mut opened = 0usize;
    let mut total = 0usize;
    for (fi, (label, _, bytes)) in build_all().into_iter().enumerate() {
        let (kind, prm, secs) = sections_of(&bytes);
        let mut rng = Rng(0xC0FF_EE00 + fi as u64);
        for si in 0..secs.len() {
            for it in 0..PER_SECTION {
                let mut m = secs.clone();
                let others: Vec<Vec<u8>> = secs
                    .iter()
                    .enumerate()
                    .filter(|&(j, _)| j != si)
                    .map(|(_, s)| s.clone())
                    .collect();
                let mut what = mutate_section(&mut rng, &mut m[si], &others);
                if it % 5 == 0 {
                    let sj = rng.below(secs.len());
                    let w2 = mutate_section(&mut rng, &mut m[sj], &others);
                    what = format!("{what}; [{sj}] {w2}");
                }
                if m == secs {
                    continue;
                }
                let file = rewrap(kind, prm, &m);
                total += 1;
                let name = kind.section_names()[si];
                f.check(
                    || format!("{label} `{name}` #{it}: {what}"),
                    || {
                        if open_all(&file) {
                            opened += 1;
                        }
                    },
                );
            }
        }
    }
    f.assert_none("section mutations");
    assert!(total > 10_000, "only {total} mutations ran");
    assert!(
        opened * 4 < total,
        "{opened} of {total} mutated files opened"
    );
}

#[test]
fn cross_kind_section_swaps_never_panic() {
    let all = build_all();
    let mut f = Failures::default();
    for (la, _, a) in &all {
        let (kind, prm, secs_a) = sections_of(a);
        for (lb, _, b) in &all {
            let (_, _, secs_b) = sections_of(b);
            for shift in 0..secs_b.len() {
                let m: Vec<Vec<u8>> = (0..secs_a.len())
                    .map(|i| secs_b[(i + shift) % secs_b.len()].clone())
                    .collect();
                let file = rewrap(kind, prm, &m);
                f.check(
                    || format!("{la} with sections of {lb} shifted {shift}"),
                    || {
                        let _ = open_all(&file);
                    },
                );
            }
        }
    }
    f.assert_none("cross-kind swaps");
}

#[test]
fn bitmap_directory_attacks_never_panic() {
    let mut f = Failures::default();
    let mut b = BitmapDirectoryBuilder::new();
    for (k, m) in [("a", 1u32), ("ab", 70_000), ("b", 5), ("c", 9)] {
        b.insert(k, m);
    }
    let (dir, data) = b.encode().unwrap();
    let mut rng = Rng(0xD1_0001);
    for it in 0..4000 {
        let (mut d, mut x) = (dir.clone(), data.clone());
        let target = rng.below(2);
        let what = if target == 0 {
            mutate_section(&mut rng, &mut d, std::slice::from_ref(&data))
        } else {
            mutate_section(&mut rng, &mut x, std::slice::from_ref(&dir))
        };
        f.check(
            || format!("dir #{it} target {target}: {what}"),
            || {
                if let Ok(bd) = BitmapDirectory::parse(Bytes::from(d), Bytes::from(x)) {
                    let keys: Vec<Vec<u8>> = bd.keys().map(<[u8]>::to_vec).collect();
                    for k in keys {
                        let _ = bd.get(&k);
                        let _ = bd.get_raw(&k);
                    }
                }
            },
        );
    }
    for count in [u32::MAX, u32::MAX / 2, 1 << 24] {
        let mut d = count.to_le_bytes().to_vec();
        d.extend_from_slice(&[0xFF; 18]);
        f.check(
            || format!("count {count}"),
            || assert!(BitmapDirectory::parse(Bytes::from(d), Bytes::new()).is_err()),
        );
    }
    f.assert_none("bitmap directory");
}

fn reference(label: &str) -> Vec<u8> {
    build_all()
        .into_iter()
        .find(|(l, _, _)| *l == label)
        .unwrap()
        .2
}

/// The file with section `name` replaced by `f(old)`, re-wrapped with valid
/// CRCs.
fn with_section(bytes: &[u8], name: &str, f: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let (kind, prm, mut secs) = sections_of(bytes);
    let i = kind
        .section_names()
        .iter()
        .position(|n| *n == name)
        .unwrap();
    f(&mut secs[i]);
    rewrap(kind, prm, &secs)
}

fn put_u32(s: &mut [u8], at: usize, v: u32) {
    s[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

fn put_i32(s: &mut [u8], at: usize, v: i32) {
    s[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

/// Asserts the opener rejects `bytes` with a `Corrupt` error, without
/// panicking.
fn rejects<T>(what: &str, open: impl FnOnce(Bytes) -> normadb_types::Result<T>, bytes: Vec<u8>) {
    let r = guarded(|| match open(Bytes::from(bytes)) {
        Ok(_) => panic!("accepted"),
        Err(e) => assert_eq!(e.code(), normadb_types::ErrorCode::Corrupt, "{e:?}"),
    });
    assert!(r.is_none(), "{what}: {}", r.unwrap_or_default());
}

#[test]
fn container_section_end_overflow_is_rejected() {
    let f = reference("hints");
    let first_off = u64::from_le_bytes(f[72..80].try_into().unwrap());
    for len in [
        u64::MAX - first_off,
        u64::MAX - first_off - 1,
        u64::MAX - first_off - 62,
        u64::MAX - first_off - 63,
        u64::MAX - 63,
        u64::MAX,
    ] {
        let mut t = f.clone();
        t[80..88].copy_from_slice(&len.to_le_bytes());
        rejects(&format!("len {len:#x}"), NrmxReader::open, t.clone());
        let r = guarded(|| {
            assert!(NrmxLayout::parse(&t).is_err());
        });
        assert!(r.is_none(), "layout len {len:#x}: {r:?}");
    }
}

#[test]
fn rows_offsets_must_start_at_zero() {
    let f = reference("rows");
    for v in [1u32, 2] {
        rejects(
            "vpass[0]",
            RowsSidecar::open,
            with_section(&f, "vpass", |s| put_u32(s, 0, v)),
        );
        rejects(
            "vblock[0]",
            RowsSidecar::open,
            with_section(&f, "vblock", |s| put_u32(s, 0, v)),
        );
    }
    rejects(
        "vido",
        RowsSidecar::open,
        with_section(&f, "vido", |s| put_u32(s, 0, u32::MAX)),
    );
    rejects(
        "vidk",
        RowsSidecar::open,
        with_section(&f, "vidk", |s| s[..16].rotate_left(8)),
    );
    rejects(
        "redir",
        RowsSidecar::open,
        with_section(&f, "redir", |s| s.push(0)),
    );
    for name in ["eid", "eck"] {
        rejects(
            name,
            RowsSidecar::open,
            with_section(&f, name, |s| s[..16].rotate_left(8)),
        );
        rejects(
            name,
            RowsSidecar::open,
            with_section(&f, name, |s| s.push(0)),
        );
    }
}

#[test]
fn temporal_semantic_corruption_is_rejected() {
    let f = reference("temporal");
    rejects(
        "vast DAY_MAX",
        TemporalSidecar::open,
        with_section(&f, "vast", |s| put_i32(s, 4, i32::MAX)),
    );
    rejects(
        "unsorted vfrom",
        TemporalSidecar::open,
        with_section(&f, "vfrom", |s| put_i32(s, 0, 1000)),
    );
    rejects(
        "unsorted sord",
        TemporalSidecar::open,
        with_section(&f, "sord", |s| s[..8].rotate_left(4)),
    );
    rejects(
        "sord past V",
        TemporalSidecar::open,
        with_section(&f, "sord", |s| {
            let n = s.len();
            put_u32(s, n - 4, u32::MAX);
        }),
    );
    for (at, v) in [
        (4usize, 3i32),
        (0, -100),
        (4, 1_000_000),
        (8, i32::MAX),
        (8, 0),
        (8, i32::MIN),
    ] {
        rejects(
            &format!("srec@{at} = {v}"),
            TemporalSidecar::open,
            with_section(&f, "srec", |s| put_i32(s, at, v)),
        );
    }
    rejects(
        "soff overflow",
        TemporalSidecar::open,
        with_section(&f, "soff", |s| {
            s[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        }),
    );
    rejects(
        "meta",
        TemporalSidecar::open,
        with_section(&f, "meta", |s| put_i32(s, 0, 0)),
    );
}

#[test]
fn bitmaps_reject_invalid_keys_and_roaring() {
    let f = reference("bitmaps");
    let (kind, prm, _) = sections_of(&f);
    let mut b = BitmapDirectoryBuilder::new();
    b.insert(b"\xff\xfe".as_slice(), 1);
    let (dir, data) = b.encode().unwrap();
    rejects(
        "non-UTF-8 key",
        BitmapsSidecar::open,
        rewrap(kind, prm, &[dir, data]),
    );
    let t = with_section(&f, "data", |s| s.iter_mut().for_each(|b| *b = 0xFF));
    let r = guarded(|| {
        if let Ok(s) = BitmapsSidecar::open(t) {
            let keys: Vec<String> = s.keys().map(str::to_string).collect();
            assert!(keys.iter().any(|k| s.get(k).is_err()));
        }
    });
    assert!(r.is_none(), "{r:?}");
}

#[test]
fn graph_rejects_bad_entries() {
    let f = reference("graph.out");
    for (at, v, what) in [
        (37usize, 4u8, "lifecycle 4"),
        (37, 0xFF, "lifecycle 255"),
        (39, 1, "reserved byte"),
    ] {
        rejects(
            what,
            LazyGraphSidecar::open,
            with_section(&f, "ents", |s| s[at] = v),
        );
    }
    rejects(
        "DAY_MAX asserted_at",
        LazyGraphSidecar::open,
        with_section(&f, "ents", |s| put_i32(s, 16, i32::MAX)),
    );
    rejects(
        "offs u64::MAX",
        LazyGraphSidecar::open,
        with_section(&f, "offs", |s| {
            let n = s.len();
            s[n - 8..].copy_from_slice(&u64::MAX.to_le_bytes());
        }),
    );
    rejects(
        "skip runs u32::MAX",
        LazyGraphSidecar::open,
        with_section(&f, "skip", |s| {
            s.clear();
            s.extend_from_slice(&0u32.to_le_bytes());
            s.extend_from_slice(&u32::MAX.to_le_bytes());
        }),
    );
    rejects(
        "node 0",
        LazyGraphSidecar::open,
        with_section(&f, "nodes", |s| put_u32(s, 0, 0)),
    );
}

#[test]
fn hints_reject_unsorted_and_sentinels() {
    let f = reference("hints");
    rejects(
        "unsorted hnode",
        HintsSidecar::open,
        with_section(&f, "hnode", |s| {
            let w: [u8; 4] = s[..4].try_into().unwrap();
            s.extend_from_slice(&w);
        }),
    );
    rejects(
        "hast unknown",
        HintsSidecar::open,
        with_section(&f, "hast", |s| put_i32(s, 0, i32::MIN)),
    );
}

#[test]
fn vector_rejects_non_canonical_meta_and_codes() {
    for label in ["vector.flat", "vector.ivf"] {
        let f = reference(label);
        for clip in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.0, -1.0] {
            rejects(
                &format!("{label} clip {clip}"),
                LazyVectorSidecar::open,
                with_section(&f, "meta", |s| put_u32(s, 12, clip.to_bits())),
            );
        }
        rejects(
            "code -128",
            LazyVectorSidecar::open,
            with_section(&f, "codes", |s| s[0] = 0x80),
        );
        for (at, v) in [(0usize, 0u32), (0, u32::MAX), (4, u32::MAX), (8, u32::MAX)] {
            rejects(
                &format!("{label} meta@{at} = {v:#x}"),
                LazyVectorSidecar::open,
                with_section(&f, "meta", |s| put_u32(s, at, v)),
            );
        }
        rejects(
            "metric",
            LazyVectorSidecar::open,
            with_section(&f, "meta", |s| s[16] = 9),
        );
        rejects(
            "reserved meta",
            LazyVectorSidecar::open,
            with_section(&f, "meta", |s| s[31] = 1),
        );
    }
    let f = reference("vector.ivf");
    rejects(
        "centroid -128",
        LazyVectorSidecar::open,
        with_section(&f, "cent", |s| s[0] = 0x80),
    );
    rejects(
        "loff",
        LazyVectorSidecar::open,
        with_section(&f, "loff", |s| put_u32(s, 4, u32::MAX)),
    );
}

#[test]
fn lexical_hostile_term_info_is_bounded() {
    let f = reference("lexical");
    let s = LazyLexicalSidecar::open(f.clone()).unwrap();
    let mut every = RoaringBitmap::new();
    every.insert_range(0..100_000);
    for info in [
        TermInfo {
            df: u32::MAX,
            post_off: 0,
            post_len: 8,
            ordinal: 0,
        },
        TermInfo {
            df: u32::MAX,
            post_off: u64::MAX,
            post_len: u32::MAX,
            ordinal: 0,
        },
        TermInfo {
            df: 1,
            post_off: 1,
            post_len: 3,
            ordinal: 0,
        },
    ] {
        let r = guarded(|| {
            let none = FetchedRanges::new();
            assert!(s
                .for_each_eligible_posting(&info, &every, &none, |_, _| Ok(()))
                .is_err());
            assert!(score_term(&s, &f, &info, &every).is_err());
        });
        assert!(r.is_none(), "{info:?}: {r:?}");
    }
    rejects(
        "terms u32::MAX",
        LazyLexicalSidecar::open,
        with_section(&f, "meta", |s| put_u32(s, 4, u32::MAX)),
    );
    rejects(
        "docs u32::MAX",
        LazyLexicalSidecar::open,
        with_section(&f, "meta", |s| put_u32(s, 0, u32::MAX)),
    );
    rejects(
        "front coding",
        LazyLexicalSidecar::open,
        with_section(&f, "tdir", |s| s[0] = 1),
    );
}

#[test]
fn uri_rejects_non_utf8_and_node_zero() {
    let f = reference("uri");
    let (kind, prm, secs) = sections_of(&f);
    let entry = |uri: &[u8], node: u32| {
        let mut e = 0u16.to_le_bytes().to_vec();
        e.extend_from_slice(&(uri.len() as u16).to_le_bytes());
        e.extend_from_slice(uri);
        e.extend_from_slice(&node.to_le_bytes());
        e
    };
    let file = |ustr: Vec<u8>| {
        rewrap(
            kind,
            prm,
            &[0u64.to_le_bytes().to_vec(), ustr, secs[2].clone()],
        )
    };
    rejects(
        "non-UTF-8 URI",
        LazyUriSidecar::open,
        file(entry(b"\xff\xfe", 1)),
    );
    rejects("node 0", LazyUriSidecar::open, file(entry(b"urn:x", 0)));
    LazyUriSidecar::open(file(entry(b"urn:x", 1))).unwrap();
    rejects(
        "suffix past the end",
        LazyUriSidecar::open,
        file({
            let mut e = entry(b"urn:x", 1);
            e[2..4].copy_from_slice(&u16::MAX.to_le_bytes());
            e
        }),
    );
}

#[test]
fn patch_rejects_invalid_records() {
    let f = reference("patch");
    for (at, v, what) in [
        (20usize, 4u8, "lifecycle code 4"),
        (20, 0xFF, "lifecycle code 255"),
        (22, 2, "gone flag 2"),
        (23, 1, "reserved byte"),
    ] {
        rejects(
            what,
            PatchSidecar::open,
            with_section(&f, "vstate", |s| s[at] = v),
        );
    }
    rejects(
        "DAY_MAX asserted_at",
        PatchSidecar::open,
        with_section(&f, "vstate", |s| put_i32(s, 8, i32::MAX)),
    );
    rejects(
        "unsorted vord",
        PatchSidecar::open,
        with_section(&f, "vord", |s| s.rotate_left(4)),
    );
    rejects(
        "tx 0",
        PatchSidecar::open,
        with_section(&f, "meta", |s| s[..8].fill(0)),
    );
    rejects(
        "reserved meta",
        PatchSidecar::open,
        with_section(&f, "meta", |s| s[31] = 1),
    );
    rejects(
        "non-canonical etomb",
        PatchSidecar::open,
        with_section(&f, "etomb", |s| s.push(0)),
    );
    rejects(
        "shadow outside the override's validity",
        PatchSidecar::open,
        with_section(&f, "srec", |s| put_i32(s, 4, 1_000_000)),
    );
}
