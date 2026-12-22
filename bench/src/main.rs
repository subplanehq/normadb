//! `NormaDB` local benchmark suite.
//!
//! Deterministic, seeded workloads that track the design targets of spec 00
//! §7 and the gates of spec 10 §4 on a developer machine. The eight original
//! workloads run with an explicitly unbounded `assertion_cutoff`, so they
//! measure the tritemporal engine against the bitemporal baseline (gate G9).
//! The `chain_*` workloads (module [`tritemporal`]) measure an append-only
//! amendment chain at unbounded and bounded cutoffs (fast-path and
//! straddling segments) and a 1,000-version single key. Every
//! input (vectors, texts, graph shapes) comes from a fixed `SplitMix64`
//! generator seeded by `--seed`, and every database lives in an in-memory
//! object store, so runs are reproducible. The read cache's block ring is
//! in RAM unless `--ring-dir` puts it on disk (module [`ring`]).
//!
//! Each workload runs warmup iterations, then measured iterations, and
//! reports `p50_ms`, `p95_ms`, `p99_ms`, `mean_ms` and a throughput. `--json-out`
//! writes the same results as structured JSON.
//!
//! The `gates` subcommand generates a seeded spec 10 §3 scale profile
//! (`tiny`, `l1`, `l10`, `l100`, `matter20`) into any object store URL and
//! reports gates G1 to G9 as JSON; `--gates all` (or `g10,g11,g12,g13`)
//! adds the system-of-record gates (module [`sor`]), which the
//! `wal_interactive_latency`, `wal_concurrent_group_commit`,
//! `sync_scoped_reconcile` and `multitenant_density` workloads also run
//! standalone.

#![expect(
    clippy::print_stdout,
    reason = "the benchmark CLI reports its results on stdout"
)]

mod gates;
mod generator;
mod recall;
mod ring;
mod sor;
mod tritemporal;

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use normadb_arith::vector::{auto_clip, dot_i8, quantize_sq8};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_query::{LookupRequest, QueryEngine, QueryRequest};
use normadb_sidecar::vector::train_ivf;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{BatchId, Day, Identity, Lifecycle, Permission, WalSettings};
use normadb_write::build::{SegmentBuilder, StagedBatch};
use normadb_write::commit::{create_database, estimate_ids, CommitOutcome, Committer};
use serde::Serialize;
use serde_json::{json, Value};

type BenchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The legal reference pack.
const LEGAL_PACK: &str = include_str!("../../packs/legal.pack.toml");

/// Every workload, in run order.
const WORKLOADS: [&str; 17] = [
    "dot_i8_1024",
    "ivf_train",
    "lexical_selective",
    "hybrid_closure",
    "supernode_treatment",
    "commit_state_1000",
    "commit_adopt",
    "bulk_build",
    "chain_unbounded",
    "chain_bounded_fast",
    "chain_bounded_straddle",
    "chain_key_1000_commit",
    "chain_key_1000_read",
    "wal_interactive_latency",
    "wal_concurrent_group_commit",
    "sync_scoped_reconcile",
    "multitenant_density",
];

/// Edge kinds of the legal pack that require a known `asserted_at`.
const NEGATIVE_KINDS: [&str; 4] = ["repeals", "overrules", "questions", "invalidates"];

#[derive(Parser, Debug)]
#[command(
    name = "normadb-bench",
    about = "Deterministic, seeded NormaDB benchmark suite"
)]
struct Cli {
    /// Write structured JSON results to this path.
    #[arg(long, value_name = "PATH")]
    json_out: Option<PathBuf>,
    /// Seed of every generated input.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Run only these workloads (comma-separated names).
    #[arg(long, value_delimiter = ',')]
    only: Vec<String>,
    /// List the workloads and exit.
    #[arg(long)]
    list: bool,
    /// Fewer measured iterations and a smaller amendment-chain corpus, for
    /// smoke runs and CI. Results are not comparable to a full run.
    #[arg(long)]
    quick: bool,
    #[command(flatten)]
    ring: ring::RingArgs,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand, Debug)]
enum Command {
    #[command(
        about = "Generate a seeded scale profile into an object store and run gates G1 to G9 and G10 to G13"
    )]
    Gates(gates::GatesArgs),
}

/// What every workload receives from the command line.
#[derive(Clone, Copy, Debug)]
struct Ctx<'a> {
    seed: u64,
    quick: bool,
    ring: &'a ring::RingArgs,
}

impl Ctx<'_> {
    /// `full` measured iterations, or a fifth of them (at least 3) with
    /// `--quick`.
    fn iters(self, full: usize) -> usize {
        if self.quick {
            (full / 5).max(3).min(full)
        } else {
            full
        }
    }
}

/// `SplitMix64`: a tiny, platform-independent PRNG.
#[derive(Debug)]
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A uniform index in `0..n`.
    fn below(&mut self, n: usize) -> usize {
        let n64 = u64::try_from(n).unwrap_or(u64::MAX).max(1);
        usize::try_from(self.next() % n64).unwrap_or(0)
    }
}

/// A deterministic unit vector: a strong component on axis `seed % dim`, a
/// weaker one on `(seed / 7) % dim` and small xorshift noise.
fn unit_vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v: Vec<f64> = (0..dim)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let n = f64::from(u32::try_from(x >> 44).unwrap_or(0));
            (n / f64::from(1u32 << 20) - 0.5) * 0.1
        })
        .collect();
    let d = u64::try_from(dim).unwrap_or(1).max(1);
    let a = usize::try_from(seed % d).unwrap_or(0);
    let b = usize::try_from((seed / 7) % d).unwrap_or(0);
    if let Some(c) = v.get_mut(a) {
        *c += 1.0;
    }
    if let Some(c) = v.get_mut(b) {
        *c += 0.35;
    }
    let n = v.iter().map(|c| c * c).sum::<f64>().sqrt();
    v.into_iter()
        .map(|c| {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a unit-vector component is in [-1, 1]; f64 -> f32 rounding is intended"
            )]
            let f = (c / n) as f32;
            f
        })
        .collect()
}

/// A lossless `usize` -> `u64` widening (saturating on a hypothetical
/// 128-bit target).
fn usize_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

const VOCAB: [&str; 48] = [
    "employer",
    "statute",
    "section",
    "court",
    "held",
    "practice",
    "unlawful",
    "notice",
    "agency",
    "remedy",
    "appeal",
    "liability",
    "damages",
    "claim",
    "order",
    "rule",
    "commission",
    "respondent",
    "charge",
    "conciliation",
    "contract",
    "tenant",
    "landlord",
    "lease",
    "privacy",
    "consent",
    "processing",
    "controller",
    "warranty",
    "merchant",
    "goods",
    "delivery",
    "negligence",
    "duty",
    "breach",
    "causation",
    "injunction",
    "jurisdiction",
    "venue",
    "evidence",
    "witness",
    "testimony",
    "sentence",
    "penalty",
    "license",
    "permit",
    "zoning",
    "variance",
];

/// `words` pseudo-random vocabulary words separated by spaces.
fn sentence(r: &mut Mix, words: usize) -> String {
    let mut s = String::with_capacity(words * 10);
    for i in 0..words {
        if i > 0 {
            s.push(' ');
        }
        s.push_str(VOCAB[r.below(VOCAB.len())]);
    }
    s
}

/// A text made of `parts` sentences of `words` words, with the byte range
/// of each sentence.
fn text_with_parts(r: &mut Mix, parts: usize, words: usize) -> (String, Vec<(usize, usize)>) {
    let mut text = String::with_capacity(parts.saturating_mul(words.saturating_mul(10) + 2));
    let mut ranges = Vec::with_capacity(parts);
    for i in 0..parts {
        if i > 0 {
            text.push_str(". ");
        }
        let s = sentence(r, words);
        ranges.push((text.len(), s.len()));
        text.push_str(&s);
    }
    text.push('.');
    (text, ranges)
}

/// Parses an ISO `YYYY-MM-DD` day.
///
/// # Errors
///
/// Fails if `s` is not a valid ISO day.
fn day(s: &str) -> BenchResult<Day> {
    Ok(Day::parse_iso(s)?)
}

const PRODUCER: &str = "normadb-bench";

fn source(uri: &str) -> Value {
    json!({"uri": format!("https://bench.normadb.example{uri}"), "producer": PRODUCER,
           "producer_version": "1.0.0"})
}

fn state(from: &str) -> Value {
    json!({"valid_from": from, "tier": "machine"})
}

/// The ISO form of a day number (days since 1970-01-01).
///
/// # Errors
///
/// Fails if `d` is a sentinel day with no ISO form.
fn iso(d: i32) -> BenchResult<String> {
    Day(d)
        .to_iso_string()
        .ok_or_else(|| format!("day {d} is a sentinel with no ISO form").into())
}

/// The ISO form of an optional day number.
///
/// # Errors
///
/// Fails if `d` is a sentinel day with no ISO form.
fn iso_opt(d: Option<i32>) -> BenchResult<Option<String>> {
    d.map(iso).transpose()
}

#[derive(Default, Debug)]
struct Batch {
    nodes: Vec<Value>,
    versions: Vec<Value>,
    passages: Vec<Value>,
    edges: Vec<Value>,
    state_changes: Vec<Value>,
    reviews: Vec<Value>,
}

impl Batch {
    fn node(&mut self, uri: &str, kind: &str, scope: &str, attrs: Value) {
        let mut v = json!({"uri": uri, "kind": kind, "scope": scope});
        v["attrs"] = attrs;
        self.nodes.push(v);
    }

    /// An undated, proposed version (the bitemporal shape).
    fn version(&mut self, r: &str, node: &str, text: &str, title: Option<&str>, from: &str) {
        self.version_state(r, node, text, title, state(from));
    }

    /// A version with an explicit `state` object.
    fn version_state(&mut self, r: &str, node: &str, text: &str, title: Option<&str>, st: Value) {
        let mut v = json!({
            "ref": r, "node": node, "variant": "en", "text": text,
            "source": source(node)
        });
        if st["lifecycle"] == "verified" {
            self.reviews.push(json!({
                "target": {"type": "version", "ref": r},
                "verdict": "approve",
                "tier": st["tier"].clone(),
            }));
        }
        v["state"] = st;
        if let Some(t) = title {
            v["title"] = json!(t);
        }
        self.versions.push(v);
    }

    fn passage(&mut self, r: &str, seq: usize, range: (usize, usize), vector: Option<Vec<f32>>) {
        let mut v = json!({"version": {"ref": r}, "seq": seq,
                           "byte_start": range.0, "byte_len": range.1});
        if let Some(vec) = vector {
            v["vectors"] = json!({ "default": vec });
        }
        self.passages.push(v);
    }

    /// An edge valid from 1990-01-01. Negative kinds (which the legal pack
    /// requires to be dated) are asserted on that day; others are undated.
    fn edge(&mut self, r: &str, kind: &str, src: &str, dst: &str, extra: Value) {
        let asserted = NEGATIVE_KINDS.contains(&kind).then_some("1990-01-01");
        self.edge_at(r, kind, src, dst, asserted, extra);
    }

    /// An edge valid from 1990-01-01 with the given `asserted_at`.
    fn edge_at(
        &mut self,
        r: &str,
        kind: &str,
        src: &str,
        dst: &str,
        asserted: Option<&str>,
        extra: Value,
    ) {
        let mut st = state("1990-01-01");
        st["asserted_at"] = json!(asserted);
        let mut v = json!({
            "ref": r, "kind": kind, "src": src, "dst": dst,
            "source": source("/edges"), "state": st
        });
        if let (Value::Object(a), Value::Object(b)) = (&mut v, extra) {
            a.extend(b);
        }
        self.edges.push(v);
    }

    fn change_version(&mut self, id: u64, set: Value) {
        let mut v = json!({"target": {"type": "version", "id": id}});
        v["set"] = set;
        self.state_changes.push(v);
    }

    fn stage(self, id: &BatchId) -> BenchResult<StagedBatch> {
        let v = json!({
            "meta": {"batch_id": id, "producer": PRODUCER},
            "nodes": self.nodes, "versions": self.versions, "passages": self.passages,
            "edges": self.edges, "state_changes": self.state_changes,
            "reviews": self.reviews,
        });
        Ok(serde_json::from_value(v)?)
    }
}

/// A span over `range` of the version with local ref `r`.
fn span(r: &str, range: (usize, usize)) -> Value {
    json!({"version": {"ref": r}, "byte_start": range.0, "byte_len": range.1})
}

/// A human identity on database `db` with the given permissions.
///
/// # Errors
///
/// Fails if the identity is rejected by [`Identity::new`].
fn identity(name: &str, perms: &[Permission]) -> BenchResult<Identity> {
    Ok(Identity::new(
        name,
        "human",
        std::iter::empty::<String>(),
        ["db"],
        perms.iter().copied(),
    )?)
}

/// A database on a fresh in-memory store, with its committer and a query
/// engine.
struct Db {
    store: Arc<DatabaseStore>,
    committer: Committer,
    engine: QueryEngine,
    writer: Identity,
    reader: Identity,
    next_batch: u32,
    _ring_dir: Option<tempfile::TempDir>,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db")
            .field("writer", &self.writer)
            .field("reader", &self.reader)
            .field("next_batch", &self.next_batch)
            .finish_non_exhaustive()
    }
}

impl Db {
    async fn new(pack_toml: &str, ring: &ring::RingArgs) -> BenchResult<Self> {
        let (cache, ring_dir) = ring.cache()?;
        let store = Arc::new(DatabaseStore::with_cache(
            ObjectStoreClient::in_memory("bench")?,
            cache,
        ));
        let pack = DomainPack::parse(pack_toml)?;
        create_database(&store, &pack, None, "creator").await?;
        let committer = Committer::start(Arc::clone(&store), "bench-writer").await?;
        let engine = QueryEngine::new(Arc::clone(&store)).with_today(day("2024-06-01")?);
        Ok(Self {
            store,
            committer,
            engine,
            writer: identity(
                "alice",
                &[
                    Permission::Read,
                    Permission::Write,
                    Permission::Review,
                    Permission::Admin,
                ],
            )?,
            reader: identity("reader", &[Permission::Read, Permission::Audit])?,
            next_batch: 1,
            _ring_dir: ring_dir,
        })
    }

    fn next_id(&mut self) -> BenchResult<BatchId> {
        let s = format!("01JB{:022}", self.next_batch);
        self.next_batch = self
            .next_batch
            .checked_add(1)
            .ok_or("batch id counter overflow")?;
        Ok(BatchId::parse(&s)?)
    }

    fn stage(&mut self, b: Batch) -> BenchResult<StagedBatch> {
        let id = self.next_id()?;
        b.stage(&id)
    }

    async fn commit(&mut self, b: Batch) -> BenchResult<CommitOutcome> {
        let staged = self.stage(b)?;
        self.commit_staged(&staged).await
    }

    /// Commits an already staged batch.
    ///
    /// The committer's future is ~16 KiB, so it is boxed once here
    /// (`clippy::large_futures`) instead of being inlined into, and copied
    /// through, every caller's state machine. One allocation per commit is
    /// noise next to a commit's millisecond-scale latency.
    async fn commit_staged(&self, staged: &StagedBatch) -> BenchResult<CommitOutcome> {
        Ok(Box::pin(self.committer.stage_build_and_commit(staged, &self.writer)).await?)
    }

    async fn segments(&self) -> BenchResult<usize> {
        Ok(self.store.read_head(None).await?.0.segments.len())
    }

    async fn query(&self, req: &QueryRequest) -> BenchResult<normadb_query::QueryResponse> {
        Ok(self.engine.query(&self.reader, req).await?)
    }

    /// Notes on the heavy sidecars (`graph.*`, `vector.*`, `lexical.*`) the
    /// engine's head commit has loaded: the bytes their resident sections
    /// hold per segment, and the size of the same sidecar files, which is
    /// what a whole-file load holds.
    async fn heavy_sidecar_notes(&self, notes: &mut BTreeMap<String, Value>) -> BenchResult<()> {
        let head = self.store.read_head(None).await?.0;
        let commit = self
            .engine
            .cached_commit(head.tx)
            .ok_or("the head commit is not loaded")?;
        let (mut resident, mut whole) = (0u64, 0u64);
        for seg in &commit.segments {
            resident = resident.saturating_add(seg.heavy_resident_bytes());
            for f in &seg.entry.index {
                let loaded = match f.name.as_str() {
                    "graph.out" => seg.graph_loaded(Direction::Out).is_some(),
                    "graph.in" => seg.graph_loaded(Direction::In).is_some(),
                    n => {
                        n.strip_prefix("vector.")
                            .is_some_and(|s| seg.vector_loaded(s).is_some())
                            || n.strip_prefix("lexical.")
                                .is_some_and(|s| seg.lexical_loaded(s).is_some())
                    }
                };
                if loaded {
                    whole = whole.saturating_add(f.size);
                }
            }
        }
        let n = u64::try_from(commit.segments.len())
            .unwrap_or(u64::MAX)
            .max(1);
        notes.insert(
            "heavy_resident_bytes_per_segment".into(),
            json!(resident / n),
        );
        notes.insert(
            "heavy_whole_file_bytes_per_segment".into(),
            json!(whole / n),
        );
        Ok(())
    }
}

fn request(v: Value) -> BenchResult<QueryRequest> {
    Ok(serde_json::from_value(v)?)
}

/// Every lifecycle, so machine-tier bench data is visible.
fn all_lifecycles() -> Value {
    json!(Lifecycle::ALL)
}

#[derive(Serialize, Debug, Clone)]
struct WorkloadResult {
    name: String,
    description: String,
    warmup: usize,
    iterations: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    mean_ms: f64,
    min_ms: f64,
    max_ms: f64,
    throughput: f64,
    throughput_unit: String,
    setup_ms: f64,
    notes: BTreeMap<String, Value>,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1_000.0
}

/// Nearest-rank percentile of sorted samples.
fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let n = sorted.len() as f64;
    let rank = (p / 100.0 * n).ceil().max(1.0);
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "rank is a finite value >= 1 and is clamped to sorted.len() below"
    )]
    let rank = rank as usize;
    let idx = rank.min(sorted.len()).saturating_sub(1);
    sorted.get(idx).copied().unwrap_or(0.0)
}

#[derive(Debug)]
struct Spec {
    name: &'static str,
    description: String,
    warmup: usize,
    /// Work units per iteration, for the throughput.
    units_per_iter: f64,
    /// Seconds per throughput unit (1 for per second, 60 for per minute).
    per_seconds: f64,
    unit: &'static str,
}

fn summarize(
    spec: Spec,
    samples: &[Duration],
    setup: Duration,
    notes: BTreeMap<String, Value>,
) -> WorkloadResult {
    let mut v: Vec<f64> = samples.iter().copied().map(ms).collect();
    v.sort_by(f64::total_cmp);
    let mean = if v.is_empty() {
        0.0
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    };
    let throughput = if mean > 0.0 {
        spec.units_per_iter / (mean / 1_000.0) * spec.per_seconds
    } else {
        0.0
    };
    WorkloadResult {
        name: spec.name.to_owned(),
        description: spec.description,
        warmup: spec.warmup,
        iterations: v.len(),
        p50_ms: percentile(&v, 50.0),
        p95_ms: percentile(&v, 95.0),
        p99_ms: percentile(&v, 99.0),
        mean_ms: mean,
        min_ms: v.first().copied().unwrap_or(0.0),
        max_ms: v.last().copied().unwrap_or(0.0),
        throughput,
        throughput_unit: spec.unit.to_owned(),
        setup_ms: ms(setup),
        notes,
    }
}

fn bench_dot(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const DIM: usize = 1024;
    const POOL: usize = 1024;
    const DOTS: usize = 200_000;
    let t0 = Instant::now();
    let clip = auto_clip(1024);
    let codes = (0..POOL)
        .map(|i| quantize_sq8(&unit_vector(seed ^ usize_u64(i).wrapping_add(1), DIM), clip))
        .collect::<Result<Vec<Vec<i8>>, _>>()?;
    let query = quantize_sq8(&unit_vector(seed.wrapping_add(7_777), DIM), clip)?;
    let setup = t0.elapsed();

    let run = || {
        let mut acc = 0i64;
        for code in codes.iter().cycle().take(DOTS) {
            let a = black_box(code.as_slice());
            let b = black_box(query.as_slice());
            acc = acc.wrapping_add(i64::from(dot_i8(a, b)));
        }
        black_box(acc)
    };
    let warmup = 3;
    for _ in 0..warmup {
        black_box(run());
    }
    let iters = ctx.iters(20);
    let mut samples = Vec::with_capacity(iters);
    let mut checksum = 0i64;
    for _ in 0..iters {
        let t = Instant::now();
        checksum = black_box(run());
        samples.push(t.elapsed());
    }
    let mut notes = BTreeMap::new();
    notes.insert("checksum".into(), json!(checksum));
    Ok(summarize(
        Spec {
            name: "dot_i8_1024",
            description: format!("{DOTS} SQ8 dot products of {DIM}-dim vectors per iteration"),
            warmup,
            units_per_iter: DOTS as f64,
            per_seconds: 1.0,
            unit: "dots/s",
        },
        &samples,
        setup,
        notes,
    ))
}

fn bench_ivf(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const N: usize = 8_192;
    const DIM: usize = 256;
    let t0 = Instant::now();
    let clip = auto_clip(256);
    let mut codes = Vec::with_capacity(N * DIM);
    for i in 0..N {
        codes.extend(quantize_sq8(
            &unit_vector(seed.wrapping_mul(31) ^ usize_u64(i).wrapping_add(1), DIM),
            clip,
        )?);
    }
    let setup = t0.elapsed();
    let warmup = 1;
    let mut centroids = 0usize;
    for _ in 0..warmup {
        centroids = black_box(train_ivf(&codes, DIM)?).len() / DIM;
    }
    let iters = ctx.iters(10);
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t = Instant::now();
        let c = black_box(train_ivf(black_box(&codes), DIM)?);
        samples.push(t.elapsed());
        centroids = c.len() / DIM;
    }
    let mut notes = BTreeMap::new();
    notes.insert("centroids".into(), json!(centroids));
    Ok(summarize(
        Spec {
            name: "ivf_train",
            description: format!("train_ivf over n = {N}, dim = {DIM} SQ8 codes"),
            warmup,
            units_per_iter: N as f64,
            per_seconds: 1.0,
            unit: "vectors/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn bench_lexical(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const SEGMENTS: usize = 8;
    const VERSIONS_PER_SEGMENT: usize = 250;
    const PASSAGES_PER_VERSION: usize = 2;
    const ONE_IN_N_VERSIONS_IN_SELECTIVE_SCOPE: usize = 10;
    let t0 = Instant::now();
    let mut r = Mix(seed ^ 0x1E81);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let mut selective = 0usize;
    let mut passages = 0usize;
    for s in 0..SEGMENTS {
        let mut b = Batch::default();
        for i in 0..VERSIONS_PER_SEGMENT {
            let n = s * VERSIONS_PER_SEGMENT + i;
            let scope = if r.below(ONE_IN_N_VERSIONS_IN_SELECTIVE_SCOPE) == 0 {
                selective += 1;
                "ca"
            } else {
                "us"
            };
            let uri = format!("/doc/{n}");
            let year = 1990 + (n % 30);
            b.node(&uri, "guidance", scope, json!({"issuer": "agency"}));
            let (text, ranges) = text_with_parts(&mut r, PASSAGES_PER_VERSION, 40);
            let vref = format!("v{n}");
            let title = format!("Guidance {n}");
            b.version(&vref, &uri, &text, Some(&title), &format!("{year}-01-01"));
            for (seq, range) in ranges.into_iter().enumerate() {
                b.passage(&vref, seq, range, None);
                passages += 1;
            }
        }
        db.commit(b).await?;
    }
    let segments = db.segments().await?;
    let mut queries = Vec::with_capacity(8);
    for _ in 0..8 {
        let text = sentence(&mut r, 4);
        queries.push(request(json!({
            "query": {"text": text},
            "as_of": "2010-06-01",
            "assertion_cutoff": null,
            "lifecycle": all_lifecycles(),
            "filter": {"scope": ["ca"]},
            "closure": null,
            "retrieval": {"top_k": 10}
        }))?);
    }
    let setup = t0.elapsed();

    let warmup = 5;
    for q in queries.iter().take(warmup) {
        black_box(db.query(q).await?);
    }
    let iters = ctx.iters(50);
    let mut samples = Vec::with_capacity(iters);
    let mut hits = 0usize;
    let cache_before = db.store.cache().metrics();
    for q in queries.iter().cycle().take(iters) {
        let t = Instant::now();
        let resp = black_box(db.query(black_box(q)).await?);
        samples.push(t.elapsed());
        hits += resp.pack.items.len();
    }
    let mut notes = BTreeMap::new();
    notes.insert("segments".into(), json!(segments));
    notes.insert("passages".into(), json!(passages));
    notes.insert("selected_scope_versions".into(), json!(selective));
    notes.insert(
        "selected_fraction".into(),
        json!(selective as f64 / (SEGMENTS * VERSIONS_PER_SEGMENT) as f64),
    );
    notes.insert("mean_items".into(), json!(hits as f64 / iters as f64));
    ring::cache_notes(cache_before, db.store.cache().metrics(), &mut notes);
    db.heavy_sidecar_notes(&mut notes).await?;
    Ok(summarize(
        Spec {
            name: "lexical_selective",
            description: format!(
                "4-term BM25 query, scope filter (~10%) + as_of, {segments} segments, {passages} passages"
            ),
            warmup,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "queries/s",
        },
        &samples,
        setup,
        notes,
    ))
}

const LEGAL_DIM: usize = 1024;

async fn bench_hybrid(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const SEGMENTS: usize = 8;
    const STATUTES: usize = 95;
    const EXCEPTIONS: usize = 10;
    const TERMS: usize = 4;
    let t0 = Instant::now();
    let mut r = Mix(seed ^ 0x4B1D);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let mut passages = 0usize;
    let mut edges = 0usize;
    let mut vseed = 1u64;
    let next_vec = |vseed: &mut u64| {
        *vseed += 1;
        Some(unit_vector(
            seed.wrapping_mul(1_000_003) ^ *vseed,
            LEGAL_DIM,
        ))
    };
    for s in 0..SEGMENTS {
        let mut b = Batch::default();
        let statute = |i: usize| format!("/us/code/s{s}/{i}");
        let defs_uri = format!("/us/code/s{s}/defs");
        b.node(
            &defs_uri,
            "statute_section",
            "us",
            json!({"issuer": "congress", "instrument": format!("code-{s}")}),
        );
        let mut defs_text = format!("Section {s}00 Definitions. For the purposes of this chapter");
        let mut def_ranges = Vec::with_capacity(TERMS);
        for k in 0..TERMS {
            let word = VOCAB[(s * TERMS + k) % VOCAB.len()];
            let lead = format!(" ({k}) The term {word} means");
            let start = defs_text.len() + 1;
            defs_text.push_str(&lead);
            let body = format!(" {} .", sentence(&mut r, 12));
            defs_text.push_str(&body);
            def_ranges.push((
                (start, lead.len() - 1),
                (start, lead.len() - 1 + body.len()),
            ));
        }
        let defs_ref = format!("defs{s}");
        b.version(
            &defs_ref,
            &defs_uri,
            &defs_text,
            Some("Definitions"),
            "1990-01-01",
        );
        b.passage(&defs_ref, 0, (0, defs_text.len()), next_vec(&mut vseed));
        passages += 1;
        for (k, &(ev, ts)) in def_ranges.iter().enumerate() {
            let term = format!("/term/s{s}/{k}");
            b.node(&term, "defined_term", "us", json!({}));
            b.edge(
                &format!("def{s}_{k}"),
                "defined_by",
                &term,
                &defs_uri,
                json!({"evidence": span(&defs_ref, ev), "target_span": span(&defs_ref, ts)}),
            );
            edges += 1;
        }
        let mut statute_ranges = Vec::with_capacity(STATUTES);
        for i in 0..STATUTES {
            let uri = statute(i);
            b.node(
                &uri,
                "statute_section",
                "us",
                json!({"issuer": "congress", "instrument": format!("code-{s}")}),
            );
            let (text, ranges) = text_with_parts(&mut r, 3, 30);
            let vref = format!("st{s}_{i}");
            b.version(
                &vref,
                &uri,
                &text,
                Some(&format!("Section {s}{i:02}")),
                "1995-01-01",
            );
            for (seq, range) in ranges.iter().enumerate() {
                b.passage(&vref, seq, *range, next_vec(&mut vseed));
                passages += 1;
            }
            statute_ranges.push(ranges);
            b.edge(
                &format!("ut{s}_{i}"),
                "uses_term",
                &uri,
                &format!("/term/s{s}/{}", i % TERMS),
                json!({}),
            );
            edges += 1;
        }
        for j in 0..EXCEPTIONS {
            let uri = format!("/us/code/s{s}/exc{j}");
            b.node(
                &uri,
                "statute_section",
                "us",
                json!({"issuer": "congress", "instrument": format!("code-{s}")}),
            );
            let text = format!("This chapter shall not apply to {}.", sentence(&mut r, 20));
            let vref = format!("exc{s}_{j}");
            b.version(&vref, &uri, &text, Some("Exception"), "1996-01-01");
            b.passage(&vref, 0, (0, text.len()), next_vec(&mut vseed));
            passages += 1;
            let target = if j % 2 == 0 || s == 0 {
                statute((j * 9) % STATUTES)
            } else {
                format!("/us/code/s0/{}", (j * 7 + s) % STATUTES)
            };
            b.edge(
                &format!("exc{s}_{j}"),
                "exception_to",
                &uri,
                &target,
                json!({"evidence": span(&vref, (0, 30))}),
            );
            edges += 1;
        }
        for k in 0..5 {
            let src = 50 + k;
            let dst = k * 11;
            let vref = format!("st{s}_{src}");
            b.edge(
                &format!("rep{s}_{k}"),
                "repeals",
                &statute(src),
                &statute(dst),
                json!({"evidence": span(&vref, statute_ranges[src][0]), "severity": 200}),
            );
            edges += 1;
        }
        db.commit(b).await?;
    }
    let segments = db.segments().await?;
    let mut queries = Vec::with_capacity(30);
    for _ in 0..30 {
        let target = 2 + (r.next() % (vseed - 1));
        let text = sentence(&mut r, 3);
        queries.push(request(json!({
            "query": {"text": text,
                      "vectors": {"default": unit_vector(seed.wrapping_mul(1_000_003) ^ target, LEGAL_DIM)}},
            "assertion_cutoff": null,
            "lifecycle": all_lifecycles(),
        }))?);
    }
    let setup = t0.elapsed();

    let warmup = 5;
    for q in queries.iter().take(warmup) {
        black_box(db.query(q).await?);
    }
    let iters = ctx.iters(queries.len());
    let mut samples = Vec::with_capacity(iters);
    let mut items = 0usize;
    let cache_before = db.store.cache().metrics();
    let mut context = 0usize;
    for q in queries.iter().take(iters) {
        let t = Instant::now();
        let resp = black_box(db.query(black_box(q)).await?);
        samples.push(t.elapsed());
        items += resp.pack.items.len();
        context += resp.pack.attached.len();
    }
    let mut notes = BTreeMap::new();
    notes.insert("segments".into(), json!(segments));
    notes.insert("passages".into(), json!(passages));
    notes.insert("edges".into(), json!(edges));
    notes.insert("dim".into(), json!(LEGAL_DIM));
    notes.insert("mean_items".into(), json!(items as f64 / iters as f64));
    notes.insert(
        "mean_attached_closure".into(),
        json!(context as f64 / iters as f64),
    );
    ring::cache_notes(cache_before, db.store.cache().metrics(), &mut notes);
    db.heavy_sidecar_notes(&mut notes).await?;
    Ok(summarize(
        Spec {
            name: "hybrid_closure",
            description: format!(
                "hybrid lexical+vector query with default closure (definitions, exceptions, negative treatment), {segments} segments, {passages} passages, {LEGAL_DIM}-dim"
            ),
            warmup,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "queries/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn bench_supernode(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const SEGMENTS: usize = 8;
    const PER_SEGMENT: usize = 1_250;
    const LANDMARK: &str = "/us/scotus/landmark";
    let t0 = Instant::now();
    let mut r = Mix(seed ^ 0x5AE4);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let mut b = Batch::default();
    b.node(
        LANDMARK,
        "judgment",
        "us",
        json!({"decision_date": "1980-01-01", "court": "scotus"}),
    );
    let text = "Landmark v. State. Held: an employer is liable for negligence of its agents.";
    b.version(
        "landmark",
        LANDMARK,
        text,
        Some("Landmark v. State"),
        "1980-01-01",
    );
    b.passage(
        "landmark",
        0,
        (0, text.len()),
        Some(unit_vector(seed, LEGAL_DIM)),
    );
    db.commit(b).await?;

    let mut negatives = 0usize;
    let mut n = 0usize;
    for s in 0..SEGMENTS {
        let mut b = Batch::default();
        for i in 0..PER_SEGMENT {
            n += 1;
            let uri = format!("/us/court/case/{n}");
            let year = 1981 + (n % 40);
            let date = format!("{year}-03-01");
            b.node(
                &uri,
                "judgment",
                "us",
                json!({"decision_date": date, "court": "circuit"}),
            );
            let text = format!(
                "Case {n} v. Respondent. We consider the landmark rule on {}.",
                sentence(&mut r, 3)
            );
            let vref = format!("c{n}");
            b.version(&vref, &uri, &text, None, &date);
            let ev = span(&vref, (0, text.len()));
            let eref = format!("in{n}");
            if s == 3 && i == PER_SEGMENT / 2 {
                negatives += 1;
                b.edge_at(
                    &eref,
                    "overrules",
                    &uri,
                    LANDMARK,
                    Some(&date),
                    json!({"evidence": ev, "severity": 255}),
                );
            } else if r.below(10) == 0 {
                negatives += 1;
                let severity = [120, 150, 180][r.below(3)];
                b.edge_at(
                    &eref,
                    "questions",
                    &uri,
                    LANDMARK,
                    Some(&date),
                    json!({"evidence": ev, "severity": severity}),
                );
            } else {
                b.edge(&eref, "follows", &uri, LANDMARK, json!({}));
            }
        }
        db.commit(b).await?;
    }
    let segments = db.segments().await?;
    let req = request(json!({
        "query": {"text": "employer liable negligence"},
        "assertion_cutoff": null,
        "lifecycle": all_lifecycles(),
        "filter": {"nodes": [LANDMARK]},
        "closure": null,
        "explain": true
    }))?;
    let setup = t0.elapsed();

    let warmup = 5;
    for _ in 0..warmup {
        black_box(db.query(&req).await?);
    }
    let iters = ctx.iters(50);
    let mut samples = Vec::with_capacity(iters);
    let mut severities = Vec::new();
    let mut entries_read = 0u64;
    let cache_before = db.store.cache().metrics();
    for _ in 0..iters {
        let t = Instant::now();
        let resp = black_box(db.query(black_box(&req)).await?);
        samples.push(t.elapsed());
        if let Some(item) = resp.pack.items.iter().find(|i| i.node.uri == LANDMARK) {
            severities = item.treatment.iter().map(|t| t.severity).collect();
        }
        entries_read = resp.explain.map_or(0, |e| e.graph_entries_read);
    }
    let mut notes = BTreeMap::new();
    notes.insert("segments".into(), json!(segments));
    notes.insert("incoming_edges".into(), json!(n));
    notes.insert("negative_edges".into(), json!(negatives));
    notes.insert("treatment_severities".into(), json!(severities));
    notes.insert("graph_entries_read".into(), json!(entries_read));
    ring::cache_notes(cache_before, db.store.cache().metrics(), &mut notes);
    db.heavy_sidecar_notes(&mut notes).await?;
    Ok(summarize(
        Spec {
            name: "supernode_treatment",
            description: format!(
                "negative treatment of a node with {n} incoming edges ({negatives} negative) across {segments} segments"
            ),
            warmup,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "queries/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn bench_commit_state(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const SEGMENTS: usize = 8;
    const PER_SEGMENT: usize = 250;
    const BATCH: usize = 500;
    let t0 = Instant::now();
    let mut r = Mix(seed ^ 0xC0FF);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let mut ids: Vec<u64> = Vec::with_capacity(SEGMENTS * PER_SEGMENT);
    for s in 0..SEGMENTS {
        let mut b = Batch::default();
        let mut refs = Vec::with_capacity(PER_SEGMENT);
        for i in 0..PER_SEGMENT {
            let n = s * PER_SEGMENT + i;
            let uri = format!("/guidance/{n}");
            b.node(&uri, "guidance", "us", json!({"issuer": "agency"}));
            let (text, ranges) = text_with_parts(&mut r, 1, 25);
            let vref = format!("g{n}");
            b.version(&vref, &uri, &text, None, "2000-01-01");
            b.passage(&vref, 0, ranges[0], None);
            refs.push(vref);
        }
        let o = db.commit(b).await?;
        for vref in refs {
            let id = o
                .assigned
                .versions
                .get(&vref)
                .ok_or_else(|| format!("no id for {vref}"))?;
            ids.push(id.get());
        }
    }
    let segments = db.segments().await?;
    let setup = t0.elapsed();

    let tiers = ["reviewed", "machine"];
    let mut round = 0usize;
    let blocks = (ids.len() / BATCH).max(1);
    let stage_round = |db: &mut Db, round: usize| -> BenchResult<StagedBatch> {
        let mut b = Batch::default();
        let block = round % blocks;
        let tier = tiers[(round / blocks) % 2];
        let rows = ids
            .chunks_exact(BATCH)
            .nth(block)
            .ok_or("commit_state: block out of range")?;
        for &id in rows {
            b.change_version(id, json!({ "tier": tier }));
        }
        let id = db.next_id()?;
        b.stage(&id)
    };
    let warmup = 1;
    for _ in 0..warmup {
        let staged = stage_round(&mut db, round)?;
        black_box(db.commit_staged(&staged).await?);
        round += 1;
    }
    let iters = ctx.iters(5);
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let staged = stage_round(&mut db, round)?;
        let t = Instant::now();
        black_box(db.commit_staged(black_box(&staged)).await?);
        samples.push(t.elapsed());
        round += 1;
    }
    let mut notes = BTreeMap::new();
    notes.insert("segments".into(), json!(segments));
    notes.insert("versions".into(), json!(ids.len()));
    notes.insert("rows_per_commit".into(), json!(BATCH));
    Ok(summarize(
        Spec {
            name: "commit_state_1000",
            description: format!(
                "commit of {BATCH} version state changes on a {segments}-segment, {}-version DB",
                ids.len()
            ),
            warmup,
            units_per_iter: BATCH as f64,
            per_seconds: 1.0,
            unit: "rows/s",
        },
        &samples,
        setup,
        notes,
    ))
}

fn small_segment(r: &mut Mix, first: usize, count: usize) -> Batch {
    let mut b = Batch::default();
    for n in first..first + count {
        let uri = format!("/adopt/{n}");
        b.node(&uri, "guidance", "us", json!({"issuer": "agency"}));
        let (text, ranges) = text_with_parts(r, 2, 20);
        let vref = format!("a{n}");
        b.version(&vref, &uri, &text, None, "2001-01-01");
        for (seq, range) in ranges.into_iter().enumerate() {
            b.passage(&vref, seq, range, None);
        }
    }
    b
}

async fn bench_commit_adopt(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const SEGMENTS: usize = 16;
    const PER_SEGMENT: usize = 100;
    const DELTA: usize = 20;
    let t0 = Instant::now();
    let mut r = Mix(seed ^ 0xAD07);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let mut next = 0usize;
    for _ in 0..SEGMENTS {
        let b = small_segment(&mut r, next, PER_SEGMENT);
        next += PER_SEGMENT;
        db.commit(b).await?;
    }
    let lookup: LookupRequest = serde_json::from_value(json!({
        "uris": ["/adopt/0"],
        "assertion_cutoff": null,
        "lifecycle": all_lifecycles()
    }))?;
    black_box(db.engine.lookup(&db.reader, &lookup).await?);
    let base_segments = db.segments().await?;
    let setup = t0.elapsed();

    let warmup = 1;
    let iters = ctx.iters(5);
    let mut samples = Vec::with_capacity(iters);
    let mut lookup_only = Vec::with_capacity(iters);
    for i in 0..warmup + iters {
        let b = small_segment(&mut r, next, DELTA);
        next += DELTA;
        db.commit(b).await?;
        let t = Instant::now();
        black_box(db.engine.lookup(&db.reader, &lookup).await?);
        let adopt = t.elapsed();
        let t = Instant::now();
        black_box(db.engine.lookup(&db.reader, &lookup).await?);
        let warm = t.elapsed();
        if i >= warmup {
            samples.push(adopt);
            lookup_only.push(ms(warm));
        }
    }
    let mut notes = BTreeMap::new();
    notes.insert("base_segments".into(), json!(base_segments));
    notes.insert("final_segments".into(), json!(db.segments().await?));
    notes.insert(
        "warm_lookup_mean_ms".into(),
        json!(lookup_only.iter().sum::<f64>() / lookup_only.len().max(1) as f64),
    );
    Ok(summarize(
        Spec {
            name: "commit_adopt",
            description: format!(
                "live QueryEngine adopting a new commit (+1 delta segment on {base_segments}+ segments), first-read latency"
            ),
            warmup,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "adoptions/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn bench_bulk_build(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let seed = ctx.seed;
    const DIM: usize = 256;
    const VERSIONS: usize = 1_000;
    const PASSAGES_PER_VERSION: usize = 4;
    let t0 = Instant::now();
    let pack = LEGAL_PACK.replacen("dim = 1024", &format!("dim = {DIM}"), 1);
    let mut r = Mix(seed ^ 0xB01D);
    let mut db = Db::new(&pack, ctx.ring).await?;
    let mut b = Batch::default();
    let mut vseed = 0u64;
    for n in 0..VERSIONS {
        let uri = format!("/us/reg/{n}");
        b.node(
            &uri,
            "regulation_section",
            if n % 10 == 0 { "ca" } else { "us" },
            json!({"issuer": "agency", "instrument": format!("cfr-{}", n % 50)}),
        );
        let (text, ranges) = text_with_parts(&mut r, PASSAGES_PER_VERSION, 30);
        let vref = format!("r{n}");
        b.version(
            &vref,
            &uri,
            &text,
            Some(&format!("Regulation {n}")),
            &format!("{}-01-01", 1990 + n % 30),
        );
        for (seq, range) in ranges.into_iter().enumerate() {
            vseed += 1;
            b.passage(&vref, seq, range, Some(unit_vector(seed ^ vseed, DIM)));
        }
        if n > 0 {
            b.edge(
                &format!("c{n}"),
                "cites",
                &uri,
                &format!("/us/reg/{}", r.below(n)),
                json!({}),
            );
        }
    }
    let passages = VERSIONS * PASSAGES_PER_VERSION;
    let staged = db.stage(b)?;
    let setup = t0.elapsed();

    let builder = SegmentBuilder::new();
    let warmup = 1;
    let iters = ctx.iters(3);
    let mut samples = Vec::with_capacity(iters);
    let mut files = 0usize;
    for i in 0..warmup + iters {
        let reservation = db.committer.reserve_ids(estimate_ids(&staged)).await?;
        let t = Instant::now();
        let snapshot = db.committer.snapshot().await?;
        let built = builder
            .build_batch(
                &db.store,
                black_box(&staged),
                reservation,
                &db.writer,
                &snapshot,
            )
            .await?;
        let elapsed = t.elapsed();
        let (req, _) = black_box(built);
        files = req.segment.index.len();
        if i >= warmup {
            samples.push(elapsed);
        }
    }
    let mut notes = BTreeMap::new();
    notes.insert("passages".into(), json!(passages));
    notes.insert("versions".into(), json!(VERSIONS));
    notes.insert("dim".into(), json!(DIM));
    notes.insert("index_files".into(), json!(files));
    Ok(summarize(
        Spec {
            name: "bulk_build",
            description: format!(
                "build one delta segment: {passages} passages, {DIM}-dim vectors, all sidecars"
            ),
            warmup,
            units_per_iter: passages as f64,
            per_seconds: 60.0,
            unit: "passages/min",
        },
        &samples,
        setup,
        notes,
    ))
}

fn wal_settings(ctx: Ctx<'_>) -> WalSettings {
    if ctx.quick {
        sor::quick_wal_settings()
    } else {
        WalSettings::default()
    }
}

async fn bench_wal_interactive(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let t0 = Instant::now();
    let client = ObjectStoreClient::in_memory("bench-g10")?;
    let rig = sor::WalRig::fresh(client, wal_settings(ctx)).await?;
    let setup = t0.elapsed();
    let cycles = ctx.iters(40);
    let (report, samples) = Box::pin(sor::g10(&rig, cycles, ctx.seed)).await?;
    rig.shutdown().await;
    let mut notes = BTreeMap::new();
    notes.insert("g10".into(), serde_json::to_value(&report)?);
    Ok(summarize(
        Spec {
            name: "wal_interactive_latency",
            description: format!(
                "G10: {cycles} single-item WAL cycles (version, state update, review, retract) with immediate query/lookup visibility"
            ),
            warmup: 0,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "ops/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn bench_wal_concurrent(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let t0 = Instant::now();
    let client = ObjectStoreClient::in_memory("bench-g11")?;
    let rig = sor::WalRig::fresh(client, wal_settings(ctx)).await?;
    let setup = t0.elapsed();
    let clients = if ctx.quick { 8 } else { 32 };
    let ops = ctx.iters(60);
    let (report, samples) = Box::pin(sor::g11(&rig, clients, ops, ctx.seed)).await?;
    rig.shutdown().await;
    let ops_per_sec = report.ops_per_sec;
    let mut notes = BTreeMap::new();
    notes.insert("g11".into(), serde_json::to_value(&report)?);
    let mut result = summarize(
        Spec {
            name: "wal_concurrent_group_commit",
            description: format!(
                "G11: {clients} concurrent editorial clients x {ops} ops (10% refused) into one group committer with live WAL flush"
            ),
            warmup: 0,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "ops/s",
        },
        &samples,
        setup,
        notes,
    );
    result.throughput = ops_per_sec;
    Ok(result)
}

async fn bench_sync(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let cfg = if ctx.quick {
        sor::SyncConfig::quick(ctx.seed)
    } else {
        sor::SyncConfig::full(ctx.seed)
    };
    let client = ObjectStoreClient::in_memory("bench-g12")?;
    let rig = sor::WalRig::fresh(client, WalSettings::default()).await?;
    let t0 = Instant::now();
    let (report, samples) = Box::pin(sor::g12(&rig, cfg)).await?;
    let wall = t0.elapsed();
    rig.shutdown().await;
    let setup = Duration::from_secs_f64(report.seed_seconds);
    let items_per_sec = report.items_per_sec;
    let mut notes = BTreeMap::new();
    notes.insert("g12".into(), serde_json::to_value(&report)?);
    notes.insert("wall_ms".into(), json!(ms(wall)));
    let mut result = summarize(
        Spec {
            name: "sync_scoped_reconcile",
            description: format!(
                "G12: scoped_reconcile of {} docs (95% unchanged, 4% amended, 1% repealed) then identical no-op repeats",
                cfg.docs
            ),
            warmup: 0,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "syncs/s",
        },
        &samples,
        setup,
        notes,
    );
    result.throughput = items_per_sec;
    result.throughput_unit = "items/s".to_owned();
    Ok(result)
}

async fn bench_density(ctx: Ctx<'_>) -> BenchResult<WorkloadResult> {
    let cfg = if ctx.quick {
        sor::DensityConfig::quick(ctx.seed)
    } else {
        sor::DensityConfig::full(ctx.seed)
    };
    let t0 = Instant::now();
    let (report, samples) = Box::pin(sor::g13(cfg)).await?;
    let setup = Duration::from_secs_f64(report.seed_seconds);
    let mut notes = BTreeMap::new();
    notes.insert("g13".into(), serde_json::to_value(&report)?);
    notes.insert("wall_ms".into(), json!(ms(t0.elapsed())));
    Ok(summarize(
        Spec {
            name: "multitenant_density",
            description: format!(
                "G13: {} tenant vaults + 1 shared corpus behind in-process normad, Zipfian reads/writes",
                cfg.tenants
            ),
            warmup: 0,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "requests/s",
        },
        &samples,
        setup,
        notes,
    ))
}

async fn run(
    name: &str,
    ctx: Ctx<'_>,
    chain: &mut tritemporal::ChainCache,
) -> BenchResult<WorkloadResult> {
    match name {
        "dot_i8_1024" => bench_dot(ctx),
        "ivf_train" => bench_ivf(ctx),
        "lexical_selective" => bench_lexical(ctx).await,
        "hybrid_closure" => bench_hybrid(ctx).await,
        "supernode_treatment" => bench_supernode(ctx).await,
        "commit_state_1000" => bench_commit_state(ctx).await,
        "commit_adopt" => bench_commit_adopt(ctx).await,
        "bulk_build" => bench_bulk_build(ctx).await,
        "chain_unbounded" => {
            tritemporal::bench_chain_reads(ctx, chain, tritemporal::CutoffMode::Unbounded).await
        }
        "chain_bounded_fast" => {
            tritemporal::bench_chain_reads(ctx, chain, tritemporal::CutoffMode::FastPath).await
        }
        "chain_bounded_straddle" => {
            tritemporal::bench_chain_reads(ctx, chain, tritemporal::CutoffMode::Straddle).await
        }
        "chain_key_1000_commit" => tritemporal::bench_key_commit(ctx, chain).await,
        "chain_key_1000_read" => tritemporal::bench_key_read(ctx, chain).await,
        "wal_interactive_latency" => Box::pin(bench_wal_interactive(ctx)).await,
        "wal_concurrent_group_commit" => Box::pin(bench_wal_concurrent(ctx)).await,
        "sync_scoped_reconcile" => Box::pin(bench_sync(ctx)).await,
        "multitenant_density" => Box::pin(bench_density(ctx)).await,
        other => Err(format!("unknown workload {other:?}").into()),
    }
}

fn fmt_throughput(v: f64) -> String {
    if v >= 1e9 {
        format!("{:.2}G", v / 1e9)
    } else if v >= 1e6 {
        format!("{:.2}M", v / 1e6)
    } else if v >= 1e3 {
        format!("{:.2}k", v / 1e3)
    } else {
        format!("{v:.2}")
    }
}

fn print_table(results: &[WorkloadResult]) {
    println!();
    println!(
        "{:<24} {:>5} {:>11} {:>11} {:>11} {:>11} {:>22}",
        "workload", "iters", "p50_ms", "p95_ms", "p99_ms", "mean_ms", "throughput"
    );
    println!("{}", "-".repeat(101));
    let mut tp = String::with_capacity(32);
    for r in results {
        tp.clear();
        tp.push_str(&fmt_throughput(r.throughput));
        tp.push(' ');
        tp.push_str(&r.throughput_unit);
        println!(
            "{:<24} {:>5} {:>11.3} {:>11.3} {:>11.3} {:>11.3} {:>22}",
            r.name, r.iterations, r.p50_ms, r.p95_ms, r.p99_ms, r.mean_ms, tp
        );
    }
    println!();
}

fn main() -> BenchResult<()> {
    normad::malloc::reexec_with_tunables();
    run_suite()
}

#[tokio::main(flavor = "multi_thread")]
async fn run_suite() -> BenchResult<()> {
    let cli = Cli::parse();
    if let Some(Command::Gates(args)) = cli.command {
        return Box::pin(gates::run_cli(args)).await;
    }
    if cli.list {
        for w in WORKLOADS {
            println!("{w}");
        }
        return Ok(());
    }
    for w in &cli.only {
        if !WORKLOADS.contains(&w.as_str()) {
            return Err(format!("unknown workload {w:?}; see --list").into());
        }
    }
    let selected = WORKLOADS
        .into_iter()
        .filter(|w| cli.only.is_empty() || cli.only.iter().any(|o| o == w));
    let logical_cpus = std::thread::available_parallelism().map_or(0, std::num::NonZero::get);
    let ctx = Ctx {
        seed: cli.seed,
        quick: cli.quick,
        ring: &cli.ring,
    };
    println!(
        "normadb-bench {} (seed {}{}, {}, {} {}, {} logical CPUs)",
        env!("CARGO_PKG_VERSION"),
        cli.seed,
        if cli.quick { ", quick" } else { "" },
        cli.ring.label(),
        std::env::consts::OS,
        std::env::consts::ARCH,
        logical_cpus
    );
    let mut results = Vec::with_capacity(WORKLOADS.len());
    let mut chain = tritemporal::ChainCache::default();
    for name in selected {
        println!("running {name} ...");
        let r = run(name, ctx, &mut chain).await?;
        println!(
            "  {name}: p50 {:.3} ms, p95 {:.3} ms, p99 {:.3} ms, mean {:.3} ms, {} {} (setup {:.0} ms)",
            r.p50_ms,
            r.p95_ms,
            r.p99_ms,
            r.mean_ms,
            fmt_throughput(r.throughput),
            r.throughput_unit,
            r.setup_ms
        );
        results.push(r);
    }
    print_table(&results);
    if let Some(path) = &cli.json_out {
        let doc = json!({
            "suite": "normadb-bench",
            "version": env!("CARGO_PKG_VERSION"),
            "seed": cli.seed,
            "quick": cli.quick,
            "cache": cli.ring.label(),
            "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "host": {
                "os": std::env::consts::OS,
                "arch": std::env::consts::ARCH,
                "logical_cpus": logical_cpus,
            },
            "workloads": results,
        });
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                std::fs::create_dir_all(dir)?;
            }
        }
        std::fs::write(path, serde_json::to_vec_pretty(&doc)?)?;
        println!("wrote {}", path.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::{Cli, Command};

    #[test]
    fn cli_accepts_workload_flags_and_the_gates_subcommand() {
        Cli::command().debug_assert();
        let gates = Cli::try_parse_from([
            "normadb-bench",
            "gates",
            "--profile",
            "matter20",
            "--metadata-only",
            "--scale-divisor",
            "100",
            "--gates",
            "G1,g9",
            "--commit-curve",
            "--store-url",
            "file:///tmp/normadb-gates",
        ])
        .unwrap();
        assert!(matches!(gates.command, Some(Command::Gates(_))));
        for list in ["g10,g11,g12,g13", "all", "G1,g13", "g12"] {
            let sor = Cli::try_parse_from(["normadb-bench", "gates", "--gates", list]).unwrap();
            assert!(matches!(sor.command, Some(Command::Gates(_))), "{list}");
        }
        assert!(Cli::try_parse_from(["normadb-bench", "gates", "--gates", "g14"]).is_err());
        for w in [
            "wal_interactive_latency",
            "wal_concurrent_group_commit",
            "sync_scoped_reconcile",
            "multitenant_density",
        ] {
            assert!(super::WORKLOADS.contains(&w), "{w}");
        }
        let plain =
            Cli::try_parse_from(["normadb-bench", "--quick", "--only", "dot_i8_1024"]).unwrap();
        assert!(plain.command.is_none());
        assert!(plain.quick);
    }
}
