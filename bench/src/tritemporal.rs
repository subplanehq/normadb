//! Tritemporal workloads (plan §4, §7, §8; spec 10 gate G9).
//!
//! * **Amendment chain** (`chain_unbounded`, `chain_bounded_fast`,
//!   `chain_bounded_straddle`): an L100-shaped append-only corpus. A base
//!   segment holds every key's original version (a fifth of them undated and
//!   never amended); each later segment holds dated amendments to about 12%
//!   of the dated keys per simulated year, which leave their predecessors'
//!   valid intervals open, so supersession alone decides what is in force.
//!   Assertion days rise from segment to segment, so a cutoff on a segment
//!   boundary puts every segment on a fast path (`A >= assert_hi` or
//!   `A < assert_lo`), while a cutoff inside a segment's assertion range makes
//!   that segment straddle (`assert_lo <= A < assert_hi`).
//! * **1,000-version key** (`chain_key_1000_commit`, `chain_key_1000_read`):
//!   one version key with 1,000 overlapping, out-of-order (retroactive)
//!   amendments, against a single-version key on the same database.
//!
//! The datasets are built once per run and shared by the workloads that read
//! them ([`ChainCache`]).

use std::collections::{BTreeMap, BTreeSet};
use std::hint::black_box;
use std::time::{Duration, Instant};

use normadb_query::{LookupRequest, QueryRequest};
use normadb_types::Day;
use serde_json::{json, Value};

use crate::ring::RingArgs;
use crate::{
    all_lifecycles, iso, iso_opt, ms, request, sentence, summarize, text_with_parts, Batch,
    BenchResult, Ctx, Db, Mix, Spec, WorkloadResult, LEGAL_PACK,
};

/// Simulated years covered by the amendment segments.
const YEARS: i32 = 20;
/// Amended share of dated keys per simulated year, in percent (spec 10 §3:
/// 1 percent per month).
const AMEND_PCT_PER_YEAR: usize = 12;
/// One in this many base keys is undated (and so never amended: K9).
const UNDATED_EVERY: usize = 5;
/// Members of the hot key.
const HOT_MEMBERS: usize = 1_000;
/// Hot-key versions per commit while building it.
const HOT_CHUNK: usize = 100;
/// The guidance kind: supersession on, no version review rule at the
/// `machine` tier, so versions can be committed `verified` and join their
/// key's resolution set.
const KIND: &str = "guidance";
const MAX_RETROACTIVE_DAYS: usize = 400;

/// The day number of a calendar date.
///
/// # Errors
///
/// Fails if `y-m-d` is not a valid date.
fn ymd(y: i64, m: u32, d: u32) -> BenchResult<i32> {
    Ok(Day::from_ymd(y, m, d)?.0)
}

/// A verified version state.
///
/// # Errors
///
/// Fails if `from` or `asserted` is a sentinel day with no ISO form.
fn verified_state(from: i32, asserted: Option<i32>) -> BenchResult<Value> {
    Ok(json!({
        "valid_from": iso(from)?,
        "asserted_at": iso_opt(asserted)?,
        "lifecycle": "verified",
        "tier": "machine",
    }))
}

fn usize_i32(n: usize) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        0.0
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    }
}

/// Datasets shared by the `chain_*` workloads of one run.
#[derive(Default, Debug)]
pub(crate) struct ChainCache {
    chain: Option<ChainDb>,
    key: Option<KeyDb>,
}

/// Size of the amendment-chain corpus.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChainScale {
    /// Keys (nodes), each with one original version in the base segment.
    pub keys: usize,
    /// Amendment segments, spread evenly over [`YEARS`] years.
    pub segments: usize,
}

impl ChainScale {
    fn for_ctx(ctx: Ctx<'_>) -> Self {
        if ctx.quick {
            Self {
                keys: 1_500,
                segments: 5,
            }
        } else {
            Self {
                keys: 20_000,
                segments: 20,
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct ChainDb {
    db: Db,
    build: Duration,
    /// Known assertion range `[lo, hi]` (day numbers) of each committed
    /// segment's own versions, base segment first.
    ranges: Vec<(i32, i32)>,
    versions: usize,
    keys: usize,
    undated_keys: usize,
    amendments: usize,
    /// `(text, as_of)` of each query.
    queries: Vec<(String, i32)>,
}

pub(crate) async fn build_chain(ctx: Ctx<'_>, scale: ChainScale) -> BenchResult<ChainDb> {
    let t0 = Instant::now();
    let mut r = Mix(ctx.seed ^ 0xC4A1);
    let mut db = Db::new(LEGAL_PACK, ctx.ring).await?;
    let d1990 = ymd(1990, 1, 1)?;
    let d2000 = ymd(2000, 1, 1)?;
    let total_days = ymd(2000 + i64::from(YEARS), 1, 1)? - d2000;

    let mut last_asserted: Vec<Option<i32>> = Vec::with_capacity(scale.keys);
    let mut b = Batch::default();
    let (mut lo, mut hi) = (i32::MAX, i32::MIN);
    let mut undated_keys = 0usize;
    for k in 0..scale.keys {
        let uri = format!("/chain/{k}");
        b.node(&uri, KIND, "us", json!({"issuer": "agency"}));
        let asserted = if k % UNDATED_EVERY == 0 {
            undated_keys += 1;
            None
        } else {
            let a = d2000 - 365 + usize_i32(r.below(365));
            lo = lo.min(a);
            hi = hi.max(a);
            Some(a)
        };
        let from = d1990 + usize_i32(k % 3_650);
        let (text, ranges) = text_with_parts(&mut r, 1, 30);
        let vref = format!("k{k}");
        b.version_state(&vref, &uri, &text, None, verified_state(from, asserted)?);
        b.passage(&vref, 0, ranges[0], None);
        last_asserted.push(asserted);
    }
    db.commit(b).await?;
    let mut ranges = vec![(lo, hi)];
    let mut versions = scale.keys;

    let dated: Vec<usize> = (0..scale.keys).filter(|k| k % UNDATED_EVERY != 0).collect();
    let span = (total_days / usize_i32(scale.segments.max(1))).max(2);
    let per_segment = (dated.len() * AMEND_PCT_PER_YEAR * usize::try_from(span).unwrap_or(0)
        / (100 * 365))
        .clamp(1, dated.len().max(1));
    let mut amendments = 0usize;
    for s in 0..scale.segments {
        let seg_lo = d2000 + usize_i32(s) * span;
        let mut b = Batch::default();
        let mut picked = BTreeSet::new();
        while picked.len() < per_segment.min(dated.len()) {
            picked.insert(dated[r.below(dated.len())]);
        }
        let (mut lo, mut hi) = (i32::MAX, i32::MIN);
        for k in picked {
            let asserted = seg_lo + usize_i32(r.below(usize::try_from(span).unwrap_or(1)));
            if last_asserted[k].is_some_and(|p| p >= asserted) {
                return Err(format!("chain key {k}: assertion days must rise").into());
            }
            let from = asserted - usize_i32(r.below(MAX_RETROACTIVE_DAYS));
            let uri = format!("/chain/{k}");
            let (text, rr) = text_with_parts(&mut r, 1, 30);
            let vref = format!("a{s}_{k}");
            b.version_state(
                &vref,
                &uri,
                &text,
                None,
                verified_state(from, Some(asserted))?,
            );
            b.passage(&vref, 0, rr[0], None);
            last_asserted[k] = Some(asserted);
            lo = lo.min(asserted);
            hi = hi.max(asserted);
            amendments += 1;
        }
        db.commit(b).await?;
        ranges.push((lo, hi));
        versions += per_segment;
    }
    let span_days = usize::try_from(total_days).unwrap_or(1);

    let queries = (0..24)
        .map(|_| (sentence(&mut r, 3), d2000 + usize_i32(r.below(span_days))))
        .collect();
    Ok(ChainDb {
        db,
        build: t0.elapsed(),
        ranges,
        versions,
        keys: scale.keys,
        undated_keys,
        amendments,
        queries,
    })
}

/// Which `assertion_cutoff` the chain read workloads use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CutoffMode {
    /// `null`: the bitemporal-equivalent baseline.
    Unbounded,
    /// On a segment boundary: every segment has `A >= assert_hi` or
    /// `A < assert_lo`.
    FastPath,
    /// Inside one segment's assertion range: that segment straddles.
    Straddle,
}

impl CutoffMode {
    fn workload(self) -> &'static str {
        match self {
            Self::Unbounded => "chain_unbounded",
            Self::FastPath => "chain_bounded_fast",
            Self::Straddle => "chain_bounded_straddle",
        }
    }
}

impl ChainDb {
    /// The cutoff of query `i` under `mode`.
    fn cutoff(&self, mode: CutoffMode, i: usize) -> Option<i32> {
        let (lo, hi) = self.ranges[i % self.ranges.len()];
        match mode {
            CutoffMode::Unbounded => None,
            CutoffMode::FastPath => Some(hi),
            CutoffMode::Straddle => Some(lo + (hi - lo) / 2),
        }
    }

    /// `(fast, straddling)` segment counts for cutoff `a`, from the known
    /// assertion ranges of the segments' own versions.
    fn paths(&self, a: Option<i32>) -> (usize, usize) {
        let Some(a) = a else {
            return (self.ranges.len(), 0);
        };
        let straddle = self
            .ranges
            .iter()
            .filter(|&&(lo, hi)| lo <= a && a < hi)
            .count();
        (self.ranges.len() - straddle, straddle)
    }

    fn request(&self, mode: CutoffMode, i: usize) -> BenchResult<QueryRequest> {
        let (text, as_of) = &self.queries[i % self.queries.len()];
        request(json!({
            "query": {"text": text},
            "as_of": iso(*as_of)?,
            "assertion_cutoff": iso_opt(self.cutoff(mode, i))?,
            "lifecycle": all_lifecycles(),
            "closure": null,
            "retrieval": {"top_k": 10},
            "explain": true
        }))
    }
}

/// Checks the G-TIME invariants a response must hold: every item passes the
/// cutoff, and no key returns two versions.
fn check_items(resp: &normadb_query::QueryResponse, cutoff: Option<i32>) -> BenchResult<()> {
    let mut seen = BTreeSet::new();
    for item in &resp.pack.items {
        if !seen.insert((item.node.node_id, &item.version.variant)) {
            return Err(format!("two versions of {} returned", item.node.uri).into());
        }
        if !item.version.asserted_at.passes_cutoff(cutoff.map(Day)) {
            return Err(format!(
                "{} asserted {:?} returned past cutoff {cutoff:?}",
                item.node.uri, item.version.asserted_at
            )
            .into());
        }
    }
    Ok(())
}

async fn chain<'c>(ctx: Ctx<'_>, cache: &'c mut ChainCache) -> BenchResult<(&'c ChainDb, bool)> {
    let cached = cache.chain.is_some();
    if !cached {
        cache.chain = Some(build_chain(ctx, ChainScale::for_ctx(ctx)).await?);
    }
    let c = cache
        .chain
        .as_ref()
        .ok_or("chain dataset missing after build")?;
    Ok((c, cached))
}

pub(crate) async fn bench_chain_reads(
    ctx: Ctx<'_>,
    cache: &mut ChainCache,
    mode: CutoffMode,
) -> BenchResult<WorkloadResult> {
    let t0 = Instant::now();
    let (c, cached) = chain(ctx, cache).await?;
    let setup = if cached { t0.elapsed() } else { c.build };
    let n = c.queries.len();
    let reqs: Vec<QueryRequest> = (0..n)
        .map(|i| c.request(mode, i))
        .collect::<BenchResult<_>>()?;

    let (mut pruned, mut eligible, mut undated, mut items) = (0u64, 0u64, 0u64, 0usize);
    let (mut fast, mut straddle) = (0usize, 0usize);
    for (i, q) in reqs.iter().enumerate() {
        let resp = c.db.query(q).await?;
        let a = c.cutoff(mode, i);
        check_items(&resp, a)?;
        if a.is_none() && resp.pack.omitted.undated_versions != 0 {
            return Err("undated_versions must be 0 at an unbounded cutoff".into());
        }
        let (f, s) = c.paths(a);
        fast += f;
        straddle += s;
        undated += resp.pack.omitted.undated_versions;
        items += resp.pack.items.len();
        if let Some(e) = &resp.explain {
            if e.eligible_versions > c.keys as u64 {
                return Err(format!(
                    "{} eligible versions over {} keys: supersession not applied",
                    e.eligible_versions, c.keys
                )
                .into());
            }
            pruned += e
                .segments_pruned
                .ok_or("explain reports segments_pruned only to audit callers")?;
            eligible += e.eligible_versions;
        }
    }

    let warmup = 5;
    for q in reqs.iter().take(warmup) {
        black_box(c.db.query(q).await?);
    }
    let iters = ctx.iters(100);
    let mut samples = Vec::with_capacity(iters);
    for q in reqs.iter().cycle().take(iters) {
        let t = Instant::now();
        black_box(c.db.query(black_box(q)).await?);
        samples.push(t.elapsed());
    }

    let nf = n as f64;
    let segments = c.ranges.len();
    let mut notes = BTreeMap::new();
    notes.insert("dataset_cached".into(), json!(cached));
    notes.insert("segments".into(), json!(segments));
    notes.insert("keys".into(), json!(c.keys));
    notes.insert("undated_keys".into(), json!(c.undated_keys));
    notes.insert("versions".into(), json!(c.versions));
    notes.insert("amendments".into(), json!(c.amendments));
    let assertion_ranges = c
        .ranges
        .iter()
        .map(|&(lo, hi)| Ok([iso(lo)?, iso(hi)?]))
        .collect::<BenchResult<Vec<_>>>()?;
    notes.insert("segment_assertion_ranges".into(), json!(assertion_ranges));
    notes.insert("mean_fast_path_segments".into(), json!(fast as f64 / nf));
    notes.insert(
        "mean_straddling_segments".into(),
        json!(straddle as f64 / nf),
    );
    notes.insert("mean_segments_pruned".into(), json!(pruned as f64 / nf));
    notes.insert("mean_eligible_versions".into(), json!(eligible as f64 / nf));
    notes.insert("mean_undated_versions".into(), json!(undated as f64 / nf));
    notes.insert("mean_items".into(), json!(items as f64 / nf));
    let what = match mode {
        CutoffMode::Unbounded => "unbounded cutoff",
        CutoffMode::FastPath => "bounded cutoff on segment boundaries (all fast path)",
        CutoffMode::Straddle => {
            "bounded cutoff inside one segment's assertion range (1 straddling)"
        }
    };
    Ok(summarize(
        Spec {
            name: mode.workload(),
            description: format!(
                "3-term BM25 query, {what}, append-only amendment chain: {} versions, {segments} segments",
                c.versions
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

const HOT: &str = "/key/hot";
const COLD: &str = "/key/cold";

#[derive(Debug)]
pub(crate) struct KeyDb {
    db: Db,
    build: Duration,
    hot_members: usize,
    /// Single-version keys committed by the commit baseline.
    fresh_keys: usize,
    /// Commit latency of each hot-key build chunk.
    chunk_ms: Vec<f64>,
    d1980: i32,
    d1990: i32,
}

/// A hot-key version `i`: asserted on day `3i` after 1990, valid from a
/// permuted day after 1980, open-ended. Assertion order and valid-time order
/// disagree, so the shadow records fragment (the quadratic-leaning case).
fn hot_days(d1980: i32, d1990: i32, i: usize) -> (i32, i32) {
    let asserted = d1990 + 3 * usize_i32(i);
    let from = d1980 + 3 * usize_i32((i * 389) % HOT_MEMBERS) + usize_i32(i / HOT_MEMBERS);
    (from, asserted)
}

/// Adds version `i` of key `uri` (and its single passage) to `b`.
///
/// # Errors
///
/// Fails if `from` or `asserted` is a sentinel day with no ISO form.
fn key_version(
    b: &mut Batch,
    uri: &str,
    vref: &str,
    from: i32,
    asserted: i32,
    i: usize,
) -> BenchResult<()> {
    let text = format!("Amendment {i} of the employer notice rule.");
    b.version_state(
        vref,
        uri,
        &text,
        None,
        verified_state(from, Some(asserted))?,
    );
    b.passage(vref, 0, (0, text.len()), None);
    Ok(())
}

pub(crate) async fn build_key(ring: &RingArgs) -> BenchResult<KeyDb> {
    let t0 = Instant::now();
    let db = Db::new(LEGAL_PACK, ring).await?;
    let mut k = KeyDb {
        db,
        build: Duration::ZERO,
        hot_members: 0,
        fresh_keys: 0,
        chunk_ms: Vec::with_capacity(HOT_MEMBERS / HOT_CHUNK),
        d1980: ymd(1980, 1, 1)?,
        d1990: ymd(1990, 1, 1)?,
    };
    let mut b = Batch::default();
    b.node(COLD, KIND, "us", json!({"issuer": "agency"}));
    key_version(&mut b, COLD, "cold0", k.d1980, k.d1990, 0)?;
    k.db.commit(b).await?;
    for chunk in 0..HOT_MEMBERS / HOT_CHUNK {
        let mut b = Batch::default();
        if chunk == 0 {
            b.node(HOT, KIND, "us", json!({"issuer": "agency"}));
        }
        for i in chunk * HOT_CHUNK..(chunk + 1) * HOT_CHUNK {
            let (from, asserted) = hot_days(k.d1980, k.d1990, i);
            key_version(&mut b, HOT, &format!("hot{i}"), from, asserted, i)?;
        }
        let t = Instant::now();
        k.db.commit(b).await?;
        k.chunk_ms.push(ms(t.elapsed()));
        k.hot_members += HOT_CHUNK;
    }
    k.build = t0.elapsed();
    Ok(k)
}

impl KeyDb {
    /// Appends one amendment to the hot key; returns the commit latency.
    async fn append_hot(&mut self) -> BenchResult<Duration> {
        let i = self.hot_members;
        let (from, asserted) = hot_days(self.d1980, self.d1990, i);
        let mut b = Batch::default();
        key_version(&mut b, HOT, &format!("hot{i}"), from, asserted, i)?;
        let staged = self.db.stage(b)?;
        let t = Instant::now();
        black_box(self.db.commit_staged(black_box(&staged)).await?);
        let d = t.elapsed();
        self.hot_members += 1;
        Ok(d)
    }

    /// Commits a new single-version key (the baseline); returns the commit
    /// latency.
    async fn append_fresh(&mut self) -> BenchResult<Duration> {
        let i = self.fresh_keys;
        let uri = format!("/key/fresh/{i}");
        let mut b = Batch::default();
        b.node(&uri, KIND, "us", json!({"issuer": "agency"}));
        key_version(
            &mut b,
            &uri,
            &format!("fresh{i}"),
            self.d1980,
            self.d1990,
            i,
        )?;
        let staged = self.db.stage(b)?;
        let t = Instant::now();
        black_box(self.db.commit_staged(black_box(&staged)).await?);
        let d = t.elapsed();
        self.fresh_keys += 1;
        Ok(d)
    }
}

async fn key<'c>(ctx: Ctx<'_>, cache: &'c mut ChainCache) -> BenchResult<(&'c mut KeyDb, bool)> {
    let cached = cache.key.is_some();
    if !cached {
        cache.key = Some(build_key(ctx.ring).await?);
    }
    let k = cache
        .key
        .as_mut()
        .ok_or("key dataset missing after build")?;
    Ok((k, cached))
}

pub(crate) async fn bench_key_commit(
    ctx: Ctx<'_>,
    cache: &mut ChainCache,
) -> BenchResult<WorkloadResult> {
    let t0 = Instant::now();
    let (k, cached) = key(ctx, cache).await?;
    let setup = if cached { t0.elapsed() } else { k.build };
    let start_members = k.hot_members;
    let warmup = 1;
    let iters = ctx.iters(10);
    let mut samples = Vec::with_capacity(iters);
    let mut baseline = Vec::with_capacity(iters);
    for i in 0..warmup + iters {
        let cold = k.append_fresh().await?;
        let hot = k.append_hot().await?;
        if i >= warmup {
            baseline.push(cold);
            samples.push(hot);
        }
    }
    let mut base_ms: Vec<f64> = baseline.iter().copied().map(ms).collect();
    base_ms.sort_by(f64::total_cmp);
    let hot_mean = mean(&samples.iter().copied().map(ms).collect::<Vec<_>>());
    let base_mean = mean(&base_ms);
    let mut notes = BTreeMap::new();
    notes.insert("dataset_cached".into(), json!(cached));
    notes.insert("hot_members_before".into(), json!(start_members));
    notes.insert("hot_members_after".into(), json!(k.hot_members));
    notes.insert("segments".into(), json!(k.db.segments().await?));
    notes.insert("build_chunk_commit_ms".into(), json!(k.chunk_ms));
    notes.insert("baseline_append_mean_ms".into(), json!(base_mean));
    notes.insert(
        "baseline_append_p50_ms".into(),
        json!(crate::percentile(&base_ms, 50.0)),
    );
    notes.insert(
        "hot_over_baseline".into(),
        json!(if base_mean > 0.0 {
            hot_mean / base_mean
        } else {
            0.0
        }),
    );
    Ok(summarize(
        Spec {
            name: "chain_key_1000_commit",
            description: format!(
                "commit of one amendment to a {start_members}+-member version key (baseline: a new 1-member key on the same DB)"
            ),
            warmup,
            units_per_iter: 1.0,
            per_seconds: 1.0,
            unit: "commits/s",
        },
        &samples,
        setup,
        notes,
    ))
}

fn key_query(uri: &str, cutoff: Option<i32>) -> BenchResult<QueryRequest> {
    request(json!({
        "query": {"text": "employer notice amendment"},
        "as_of": "2024-06-01",
        "assertion_cutoff": iso_opt(cutoff)?,
        "lifecycle": all_lifecycles(),
        "filter": {"nodes": [uri]},
        "closure": null,
        "retrieval": {"top_k": 10}
    }))
}

fn key_lookup(uri: &str, history: bool, cutoff: Option<i32>) -> BenchResult<LookupRequest> {
    Ok(serde_json::from_value(json!({
        "uris": [uri],
        "as_of": "2024-06-01",
        "assertion_cutoff": iso_opt(cutoff)?,
        "lifecycle": all_lifecycles(),
        "history": history
    }))?)
}

/// Mean latency in ms of `n` runs of `f`.
async fn time_mean<F, Fut, T>(n: usize, mut f: F) -> BenchResult<(f64, T)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = BenchResult<T>>,
{
    let mut total = Duration::ZERO;
    let mut last = None;
    for _ in 0..n.max(1) {
        let t = Instant::now();
        let v = black_box(f().await?);
        total += t.elapsed();
        last = Some(v);
    }
    let last = last.ok_or("no runs")?;
    Ok((ms(total) / n.max(1) as f64, last))
}

pub(crate) async fn bench_key_read(
    ctx: Ctx<'_>,
    cache: &mut ChainCache,
) -> BenchResult<WorkloadResult> {
    let t0 = Instant::now();
    let (k, cached) = key(ctx, cache).await?;
    let setup = if cached { t0.elapsed() } else { k.build };
    let k: &KeyDb = k;
    let db = &k.db;
    let hot_q = key_query(HOT, None)?;
    let cold_q = key_query(COLD, None)?;
    let mid = k.d1990 + 3 * usize_i32(HOT_MEMBERS / 2);
    let hot_q_cut = key_query(HOT, Some(mid))?;
    let n = ctx.iters(50);

    for (q, a) in [(&hot_q, None), (&cold_q, None), (&hot_q_cut, Some(mid))] {
        let resp = db.query(q).await?;
        check_items(&resp, a)?;
        if resp.pack.items.len() != 1 {
            return Err(format!(
                "expected one effective version, got {}",
                resp.pack.items.len()
            )
            .into());
        }
    }

    let warmup = 5;
    for _ in 0..warmup {
        black_box(db.query(&hot_q).await?);
    }
    let mut samples = Vec::with_capacity(n);
    for _ in 0..n {
        let t = Instant::now();
        black_box(db.query(black_box(&hot_q)).await?);
        samples.push(t.elapsed());
    }

    let (cold_query_ms, _) = time_mean(n, || async { db.query(&cold_q).await }).await?;
    let (hot_cut_ms, _) = time_mean(n, || async { db.query(&hot_q_cut).await }).await?;
    let lk = |uri: &'static str, history: bool, cutoff: Option<i32>| {
        let req = key_lookup(uri, history, cutoff);
        async move {
            let req = req?;
            BenchResult::Ok(db.engine.lookup(&db.reader, &req).await?)
        }
    };
    let (hot_lookup_ms, hot_cur) = time_mean(n, || lk(HOT, false, None)).await?;
    let (cold_lookup_ms, _) = time_mean(n, || lk(COLD, false, None)).await?;
    let (hot_hist_ms, hist) = time_mean(n, || lk(HOT, true, None)).await?;
    let (hot_hist_cut_ms, hist_cut) = time_mean(n, || lk(HOT, true, Some(mid))).await?;
    let count = |r: &normadb_query::LookupResponse| {
        r.results
            .iter()
            .flatten()
            .map(|x| x.versions.len())
            .sum::<usize>()
    };
    if count(&hot_cur) != 1 {
        return Err(format!("hot lookup returned {} current versions", count(&hot_cur)).into());
    }

    let hot_mean = mean(&samples.iter().copied().map(ms).collect::<Vec<_>>());
    let mut notes = BTreeMap::new();
    notes.insert("dataset_cached".into(), json!(cached));
    notes.insert("hot_members".into(), json!(k.hot_members));
    notes.insert("segments".into(), json!(db.segments().await?));
    notes.insert("baseline_query_mean_ms".into(), json!(cold_query_ms));
    notes.insert(
        "hot_over_baseline".into(),
        json!(if cold_query_ms > 0.0 {
            hot_mean / cold_query_ms
        } else {
            0.0
        }),
    );
    notes.insert("hot_query_bounded_mean_ms".into(), json!(hot_cut_ms));
    notes.insert("hot_lookup_mean_ms".into(), json!(hot_lookup_ms));
    notes.insert("baseline_lookup_mean_ms".into(), json!(cold_lookup_ms));
    notes.insert("hot_lookup_history_mean_ms".into(), json!(hot_hist_ms));
    notes.insert("hot_history_versions".into(), json!(count(&hist)));
    notes.insert(
        "hot_lookup_history_bounded_mean_ms".into(),
        json!(hot_hist_cut_ms),
    );
    notes.insert(
        "hot_history_bounded_versions".into(),
        json!(count(&hist_cut)),
    );
    Ok(summarize(
        Spec {
            name: "chain_key_1000_read",
            description: format!(
                "BM25 query filtered to a {}-member version key at unbounded cutoff (baseline: 1-member key)",
                k.hot_members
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        bench_chain_reads, build_chain, hot_days, ymd, BenchResult, ChainCache, ChainScale, Ctx,
        CutoffMode, RingArgs, HOT_MEMBERS,
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn small_chain_reads_hold_g_time() -> BenchResult<()> {
        let ring = RingArgs::default();
        let ctx = Ctx {
            seed: 7,
            quick: true,
            ring: &ring,
        };
        let mut cache = ChainCache {
            chain: Some(
                build_chain(
                    ctx,
                    ChainScale {
                        keys: 60,
                        segments: 3,
                    },
                )
                .await?,
            ),
            key: None,
        };
        for mode in [
            CutoffMode::Unbounded,
            CutoffMode::FastPath,
            CutoffMode::Straddle,
        ] {
            let r = bench_chain_reads(ctx, &mut cache, mode).await?;
            assert_eq!(r.name, mode.workload());
            assert!(r.iterations >= 3);
        }
        let c = cache.chain.as_ref().ok_or("chain")?;
        for (i, &(lo, hi)) in c.ranges.iter().enumerate() {
            assert_eq!(c.paths(c.cutoff(CutoffMode::FastPath, i)).1, 0);
            if hi > lo {
                assert_eq!(c.paths(c.cutoff(CutoffMode::Straddle, i)).1, 1);
            }
        }
        Ok(())
    }

    #[test]
    fn hot_key_days_are_distinct_and_rising() -> BenchResult<()> {
        let (d1980, d1990) = (ymd(1980, 1, 1)?, ymd(1990, 1, 1)?);
        let mut last = i32::MIN;
        let mut froms = BTreeSet::new();
        for i in 0..HOT_MEMBERS + 20 {
            let (from, asserted) = hot_days(d1980, d1990, i);
            assert!(asserted > last, "K9: distinct assertion days");
            froms.insert(from);
            last = asserted;
        }
        assert_eq!(froms.len(), HOT_MEMBERS + 20);
        assert!(hot_days(d1980, d1990, 2).0 > hot_days(d1980, d1990, 3).0);
        Ok(())
    }
}
