//! Stage 2: hybrid retrieval (spec 06 §4, spec 04 §8–§9, spec 09 §5–§6).
//!
//! One vector channel per query vector and one lexical channel when the
//! query has text. Each channel returns up to `candidates` passages of `G`
//! in `(score desc, version_id asc, seq asc)` order. Within one segment the
//! passages of a version are stored in `seq` order, so the passage's offset
//! inside its version's passage range orders exactly like `seq`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use normadb_arith::vector::quantize_sq8;
use normadb_sidecar::{
    Bm25Params, Bm25Stats, Bm25TermScorer, FetchedRanges, LazyVectorSidecar, PagePlan, PageSet,
    TermInfo, VectorSearchOptions, VectorSearchPlan,
};
use normadb_types::{ErrorCode, NormaError, PassageOrd, Result, VersionId, VersionOrd};
use rayon::prelude::*;
use tokio::runtime::Handle;

use crate::stage1::{SegmentEligibility, Stage1};
use crate::state::LoadedCommit;
use crate::types::{QueryInput, RetrievalConfig, VectorMode};
use crate::view::{VRef, View};

/// One scored passage.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct PassageHit {
    pub seg: usize,
    pub pord: u32,
    pub vid: VersionId,
    pub vord: VersionOrd,
    /// The passage's position within its version (orders like `seq`).
    pub seqrank: u32,
    pub score: i128,
}

/// One channel's result.
#[derive(Clone, Debug)]
pub(crate) struct Channel {
    /// `vector:<space>` or `lexical`.
    pub name: String,
    pub weight: i64,
    pub hits: Vec<PassageHit>,
    /// Version rank (1-based) and best passage score.
    pub version_rank: HashMap<VersionId, (u32, i128)>,
}

/// The result of stage 2.
#[derive(Clone, Debug, Default)]
pub(crate) struct Stage2 {
    pub channels: Vec<Channel>,
    /// Per version, its kept passages `(pord, seqrank)` in output order.
    pub passages: HashMap<VersionId, Vec<(u32, u32)>>,
    /// Where each candidate version lives.
    pub location: HashMap<VersionId, VRef>,
    pub lists_probed: u64,
}

/// The channel order `(score desc, version_id asc, seq asc)`.
///
/// `(segment, passage)` closes the order so it is total over distinct
/// hits: a version lives in one segment and its passages have distinct
/// `seqrank`s, so the tail never decides between real hits, but it makes
/// the unstable selection in [`top_hits`] provably equal to the former
/// stable sort (which kept segment order on such ties).
#[inline]
fn hit_order(a: &PassageHit, b: &PassageHit) -> Ordering {
    b.score
        .cmp(&a.score)
        .then(a.vid.cmp(&b.vid))
        .then(a.seqrank.cmp(&b.seqrank))
        .then(a.seg.cmp(&b.seg))
        .then(a.pord.cmp(&b.pord))
}

/// Keeps the first `n` hits in [`hit_order`], sorted.
///
/// Selects the `n` best in linear time before sorting only those, instead
/// of sorting every segment's candidates and truncating (`perf-collect-once`):
/// with many segments the channel holds `segments × candidates` hits but
/// returns `candidates`. The order is total, so the result is identical.
fn top_hits(hits: &mut Vec<PassageHit>, n: usize) {
    if n == 0 {
        hits.clear();
        return;
    }
    if hits.len() > n {
        hits.select_nth_unstable_by(n - 1, hit_order);
        hits.truncate(n);
    }
    hits.sort_unstable_by(hit_order);
}

/// Sidecar reads issued at once while stage 2 prepares (each range read
/// still waits for the view's [`crate::state::FetchLimit`]).
const SIDECAR_FETCH_CONCURRENCY: usize = 16;

#[inline]
fn passage_ids(view: &View, seg: usize, p: u32) -> Option<(VersionId, VersionOrd, u32)> {
    let rows = &view.commit.segments.get(seg)?.rows;
    let vord = rows.version_of_passage(p)?;
    let vid = rows.version_id(vord)?;
    let start = rows.passage_range(vord).start;
    Some((vid, vord, p - start))
}

/// One vector search of one segment as [`prepare`] left it: its plan, made
/// once, and the code bytes that plan reads (nothing for resident codes).
#[derive(Debug)]
struct VectorPrefetch {
    plan: VectorSearchPlan,
    fetched: FetchedRanges,
}

/// What [`prepare`] made for stage 2 to score over: per vector space and
/// segment, the search plan and its range-read codes; per lexical field and
/// segment, the range-read posting lists and the paged document lengths of
/// the passages they score.
#[derive(Debug, Default)]
pub(crate) struct Prefetched {
    vectors: BTreeMap<String, BTreeMap<usize, VectorPrefetch>>,
    lexical: BTreeMap<String, BTreeMap<usize, FetchedRanges>>,
    dlen: BTreeMap<String, BTreeMap<usize, PageSet>>,
}

/// Nothing fetched (a resident sidecar, or nothing to read).
static NOTHING: FetchedRanges = FetchedRanges::new();

static NO_PAGES: PageSet = PageSet::new();

impl Prefetched {
    fn vector(&self, space: &str, seg: usize) -> Option<&VectorPrefetch> {
        self.vectors.get(space).and_then(|m| m.get(&seg))
    }

    fn lexical(&self, field: &str, seg: usize) -> &FetchedRanges {
        self.lexical
            .get(field)
            .and_then(|m| m.get(&seg))
            .unwrap_or(&NOTHING)
    }

    fn dlen(&self, field: &str, seg: usize) -> &PageSet {
        self.dlen
            .get(field)
            .and_then(|m| m.get(&seg))
            .unwrap_or(&NO_PAGES)
    }
}

/// Which sidecar a prefetch reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SidecarFamily {
    Vector,
    Lexical,
}

/// Loads the heavy sidecars stage 2 reads, plans its vector searches, then
/// range-reads the bytes its scoring needs, before it enters synchronous
/// (and parallel) scoring:
///
/// 1. the vector sidecar of every queried space in every segment with
///    eligible passages, and every lexical sidecar of every segment when
///    the query has text (document frequencies are global, so pruned
///    segments count too) — their resident sections only;
/// 2. the plan of every vector search (centroid scoring and the walk of the
///    eligible slots), made once and kept for [`run`], on the blocking pool
///    and spread over rayon when there is enough of it
///    ([`plan_vectors`]), so it never stalls an async worker;
/// 3. the codes each planned vector search scores, and the posting list of
///    every query term in every segment with eligible passages;
/// 4. where a lexical sidecar pages its `dlen`, the pages holding the
///    document lengths of the eligible postings step 3 fetched
///    ([`plan_doc_lengths`]).
///
/// The reads of each step are independent, so they are issued concurrently
/// (at most [`SIDECAR_FETCH_CONCURRENCY`] sidecars at a time, and at most
/// the view's [`crate::state::FetchLimit`] range reads in flight) instead
/// of one after another: a cold query over `n` segments waits for about one
/// object-store round trip per batch rather than per sidecar. The futures
/// are built up front so the returned future stays `Send` (see
/// `evaluate_overlay_sendable`).
///
/// Planning errors (an invalid query vector, a damaged dictionary) are not
/// raised here: nothing is planned or fetched, and [`run`] reports the
/// same error at the same point as before.
///
/// # Errors
///
/// Fails when a sidecar or a range cannot be read, verified or decoded.
pub(crate) async fn prepare(
    view: &View,
    s1: &Arc<Stage1>,
    query: &QueryInput,
    cfg: &RetrievalConfig,
) -> Result<Prefetched> {
    load_sidecars(view, s1, query).await?;
    let mut out = Prefetched::default();
    let mut wanted: Vec<(SidecarFamily, String, usize, Vec<Range<u64>>)> = Vec::new();
    for ((space, seg), (plan, ranges)) in plan_vectors(view, s1, query, cfg).await? {
        if !ranges.is_empty() {
            wanted.push((SidecarFamily::Vector, space.clone(), seg, ranges));
        }
        let fetched = FetchedRanges::new();
        out.vectors
            .entry(space)
            .or_default()
            .insert(seg, VectorPrefetch { plan, fetched });
    }
    let mut term_infos: BTreeMap<(String, usize), Vec<TermInfo>> = BTreeMap::new();
    for ((field, seg), (ranges, infos)) in plan_lexical(view, s1, query) {
        if !ranges.is_empty() {
            wanted.push((SidecarFamily::Lexical, field.clone(), seg, ranges));
        }
        term_infos.insert((field, seg), infos);
    }
    let (commit, limit) = (&view.commit, &view.fetch_limit);
    let mut fetches = Vec::with_capacity(wanted.len());
    for (family, key, seg, ranges) in wanted {
        let name = match family {
            SidecarFamily::Vector => format!("vector.{key}"),
            SidecarFamily::Lexical => format!("lexical.{key}"),
        };
        fetches.push(async move {
            let fetched = commit.fetch_ranges(seg, &name, ranges, limit).await?;
            Ok::<_, NormaError>((family, key, seg, fetched))
        });
    }
    let fetched: Vec<(SidecarFamily, String, usize, FetchedRanges)> =
        futures::stream::iter(fetches)
            .buffer_unordered(SIDECAR_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
    for (family, key, seg, f) in fetched {
        match family {
            SidecarFamily::Vector => {
                if let Some(p) = out.vectors.get_mut(&key).and_then(|m| m.get_mut(&seg)) {
                    p.fetched = f;
                }
            }
            SidecarFamily::Lexical => {
                out.lexical.entry(key).or_default().insert(seg, f);
            }
        }
    }
    let mut reads = Vec::new();
    for (field, seg, plan) in plan_doc_lengths(view, s1, &out, term_infos).await? {
        reads.push(async move {
            let pages = commit.dlen_pages(seg, &field, &plan, limit).await?;
            Ok::<_, NormaError>((field, seg, pages))
        });
    }
    let pages: Vec<(String, usize, PageSet)> = futures::stream::iter(reads)
        .buffer_unordered(SIDECAR_FETCH_CONCURRENCY)
        .try_collect()
        .await?;
    for (field, seg, p) in pages {
        out.dlen.entry(field).or_default().insert(seg, p);
    }
    Ok(out)
}

type DocLengthWork = (String, usize, Vec<TermInfo>, FetchedRanges);

async fn plan_doc_lengths(
    view: &View,
    s1: &Arc<Stage1>,
    pre: &Prefetched,
    term_infos: BTreeMap<(String, usize), Vec<TermInfo>>,
) -> Result<Vec<(String, usize, PagePlan)>> {
    let mut work: Vec<DocLengthWork> = Vec::new();
    let mut units = 0u64;
    for ((field, seg), infos) in term_infos {
        let paged = view
            .commit
            .segments
            .get(seg)
            .and_then(|s| s.lexical_loaded(&field))
            .is_some_and(normadb_sidecar::LazyLexicalSidecar::is_dlen_paged);
        if paged && !infos.is_empty() {
            units = infos
                .iter()
                .fold(units, |u, i| u.saturating_add(u64::from(i.df)));
            let fetched = pre.lexical(&field, seg).clone();
            work.push((field, seg, infos, fetched));
        }
    }
    if work.is_empty() {
        return Ok(Vec::new());
    }
    let commit = Arc::clone(&view.commit);
    let s1 = Arc::clone(s1);
    let plan = move || {
        map_ordered(&work, units, |(field, seg, infos, fetched)| {
            let lx = commit.segments.get(*seg)?.lexical_loaded(field)?;
            let eligible = &s1.of(*seg)?.passages;
            let plan = lx.doc_len_pages(infos, eligible, fetched);
            (!plan.is_empty()).then(|| (field.clone(), *seg, plan))
        })
        .into_iter()
        .flatten()
        .collect()
    };
    if units < PARALLEL_MIN_WORK {
        return Ok(plan());
    }
    off_worker(plan).await
}

/// Per `(space, segment)`, a vector search's plan and the file ranges of
/// the codes it scores.
type VectorPlans = BTreeMap<(String, usize), (VectorSearchPlan, Vec<Range<u64>>)>;

/// Plans every vector search of stage 2 (see [`prepare`], step 2). The
/// planning is CPU-bound (`k × dim` centroid products, then a walk of the
/// eligible slots), so once it reaches [`PARALLEL_MIN_WORK`] it runs on the
/// blocking pool, itself spread over rayon by [`map_ordered`], rather than
/// on the async worker; below that, handing it off costs more than doing
/// it. The plans are the same either way.
///
/// # Errors
///
/// `unavailable` when the blocking task is cancelled (runtime shutdown).
async fn plan_vectors(
    view: &View,
    s1: &Arc<Stage1>,
    query: &QueryInput,
    cfg: &RetrievalConfig,
) -> Result<VectorPlans> {
    let codes: Vec<(String, Vec<i8>)> = query
        .vectors
        .iter()
        .filter_map(|(space, v)| Some((space.clone(), query_code(view, space, v).ok()?)))
        .collect();
    if codes.is_empty() {
        return Ok(VectorPlans::new());
    }
    let candidates = usize::try_from(cfg.candidates).unwrap_or(usize::MAX);
    let options = search_options(cfg);
    let work: u64 = vector_searches(&view.commit, s1, &codes)
        .iter()
        .map(VectorSearchItem::plan_work)
        .sum();
    let commit = Arc::clone(&view.commit);
    let s1 = Arc::clone(s1);
    let plan = move || plan_vector_searches(&commit, &s1, &codes, candidates, options);
    if work < PARALLEL_MIN_WORK {
        return Ok(plan());
    }
    off_worker(plan).await
}

/// One vector search to plan: a space's query code over one segment.
struct VectorSearchItem<'a> {
    space: &'a str,
    code: &'a [i8],
    seg: &'a SegmentEligibility,
    sidecar: &'a LazyVectorSidecar,
}

impl VectorSearchItem<'_> {
    /// Units of planning work: the eligible passages walked plus the
    /// centroid bytes scored.
    fn plan_work(&self) -> u64 {
        let centroids = self
            .sidecar
            .list_count()
            .saturating_mul(usize::try_from(self.sidecar.space().dim).unwrap_or(usize::MAX));
        self.seg
            .passages
            .len()
            .saturating_add(u64::try_from(centroids).unwrap_or(u64::MAX))
    }
}

/// The vector searches of stage 2: every queried space with a valid code,
/// over every segment with eligible passages and a loaded sidecar.
fn vector_searches<'a>(
    commit: &'a LoadedCommit,
    s1: &'a Stage1,
    codes: &'a [(String, Vec<i8>)],
) -> Vec<VectorSearchItem<'a>> {
    let mut items = Vec::new();
    for (space, code) in codes {
        for e in s1.segs.iter().filter(|e| !e.passages.is_empty()) {
            if let Some(sidecar) = commit
                .segments
                .get(e.seg)
                .and_then(|s| s.vector_loaded(space))
            {
                items.push(VectorSearchItem {
                    space,
                    code,
                    seg: e,
                    sidecar,
                });
            }
        }
    }
    items
}

/// Plans the searches of [`vector_searches`]; a search whose planning
/// fails is left out, and [`run`] reports the error.
fn plan_vector_searches(
    commit: &LoadedCommit,
    s1: &Stage1,
    codes: &[(String, Vec<i8>)],
    candidates: usize,
    options: VectorSearchOptions,
) -> VectorPlans {
    let items = vector_searches(commit, s1, codes);
    let work = items.iter().map(VectorSearchItem::plan_work).sum();
    map_ordered(&items, work, |it| {
        let eligible = &it.seg.passages;
        let plan = it
            .sidecar
            .plan(it.code, eligible, candidates, options)
            .ok()?;
        let ranges = it.sidecar.plan_fetch_ranges(&plan, eligible).ok()?;
        Some(((it.space.to_owned(), it.seg.seg), (plan, ranges)))
    })
    .into_iter()
    .flatten()
    .collect()
}

/// Runs CPU-bound `f` on Tokio's blocking pool, off the async workers
/// (inline when there is no runtime).
///
/// # Errors
///
/// `unavailable` when the task is cancelled (runtime shutdown); a panic in
/// `f` resumes on the caller.
async fn off_worker<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    if Handle::try_current().is_err() {
        return Ok(f());
    }
    match tokio::task::spawn_blocking(f).await {
        Ok(v) => Ok(v),
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(NormaError::new(
            ErrorCode::Unavailable,
            format!("stage 2 planning was cancelled: {e}"),
        )),
    }
}

/// Per `(field, segment)`, the posting-list ranges stage 2 scores over
/// and the entries of the terms found. Mirrors the reads of
/// [`lexical_channel`]; anything it would fail on is skipped. Term lookups
/// in the resident dictionaries are cheap, so this runs inline.
fn plan_lexical(view: &View, s1: &Stage1, query: &QueryInput) -> LexicalPlans {
    let mut plan = LexicalPlans::new();
    let Some(text) = query.text.as_deref().filter(|t| !t.is_empty()) else {
        return plan;
    };
    let segments = &view.commit.segments;
    let lang = query.lang.as_deref().unwrap_or("");
    for field in &view.pack().definition().lexical_field {
        let Some(analyzer) = view.commit.analyzers.analyzer_for_field(&field.name, lang) else {
            continue;
        };
        let terms = analyzer.analyze_query_terms(text);
        let docs = view
            .commit
            .lexical_stats
            .get(&field.name)
            .map_or(0, |s| s.docs);
        if docs == 0 || terms.is_empty() {
            continue;
        }
        for (si, seg) in segments.iter().enumerate() {
            if s1.of(si).is_none_or(|e| e.passages.is_empty()) {
                continue;
            }
            let Some(lx) = seg.lexical_loaded(&field.name) else {
                continue;
            };
            for term in &terms {
                let Ok(Some(info)) = lx.lookup_term(term.as_bytes()) else {
                    continue;
                };
                let Ok(range) = lx.posting_fetch_range(&info) else {
                    continue;
                };
                let (ranges, infos) = plan.entry((field.name.clone(), si)).or_default();
                ranges.extend(range);
                infos.push(info);
            }
        }
    }
    plan
}

type LexicalPlans = BTreeMap<(String, usize), (Vec<Range<u64>>, Vec<TermInfo>)>;

/// Step 1 of [`prepare`]: the heavy sidecars, resident sections only.
async fn load_sidecars(view: &View, s1: &Stage1, query: &QueryInput) -> Result<()> {
    let commit = &view.commit;
    let mut vectors = Vec::new();
    for space in query.vectors.keys() {
        for e in &s1.segs {
            if !e.passages.is_empty() {
                let seg = e.seg;
                vectors.push(async move { commit.vector(seg, space).await.map(drop) });
            }
        }
    }
    let mut lexical = Vec::new();
    if query.text.as_deref().is_some_and(|t| !t.is_empty()) {
        for field in &view.pack().definition().lexical_field {
            for si in 0..commit.segments.len() {
                let name = &field.name;
                lexical.push(async move { commit.lexical(si, name).await.map(drop) });
            }
        }
    }
    let vectors = futures::stream::iter(vectors)
        .buffer_unordered(SIDECAR_FETCH_CONCURRENCY)
        .try_collect::<Vec<()>>();
    let lexical = futures::stream::iter(lexical)
        .buffer_unordered(SIDECAR_FETCH_CONCURRENCY)
        .try_collect::<Vec<()>>();
    futures::future::try_join(vectors, lexical).await?;
    Ok(())
}

/// Fewest units of work (eligible passages scored by a vector channel,
/// postings walked by the lexical channel) for which per-segment scoring
/// is spread over the rayon pool; below it, waking the pool costs more
/// than it saves.
const PARALLEL_MIN_WORK: u64 = 16_384;

/// Maps `f` over `items`, in parallel when there are several items and
/// `work` units in all; results keep the order of `items`.
fn map_ordered<T: Sync, R: Send>(
    items: &[T],
    work: u64,
    f: impl Fn(&T) -> R + Sync + Send,
) -> Vec<R> {
    if crate::tuning::parallel(items.len(), work >= PARALLEL_MIN_WORK) {
        items.par_iter().map(f).collect()
    } else {
        items.iter().map(f).collect()
    }
}

/// The SQ8 code of a query vector for `space`, after checking it.
fn query_code(view: &View, space: &str, vector: &[f32]) -> Result<Vec<i8>> {
    let def = view
        .pack()
        .vector_space_by_name(space)
        .ok_or_else(|| NormaError::invalid_request(format!("unknown vector space {space:?}")))?;
    let dim = usize::try_from(def.dim).unwrap_or(usize::MAX);
    if vector.len() != dim {
        return Err(NormaError::invalid_request(format!(
            "query vector for {space:?} has {} components; the space has {dim}",
            vector.len()
        )));
    }
    if vector.iter().any(|x| !x.is_finite()) {
        return Err(NormaError::invalid_request(format!(
            "query vector for {space:?} has a non-finite component"
        )));
    }
    quantize_sq8(vector, def.resolved_clip())
}

fn search_options(cfg: &RetrievalConfig) -> VectorSearchOptions {
    VectorSearchOptions {
        exact_mode: cfg.vector_mode == VectorMode::Exact,
        nprobe: cfg.nprobe.map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
        ..VectorSearchOptions::default()
    }
}

fn vector_channel(
    view: &View,
    s1: &Stage1,
    (space, vector): (&str, &[f32]),
    cfg: &RetrievalConfig,
    pre: &Prefetched,
    lists_probed: &mut u64,
) -> Result<Channel> {
    let code = query_code(view, space, vector)?;
    let candidates = usize::try_from(cfg.candidates).unwrap_or(usize::MAX);
    let options = search_options(cfg);
    let work: Vec<&SegmentEligibility> = s1
        .segs
        .iter()
        .filter(|e| !e.passages.is_empty())
        .filter(|e| {
            view.commit
                .segments
                .get(e.seg)
                .is_some_and(|seg| seg.has_vector_space(space))
        })
        .collect();
    let units: u64 = work.iter().map(|e| e.passages.len()).sum();
    let per_segment = map_ordered(&work, units, |e| -> Result<(Vec<PassageHit>, u64)> {
        let si = e.seg;
        let vs = view
            .commit
            .segments
            .get(si)
            .and_then(|seg| seg.vector_loaded(space))
            .ok_or_else(|| NormaError::corrupt("vector sidecar not loaded before stage 2"))?;
        let ids = |p: PassageOrd| {
            passage_ids(view, si, p.get())
                .map_or((VersionId::MAX, u32::MAX), |(vid, _, r)| (vid, r))
        };
        let res = match pre.vector(space, si) {
            Some(p) => vs.search_planned(&p.plan, &code, &e.passages, &p.fetched, ids)?,
            None => vs.search_with_stats(&code, &e.passages, candidates, options, &NOTHING, ids)?,
        };
        let mut hits = Vec::with_capacity(res.hits.len());
        for h in res.hits {
            let (vid, vord, seqrank) = passage_ids(view, si, h.passage.get())
                .ok_or_else(|| NormaError::corrupt("vector hit outside the rows sidecar"))?;
            hits.push(PassageHit {
                seg: si,
                pord: h.passage.get(),
                vid,
                vord,
                seqrank,
                score: i128::from(h.score),
            });
        }
        Ok((hits, res.lists_probed))
    });
    let per_segment = per_segment.into_iter().collect::<Result<Vec<_>>>()?;
    let mut hits = Vec::with_capacity(per_segment.iter().map(|(h, _)| h.len()).sum());
    for (h, probed) in per_segment {
        *lists_probed = lists_probed.saturating_add(probed);
        hits.extend(h);
    }
    top_hits(&mut hits, candidates);
    Ok(Channel {
        name: format!("vector:{space}"),
        weight: view.pack().definition().rerank.vector_weight,
        hits,
        version_rank: HashMap::new(),
    })
}

/// One `(field, term)` with its boost, scorer index and per-segment
/// dictionary entries.
type TermPlan<'a> = (&'a str, u64, usize, Vec<(usize, TermInfo)>);

/// One `(field, term)` to score in one segment.
struct TermWork<'a> {
    field: &'a str,
    boost: u64,
    /// Computed once per `(field, term)`; an error is raised only when a
    /// posting is actually scored, as per-posting scoring did.
    scorer: &'a Result<Bm25TermScorer>,
    info: TermInfo,
}

fn lexical_channel(
    view: &View,
    s1: &Stage1,
    (text, lang): (&str, &str),
    cfg: &RetrievalConfig,
    pre: &Prefetched,
) -> Result<Channel> {
    let pack = view.pack();
    let bm = pack.definition().bm25;
    let params = Bm25Params {
        k1_milli: bm.k1_milli,
        b_milli: bm.b_milli,
    };
    let segments = &view.commit.segments;
    let lexical = |si: usize, field: &str| {
        segments
            .get(si)
            .and_then(|seg| seg.lexical_loaded(field))
            .ok_or_else(|| NormaError::corrupt("lexical sidecar not loaded before stage 2"))
    };
    let mut scorers: Vec<Result<Bm25TermScorer>> = Vec::new();
    let mut plan: Vec<TermPlan<'_>> = Vec::new();
    for field in &pack.definition().lexical_field {
        let Some(analyzer) = view.commit.analyzers.analyzer_for_field(&field.name, lang) else {
            continue;
        };
        let terms = analyzer.analyze_query_terms(text);
        let stats = view
            .commit
            .lexical_stats
            .get(&field.name)
            .copied()
            .unwrap_or_default();
        if stats.docs == 0 || terms.is_empty() {
            continue;
        }
        for term in &terms {
            let mut df = 0u64;
            let mut infos = Vec::new();
            for (si, seg) in segments.iter().enumerate() {
                if !seg.heavy_has_lexical(&field.name) {
                    continue;
                }
                if let Some(info) = lexical(si, &field.name)?.lookup_term(term.as_bytes())? {
                    df += u64::from(info.df);
                    infos.push((si, info));
                }
            }
            if df == 0 {
                continue;
            }
            let st = Bm25Stats {
                docs: stats.docs,
                total_len: stats.total_len,
                df: df.min(stats.docs),
            };
            scorers.push(Bm25TermScorer::new(st, params));
            plan.push((
                &field.name,
                u64::from(field.boost),
                scorers.len() - 1,
                infos,
            ));
        }
    }
    let mut per_seg: BTreeMap<usize, Vec<TermWork<'_>>> = BTreeMap::new();
    for (field, boost, sc, infos) in &plan {
        for (si, info) in infos {
            let Some(elig) = s1.of(*si) else {
                continue;
            };
            if elig.passages.is_empty() {
                continue;
            }
            per_seg.entry(*si).or_default().push(TermWork {
                field,
                boost: *boost,
                scorer: &scorers[*sc],
                info: *info,
            });
        }
    }
    let work: Vec<(usize, Vec<TermWork<'_>>)> = per_seg.into_iter().collect();
    let units: u64 = work
        .iter()
        .flat_map(|(_, terms)| terms.iter().map(|t| u64::from(t.info.df)))
        .sum();
    let per_segment = map_ordered(&work, units, |(si, terms)| -> Result<Vec<PassageHit>> {
        let si = *si;
        let elig = &s1
            .of(si)
            .ok_or_else(|| NormaError::corrupt("segment without eligibility"))?
            .passages;
        let longest = terms.iter().map(|t| t.info.df).max().unwrap_or(0);
        let expected = usize::try_from(u64::from(longest).min(elig.len())).unwrap_or(0);
        let mut scores: HashMap<u32, u64> = HashMap::with_capacity(expected);
        for t in terms {
            let lx = lexical(si, t.field)?;
            let dlen = pre.dlen(t.field, si);
            let add_posting = |p: PassageOrd, tf: u32| -> Result<()> {
                let scorer = t.scorer.as_ref().map_err(Clone::clone)?;
                let dl = lx
                    .doc_len(p, dlen)?
                    .ok_or_else(|| NormaError::corrupt("posting past the passage count"))?;
                let add = scorer
                    .score(tf, dl)?
                    .checked_mul(t.boost)
                    .ok_or_else(|| NormaError::arithmetic("lexical score overflow"))?;
                let slot = scores.entry(p.get()).or_insert(0);
                *slot = slot
                    .checked_add(add)
                    .ok_or_else(|| NormaError::arithmetic("lexical score overflow"))?;
                Ok(())
            };
            lx.for_each_eligible_posting(&t.info, elig, pre.lexical(t.field, si), add_posting)?;
        }
        let mut hits = Vec::with_capacity(scores.len());
        for (p, score) in scores {
            let (vid, vord, seqrank) = passage_ids(view, si, p)
                .ok_or_else(|| NormaError::corrupt("posting outside the rows sidecar"))?;
            hits.push(PassageHit {
                seg: si,
                pord: p,
                vid,
                vord,
                seqrank,
                score: i128::from(score),
            });
        }
        Ok(hits)
    });
    let per_segment = per_segment.into_iter().collect::<Result<Vec<_>>>()?;
    let mut hits = Vec::with_capacity(per_segment.iter().map(Vec::len).sum());
    for h in per_segment {
        hits.extend(h);
    }
    top_hits(
        &mut hits,
        usize::try_from(cfg.candidates).unwrap_or(usize::MAX),
    );
    Ok(Channel {
        name: "lexical".to_owned(),
        weight: pack.definition().rerank.lexical_weight,
        hits,
        version_rank: HashMap::new(),
    })
}

/// Runs stage 2 over the bytes [`prepare`] fetched.
pub(crate) fn run(
    view: &View,
    s1: &Stage1,
    query: &QueryInput,
    cfg: &RetrievalConfig,
    pre: &Prefetched,
) -> Result<Stage2> {
    let mut out = Stage2 {
        channels: Vec::with_capacity(query.vectors.len() + 1),
        ..Stage2::default()
    };
    let mut lists = 0u64;
    for (space, vector) in &query.vectors {
        out.channels.push(vector_channel(
            view,
            s1,
            (space, vector),
            cfg,
            pre,
            &mut lists,
        )?);
    }
    if let Some(text) = query.text.as_deref().filter(|t| !t.is_empty()) {
        let lang = query.lang.as_deref().unwrap_or("");
        out.channels
            .push(lexical_channel(view, s1, (text, lang), cfg, pre)?);
    }
    out.lists_probed = lists;

    let mut best_prank: HashMap<(usize, u32), u32> = HashMap::new();
    let mut by_version: BTreeMap<VersionId, Vec<(u32, u32)>> = BTreeMap::new();
    for c in &mut out.channels {
        c.version_rank.reserve(c.hits.len());
        let mut next = 0u32;
        for (i, h) in c.hits.iter().enumerate() {
            let prank = u32::try_from(i + 1).unwrap_or(u32::MAX);
            let slot = best_prank.entry((h.seg, h.pord)).or_insert(prank);
            *slot = (*slot).min(prank);
            if let std::collections::hash_map::Entry::Vacant(e) = c.version_rank.entry(h.vid) {
                next += 1;
                e.insert((next, h.score));
            }
            out.location.entry(h.vid).or_insert(VRef {
                seg: h.seg,
                vord: h.vord,
                vid: h.vid,
            });
            let list = by_version.entry(h.vid).or_default();
            if !list.iter().any(|&(p, _)| p == h.pord) {
                list.push((h.pord, h.seqrank));
            }
        }
    }
    let keep = usize::try_from(cfg.passages_per_version).unwrap_or(usize::MAX);
    out.passages.reserve(by_version.len());
    for (vid, mut list) in by_version {
        let seg = out
            .location
            .get(&vid)
            .ok_or_else(|| NormaError::corrupt("stage 2 version without a location"))?
            .seg;
        list.sort_by_key(|&(p, r)| (best_prank.get(&(seg, p)).copied().unwrap_or(u32::MAX), r));
        list.truncate(keep);
        out.passages.insert(vid, list);
    }
    Ok(out)
}
