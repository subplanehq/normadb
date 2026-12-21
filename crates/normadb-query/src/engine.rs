//! The query engine: read-context resolution, commit adoption (exact,
//! reconstructed and overlay views) and the read endpoints
//! (spec 06, spec 08 §5).

#[expect(
    clippy::disallowed_types,
    reason = "LRU cache and request memo are O(1) lookups; iteration order never affects output"
)]
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{StreamExt, TryStreamExt};
use normadb_pack::model::ClosureProfileDef;
use normadb_store::{is_missing_object, DatabaseStore, Head, Manifest};
use normadb_types::jcs::{prefixed_jcs_sha256, to_jcs_bytes, CanonicalObject};
use normadb_types::{
    BatchId, Day, ErrorCode, Identity, Lifecycle, NodeId, NormaError, Permission, Result, Sha256,
    StateHistoryPolicy, Tx,
};
use normadb_write::build::{
    load_segment_data, CommitRequest, DatabaseSnapshot, Layered, LoadScope, SupersessionPolicy,
};
use normadb_write::commit::{EvaluatedOverlay, OverlayBase};
use parking_lot::Mutex;
use serde_json::Value;

use crate::context::{
    resolve_as_of, resolve_assertion_cutoff, resolve_labels, resolve_lifecycle, resolve_min_tier,
    utc_today, ReadContext,
};
use crate::query_validate::validate_query;
use crate::stage1::cache::{
    EligibilityCache, EligibilityCacheStats, DEFAULT_ELIGIBILITY_CACHE_BYTES,
};
use crate::state::{LoadedCommit, RowCache};
use crate::types::{
    BudgetReport, EdgeDetails, EvidencePack, ExplainReport, LookupRequest, LookupResponse,
    PackEcho, QueryRequest, QueryResponse, ReadParams, ReplayInfo, ReplayLevel, ReplayRequest,
    ReplayResponse, ReplayToken, ResponseContext, TextRequest, TextResponse, TextSpanOut,
    TraverseEntry, TraverseRequest, TraverseResponse, DEFAULT_TRAVERSE_PAGE, MAX_TRAVERSE_PAGE,
};
use crate::util::{b64url, b64url_decode, off_worker};
use crate::view::{EntryClass, Mode, View, Visibility};
use crate::{stage1, stage2, stage3, stage4, stage5};

/// The `normadb` member of every pack.
pub const PACK_FORMAT: &str = "0.1";
/// Negative treatments kept per seed when the request has no closure.
const DEFAULT_NEGATIVE_PER_SEED: usize = 3;
/// The most spans a text request reads at once.
const TEXT_SPAN_CONCURRENCY: usize = 16;
/// The most object `HEAD`s issued at once when checking that a retained
/// commit's files are all still present.
const RETAINED_CHECK_CONCURRENCY: usize = 32;

/// Commits an engine keeps adopted by default.
pub const DEFAULT_MAX_CACHED_COMMITS: usize = 4;

/// A view opened for one request.
pub(crate) struct Opened {
    pub(crate) view: Arc<View>,
    pub(crate) level: ReplayLevel,
}

/// The adopted commits, bounded, least recently used first out.
#[derive(Debug, Default)]
#[expect(
    clippy::disallowed_types,
    reason = "LRU cache and request memo are O(1) lookups; iteration order never affects output"
)]
struct CommitCache {
    entries: HashMap<Tx, (Arc<LoadedCommit>, u64)>,
    clock: u64,
}

impl CommitCache {
    fn get(&mut self, tx: Tx) -> Option<Arc<LoadedCommit>> {
        self.clock += 1;
        let clock = self.clock;
        self.entries.get_mut(&tx).map(|(c, used)| {
            *used = clock;
            Arc::clone(c)
        })
    }

    /// Inserts `commit` and returns the commits evicted to stay within
    /// `max` (the one replaced at the same `tx` included).
    fn insert(&mut self, commit: &Arc<LoadedCommit>, max: usize) -> Vec<Arc<LoadedCommit>> {
        self.clock += 1;
        let mut evicted = Vec::new();
        if let Some((old, _)) = self
            .entries
            .insert(commit.tx(), (Arc::clone(commit), self.clock))
        {
            if !Arc::ptr_eq(&old, commit) {
                evicted.push(old);
            }
        }
        while self.entries.len() > max.max(1) {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(tx, _)| *tx)
            else {
                break;
            };
            if let Some((c, _)) = self.entries.remove(&oldest) {
                evicted.push(c);
            }
        }
        evicted
    }

    /// The most recently used commit.
    fn latest(&self) -> Option<&Arc<LoadedCommit>> {
        self.entries
            .values()
            .max_by_key(|(_, used)| *used)
            .map(|(c, _)| c)
    }
}

/// Serves reads of one database.
pub struct QueryEngine {
    store: Arc<DatabaseStore>,
    commits: Mutex<CommitCache>,
    row_cache: Arc<RowCache>,
    /// Segment eligibilities shared by every query (stage 1).
    eligibility: Arc<EligibilityCache>,
    max_cached_commits: usize,
    today: Option<Day>,
    /// The head state the last overlay was evaluated on, shared by every
    /// overlay of that head (spec 03 §13), with when it was last used.
    overlay_base: Mutex<Option<(Arc<OverlayBase>, Instant)>>,
    /// Serve overlays from a post-batch snapshot (`Mode::Reconstructed`)
    /// instead of the index (tests comparing both).
    reconstructed_overlays: bool,
    /// How long before a request a head confirmed by a listing or a local
    /// commit still serves it as the latest (zero: every latest read lists).
    max_staleness: Duration,
}

impl std::fmt::Debug for QueryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryEngine")
            .field("commits", &self.commits.lock().entries.len())
            .field("max_cached_commits", &self.max_cached_commits)
            .field("today", &self.today)
            .field("max_staleness", &self.max_staleness)
            .finish_non_exhaustive()
    }
}

fn require(identity: &Identity, p: Permission) -> Result<()> {
    if identity.permissions.contains(&p) {
        Ok(())
    } else {
        Err(NormaError::new(
            ErrorCode::Forbidden,
            format!("the {p:?} permission is required"),
        ))
    }
}

impl QueryEngine {
    /// An engine over `store`.
    #[must_use]
    pub fn new(store: Arc<DatabaseStore>) -> Self {
        Self {
            store,
            commits: Mutex::new(CommitCache::default()),
            row_cache: Arc::new(RowCache::default()),
            eligibility: Arc::new(EligibilityCache::new(DEFAULT_ELIGIBILITY_CACHE_BYTES)),
            max_cached_commits: DEFAULT_MAX_CACHED_COMMITS,
            today: None,
            overlay_base: Mutex::new(None),
            reconstructed_overlays: false,
            max_staleness: Duration::ZERO,
        }
    }

    /// Lets a read without `tx` serve the newest head this engine's store
    /// confirmed (by a listing or by committing it) up to `max` before the
    /// request, without listing the manifest log again. Zero, the default,
    /// lists on every such read; every response names the `tx` it served.
    #[must_use]
    pub fn with_max_staleness(mut self, max: Duration) -> Self {
        self.max_staleness = max;
        self
    }

    /// Serves overlay reads from a full post-batch snapshot
    /// (`Mode::Reconstructed`, the pre-index path) instead of the head's
    /// index with the overlay's segments and patches on top. Both give the
    /// same results; tests use this to check it.
    #[doc(hidden)]
    #[must_use]
    pub fn with_reconstructed_overlays(mut self) -> Self {
        self.reconstructed_overlays = true;
        self
    }

    /// Bounds the number of adopted commits kept (at least 1). The least
    /// recently used commit beyond the bound is dropped and its manifest's
    /// pinned files are released.
    #[must_use]
    pub fn with_max_cached_commits(mut self, max: usize) -> Self {
        self.max_cached_commits = max.max(1);
        self
    }

    /// Bounds the bytes of the stage 1 cache, which keeps the eligibility
    /// of each segment under each read for every later query (zero
    /// disables it).
    #[must_use]
    pub fn with_eligibility_cache_bytes(mut self, max_bytes: u64) -> Self {
        self.eligibility = Arc::new(EligibilityCache::new(max_bytes));
        self
    }

    /// The counters of the stage 1 cache.
    #[must_use]
    pub fn eligibility_cache_stats(&self) -> EligibilityCacheStats {
        self.eligibility.stats()
    }

    /// The number of adopted commits currently kept.
    pub fn cached_commits(&self) -> usize {
        self.commits.lock().entries.len()
    }

    /// The adopted commit at `tx`, if kept (does not count as a use).
    pub fn cached_commit(&self, tx: Tx) -> Option<Arc<LoadedCommit>> {
        self.commits
            .lock()
            .entries
            .get(&tx)
            .map(|(c, _)| Arc::clone(c))
    }

    /// Fixes the date used when a request has no `as_of` (tests).
    #[must_use]
    pub fn with_today(mut self, today: Day) -> Self {
        self.today = Some(today);
        self
    }

    /// The store.
    pub fn store(&self) -> &Arc<DatabaseStore> {
        &self.store
    }

    /// Drops every adopted commit and releases their manifests' pinned
    /// files.
    pub fn clear_cache(&self) {
        let dropped: Vec<Arc<LoadedCommit>> = {
            let mut cache = self.commits.lock();
            cache.entries.drain().map(|(_, (c, _))| c).collect()
        };
        self.eligibility.clear();
        for c in dropped {
            self.store.cache().unpin_manifest_set(c.manifest_sha256);
        }
        drop(self.overlay_base.lock().take());
    }

    /// Drops the kept overlay base (the head state shared by overlays and
    /// head reads); the next overlay or head read loads it again. Returns
    /// whether one was kept.
    pub fn clear_overlay_base(&self) -> bool {
        let dropped = self.overlay_base.lock().take();
        dropped.is_some()
    }

    /// Drops the kept overlay base when it has not been used for
    /// `max_idle`, releasing its memory on an idle engine. Returns whether
    /// it was dropped.
    pub fn evict_idle_overlay_base(&self, max_idle: Duration) -> bool {
        let dropped = {
            let mut slot = self.overlay_base.lock();
            if slot
                .as_ref()
                .is_some_and(|(_, used)| used.elapsed() >= max_idle)
            {
                slot.take()
            } else {
                None
            }
        };
        dropped.is_some()
    }

    /// Whether an overlay base is kept.
    pub fn has_overlay_base(&self) -> bool {
        self.overlay_base.lock().is_some()
    }

    /// The state at the head `manifest` (stored hash `sha`), shared with
    /// overlay evaluation: the base kept from the last overlay or head read
    /// when it is the same head, advanced from it with the rows of the
    /// commits in between (O(those rows)) when it is an older head of the
    /// same chain, and loaded (O(database)) otherwise, off the Tokio
    /// workers.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `sha` is not the stored hash of `manifest`,
    /// and store errors loading the manifest, pack or segments.
    pub async fn head_overlay_base(
        &self,
        manifest: &Arc<Manifest>,
        sha: Sha256,
    ) -> Result<Arc<OverlayBase>> {
        self.overlay_base(manifest, sha).await
    }

    /// The overlay base of the head `manifest` (hash `sha`): kept from the
    /// last overlay when it is the same head, advanced from it across the
    /// commits in between when it is an older head of the same chain
    /// ([`OverlayBase::advanced`]), loaded otherwise.
    async fn overlay_base(
        &self,
        manifest: &Arc<Manifest>,
        sha: Sha256,
    ) -> Result<Arc<OverlayBase>> {
        let kept = {
            let mut slot = self.overlay_base.lock();
            match slot.as_mut() {
                Some((b, used)) if b.tx() == manifest.tx && b.manifest_sha256() == sha => {
                    *used = Instant::now();
                    return Ok(Arc::clone(b));
                }
                Some((b, _)) => Some(Arc::clone(b)),
                None => None,
            }
        };
        let store = Arc::clone(&self.store);
        let m = Arc::clone(manifest);
        let handle = tokio::runtime::Handle::current();
        let base = Arc::new(
            off_worker("overlay base load", move || {
                handle.block_on(async {
                    let advanced = match &kept {
                        Some(prev) => prev.advanced(&store, &m, sha).await?,
                        None => None,
                    };
                    drop(kept);
                    match advanced {
                        Some(next) => Ok(next),
                        None => OverlayBase::load(&store, &m, sha).await,
                    }
                })
            })
            .await?,
        );
        let replaced = self
            .overlay_base
            .lock()
            .replace((Arc::clone(&base), Instant::now()));
        drop(replaced);
        Ok(base)
    }

    /// The post-batch snapshot of an overlay (`Mode::Reconstructed`, see
    /// [`with_reconstructed_overlays`](Self::with_reconstructed_overlays)):
    /// the base's state advanced with the overlay's segments.
    async fn overlay_snapshot(
        &self,
        base: &OverlayBase,
        ov: &EvaluatedOverlay,
        policy: SupersessionPolicy,
    ) -> Result<DatabaseSnapshot> {
        let mut snap = base.snapshot().convert::<Layered>();
        snap.set_supersession_policy(policy);
        snap.advance_as_of(ov.tx)?;
        match &ov.rebuilt_main {
            Some((id, data, _)) => snap.apply_segment_data(*id, data),
            None => {
                let data =
                    load_segment_data(&self.store, &ov.main_segment, LoadScope::Metadata).await?;
                snap.apply_segment_data(ov.main_segment.id, &data);
            }
        }
        if let Some((id, data, _)) = &ov.trigger_segment_data {
            snap.apply_segment_data(*id, data);
        }
        Ok(snap)
    }

    async fn load(&self, manifest: Arc<Manifest>, sha: Sha256) -> Result<Arc<LoadedCommit>> {
        let tx = manifest.tx;
        let (prior_segments, prior_pack) = {
            let mut cache = self.commits.lock();
            if let Some(c) = cache.get(tx) {
                if c.manifest_sha256 == sha {
                    return Ok(c);
                }
            }
            let mut segs = BTreeMap::new();
            for (c, _) in cache.entries.values() {
                for (k, s) in c.segment_map() {
                    segs.entry(k).or_insert_with(|| Arc::clone(s));
                }
            }
            let pack = cache
                .latest()
                .filter(|c| c.pack.hash() == manifest.pack.sha256)
                .map(|c| (Arc::clone(&c.pack), Arc::clone(&c.analyzers)));
            drop(cache);
            (segs, pack)
        };
        let c = Arc::new(
            LoadedCommit::load_incremental(
                Arc::clone(&self.store),
                manifest,
                sha,
                &prior_segments,
                prior_pack,
                Arc::clone(&self.row_cache),
            )
            .await?,
        );
        drop(prior_segments);
        let evicted = self.commits.lock().insert(&c, self.max_cached_commits);
        for old in evicted {
            if old.manifest_sha256 != c.manifest_sha256 {
                self.store.cache().unpin_manifest_set(old.manifest_sha256);
            }
        }
        Ok(c)
    }

    /// The commit at `tx` if its manifest and every file it names are
    /// still present.
    async fn exact(&self, tx: Tx) -> Result<Option<Arc<LoadedCommit>>> {
        let cached = self.commits.lock().get(tx);
        if let Some(c) = cached {
            return Ok(Some(c));
        }
        let Ok((manifest, sha)) = self.store.read_manifest_arc(tx).await else {
            return Ok(None);
        };
        let client = self.store.client();
        let mut checks = Vec::new();
        for f in manifest.files() {
            checks.push(async move {
                matches!(client.head(&f.path).await, Ok(meta) if meta.size == f.size)
            });
        }
        let mut checks = futures::stream::iter(checks).buffer_unordered(RETAINED_CHECK_CONCURRENCY);
        while let Some(present) = checks.next().await {
            if !present {
                return Ok(None);
            }
        }
        drop(checks);
        match self.load(manifest, sha).await {
            Ok(c) => Ok(Some(c)),
            Err(e) if e.code() == ErrorCode::Corrupt || is_missing_object(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The head a read of `params` resolves against: the known head when
    /// the request names a commit at or below it (no discovery), else the
    /// store's latest head, confirmed no earlier than `max_staleness`
    /// before this request (one listing shared by concurrent reads, or
    /// none within that window).
    async fn head(&self, params: &ReadParams) -> Result<Head> {
        let started = Instant::now();
        if let (Some(tx), Some(known)) = (params.tx, self.store.known_head()) {
            if tx <= known.0.tx {
                return Ok(known);
            }
        }
        let fresh_since = started.checked_sub(self.max_staleness).unwrap_or(started);
        self.store
            .latest_head(fresh_since)
            .await?
            .ok_or_else(|| NormaError::new(ErrorCode::NotFound, "the manifest log is empty"))
    }

    async fn resolve_tx(&self, params: &ReadParams, head: &Manifest) -> Result<Tx> {
        if params.tx.is_some() && params.as_of_tx_time.is_some() {
            return Err(NormaError::invalid_request(
                "tx and as_of_tx_time are mutually exclusive",
            ));
        }
        let tx = if let Some(tx) = params.tx {
            tx
        } else if let Some(ts) = params.as_of_tx_time {
            self.store
                .resolve_tx_at_timestamp(ts)
                .await?
                .ok_or_else(|| {
                    NormaError::invalid_request("no commit at or before as_of_tx_time")
                })?
        } else {
            head.tx
        };
        if tx > head.tx {
            return Err(NormaError::new(
                ErrorCode::NotFound,
                format!("commit {tx} does not exist (head is {})", head.tx),
            ));
        }
        Ok(tx)
    }

    /// Whether state history still covers `tx` (spec 06 §11).
    async fn history_covers(&self, head: &Manifest, tx: Tx) -> Result<bool> {
        match head.settings.state_history {
            StateHistoryPolicy::Forever => Ok(true),
            StateHistoryPolicy::Seconds(n) => {
                let micros = i64::try_from(n)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000_000);
                let cutoff = head.committed_at.0.saturating_sub(micros);
                let oldest = self
                    .store
                    .resolve_tx_at_timestamp(normadb_types::TimestampUs(cutoff))
                    .await
                    .ok()
                    .flatten();
                Ok(oldest.is_some_and(|o| tx >= o))
            }
        }
    }

    pub(crate) async fn open(
        &self,
        identity: &Identity,
        params: &ReadParams,
        labels: Option<&[String]>,
        audit_replay: bool,
    ) -> Result<Opened> {
        require(identity, Permission::Read)?;
        let (head, head_sha) = self.head(params).await?;
        let tx = self.resolve_tx(params, &head).await?;
        let (commit, mut mode, mut level) = if tx == head.tx {
            (
                self.load(Arc::clone(&head), head_sha).await?,
                Mode::Index,
                ReplayLevel::Exact,
            )
        } else if let Some(c) = self.exact(tx).await? {
            (c, Mode::Index, ReplayLevel::Exact)
        } else if self.history_covers(&head, tx).await? {
            let commit = self.load(Arc::clone(&head), head_sha).await?;
            let snap = DatabaseSnapshot::load_as_of_with_policy(
                &self.store,
                &head,
                tx,
                SupersessionPolicy::from_pack(&commit.pack),
            )
            .await?;
            (
                commit,
                Mode::Reconstructed(Arc::new(snap)),
                ReplayLevel::Reconstructed,
            )
        } else {
            return Err(NormaError::new(
                ErrorCode::ReplayUnavailable,
                format!("commit {tx} is no longer retained and state history does not cover it"),
            ));
        };
        let mut commit = commit;
        if let Some(batch) = &params.overlay {
            if level != ReplayLevel::Exact {
                return Err(NormaError::new(
                    ErrorCode::ReplayUnavailable,
                    "an overlay needs a retained base commit",
                ));
            }
            let req = normadb_write::build::staging::load_built(&self.store, batch)
                .await?
                .ok_or_else(|| {
                    NormaError::new(ErrorCode::NotFound, format!("batch {batch} is not built"))
                })?;
            if req.base_tx != tx {
                return Err(NormaError::new(
                    ErrorCode::Conflict,
                    format!(
                        "batch {batch} was built on commit {}, not {tx}",
                        req.base_tx
                    ),
                ));
            }
            if req.pack_sha256 != commit.pack.hash() {
                return Err(NormaError::new(
                    ErrorCode::Conflict,
                    format!("batch {batch} was built with another pack"),
                ));
            }
            let base = self
                .overlay_base(&commit.manifest, commit.manifest_sha256)
                .await?;
            let ov =
                evaluate_overlay_sendable(Arc::clone(&self.store), Arc::clone(&base), req).await?;
            let overlaid = commit.with_overlay(&ov, batch.clone()).await?;
            if self.reconstructed_overlays {
                let policy = SupersessionPolicy::from_pack(&overlaid.pack);
                let snap = self.overlay_snapshot(&base, &ov, policy).await?;
                mode = Mode::Reconstructed(Arc::new(snap));
            }
            commit = Arc::new(overlaid);
            level = ReplayLevel::Overlay;
        }
        let requested = labels.or(params.labels.as_deref());
        let ctx = ReadContext {
            tx,
            as_of: resolve_as_of(
                params.as_of.as_deref(),
                self.today.unwrap_or_else(utc_today),
            )?,
            assertion_cutoff: resolve_assertion_cutoff(params.assertion_cutoff)?,
            labels: resolve_labels(
                &identity.labels,
                &identity.permissions,
                requested,
                audit_replay,
            )?,
            lifecycle: resolve_lifecycle(params.lifecycle.as_deref())?,
            min_tier_rank: resolve_min_tier(&commit.pack, params.min_tier.as_deref())?,
            min_tier: params.min_tier.clone(),
        };
        let mut view = View::new(commit, ctx, mode);
        view.entry_limit = level == ReplayLevel::Reconstructed;
        Ok(Opened {
            view: Arc::new(view),
            level,
        })
    }

    pub(crate) fn context(view: &View) -> ResponseContext {
        let c = &view.commit;
        ResponseContext {
            db_id: c.manifest.db_id,
            tx: view.ctx.tx,
            manifest_sha256: c.manifest_sha256,
            pack: PackEcho {
                id: c.pack.id().to_owned(),
                version: c.pack.version().to_owned(),
                sha256: c.pack.hash(),
            },
            as_of: view.ctx.as_of,
            assertion_cutoff: view.ctx.assertion_cutoff,
            lifecycle: view.ctx.lifecycle_list(),
            min_tier: view.ctx.min_tier.clone(),
            labels_sha256: view.ctx.labels_sha256(),
            overlay: c.overlay.clone(),
        }
    }

    /// Runs a query (spec 06 §2–§8).
    ///
    /// # Errors
    ///
    /// `forbidden` without the read permission, `invalid_request` for a
    /// malformed request, `not_found` / `replay_unavailable` when the
    /// commit cannot be served, and `corrupt` or store errors when the
    /// segments cannot be read.
    pub async fn query(&self, identity: &Identity, req: &QueryRequest) -> Result<QueryResponse> {
        self.run_query(identity, req, None, false).await
    }

    #[expect(
        clippy::disallowed_types,
        reason = "LRU cache and request memo are O(1) lookups; iteration order never affects output"
    )]
    async fn run_query(
        &self,
        identity: &Identity,
        req: &QueryRequest,
        labels: Option<&[String]>,
        audit_replay: bool,
    ) -> Result<QueryResponse> {
        validate_query(req)?;
        let opened = self
            .open(identity, &req.read_params(), labels, audit_replay)
            .await?;
        let view = &opened.view;
        stage1::validate_filter(view, &req.filter)?;
        let profile = resolve_profile(view, req)?;

        let nodes = if req.filter.nodes.is_empty() {
            None
        } else {
            let mut set = BTreeSet::new();
            for uri in &req.filter.nodes {
                if let Some(n) = view.resolve_uri(uri).await? {
                    set.extend(view.redirects.members(view.redirects.resolve(n)));
                }
            }
            Some(set)
        };
        let s1 = {
            let (view, filter) = (Arc::clone(view), req.filter.clone());
            let cache = Arc::clone(&self.eligibility);
            Arc::new(
                off_worker("stage 1", move || {
                    stage1::run(&view, &filter, nodes.as_ref(), &cache)
                })
                .await?,
            )
        };
        let fetched = stage2::prepare(view, &s1, &req.query, &req.retrieval).await?;
        let s2 = {
            let (view, s1) = (Arc::clone(view), Arc::clone(&s1));
            let (query, retrieval) = (req.query.clone(), req.retrieval.clone());
            off_worker("stage 2", move || {
                stage2::run(&view, &s1, &query, &retrieval, &fetched)
            })
            .await?
        };
        let mut cands = stage3::score(view, &s2).await?;
        cands.truncate(stage3::window_len(&req.retrieval, cands.len()));
        let mut memo: HashMap<NodeId, bool> = HashMap::new();
        for c in &mut cands {
            let neg = match memo.get(&c.survivor) {
                Some(&n) => n,
                None => {
                    let n = stage4::has_negative(view, c.survivor).await?;
                    memo.insert(c.survivor, n);
                    n
                }
            };
            c.negative = neg;
        }
        stage3::apply_negative(view, &mut cands)?;
        let seeds = stage3::seeds(cands, &req.retrieval);
        let neg_per_seed = profile.map_or(DEFAULT_NEGATIVE_PER_SEED, |p| {
            usize::try_from(p.negative_per_seed).unwrap_or(usize::MAX)
        });
        let s4 = stage4::run(view, &seeds, profile, neg_per_seed).await?;
        let max_bytes = req.budget.resolved_max_bytes();
        let mut packed = stage5::run(view, &s2, &seeds, &s4, max_bytes, &req.projection).await?;
        packed.omitted.undated_versions = s1.undated_versions;

        let context = Self::context(view);
        let request_sha256 = request_sha256(req, view, profile)?;
        let token = ReplayToken {
            db_id: context.db_id,
            tx: context.tx,
            manifest_sha256: context.manifest_sha256,
            request_sha256,
            labels_sha256: context.labels_sha256,
        };
        let mut pack = EvidencePack {
            normadb: PACK_FORMAT.to_owned(),
            context,
            request_sha256,
            replay: ReplayInfo {
                level: opened.level,
                token: encode_token(&token)?,
            },
            items: packed.items,
            attached: packed.attached,
            omitted: packed.omitted,
            budget: BudgetReport {
                max_bytes,
                used_bytes: packed.used_bytes,
            },
            result_sha256: Sha256::digest(b""),
        };
        let mut canonical = canonical_pack(&pack)?;
        pack.result_sha256 = canonical.sha256();
        canonical.insert("result_sha256", &json_of(&pack.result_sha256)?)?;
        let layout = identity.has_permission(Permission::Audit)
            || identity.has_permission(Permission::Admin);
        let explain = req.explain.then(|| ExplainReport {
            segments_total: layout
                .then(|| u64::try_from(view.commit.segments.len()).unwrap_or(u64::MAX)),
            segments_pruned: layout.then_some(s1.pruned),
            eligible_versions: s1.eligible_versions,
            eligible_passages: s1.eligible_passages,
            candidates_per_channel: s2
                .channels
                .iter()
                .map(|c| {
                    (
                        c.name.clone(),
                        u64::try_from(c.hits.len()).unwrap_or(u64::MAX),
                    )
                })
                .collect(),
            lists_probed: layout.then_some(s2.lists_probed),
            graph_entries_read: view.counters.graph_entries_read.load(Ordering::Relaxed),
            hint_pruned_nodes: view.counters.untreated_nodes.load(Ordering::Relaxed),
        });
        Ok(QueryResponse {
            pack,
            explain,
            canonical,
        })
    }

    /// Replays a query with its token (spec 06 §9, spec 08 §5.4).
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`], plus `invalid_request` for a malformed
    /// token or a request that does not hash to it, `forbidden` when the
    /// labels do not match, and `replay_unavailable` when an exact replay's
    /// manifest changed.
    pub async fn replay(&self, identity: &Identity, req: &ReplayRequest) -> Result<ReplayResponse> {
        let token = decode_token(&req.token)?;
        let mut q = req.request.clone();
        if q.overlay.is_some() {
            return Err(NormaError::invalid_request(
                "an overlay query cannot be replayed",
            ));
        }
        match q.tx {
            None => q.tx = Some(token.tx),
            Some(t) if t != token.tx => {
                return Err(NormaError::invalid_request(
                    "the request's tx differs from the token's",
                ))
            }
            Some(_) => {}
        }
        q.as_of_tx_time = None;
        let labels = req.labels.as_deref().or(q.labels.as_deref());
        let QueryResponse {
            pack, canonical, ..
        } = self.run_query(identity, &q, labels, true).await?;
        if pack.context.db_id != token.db_id {
            return Err(NormaError::invalid_request(
                "the token names another database",
            ));
        }
        if pack.context.labels_sha256 != token.labels_sha256 {
            return Err(NormaError::new(
                ErrorCode::Forbidden,
                "the labels do not hash to the token's labels_sha256",
            ));
        }
        if pack.request_sha256 != token.request_sha256 {
            return Err(NormaError::invalid_request(
                "the request does not hash to the token's request_sha256",
            ));
        }
        if pack.replay.level == ReplayLevel::Exact
            && pack.context.manifest_sha256 != token.manifest_sha256
        {
            return Err(NormaError::new(
                ErrorCode::ReplayUnavailable,
                format!("the manifest of commit {} has another hash", token.tx),
            ));
        }
        let matches = req.expect_result_sha256.map(|h| h == pack.result_sha256);
        Ok(ReplayResponse {
            pack,
            matches,
            canonical,
        })
    }

    /// Resolves URIs and node IDs to their versions (spec 06 §10).
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`] for the read context; `corrupt` or store
    /// errors when rows or texts cannot be read.
    pub async fn lookup(&self, identity: &Identity, req: &LookupRequest) -> Result<LookupResponse> {
        let opened = self.open(identity, &req.read_params(), None, false).await?;
        let view = &opened.view;
        let mut targets: Vec<Option<NodeId>> = Vec::new();
        for uri in &req.uris {
            targets.push(view.resolve_uri(uri).await?);
        }
        targets.extend(req.node_ids.iter().map(|&n| Some(n)));
        let results = crate::lookup::results(view, targets, req).await?;
        Ok(LookupResponse {
            context: Self::context(view),
            results,
        })
    }

    /// Returns exact spans of eligible versions (spec 06 §10).
    ///
    /// Spans are read with bounded concurrency and returned in request
    /// order.
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`] for the read context; `invalid_request`
    /// for a span outside its version's text; `corrupt` or store errors
    /// when the text cannot be read.
    pub async fn text(&self, identity: &Identity, req: &TextRequest) -> Result<TextResponse> {
        let opened = self.open(identity, &req.read_params(), None, false).await?;
        let view = &opened.view;
        let mut reads = Vec::with_capacity(req.spans.len());
        for s in &req.spans {
            reads.push(async move {
                let Some((vr, _)) = view.find_eligible_version(s.version_id) else {
                    return Ok(None);
                };
                let text = view.span_text(vr, s.byte_start, s.byte_len).await?;
                Ok::<_, NormaError>(Some(TextSpanOut { span: *s, text }))
            });
        }
        let spans: Vec<Option<TextSpanOut>> = futures::stream::iter(reads)
            .buffered(TEXT_SPAN_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(TextResponse {
            context: Self::context(view),
            spans,
        })
    }

    /// One hop of the graph, paged (spec 06 §10). A cursor is bound to its
    /// traversal and read context, and pins the commit and valid-time day
    /// of the first page when the request leaves them out.
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`] for the read context; `invalid_request`
    /// for a bad `limit`, an unknown edge kind or a cursor of another
    /// traversal or read context.
    pub async fn traverse(
        &self,
        identity: &Identity,
        req: &TraverseRequest,
    ) -> Result<TraverseResponse> {
        let limit = req.limit.unwrap_or(DEFAULT_TRAVERSE_PAGE);
        if limit == 0 || limit > MAX_TRAVERSE_PAGE {
            return Err(NormaError::invalid_request(format!(
                "limit must be 1 to {MAX_TRAVERSE_PAGE}"
            )));
        }
        if req.projection.include_facets {
            return Err(NormaError::invalid_request(
                "include_facets applies to versions only; edges have no facets",
            ));
        }
        let max_bytes = req.budget.resolved()?;
        let cursor = req.cursor.as_deref().map(decode_cursor).transpose()?;
        let mut params = req.read_params();
        if let Some(c) = &cursor {
            if params.tx.is_none() && params.as_of_tx_time.is_none() {
                params.tx = Some(c.key.tx);
            }
            if params.as_of.is_none() {
                params.as_of = Some(c.key.as_of.to_iso_string().ok_or_else(foreign_cursor)?);
            }
        }
        let opened = self.open(identity, &params, None, false).await?;
        let view = &opened.view;
        let context = Self::context(view);
        let mut kinds = BTreeSet::new();
        for k in &req.edge_kinds {
            let def = view
                .pack()
                .edge_kind_by_name(k)
                .ok_or_else(|| NormaError::invalid_request(format!("unknown edge kind {k:?}")))?;
            kinds.insert(def.id);
        }
        let empty = |context| TraverseResponse {
            context,
            node: None,
            entries: Vec::new(),
            next_cursor: None,
        };
        let key = view.resolve_uri(&req.node).await?.map(|n| CursorKey {
            tx: context.tx,
            as_of: context.as_of,
            assertion_cutoff: context.assertion_cutoff,
            lifecycle: context.lifecycle.clone(),
            min_tier: context.min_tier.clone(),
            labels_sha256: context.labels_sha256,
            overlay: context.overlay.clone(),
            node: view.redirects.resolve(n),
            dir: format!("{:?}", req.direction),
            kinds: kinds.iter().copied().collect(),
        });
        let skip = match (cursor, &key) {
            (None, _) => 0,
            (Some(c), Some(key)) if c.key == *key => c.after,
            (Some(_), _) => return Err(foreign_cursor()),
        };
        let Some(key) = key else {
            return Ok(empty(context));
        };
        let survivor = key.node;
        let info = view.node_info(survivor).await?;
        if view.visibility(survivor, info.as_deref()) != Visibility::Visible {
            return Ok(empty(context));
        }
        let mut cursor = view
            .adjacency(
                survivor,
                req.direction,
                (!kinds.is_empty()).then_some(&kinds),
            )
            .await?;
        let want = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut entries = Vec::with_capacity(want.min(1_024));
        let mut rows = Vec::with_capacity(want.min(1_024));
        let mut next_cursor = None;
        let mut passed = 0u64;
        while let Some((eid, e)) = cursor.next_entry() {
            let Some(raw) = view.raw_entry(eid, &e) else {
                continue;
            };
            if let Some(nb) = raw.neighbour {
                view.node_info(view.redirects.resolve(nb)).await?;
            }
            let EntryClass::Traversable(far) = view.classify(survivor, &raw) else {
                continue;
            };
            if passed < skip {
                passed += 1;
                continue;
            }
            if entries.len() >= want {
                next_cursor = Some(encode_cursor(&key, passed)?);
                break;
            }
            passed += 1;
            let kind = view
                .pack()
                .edge_kind_by_id(raw.kind)
                .map(|k| k.name.clone())
                .unwrap_or_default();
            let e = view.edge_row(eid).await?;
            entries.push(TraverseEntry {
                edge_id: eid,
                kind,
                severity: raw.severity,
                far: view.node_out(far).await?,
                state: view.edge_state_out(&raw),
                evidence: e
                    .evidence
                    .filter(|s| view.find_eligible_version(s.version_id).is_some()),
                created_tx: e.created_tx,
                attrs: req.projection.include_attrs.select(&e.attrs),
                source: req.include_source.then(|| e.source.clone()),
                details: EdgeDetails::default(),
            });
            rows.push(e);
        }
        let mut details = view.edge_details_batch(&rows, &req.projection).await?;
        for entry in &mut entries {
            if let Some(d) = details.remove(&entry.edge_id) {
                entry.details = d;
            }
        }
        let fit = fitting(&entries, max_bytes)?;
        if fit < entries.len() {
            entries.truncate(fit);
            let after = skip.saturating_add(u64::try_from(fit).unwrap_or(u64::MAX));
            next_cursor = Some(encode_cursor(&key, after)?);
        }
        Ok(TraverseResponse {
            context,
            node: Some(view.node_out(survivor).await?),
            entries,
            next_cursor,
        })
    }
}

/// How many leading `rows` fit `max_bytes` of canonical row JSON together
/// (the first row always fits), the accounting of edge scan pages.
fn fitting<T: serde::Serialize>(rows: &[T], max_bytes: u32) -> Result<usize> {
    let max = u64::from(max_bytes);
    let mut used = 0u64;
    for (i, row) in rows.iter().enumerate() {
        let size = to_jcs_bytes(row)?.len() as u64;
        used = used.saturating_add(size);
        if i > 0 && used > max {
            return Ok(i);
        }
    }
    Ok(rows.len())
}

/// [`normadb_write::commit::evaluate_overlay_on`] on owned inputs, driven on a
/// blocking thread. Its future is not `Send` for every lifetime of its
/// borrowed arguments (a rustc limitation with higher-ranked lifetimes), so
/// awaiting it directly would make every read endpoint's future `!Send`
/// (and unusable from multi-threaded servers). The evaluation is CPU-bound
/// anyway; running it off the async workers costs nothing extra.
async fn evaluate_overlay_sendable(
    store: Arc<DatabaseStore>,
    base: Arc<OverlayBase>,
    req: CommitRequest,
) -> Result<EvaluatedOverlay> {
    let handle = tokio::runtime::Handle::current();
    off_worker("overlay evaluation", move || {
        handle.block_on(normadb_write::commit::evaluate_overlay_on(
            &store, &base, &req,
        ))
    })
    .await
}

fn resolve_profile<'a>(
    view: &'a View,
    req: &QueryRequest,
) -> Result<Option<&'a ClosureProfileDef>> {
    match &req.closure {
        Some(None) => Ok(None),
        Some(Some(r)) => view
            .pack()
            .closure_profile_by_name(&r.profile)
            .map(Some)
            .ok_or_else(|| {
                NormaError::invalid_request(format!("unknown closure profile {:?}", r.profile))
            }),
        None => Ok(view.pack().closure_profile_by_name("default")),
    }
}

/// The SHA-256 of the normalised request: defaults filled in, `tx`,
/// `as_of` and `assertion_cutoff` resolved (an absent cutoff and `null`
/// both become `null`), `labels` and `explain` left out.
fn request_sha256(
    req: &QueryRequest,
    view: &View,
    profile: Option<&ClosureProfileDef>,
) -> Result<Sha256> {
    let mut v = serde_json::to_value(req)
        .map_err(|e| NormaError::corrupt(format!("serialising the request: {e}")))?;
    let Value::Object(m) = &mut v else {
        return Err(NormaError::corrupt("request is not an object"));
    };
    m.remove("labels");
    m.remove("explain");
    m.remove("as_of_tx_time");
    m.insert("tx".into(), Value::from(view.ctx.tx.get()));
    m.insert(
        "as_of".into(),
        view.ctx
            .as_of
            .to_iso_string()
            .map_or(Value::Null, Value::String),
    );
    m.insert(
        "lifecycle".into(),
        serde_json::to_value(view.ctx.lifecycle_list())
            .map_err(|e| NormaError::corrupt(e.to_string()))?,
    );
    m.insert(
        "min_tier".into(),
        view.ctx.min_tier.clone().map_or(Value::Null, Value::String),
    );
    m.insert(
        "closure".into(),
        profile.map_or(Value::Null, |p| serde_json::json!({ "profile": p.name })),
    );
    m.insert(
        "budget".into(),
        serde_json::json!({ "max_bytes": req.budget.resolved_max_bytes() }),
    );
    if !m.contains_key("overlay") {
        m.insert("overlay".into(), Value::Null);
    }
    m.insert(
        "assertion_cutoff".into(),
        view.ctx
            .assertion_cutoff
            .and_then(Day::to_iso_string)
            .map_or(Value::Null, Value::String),
    );
    prefixed_jcs_sha256(b"", &v)
}
/// The `result_sha256` of a pack: the RFC 8785 hash of the pack without
/// its `result_sha256` member.
///
/// # Errors
///
/// `corrupt` when the pack cannot be serialised or canonicalised.
pub fn result_sha256(pack: &EvidencePack) -> Result<Sha256> {
    Ok(canonical_pack(pack)?.sha256())
}

/// The canonical members of a pack, without `result_sha256`.
fn canonical_pack(pack: &EvidencePack) -> Result<CanonicalObject> {
    let Value::Object(mut m) = json_of(pack)? else {
        return Err(NormaError::corrupt("the pack is not an object"));
    };
    m.remove("result_sha256");
    CanonicalObject::new(&m)
}

fn json_of<T: serde::Serialize>(value: &T) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|e| NormaError::corrupt(format!("serialising the pack: {e}")))
}
/// Encodes a replay token.
///
/// # Errors
///
/// Fails when the token cannot be canonicalised.
pub fn encode_token(t: &ReplayToken) -> Result<String> {
    Ok(b64url(&normadb_types::jcs::to_jcs_bytes(t)?))
}
/// Decodes a replay token.
///
/// # Errors
///
/// `invalid_request` when `s` is not base64url JSON of a replay token.
pub fn decode_token(s: &str) -> Result<ReplayToken> {
    let bytes = b64url_decode(s, "token")?;
    serde_json::from_slice(&bytes)
        .map_err(|e| NormaError::invalid_request(format!("malformed replay token: {e}")))
}

/// What a traverse cursor is bound to: the traversal and the resolved
/// read context, minus anything that depends on rows the caller cannot
/// see.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct CursorKey {
    tx: Tx,
    as_of: Day,
    assertion_cutoff: Option<Day>,
    lifecycle: Vec<Lifecycle>,
    min_tier: Option<String>,
    labels_sha256: Sha256,
    overlay: Option<BatchId>,
    node: NodeId,
    dir: String,
    kinds: Vec<u16>,
}

/// A cursor document: the traversal key and how many traversable entries
/// were already returned (hidden entries never count).
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorDoc<K> {
    key: K,
    after: u64,
}

fn encode_cursor(key: &CursorKey, after: u64) -> Result<String> {
    let doc = CursorDoc { key, after };
    Ok(b64url(&normadb_types::jcs::to_jcs_bytes(&doc)?))
}

#[cold]
#[inline(never)]
fn foreign_cursor() -> NormaError {
    NormaError::invalid_request("the cursor does not belong to this traversal")
}

fn decode_cursor(s: &str) -> Result<CursorDoc<CursorKey>> {
    let bytes = b64url_decode(s, "cursor")?;
    serde_json::from_slice(&bytes).map_err(|_| foreign_cursor())
}
