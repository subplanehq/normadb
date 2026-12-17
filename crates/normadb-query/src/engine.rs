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
use normadb_canonical::VersionRow;
use normadb_pack::model::ClosureProfileDef;
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::jcs::jcs_sha256;
use normadb_types::{
    effective_intervals, Day, ErrorCode, Identity, NodeId, NormaError, Permission, Result, Sha256,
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
use crate::state::LoadedCommit;
use crate::types::{
    day_or_null, BudgetReport, EffectiveInterval, EvidencePack, ExplainReport,
    LookupCurrentVersion, LookupHistoryVersion, LookupRequest, LookupResponse, LookupResult,
    LookupVersion, PackEcho, QueryRequest, QueryResponse, ReadParams, ReplayInfo, ReplayLevel,
    ReplayRequest, ReplayResponse, ReplayToken, ResponseContext, TextRequest, TextResponse,
    TextSpanOut, TraverseEntry, TraverseRequest, TraverseResponse, DEFAULT_TRAVERSE_PAGE,
    MAX_TRAVERSE_PAGE,
};
use crate::util::{b64url, b64url_decode};
use crate::view::{EntryClass, Mode, VRef, VState, View, Visibility};
use crate::{stage1, stage2, stage3, stage4, stage5};

/// The `normadb` member of every pack.
pub const PACK_FORMAT: &str = "0.1";
/// Negative treatments kept per seed when the request has no closure.
const DEFAULT_NEGATIVE_PER_SEED: usize = 3;
/// Largest `retrieval.top_k`.
const MAX_TOP_K: u32 = 100;
/// Largest `retrieval.candidates`.
const MAX_CANDIDATES: u32 = 2_000;
/// The most version texts a lookup reads at once.
const LOOKUP_TEXT_CONCURRENCY: usize = 16;
/// The most spans a text request reads at once.
const TEXT_SPAN_CONCURRENCY: usize = 16;
/// The most object `HEAD`s issued at once when checking that a retained
/// commit's files are all still present.
const RETAINED_CHECK_CONCURRENCY: usize = 32;

/// Commits an engine keeps adopted by default.
pub const DEFAULT_MAX_CACHED_COMMITS: usize = 4;

/// A view opened for one request.
pub(crate) struct Opened {
    pub(crate) view: View,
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
    max_cached_commits: usize,
    today: Option<Day>,
    /// The head state the last overlay was evaluated on, shared by every
    /// overlay of that head (spec 03 §13), with when it was last used.
    overlay_base: Mutex<Option<(Arc<OverlayBase>, Instant)>>,
    /// Serve overlays from a post-batch snapshot (`Mode::Reconstructed`)
    /// instead of the index (tests comparing both).
    reconstructed_overlays: bool,
}

impl std::fmt::Debug for QueryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryEngine")
            .field("commits", &self.commits.lock().entries.len())
            .field("max_cached_commits", &self.max_cached_commits)
            .field("today", &self.today)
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
            max_cached_commits: DEFAULT_MAX_CACHED_COMMITS,
            today: None,
            overlay_base: Mutex::new(None),
            reconstructed_overlays: false,
        }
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
    /// when it is the same head, loaded (O(database), off the Tokio
    /// workers) otherwise.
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
    /// last overlay when it is the same head, loaded otherwise.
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
                    Some(Arc::clone(b))
                }
                _ => None,
            }
        };
        if let Some(b) = kept {
            return Ok(b);
        }
        let store = Arc::clone(&self.store);
        let m = Arc::clone(manifest);
        let handle = tokio::runtime::Handle::current();
        let base = Arc::new(
            off_workers("overlay base load", move || {
                handle.block_on(OverlayBase::load(&store, &m, sha))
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
            Err(e) if e.code() == ErrorCode::Corrupt || e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The head manifest, checked against its predecessor when that is
    /// still retained.
    async fn read_head(&self) -> Result<(Manifest, Sha256)> {
        match self.store.read_head(None).await {
            Ok(h) => Ok(h),
            Err(e) if e.code() == ErrorCode::NotFound => {
                let tx = self.store.find_head_tx(None).await?.ok_or_else(|| {
                    NormaError::new(ErrorCode::NotFound, "the manifest log is empty")
                })?;
                let (m, h) = self.store.read_manifest_arc(tx).await?;
                Ok(((*m).clone(), h))
            }
            Err(e) => Err(e),
        }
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
        let (head, head_sha) = self.read_head().await?;
        let head = Arc::new(head);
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
        Ok(Opened { view, level })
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
        let s1 = Arc::new(stage1::run(view, &req.filter, nodes.as_ref())?);
        let fetched = stage2::prepare(view, &s1, &req.query, &req.retrieval).await?;
        let s2 = stage2::run(view, &s1, &req.query, &req.retrieval, &fetched)?;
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
        let mut packed = stage5::run(view, &s2, &seeds, &s4, max_bytes).await?;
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
        pack.result_sha256 = result_sha256(&pack)?;
        let explain = req.explain.then(|| ExplainReport {
            segments_total: u64::try_from(view.commit.segments.len()).unwrap_or(u64::MAX),
            segments_pruned: s1.pruned,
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
            lists_probed: s2.lists_probed,
            graph_entries_read: view.counters.graph_entries_read.load(Ordering::Relaxed),
            hint_pruned_nodes: view.counters.hint_pruned.load(Ordering::Relaxed),
        });
        Ok(QueryResponse { pack, explain })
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
        let resp = self.run_query(identity, &q, labels, true).await?;
        let pack = resp.pack;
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
        Ok(ReplayResponse { pack, matches })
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
        let mut results = Vec::with_capacity(targets.len());
        for t in targets {
            results.push(match t {
                None => None,
                Some(n) => lookup_one(view, n, req).await?,
            });
        }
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

    /// One hop of the graph, paged (spec 06 §10).
    ///
    /// # Errors
    ///
    /// As [`QueryEngine::query`] for the read context; `invalid_request`
    /// for a bad `limit`, an unknown edge kind or a foreign cursor.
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
        let opened = self.open(identity, &req.read_params(), None, false).await?;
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
        let Some(n) = view.resolve_uri(&req.node).await? else {
            return Ok(empty(context));
        };
        let survivor = view.redirects.resolve(n);
        let info = view.node_info(survivor).await?;
        if view.visibility(survivor, info.as_deref()) != Visibility::Visible {
            return Ok(empty(context));
        }
        let key = CursorKey {
            tx: view.ctx.tx,
            node: survivor,
            dir: format!("{:?}", req.direction),
            kinds: kinds.iter().copied().collect(),
        };
        let skip = match &req.cursor {
            None => 0,
            Some(c) => decode_cursor(c, &key)?,
        };
        let mut cursor = view
            .adjacency(
                survivor,
                req.direction,
                (!kinds.is_empty()).then_some(&kinds),
            )
            .await?;
        let mut consumed = 0u64;
        while consumed < skip {
            if cursor.next_entry().is_none() {
                break;
            }
            consumed += 1;
        }
        let want = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut entries = Vec::with_capacity(want.min(1_024));
        let mut next_cursor = None;
        while let Some((eid, e)) = cursor.next_entry() {
            let before = consumed;
            consumed += 1;
            let Some(raw) = view.raw_entry(eid, &e) else {
                continue;
            };
            if let Some(nb) = raw.neighbour {
                view.node_info(view.redirects.resolve(nb)).await?;
            }
            let EntryClass::Traversable(far) = view.classify(survivor, &raw) else {
                continue;
            };
            if entries.len() >= want {
                next_cursor = Some(encode_cursor(&key, before)?);
                break;
            }
            let kind = view
                .pack()
                .edge_kind_by_id(raw.kind)
                .map(|k| k.name.clone())
                .unwrap_or_default();
            let e = view.edge_row(eid).await?;
            let evidence = e.as_ref().and_then(|r| {
                r.evidence
                    .filter(|s| view.find_eligible_version(s.version_id).is_some())
            });
            let attrs = req
                .include_attrs
                .then(|| e.map_or_else(BTreeMap::new, |r| r.attrs.clone()));
            entries.push(TraverseEntry {
                edge_id: eid,
                kind,
                severity: raw.severity,
                far: view.node_out(far).await?,
                state: view.edge_state_out(&raw),
                evidence,
                attrs,
            });
        }
        Ok(TraverseResponse {
            context,
            node: Some(view.node_out(survivor).await?),
            entries,
            next_cursor,
        })
    }
}

async fn lookup_one(view: &View, n: NodeId, req: &LookupRequest) -> Result<Option<LookupResult>> {
    let survivor = view.redirects.resolve(n);
    let Some(info) = view.node_info(survivor).await? else {
        return Ok(None);
    };
    let mut versions: Vec<(VRef, VState)> = view
        .survivor_versions(survivor)
        .into_iter()
        .filter_map(|v| {
            let s = if req.history {
                view.visible_any_time_vstate(v)
            } else {
                view.eligible_vstate(v)
            };
            s.map(|s| (v, s))
        })
        .collect();
    if versions.is_empty() && view.visibility(survivor, Some(&info)) != Visibility::Visible {
        return Ok(None);
    }
    versions.sort_by(|(va, sa), (vb, sb)| {
        sa.valid_from
            .cmp(&sb.valid_from)
            .then(sa.asserted_at.cmp_asc_nulls_last(sb.asserted_at))
            .then(va.vid.cmp(&vb.vid))
    });
    let refs: Vec<VRef> = versions.iter().map(|(v, _)| *v).collect();
    let rows = view.version_rows(&refs).await?;
    let kept: Vec<((VRef, VState), Arc<VersionRow>)> = versions
        .into_iter()
        .zip(rows)
        .filter(|(_, row)| req.variants.is_empty() || req.variants.contains(&row.variant))
        .collect();
    let texts: Vec<Option<String>> = if req.include_text {
        let reads: Vec<_> = kept.iter().map(|((v, _), _)| view.full_text(*v)).collect();
        let read: Vec<(String, u32)> = futures::stream::iter(reads)
            .buffered(LOOKUP_TEXT_CONCURRENCY)
            .try_collect()
            .await?;
        read.into_iter().map(|(t, _)| Some(t)).collect()
    } else {
        vec![None; kept.len()]
    };
    let mut out = Vec::with_capacity(kept.len());
    for (((v, s), row), text) in kept.into_iter().zip(texts) {
        if req.history {
            let effective = effective_intervals(
                s.valid_from,
                s.valid_to,
                s.asserted_at,
                &s.shadows,
                view.ctx.assertion_cutoff,
            )
            .into_iter()
            .map(|(f, t)| EffectiveInterval {
                from: day_or_null(f),
                to: day_or_null(t),
            })
            .collect();
            out.push(LookupVersion::History(LookupHistoryVersion {
                version_id: row.version_id,
                variant: row.variant.clone(),
                title: row.title.clone(),
                void: s.void,
                valid_from: s.valid_from,
                valid_to: s.valid_to,
                asserted_at: s.asserted_at,
                effective,
                lifecycle: s.lifecycle,
                tier: s.tier.clone(),
                flags: view.flag_names(s.flags),
                text_sha256: row.text_sha256,
                source: row.source.clone(),
                text,
            }));
        } else {
            let version = view.version_out(v, &s).await?;
            out.push(LookupVersion::Current(LookupCurrentVersion {
                version,
                text,
            }));
        }
    }
    Ok(Some(LookupResult {
        node: view.node_out(survivor).await?,
        versions: out,
    }))
}

/// Runs `f` on a blocking thread, off the async workers. A panic in `f` is
/// resumed here.
async fn off_workers<T: Send + 'static>(
    what: &'static str,
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(NormaError::new(
            ErrorCode::Unavailable,
            format!("{what} was cancelled: {e}"),
        )),
    }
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
    off_workers("overlay evaluation", move || {
        handle.block_on(normadb_write::commit::evaluate_overlay_on(
            &store, &base, &req,
        ))
    })
    .await
}

fn validate_query(req: &QueryRequest) -> Result<()> {
    let has_text = req.query.text.as_deref().is_some_and(|t| !t.is_empty());
    if !has_text && req.query.vectors.is_empty() {
        return Err(NormaError::invalid_request(
            "a query needs query.text or query.vectors",
        ));
    }
    let r = &req.retrieval;
    if r.top_k == 0 || r.top_k > MAX_TOP_K {
        return Err(NormaError::invalid_request(format!(
            "retrieval.top_k must be 1 to {MAX_TOP_K}"
        )));
    }
    if r.candidates < r.top_k || r.candidates > MAX_CANDIDATES {
        return Err(NormaError::invalid_request(format!(
            "retrieval.candidates must be top_k to {MAX_CANDIDATES}"
        )));
    }
    if r.passages_per_version == 0 {
        return Err(NormaError::invalid_request(
            "retrieval.passages_per_version must be at least 1",
        ));
    }
    if r.nprobe == Some(0) {
        return Err(NormaError::invalid_request(
            "retrieval.nprobe must be at least 1",
        ));
    }
    Ok(())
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
    jcs_sha256(&v)
}
/// The `result_sha256` of a pack: the RFC 8785 hash of the pack without
/// its `result_sha256` member.
///
/// # Errors
///
/// `corrupt` when the pack cannot be serialised or canonicalised.
pub fn result_sha256(pack: &EvidencePack) -> Result<Sha256> {
    let mut v = serde_json::to_value(pack)
        .map_err(|e| NormaError::corrupt(format!("serialising the pack: {e}")))?;
    if let Value::Object(m) = &mut v {
        m.remove("result_sha256");
    }
    jcs_sha256(&v)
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

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct CursorKey {
    tx: Tx,
    node: NodeId,
    dir: String,
    kinds: Vec<u16>,
}

/// A cursor document: the traversal key and the entries consumed. Borrows
/// the key, so encoding a page cursor copies nothing
/// (`own-borrow-over-clone`); the canonical (JCS) bytes are unchanged.
#[derive(serde::Serialize)]
struct CursorDoc<'a> {
    #[serde(flatten)]
    key: &'a CursorKey,
    after: u64,
}

fn encode_cursor(key: &CursorKey, after: u64) -> Result<String> {
    let doc = CursorDoc { key, after };
    Ok(b64url(&normadb_types::jcs::to_jcs_bytes(&doc)?))
}

fn decode_cursor(s: &str, key: &CursorKey) -> Result<u64> {
    let bytes = b64url_decode(s, "cursor")?;
    let mut doc: BTreeMap<String, Value> = serde_json::from_slice(&bytes)
        .map_err(|e| NormaError::invalid_request(format!("malformed cursor: {e}")))?;
    let after = doc.remove("after").as_ref().and_then(Value::as_u64);
    let k: Option<CursorKey> =
        serde_json::from_value(Value::Object(doc.into_iter().collect())).ok();
    match (after, k) {
        (Some(a), Some(k)) if k == *key => Ok(a),
        _ => Err(NormaError::invalid_request(
            "the cursor does not belong to this traversal",
        )),
    }
}
