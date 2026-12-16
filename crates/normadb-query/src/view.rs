//! The read view: one loaded commit seen through one read context.
//!
//! A view answers every question the stages ask — the state of a version,
//! whether it is eligible, a node's identity after redirects, a version's
//! row and text, a node's adjacency — in one of two modes:
//!
//! * **Index**: state from the sidecars and state patches of the pinned
//!   manifest (exact and overlay reads);
//! * **Reconstructed**: state from the canonical state tables as of the
//!   requested commit (spec 06 §11), over the head's segments.

use std::cmp::Reverse;
#[expect(
    clippy::disallowed_types,
    reason = "row caches are mutex-guarded O(1) lookups by ID; iteration order never escapes"
)]
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use futures::{StreamExt, TryStreamExt};
use normadb_canonical::{EdgeRow, PassageRow, VersionRow};
use normadb_pack::model::Direction;
use normadb_pack::{GraphPriorityInput, GraphPriorityKey};
use normadb_sidecar::{FetchedRanges, GraphEntry, PageSet, HAST_UNDATED};
use normadb_types::{
    effective_interval_around, erased_node_uri, Assertion, Day, EdgeId, EdgeOrd, ErrorCode,
    HiddenContextMode, Lifecycle, MentionId, NodeClass, NodeId, NormaError, Result, ShadowRecord,
    TargetType, VersionId, VersionOrd, ERASED_URI_PREFIX,
};
use normadb_write::build::DatabaseSnapshot;
use parking_lot::Mutex;
use roaring::RoaringBitmap;

use crate::context::{satisfied_acl_sets, ReadContext};
use crate::state::{FetchLimit, LoadedCommit, RedirectTable};
use crate::types::{day_or_null, EdgeStateOut, NodeOut, VersionOut};

/// The most graph entries a reconstructed read examines per node.
pub const RECONSTRUCTION_MAX_ENTRIES: usize = 65_536;

/// Segments whose graph slices are range-read at once by one adjacency
/// read (each read still waits for the view's [`FetchLimit`]).
const GRAPH_FETCH_CONCURRENCY: usize = 16;

/// No fetched graph bytes (a resident sidecar, or nothing to read).
static NO_RANGES: FetchedRanges = FetchedRanges::new();

static NO_PAGES: PageSet = PageSet::new();

const URI_LOOKUP_CONCURRENCY: usize = 16;

/// How state is resolved.
#[derive(Clone, Debug)]
pub(crate) enum Mode {
    /// From sidecars and patches.
    Index,
    /// From canonical state tables as of the requested commit.
    Reconstructed(Arc<DatabaseSnapshot>),
}

/// A version located in a segment.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct VRef {
    pub seg: usize,
    pub vord: VersionOrd,
    pub vid: VersionId,
}

/// The state of a version as the view sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VState {
    pub valid_from: Day,
    pub valid_to: Day,
    /// The current assertion day.
    pub asserted_at: Assertion,
    /// The version's current shadow records (empty outside every
    /// resolution set).
    pub shadows: Vec<ShadowRecord>,
    /// Whether the version is void (immutable).
    pub void: bool,
    pub lifecycle: Lifecycle,
    pub tier_rank: u8,
    pub tier: Option<String>,
    pub flags: u32,
    pub acl: u32,
    pub gone: bool,
}

/// What a caller can see of a node.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Visibility {
    /// At least one eligible version, or a container or entity node.
    Visible,
    /// A version eligible in every respect but its ACL set.
    AclHidden,
    /// Nothing.
    Hidden,
}

/// A node's identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeInfo {
    pub node_id: NodeId,
    pub uri: String,
    pub kind: String,
    pub scope: String,
    pub class: NodeClass,
    pub authority: u16,
}

/// A graph entry with its permanent edge ID and (possibly reconstructed)
/// state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawEntry {
    pub edge_id: EdgeId,
    pub kind: u16,
    pub neighbour: Option<NodeId>,
    pub valid_from: Day,
    pub valid_to: Day,
    pub asserted_at: Assertion,
    pub end_asserted_at: Assertion,
    pub acl: u32,
    pub flags: u32,
    pub lifecycle: Lifecycle,
    pub tier: u8,
    pub severity: u8,
    /// The mention the edge targets (`dst_mention`), if any.
    pub mention: Option<MentionId>,
}

/// The classification of a graph entry under the read context.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum EntryClass {
    /// Traversable to this far survivor.
    Traversable(NodeId),
    /// Eligible in every respect except the edge's or the target's ACL.
    AclHidden,
    /// Not traversable.
    No,
}

/// Counters for explain.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub graph_entries_read: AtomicU64,
    pub hint_pruned: AtomicU64,
}

/// A read view.
#[expect(
    clippy::disallowed_types,
    reason = "row caches are mutex-guarded O(1) lookups by ID; iteration order never escapes"
)]
pub(crate) struct View {
    pub commit: Arc<LoadedCommit>,
    pub ctx: ReadContext,
    pub satisfied: RoaringBitmap,
    pub mode: Mode,
    pub redirects: Arc<RedirectTable>,
    pub hidden_context: HiddenContextMode,
    pub counters: Counters,
    /// Whether graph reads are bounded by [`RECONSTRUCTION_MAX_ENTRIES`]
    /// (reconstructed replays).
    pub entry_limit: bool,
    nodes: Mutex<HashMap<NodeId, Option<Arc<NodeInfo>>>>,
    vrows: Mutex<HashMap<VersionId, Arc<VersionRow>>>,
    erows: Mutex<HashMap<EdgeId, Option<Arc<EdgeRow>>>>,
    /// The pack's negative edge kinds (see [`View::negative_kinds`]).
    negative_kinds: OnceLock<BTreeSet<u16>>,
    /// This read's bound on concurrent sidecar range reads, shared by
    /// every stage that range-reads.
    pub fetch_limit: FetchLimit,
}

impl View {
    /// A view of `commit` under `ctx`.
    #[expect(
        clippy::disallowed_types,
        reason = "row caches are mutex-guarded O(1) lookups by ID; iteration order never escapes"
    )]
    pub(crate) fn new(commit: Arc<LoadedCommit>, ctx: ReadContext, mode: Mode) -> Self {
        let (satisfied, redirects) = match &mode {
            Mode::Index => (
                commit.acl_index().satisfied(&ctx.labels),
                Arc::clone(&commit.redirects),
            ),
            Mode::Reconstructed(snap) => {
                let mut targets = BTreeMap::new();
                for n in snap.nodes() {
                    if let Some(t) = snap.redirect_target(n.row.node_id) {
                        targets.insert(n.row.node_id, t);
                    }
                }
                (
                    satisfied_acl_sets(snap.acl_sets(), &ctx.labels),
                    Arc::new(RedirectTable::from_targets(&targets)),
                )
            }
        };
        let hidden_context = commit.settings().hidden_context;
        let entry_limit = matches!(mode, Mode::Reconstructed(_));
        Self {
            commit,
            ctx,
            satisfied,
            mode,
            redirects,
            hidden_context,
            entry_limit,
            counters: Counters::default(),
            nodes: Mutex::new(HashMap::new()),
            vrows: Mutex::new(HashMap::new()),
            erows: Mutex::new(HashMap::new()),
            negative_kinds: OnceLock::new(),
            fetch_limit: FetchLimit::default(),
        }
    }

    pub(crate) fn pack(&self) -> &normadb_pack::DomainPack {
        &self.commit.pack
    }

    pub(crate) fn snapshot(&self) -> Option<&DatabaseSnapshot> {
        match &self.mode {
            Mode::Index => None,
            Mode::Reconstructed(s) => Some(s),
        }
    }

    /// The state of the version at `vord` of segment `seg`; `None` when the
    /// version does not exist under the view.
    pub(crate) fn vstate(&self, seg: usize, vord: VersionOrd) -> Option<VState> {
        self.vstate_where(seg, vord, |_| true)
    }

    /// [`View::vstate`] gated by a scalar pre-check: `keep` sees the state
    /// with an empty shadow list (it must not depend on it), and the shadow
    /// list is materialised only for states it accepts. Saves a heap copy
    /// per rejected version on hot keys.
    pub(crate) fn vstate_where(
        &self,
        seg: usize,
        vord: VersionOrd,
        keep: impl FnOnce(&VState) -> bool,
    ) -> Option<VState> {
        let s = self.commit.segments.get(seg)?;
        match &self.mode {
            Mode::Index => {
                let b = &s.state_bitmaps;
                let v = vord.get();
                let void = b.void.contains(v);
                if let Some(ov) = s.patch.overrides.get(&v) {
                    let o = &ov.state;
                    let mut st = VState {
                        valid_from: o.valid_from,
                        valid_to: o.valid_to,
                        asserted_at: o.asserted_at,
                        shadows: Vec::new(),
                        void,
                        lifecycle: o.lifecycle,
                        tier_rank: o.tier,
                        tier: self.pack().tier_by_rank(o.tier).map(|t| t.name.clone()),
                        flags: o.flags,
                        acl: o.acl_set_id,
                        gone: o.gone,
                    };
                    if !keep(&st) {
                        return None;
                    }
                    st.shadows.clone_from(&ov.shadows);
                    return Some(st);
                }
                let (valid_from, valid_to) = s.temporal.validity(vord)?;
                let lifecycle = Lifecycle::ALL.into_iter().find(|l| {
                    b.lifecycle
                        .get(usize::from(l.as_u8()))
                        .is_some_and(|bm| bm.contains(v))
                })?;
                let (tier, tier_rank) = b
                    .tiers
                    .iter()
                    .find(|(_, _, bm)| bm.contains(v))
                    .map_or((None, 0), |(n, r, _)| (Some(n.clone()), *r));
                let flags = b
                    .flags
                    .iter()
                    .filter(|(_, bm)| bm.contains(v))
                    .fold(0u32, |m, (bit, _)| m | (1u32 << bit));
                let acl = b.acl_of(v);
                let mut st = VState {
                    valid_from,
                    valid_to,
                    asserted_at: s.temporal.asserted_at(v),
                    shadows: Vec::new(),
                    void,
                    lifecycle,
                    tier_rank,
                    tier,
                    flags,
                    acl,
                    gone: false,
                };
                if !keep(&st) {
                    return None;
                }
                st.shadows = s.temporal.shadows(v);
                Some(st)
            }
            Mode::Reconstructed(snap) => {
                let vid = s.rows.version_id(vord)?;
                let entry = snap.version(vid)?;
                let row = entry.row()?;
                let st = entry.state()?;
                let withdrawn = entry
                    .states
                    .first()
                    .is_some_and(|f| snap.is_withdrawn(&f.row.batch_id));
                let gone = withdrawn || snap.is_erased(TargetType::Version, vid.get());
                let tier = (!st.tier.is_empty()).then(|| st.tier.clone());
                let mut out = VState {
                    valid_from: st.valid_from,
                    valid_to: st.valid_to,
                    asserted_at: st.asserted_at,
                    shadows: Vec::new(),
                    void: row.void,
                    lifecycle: st.lifecycle,
                    tier_rank: self.pack().tier_by_name(&st.tier).unwrap_or(0),
                    tier,
                    flags: st.flags.bits(),
                    acl: st.acl_set_id.get(),
                    gone,
                };
                if !keep(&out) {
                    return None;
                }
                out.shadows = snap.shadows_for(vid).to_vec();
                Some(out)
            }
        }
    }

    /// Eligible under the read context, ACL aside (spec 01 §5.4): not gone,
    /// not void, effective at `(T, D, A)`, and in `L`.
    pub(crate) fn eligible_but_acl(&self, s: &VState) -> bool {
        !s.gone
            && !s.void
            && self
                .ctx
                .effective(s.valid_from, s.valid_to, s.asserted_at, &s.shadows)
            && self.ctx.lifecycle_ok(s.lifecycle)
            && self.ctx.tier_ok(s.tier_rank)
    }

    /// Eligible under the read context.
    pub(crate) fn eligible(&self, s: &VState) -> bool {
        self.eligible_but_acl(s) && self.satisfied.contains(s.acl)
    }

    /// The necessary conditions of [`View::eligible_but_acl`] that do not
    /// read the shadow list: a version failing this is never eligible.
    fn maybe_eligible_but_acl(&self, s: &VState) -> bool {
        !s.gone
            && !s.void
            && self.ctx.time_ok(s.valid_from, s.valid_to)
            && s.asserted_at.passes_cutoff(self.ctx.assertion_cutoff)
            && self.ctx.lifecycle_ok(s.lifecycle)
            && self.ctx.tier_ok(s.tier_rank)
    }

    /// The state of a version when it is eligible ([`View::vstate`] then
    /// [`View::eligible`]), without copying the shadow lists of versions
    /// ruled out by their scalar state.
    pub(crate) fn eligible_vstate(&self, v: VRef) -> Option<VState> {
        self.vstate_where(v.seg, v.vord, |s| {
            self.maybe_eligible_but_acl(s) && self.satisfied.contains(s.acl)
        })
        .filter(|s| self.eligible(s))
    }

    /// The state of a version when it is visible at any time
    /// ([`View::vstate`] then [`View::visible_any_time`], which reads no
    /// shadows), without copying the shadow lists of rejected versions.
    pub(crate) fn visible_any_time_vstate(&self, v: VRef) -> Option<VState> {
        self.vstate_where(v.seg, v.vord, |s| self.visible_any_time(s))
    }

    /// Visible under lifecycle, tier and labels at any time, asserted at or
    /// before the cutoff (for lookup `history`; void versions included).
    pub(crate) fn visible_any_time(&self, s: &VState) -> bool {
        !s.gone
            && s.asserted_at.passes_cutoff(self.ctx.assertion_cutoff)
            && self.ctx.lifecycle_ok(s.lifecycle)
            && self.ctx.tier_ok(s.tier_rank)
            && self.satisfied.contains(s.acl)
    }

    /// Appends the versions held for `node` (not following redirects) to
    /// `out`: one buffer serves every member of a survivor
    /// (`mem-reuse-collections`).
    fn node_versions_into(&self, node: NodeId, out: &mut Vec<VRef>) {
        for (i, s) in self.commit.segments.iter().enumerate() {
            if !s.rows.may_contain_node(node) {
                continue;
            }
            for vord in s.rows.find_node_versions(node) {
                if let Some(vid) = s.rows.version_id(vord) {
                    out.push(VRef { seg: i, vord, vid });
                }
            }
        }
    }

    /// The versions of `survivor` and of every node redirected to it,
    /// ordered by `version_id`.
    pub(crate) fn survivor_versions(&self, survivor: NodeId) -> Vec<VRef> {
        let mut out: Vec<VRef> = Vec::new();
        for n in self.redirects.members_iter(survivor) {
            self.node_versions_into(n, &mut out);
        }
        out.sort_by_key(|v| v.vid);
        out.dedup_by_key(|v| v.vid);
        out
    }

    /// Whether a survivor node has at least one eligible version
    /// (`!eligible_versions(survivor).is_empty()`, without materialising the
    /// list or any shadow records).
    pub(crate) fn has_eligible_version(&self, survivor: NodeId) -> bool {
        self.survivor_versions(survivor)
            .into_iter()
            .any(|v| self.eligible_vstate(v).is_some())
    }

    /// The negative edge kind IDs of the pack, computed on first use.
    pub(crate) fn negative_kinds(&self) -> &BTreeSet<u16> {
        self.negative_kinds.get_or_init(|| {
            self.pack()
                .definition()
                .edge_kind
                .iter()
                .filter(|k| k.negative)
                .map(|k| k.id)
                .collect()
        })
    }

    /// The eligible versions of a survivor node, by `version_id`.
    pub(crate) fn eligible_versions(&self, survivor: NodeId) -> Vec<(VRef, VState)> {
        self.survivor_versions(survivor)
            .into_iter()
            .filter_map(|v| self.eligible_vstate(v).map(|s| (v, s)))
            .collect()
    }

    /// What the caller can see of a survivor node (classes from `info`).
    pub(crate) fn visibility(&self, survivor: NodeId, info: Option<&NodeInfo>) -> Visibility {
        if info.is_some_and(|i| matches!(i.class, NodeClass::Container | NodeClass::Entity)) {
            return Visibility::Visible;
        }
        let mut hidden = false;
        for v in self.survivor_versions(survivor) {
            let Some(s) = self.vstate_where(v.seg, v.vord, |s| self.maybe_eligible_but_acl(s))
            else {
                continue;
            };
            if self.eligible(&s) {
                return Visibility::Visible;
            }
            if self.eligible_but_acl(&s) {
                hidden = true;
            }
        }
        if hidden {
            Visibility::AclHidden
        } else {
            Visibility::Hidden
        }
    }

    /// Whether the version with this ID is eligible, and where it is.
    pub(crate) fn find_version(&self, vid: VersionId) -> Option<VRef> {
        for (i, s) in self.commit.segments.iter().enumerate() {
            if !s.may_hold_version_row(vid.get()) {
                continue;
            }
            if let Some(vord) = s.rows.find_version_ord(vid) {
                return Some(VRef { seg: i, vord, vid });
            }
        }
        None
    }

    /// The eligible version with this ID.
    pub(crate) fn find_eligible_version(&self, vid: VersionId) -> Option<(VRef, VState)> {
        let v = self.find_version(vid)?;
        self.eligible_vstate(v).map(|s| (v, s))
    }

    /// A node's identity (not following redirects).
    pub(crate) async fn node_info(&self, node: NodeId) -> Result<Option<Arc<NodeInfo>>> {
        let cached = self.nodes.lock().get(&node).cloned();
        if let Some(v) = cached {
            return Ok(v);
        }
        let row = match &self.mode {
            Mode::Reconstructed(snap) => snap.node(node).map(|n| n.row.clone()),
            Mode::Index => {
                let mut found = None;
                for (i, seg) in self.commit.segments.iter().enumerate() {
                    if !seg.may_hold_node_row(node) {
                        continue;
                    }
                    let mut rows = self.commit.read_nodes(i, &[node]).await?;
                    if let Some(row) = rows.remove(&node) {
                        found = Some(row);
                        break;
                    }
                }
                found
            }
        };
        let row = match (&self.mode, row) {
            (Mode::Index, Some(mut r)) => {
                if self.commit.erased_nodes().await?.get(&node) == Some(&true) {
                    r.uri = erased_node_uri(node);
                }
                Some(r)
            }
            (_, row) => row,
        };
        let info = match row {
            None => None,
            Some(r) => {
                let kind = self.pack().node_kind_by_name(&r.kind).ok_or_else(|| {
                    NormaError::corrupt(format!("node {node} has undeclared kind {}", r.kind))
                })?;
                Some(Arc::new(NodeInfo {
                    node_id: r.node_id,
                    uri: r.uri,
                    kind: r.kind,
                    scope: r.scope,
                    class: kind.class,
                    authority: kind.authority,
                }))
            }
        };
        self.nodes.lock().insert(node, info.clone());
        Ok(info)
    }

    /// A node's identity from the memo (after [`View::node_info`]).
    pub(crate) fn node_info_cached(&self, node: NodeId) -> Option<Arc<NodeInfo>> {
        self.nodes.lock().get(&node).cloned().flatten()
    }

    /// The presented identity of a survivor node.
    pub(crate) async fn node_out(&self, survivor: NodeId) -> Result<NodeOut> {
        let info = self
            .node_info(survivor)
            .await?
            .ok_or_else(|| NormaError::corrupt(format!("node {survivor} has no row")))?;
        let mut redirected_from = Vec::new();
        for &n in self.redirects.redirected_from(survivor) {
            if let Some(i) = self.node_info(n).await? {
                redirected_from.push(i.uri.clone());
            }
        }
        redirected_from.sort();
        Ok(NodeOut {
            uri: info.uri.clone(),
            node_id: info.node_id,
            kind: info.kind.clone(),
            scope: info.scope.clone(),
            authority: info.authority,
            redirected_from,
        })
    }

    /// The node a URI names (canonical or alias), before redirects: the
    /// first segment that holds it for a node that is not erased, or the
    /// erased node whose `urn:normadb:erased:<id>` it is. The one page each paged segment may
    /// hold it on is read, every segment at once.
    pub(crate) async fn resolve_uri(&self, uri: &str) -> Result<Option<NodeId>> {
        if let Some(snap) = self.snapshot() {
            return Ok(snap.resolve_uri(uri));
        }
        let (commit, limit) = (&self.commit, &self.fetch_limit);
        let mut reads = Vec::new();
        for (si, s) in commit.segments.iter().enumerate() {
            let plan = s.uri.lookup_pages(uri);
            if !plan.is_empty() {
                reads.push(async move {
                    let pages = commit.uri_pages(si, &plan, limit).await?;
                    Ok::<_, NormaError>((si, pages))
                });
            }
        }
        let pages: Vec<(usize, PageSet)> = futures::stream::iter(reads)
            .buffered(URI_LOOKUP_CONCURRENCY)
            .try_collect()
            .await?;
        let erased = commit.erased_nodes().await?;
        for (si, pages) in &pages {
            let s = commit
                .segments
                .get(*si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?;
            if let Some(n) = s.uri.lookup(uri, pages)? {
                if erased.get(&n) == Some(&true) {
                    continue;
                }
                return Ok(Some(n));
            }
        }
        let tombstone = uri
            .strip_prefix(ERASED_URI_PREFIX)
            .and_then(|id| id.parse::<u32>().ok())
            .and_then(NodeId::new)
            .filter(|n| erased.get(n) == Some(&true) && erased_node_uri(*n) == uri);
        Ok(tombstone)
    }

    /// The canonical row of versions, read with one `take` per segment.
    pub(crate) async fn version_rows(&self, refs: &[VRef]) -> Result<Vec<Arc<VersionRow>>> {
        let mut missing: BTreeMap<usize, Vec<VRef>> = BTreeMap::new();
        {
            let memo = self.vrows.lock();
            for r in refs {
                if !memo.contains_key(&r.vid) {
                    missing.entry(r.seg).or_default().push(*r);
                }
            }
        }
        if missing.is_empty() {
            let memo = self.vrows.lock();
            return refs.iter().map(|r| memo_row(&memo, r.vid)).collect();
        }
        let fetched =
            futures::future::try_join_all(missing.into_iter().map(|(seg, list)| async move {
                let positions: Vec<u64> = list.iter().map(|r| u64::from(r.vord.get())).collect();
                let rows: Vec<VersionRow> =
                    self.commit.take_rows(seg, "versions", &positions).await?;
                Ok::<_, NormaError>((list, rows))
            }))
            .await?;
        let mut wrapped = Vec::with_capacity(fetched.iter().map(|(l, _)| l.len()).sum());
        for (list, rows) in fetched {
            for (r, row) in list.iter().zip(rows) {
                if row.version_id != r.vid {
                    return Err(NormaError::corrupt(format!(
                        "versions row {} holds version {}, expected {}",
                        r.vord.get(),
                        row.version_id,
                        r.vid
                    )));
                }
                wrapped.push((r.vid, Arc::new(row)));
            }
        }
        let mut memo = self.vrows.lock();
        memo.extend(wrapped);
        let out = refs.iter().map(|r| memo_row(&memo, r.vid)).collect();
        drop(memo);
        out
    }

    /// One version row.
    pub(crate) async fn version_row(&self, r: VRef) -> Result<Arc<VersionRow>> {
        let cached = self.vrows.lock().get(&r.vid).cloned();
        if let Some(row) = cached {
            return Ok(row);
        }
        self.version_rows(&[r])
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| NormaError::corrupt(format!("version {} has no row", r.vid)))
    }

    /// The maximal interval around `as_of` on which a version is the
    /// effective version under `(T, A)`; its valid interval when it is not
    /// effective on `as_of` (never the case for an eligible version).
    pub(crate) fn effective_around(&self, s: &VState) -> (Day, Day) {
        effective_interval_around(
            s.valid_from,
            s.valid_to,
            s.asserted_at,
            &s.shadows,
            self.ctx.as_of,
            self.ctx.assertion_cutoff,
        )
        .unwrap_or((s.valid_from, s.valid_to))
    }

    /// The presented version.
    pub(crate) async fn version_out(&self, r: VRef, s: &VState) -> Result<VersionOut> {
        let row = self.version_row(r).await?;
        let (ef, et) = self.effective_around(s);
        Ok(VersionOut {
            version_id: row.version_id,
            variant: row.variant.clone(),
            title: row.title.clone(),
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            effective_from: day_or_null(ef),
            effective_to: day_or_null(et),
            lifecycle: s.lifecycle,
            tier: s.tier.clone(),
            flags: self.flag_names(s.flags),
            text_sha256: row.text_sha256,
            source: row.source.clone(),
        })
    }

    /// Flag names of a bit set, in bit order.
    ///
    /// Walks the set bits only (usually none or one) instead of all 32.
    pub(crate) fn flag_names(&self, flags: u32) -> Vec<String> {
        let mut out = Vec::with_capacity(flags.count_ones() as usize);
        let mut rest = flags;
        while rest != 0 {
            let bit = u8::try_from(rest.trailing_zeros()).unwrap_or(u8::MAX);
            rest &= rest - 1;
            if let Some(name) = self.pack().flag_name_by_bit(bit) {
                out.push(name.to_owned());
            }
        }
        out
    }

    /// The presented state of an edge entry.
    pub(crate) fn edge_state_out(&self, e: &RawEntry) -> EdgeStateOut {
        EdgeStateOut {
            valid_from: e.valid_from,
            valid_to: e.valid_to,
            asserted_at: e.asserted_at,
            end_asserted_at: e.end_asserted_at,
            lifecycle: e.lifecycle,
            tier: self.pack().tier_by_rank(e.tier).map(|t| t.name.clone()),
            flags: self.flag_names(e.flags),
        }
    }

    /// The canonical row of an edge.
    pub(crate) async fn edge_row(&self, eid: EdgeId) -> Result<Option<Arc<EdgeRow>>> {
        if let Mode::Reconstructed(snap) = &self.mode {
            return Ok(snap.edge(eid).and_then(|e| e.row()).cloned().map(Arc::new));
        }
        let cached = self.erows.lock().get(&eid).cloned();
        if let Some(v) = cached {
            return Ok(v);
        }
        let mut found = None;
        for (i, s) in self.commit.segments.iter().enumerate() {
            if !s.may_hold_edge_row(eid.get()) {
                continue;
            }
            let plan = s.rows.canonical_edge_pages([eid]);
            let pages = self.commit.eck_pages(i, &plan, &self.fetch_limit).await?;
            if let Some(row) = s.rows.find_canonical_edge_row(eid, &pages)? {
                let rows: Vec<EdgeRow> =
                    self.commit.take_rows(i, "edges", &[u64::from(row)]).await?;
                found = rows.into_iter().next().map(Arc::new);
                break;
            }
        }
        self.erows.lock().insert(eid, found.clone());
        Ok(found)
    }

    /// The exact text of a span of an eligible version.
    pub(crate) async fn span_text(
        &self,
        r: VRef,
        byte_start: u32,
        byte_len: u32,
    ) -> Result<String> {
        let row = self.version_row(r).await?;
        self.commit
            .read_span(r.seg, r.vord, row.text_len, byte_start, byte_len)
            .await
    }

    /// The whole text of a version.
    pub(crate) async fn full_text(&self, r: VRef) -> Result<(String, u32)> {
        let row = self.version_row(r).await?;
        let t = self
            .commit
            .read_span(r.seg, r.vord, row.text_len, 0, row.text_len)
            .await?;
        Ok((t, row.text_len))
    }

    /// The first passage rows of a version (by `PassageOrd`).
    pub(crate) async fn passage_rows(&self, seg: usize, pords: &[u32]) -> Result<Vec<PassageRow>> {
        let positions: Vec<u64> = pords.iter().copied().map(u64::from).collect();
        self.commit.take_rows(seg, "passages", &positions).await
    }

    /// A merged adjacency cursor over `survivor` and every node redirected
    /// to it, for edge kinds `kinds` (all when `None`), in
    /// `(priority, edge_id)` order, skipping tombstoned entries.
    ///
    /// Reads the graph sidecars of the direction (and the mention index)
    /// on first use.
    pub(crate) async fn adjacency(
        &self,
        survivor: NodeId,
        dir: Direction,
        kinds: Option<&BTreeSet<u16>>,
    ) -> Result<AdjCursor> {
        if let Mode::Reconstructed(snap) = &self.mode {
            let members: BTreeSet<NodeId> = self.redirects.members_iter(survivor).collect();
            let mut examined = 0usize;
            let mut v = Vec::new();
            for (eid, entry) in snap.edges() {
                let Some(row) = entry.row() else {
                    continue;
                };
                let Some(st) = entry.state() else {
                    continue;
                };
                if snap.is_erased(TargetType::Edge, eid.get())
                    || entry
                        .states
                        .first()
                        .is_some_and(|f| snap.is_withdrawn(&f.row.batch_id))
                {
                    continue;
                }
                let dst = row
                    .dst_node
                    .or_else(|| row.dst_mention.and_then(|m| snap.mention_target(m)));
                let (near, far) = match dir {
                    Direction::Out => (Some(row.src_node), dst),
                    Direction::In => (dst, Some(row.src_node)),
                };
                let Some(near) = near else {
                    continue;
                };
                if !members.contains(&near) {
                    continue;
                }
                if self.entry_limit {
                    examined += 1;
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        return Err(NormaError::new(
                            ErrorCode::ReconstructionLimit,
                            format!(
                                "node {survivor} has more than {RECONSTRUCTION_MAX_ENTRIES} \
                                 graph entries; a reconstructed read stops there"
                            ),
                        ));
                    }
                }
                let Some(kind_def) = self.pack().edge_kind_by_name(&row.kind) else {
                    continue;
                };
                if kinds.is_some_and(|ks| !ks.contains(&kind_def.id)) {
                    continue;
                }
                let authority = far
                    .and_then(|id| snap.node(id))
                    .and_then(|ne| self.pack().node_kind_by_name(&ne.row.kind))
                    .map_or(0, |nk| nk.authority);
                let tier = self.pack().tier_by_name(&st.tier).unwrap_or(0);
                let ge = GraphEntry {
                    neighbour: far.map_or(0, NodeId::get),
                    edge_ord: 0,
                    valid_from: st.valid_from,
                    valid_to: st.valid_to,
                    asserted_at: st.asserted_at,
                    end_asserted_at: st.end_asserted_at,
                    acl_set_id: st.acl_set_id.get(),
                    flags: st.flags.bits(),
                    kind: kind_def.id,
                    authority,
                    severity: row.severity,
                    lifecycle: st.lifecycle.as_u8(),
                    tier,
                };
                let input = ge.priority_input();
                v.push((self.pack().graph_priority_key(&input), eid, ge));
            }
            let sources = if v.is_empty() {
                Vec::new()
            } else {
                v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
                vec![(0, v)]
            };
            return Ok(AdjCursor::new(sources));
        }
        self.commit.ensure_graph(dir).await?;
        self.commit.mention_index().await?;
        let kind_list: Vec<u16> = kinds
            .map(|k| k.iter().copied().collect())
            .unwrap_or_default();
        let members = self.redirects.members(survivor);
        let fetched = self.fetch_adjacency(dir, &members, &kind_list).await?;
        let mut decoded: Vec<(usize, Vec<GraphEntry>)> = Vec::new();
        let mut examined = 0usize;
        for (si, s) in self.commit.segments.iter().enumerate() {
            let g = s
                .graph_loaded(dir)
                .ok_or_else(|| NormaError::corrupt("graph sidecar not loaded"))?;
            let fetched = fetched.get(&si).unwrap_or(&NO_RANGES);
            for &n in &members {
                if !g.may_contain_node(n) {
                    continue;
                }
                let len = g.node_len(n);
                if self.entry_limit {
                    examined += len;
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        return Err(NormaError::new(
                            ErrorCode::ReconstructionLimit,
                            format!(
                                "node {survivor} has more than {RECONSTRUCTION_MAX_ENTRIES} \
                                 graph entries; a reconstructed read stops there"
                            ),
                        ));
                    }
                }
                let mut v = Vec::with_capacity(len);
                for e in g.node_entries(n, &kind_list, fetched)? {
                    if !s.patch.tombstones.contains(e.edge_ord) {
                        v.push(e);
                    }
                }
                if !v.is_empty() {
                    decoded.push((si, v));
                }
            }
        }
        let pages = self.adjacency_eid_pages(&decoded).await?;
        let mut sources = Vec::with_capacity(decoded.len());
        for (si, entries) in decoded {
            let s = self
                .commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?;
            let pages = pages.get(&si).unwrap_or(&NO_PAGES);
            let mut v = Vec::with_capacity(entries.len());
            for e in entries {
                let eid = s.rows.edge_id(e.edge_ord(), pages)?.ok_or_else(|| {
                    NormaError::corrupt(format!("graph entry with unknown EdgeOrd {}", e.edge_ord))
                })?;
                let input = self.priority_input(eid, &e);
                v.push((self.pack().graph_priority_key(&input), eid, e));
            }
            v.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            sources.push((si, v));
        }
        Ok(AdjCursor::new(sources))
    }

    async fn adjacency_eid_pages(
        &self,
        decoded: &[(usize, Vec<GraphEntry>)],
    ) -> Result<BTreeMap<usize, PageSet>> {
        let mut ords: BTreeMap<usize, Vec<EdgeOrd>> = BTreeMap::new();
        for (si, entries) in decoded {
            if self
                .commit
                .segments
                .get(*si)
                .is_some_and(|s| s.rows.is_paged())
            {
                ords.entry(*si)
                    .or_default()
                    .extend(entries.iter().map(GraphEntry::edge_ord));
            }
        }
        let (commit, limit) = (&self.commit, &self.fetch_limit);
        let mut reads = Vec::with_capacity(ords.len());
        for (si, list) in ords {
            let plan = commit
                .segments
                .get(si)
                .ok_or_else(|| NormaError::corrupt("segment index out of range"))?
                .rows
                .edge_id_pages(list);
            reads.push(async move {
                let pages = commit.eid_pages(si, &plan, limit).await?;
                Ok::<_, NormaError>((si, pages))
            });
        }
        Ok(futures::future::try_join_all(reads)
            .await?
            .into_iter()
            .collect())
    }

    /// Range-reads, per segment, the `ents` slices [`View::adjacency`]
    /// decodes for `members` in direction `dir` (only the runs of `kinds`
    /// when a node has a skip table), every segment at once. Planning stops
    /// where the reconstruction entry limit would, so a read the limit ends
    /// fetches no more than it decodes.
    async fn fetch_adjacency(
        &self,
        dir: Direction,
        members: &[NodeId],
        kinds: &[u16],
    ) -> Result<BTreeMap<usize, FetchedRanges>> {
        let name = match dir {
            Direction::Out => "graph.out",
            Direction::In => "graph.in",
        };
        let mut plan: Vec<(usize, Vec<Range<u64>>)> = Vec::new();
        let mut examined = 0usize;
        'plan: for (si, s) in self.commit.segments.iter().enumerate() {
            let Some(g) = s.graph_loaded(dir) else {
                continue;
            };
            let mut ranges = Vec::new();
            for &n in members {
                if !g.may_contain_node(n) {
                    continue;
                }
                if self.entry_limit {
                    examined += g.node_len(n);
                    if examined > RECONSTRUCTION_MAX_ENTRIES {
                        if !ranges.is_empty() {
                            plan.push((si, ranges));
                        }
                        break 'plan;
                    }
                }
                ranges.extend(g.node_fetch_ranges(n, kinds)?);
            }
            if !ranges.is_empty() {
                plan.push((si, ranges));
            }
        }
        let commit = &self.commit;
        let limit = &self.fetch_limit;
        let mut reads = Vec::with_capacity(plan.len());
        for (si, ranges) in plan {
            reads.push(async move {
                let f = commit.fetch_ranges(si, name, ranges, limit).await?;
                Ok::<_, NormaError>((si, f))
            });
        }
        futures::stream::iter(reads)
            .buffer_unordered(GRAPH_FETCH_CONCURRENCY)
            .try_collect()
            .await
    }

    /// The priority input of an entry: the sidecar's in index mode; in
    /// reconstructed (and overlay) mode, the edge's state at the requested
    /// commit (lifecycle, tier, `valid_from`, `asserted_at`), so the order
    /// follows the state the read sees.
    fn priority_input(&self, eid: EdgeId, e: &GraphEntry) -> GraphPriorityInput {
        let mut input = e.priority_input();
        if let Mode::Reconstructed(snap) = &self.mode {
            if let Some(st) = snap.edge(eid).and_then(|x| x.state()) {
                input.lifecycle = st.lifecycle;
                input.tier_rank = self.pack().tier_by_name(&st.tier).unwrap_or(0);
                input.valid_from = st.valid_from;
                input.asserted_at = st.asserted_at;
            }
        }
        input
    }

    /// Converts a cursor entry to the view's state (reconstructed reads
    /// take the edge's state at the requested commit); `None` when the
    /// edge does not exist under the view.
    pub(crate) fn raw_entry(&self, eid: EdgeId, e: &GraphEntry) -> Option<RawEntry> {
        self.counters
            .graph_entries_read
            .fetch_add(1, Ordering::Relaxed);
        match &self.mode {
            Mode::Index => Some(RawEntry {
                edge_id: eid,
                kind: e.kind,
                neighbour: e.neighbour_id(),
                valid_from: e.valid_from,
                valid_to: e.valid_to,
                asserted_at: e.asserted_at,
                end_asserted_at: e.end_asserted_at,
                acl: e.acl_set_id,
                flags: e.flags,
                lifecycle: e.lifecycle_state(),
                tier: e.tier,
                severity: e.severity,
                mention: self
                    .commit
                    .mention_index_cached()
                    .and_then(|m| m.edge_mention(eid)),
            }),
            Mode::Reconstructed(snap) => {
                let entry = snap.edge(eid)?;
                let row = entry.row()?;
                let st = entry.state()?;
                if snap.is_erased(TargetType::Edge, eid.get())
                    || entry
                        .states
                        .first()
                        .is_some_and(|f| snap.is_withdrawn(&f.row.batch_id))
                {
                    return None;
                }
                let neighbour = match row.dst_mention {
                    Some(m) if e.neighbour_id() != Some(row.src_node) => snap.mention_target(m),
                    _ => e.neighbour_id(),
                };
                Some(RawEntry {
                    edge_id: eid,
                    kind: e.kind,
                    neighbour,
                    valid_from: st.valid_from,
                    valid_to: st.valid_to,
                    asserted_at: st.asserted_at,
                    end_asserted_at: st.end_asserted_at,
                    acl: st.acl_set_id.get(),
                    flags: st.flags.bits(),
                    lifecycle: st.lifecycle,
                    tier: self.pack().tier_by_name(&st.tier).unwrap_or(0),
                    severity: row.severity,
                    mention: row.dst_mention,
                })
            }
        }
    }

    /// Classifies an entry read from the adjacency of `source` (a
    /// survivor). Node identities of far ends must be in the memo
    /// (see [`View::next_entries`]).
    pub(crate) fn classify(&self, source: NodeId, e: &RawEntry) -> EntryClass {
        let edge_ok_but_acl =
            self.ctx
                .edge_covers(e.valid_from, e.valid_to, e.asserted_at, e.end_asserted_at)
                && self.ctx.lifecycle_ok(e.lifecycle)
                && self.ctx.tier_ok(e.tier);
        let Some(n) = e.neighbour else {
            return EntryClass::No;
        };
        if !edge_ok_but_acl {
            return EntryClass::No;
        }
        if let Some(m) = e.mention {
            if !self.mention_traversable(m) {
                return EntryClass::No;
            }
        }
        let far = self.redirects.resolve(n);
        if far == source {
            return EntryClass::No;
        }
        let info = self.node_info_cached(far);
        if info.is_none() {
            return EntryClass::No;
        }
        let vis = self.visibility(far, info.as_deref());
        let edge_acl = self.satisfied.contains(e.acl);
        match (edge_acl, vis) {
            (true, Visibility::Visible) => EntryClass::Traversable(far),
            (_, Visibility::Visible | Visibility::AclHidden) => EntryClass::AclHidden,
            _ => EntryClass::No,
        }
    }

    /// Whether an edge targeting mention `m` may be traversed (spec 01
    /// §9.1): the mention's state at the commit has a node and a lifecycle
    /// in the read context's filter, and the mention is neither erased nor
    /// from a withdrawn batch.
    pub(crate) fn mention_traversable(&self, m: MentionId) -> bool {
        match &self.mode {
            Mode::Index => self
                .commit
                .mention_index_cached()
                .and_then(|idx| idx.gate(m))
                .is_some_and(|g| !g.gone && g.node.is_some() && self.ctx.lifecycle_ok(g.lifecycle)),
            Mode::Reconstructed(snap) => {
                let Some(entry) = snap.mention(m) else {
                    return false;
                };
                let Some(st) = entry.state() else {
                    return false;
                };
                let gone = snap.is_erased(TargetType::Mention, m.get())
                    || entry
                        .states
                        .first()
                        .is_some_and(|f| snap.is_withdrawn(&f.row.batch_id));
                !gone && st.node_id.is_some() && self.ctx.lifecycle_ok(st.lifecycle)
            }
        }
    }

    /// Pulls up to `n` entries from `cursor` and classifies them.
    pub(crate) async fn next_entries(
        &self,
        source: NodeId,
        cursor: &mut AdjCursor,
        n: usize,
    ) -> Result<Vec<(RawEntry, EntryClass)>> {
        let mut raw = Vec::with_capacity(n.min(1_024));
        while raw.len() < n {
            let Some((eid, e)) = cursor.next_entry() else {
                break;
            };
            if let Some(r) = self.raw_entry(eid, &e) {
                raw.push(r);
            }
        }
        for r in &raw {
            if let Some(nb) = r.neighbour {
                let far = self.redirects.resolve(nb);
                self.node_info(far).await?;
            }
        }
        Ok(raw
            .into_iter()
            .map(|r| {
                let c = self.classify(source, &r);
                (r, c)
            })
            .collect())
    }

    /// The minimum negative-treatment hints of a survivor node across
    /// segments (spec 04 §7), over it and the nodes redirected to it:
    /// `(min hday, min raw hast)`, or `None` when no segment has a hint.
    /// `hast` is [`HAST_UNDATED`] in a segment whose negative edges are all
    /// undated, so the minimum is never poisoned by it.
    pub(crate) fn min_hints(&self, survivor: NodeId) -> Option<(Day, i32)> {
        let mut min: Option<(Day, i32)> = None;
        let members = self.redirects.redirected_from(survivor);
        for s in &self.commit.segments {
            for n in std::iter::once(survivor).chain(members.iter().copied()) {
                if let Some(h) = s.hints.lookup(n) {
                    min = Some(match min {
                        None => (h.hday, h.hast),
                        Some((d, a)) => (d.min(h.hday), a.min(h.hast)),
                    });
                }
            }
        }
        min
    }

    /// Whether the hints prove, in index mode, that a survivor node has no
    /// negative treatment under the read context (spec 06 §6.1): no hint,
    /// `D < min hday`, or a bounded `A < min hast`.
    pub(crate) fn hints_exclude_treatment(&self, survivor: NodeId) -> bool {
        match self.min_hints(survivor) {
            None => true,
            Some((hday, hast)) => {
                self.ctx.as_of < hday
                    || self
                        .ctx
                        .assertion_cutoff
                        .is_some_and(|a| hast == HAST_UNDATED || a.0 < hast)
            }
        }
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<View>();
    assert_send_sync::<AdjCursor>();
};

/// A memoised version row (present for every requested ref once
/// `version_rows` has published its reads).
#[expect(
    clippy::disallowed_types,
    reason = "row caches are mutex-guarded O(1) lookups by ID; iteration order never escapes"
)]
fn memo_row(memo: &HashMap<VersionId, Arc<VersionRow>>, vid: VersionId) -> Result<Arc<VersionRow>> {
    memo.get(&vid)
        .cloned()
        .ok_or_else(|| NormaError::corrupt(format!("version {vid} has no row")))
}

/// The sorted entries of one adjacency slice.
type AdjSource = (usize, Vec<(GraphPriorityKey, EdgeId, GraphEntry)>);

/// An owned k-way merge of adjacency slices in
/// `(pack priority tuple, edge_id)` order (spec 09 §3).
pub(crate) struct AdjCursor {
    sources: Vec<AdjSource>,
    pos: Vec<usize>,
    heap: BinaryHeap<Reverse<(GraphPriorityKey, EdgeId, usize)>>,
    yielded: BTreeSet<EdgeId>,
}

impl AdjCursor {
    fn new(sources: Vec<AdjSource>) -> Self {
        let mut heap = BinaryHeap::new();
        for (i, (_, v)) in sources.iter().enumerate() {
            if let Some((k, e, _)) = v.first() {
                heap.push(Reverse((k.clone(), *e, i)));
            }
        }
        Self {
            pos: vec![0; sources.len()],
            sources,
            heap,
            yielded: BTreeSet::new(),
        }
    }

    /// The next entry, with its edge ID.
    ///
    /// An edge re-indexed in a later segment (an overlay's) is returned
    /// once, at its first position.
    pub(crate) fn next_entry(&mut self) -> Option<(EdgeId, GraphEntry)> {
        loop {
            let Reverse((_, eid, i)) = self.heap.pop()?;
            let (Some((_, v)), Some(pos)) = (self.sources.get(i), self.pos.get_mut(i)) else {
                continue;
            };
            let Some(&(_, _, entry)) = v.get(*pos) else {
                continue;
            };
            *pos += 1;
            if let Some((k, e, _)) = v.get(*pos) {
                self.heap.push(Reverse((k.clone(), *e, i)));
            }
            if self.yielded.insert(eid) {
                return Some((eid, entry));
            }
        }
    }
}
