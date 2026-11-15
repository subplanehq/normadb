//! An independent oracle over the canonical tables (spec 09 §9 part 6).
//!
//! The oracle reads **only** the canonical Parquet files a manifest names
//! (`nodes`, `node_state`, `versions`, `version_state`, `edges`,
//! `edge_state`, `acl_sets`, `erasures`, `withdrawals`, and the unified
//! `wal/<id>.parquet` of each write-ahead log entry), decodes them with
//! the reference Parquet backend and evaluates eligibility, traversability
//! and negative treatment from first principles: spec 01 §5.4 (tritemporal
//! resolution under `(T, D, A)`), §5.6 (supersession), §5.7 (void
//! versions), §8 (labels and ACL sets), §9.2 (redirects), §11 (erasure,
//! including the URI and attributes of erased nodes) and spec 03 §10
//! (withdrawal). It shares no code with the query engine, the
//! builder's snapshot or the committer; it is the definition of G-TIME and
//! G-ACL that the indexed, overlay and reconstructed read paths are checked
//! against.
//!
//! Supersession is evaluated by **brute force** over each resolution set
//! (spec 09 §9 part 6): a version is superseded on `D` under cutoff `A`
//! when another member of its set covers `D`, is asserted at or before `A`
//! and strictly after it. Derived shadow records are never consulted for
//! eligibility.
//!
//! It also rebuilds every state patch from the canonical state rows alone
//! (spec 04 §11), which extends the G-REBUILD check to patches. Patch bytes
//! carry each override's shadow list, whose canonical form spec 09 §3.1
//! fixes in `normadb-types`; that one function is shared, as the spec
//! requires.

use std::collections::{BTreeMap, BTreeSet};

use normadb_canonical::{
    batches_to_rows, decode_wal_parquet, AclSetRow, CanonicalFormat, CanonicalRow, EdgeRow,
    EdgeStateRow, ErasureRow, NodeRow, NodeStateRow, ParquetFormat, VersionRow, VersionStateRow,
    WithdrawalRow,
};
use normadb_pack::DomainPack;
use normadb_sidecar::{
    build_patch, ContainerParams, PatchOverride, RowsSidecar, VersionStateOverride,
};
use normadb_store::{DatabaseStore, FileRef, Manifest, SegmentEntry, WalEntry};
use normadb_types::{
    compute_shadows, erased_node_uri, Assertion, Day, EdgeId, Lifecycle, NodeClass, NodeId,
    NormaError, ResolutionMember, Result, SegmentId, TargetType, Tx, VersionId, DAY_MAX, DAY_MIN,
};
use roaring::RoaringBitmap;

/// The canonical rows of one segment.
#[derive(Clone, Debug, Default)]
pub struct SegmentTables {
    /// The segment.
    pub id: Option<SegmentId>,
    /// Largest `tx` the segment covers.
    pub tx_max: Option<Tx>,
    /// `nodes`.
    pub nodes: Vec<NodeRow>,
    /// `node_state`.
    pub node_state: Vec<NodeStateRow>,
    /// `versions`.
    pub versions: Vec<VersionRow>,
    /// `version_state`.
    pub version_state: Vec<VersionStateRow>,
    /// `edges`.
    pub edges: Vec<EdgeRow>,
    /// `edge_state`.
    pub edge_state: Vec<EdgeStateRow>,
    /// `acl_sets`.
    pub acl_sets: Vec<AclSetRow>,
    /// `erasures`.
    pub erasures: Vec<ErasureRow>,
    /// `withdrawals`.
    pub withdrawals: Vec<WithdrawalRow>,
}

fn decode<R: CanonicalRow>(bytes: &bytes::Bytes) -> Result<Vec<R>> {
    let batches = ParquetFormat::new().scan(bytes, None, None)?;
    Ok(batches_to_rows(&batches)?)
}

/// Loads the canonical tables of one live segment.
///
/// # Errors
///
/// `invalid_request` for a canonical file that is not Parquet; any store
/// read or Parquet decoding error.
pub async fn load_segment(store: &DatabaseStore, seg: &SegmentEntry) -> Result<SegmentTables> {
    let mut t = SegmentTables {
        id: Some(seg.id),
        tx_max: Some(seg.tx_max),
        ..SegmentTables::default()
    };
    for f in &seg.canonical {
        if f.format != "parquet" {
            return Err(NormaError::invalid_request(format!(
                "the oracle reads parquet only, not {}",
                f.format
            )));
        }
        let wanted = matches!(
            f.table.as_str(),
            "nodes"
                | "node_state"
                | "versions"
                | "version_state"
                | "edges"
                | "edge_state"
                | "acl_sets"
                | "erasures"
                | "withdrawals"
        );
        if !wanted {
            continue;
        }
        let bytes = store
            .read_file(&FileRef::new(f.path.clone(), f.size, f.sha256))
            .await?;
        match f.table.as_str() {
            "nodes" => t.nodes = decode(&bytes)?,
            "node_state" => t.node_state = decode(&bytes)?,
            "versions" => t.versions = decode(&bytes)?,
            "version_state" => t.version_state = decode(&bytes)?,
            "edges" => t.edges = decode(&bytes)?,
            "edge_state" => t.edge_state = decode(&bytes)?,
            "acl_sets" => t.acl_sets = decode(&bytes)?,
            "erasures" => t.erasures = decode(&bytes)?,
            "withdrawals" => t.withdrawals = decode(&bytes)?,
            _ => {}
        }
    }
    Ok(t)
}

/// Loads the rows of one write-ahead log entry (`wal/<id>.parquet`, the
/// unified canonical table of spec 02 §5.18) as segment tables.
///
/// # Errors
///
/// `invalid_request` for a data file that is not Parquet; any store read or
/// decoding error.
pub async fn load_wal(store: &DatabaseStore, entry: &WalEntry) -> Result<SegmentTables> {
    let f = &entry.data;
    if f.format != "parquet" {
        return Err(NormaError::invalid_request(format!(
            "the oracle reads parquet only, not {}",
            f.format
        )));
    }
    let bytes = store
        .read_file(&FileRef::new(f.path.clone(), f.size, f.sha256))
        .await?;
    let w = decode_wal_parquet(bytes)?;
    Ok(SegmentTables {
        id: Some(entry.id),
        tx_max: Some(entry.tx),
        nodes: w.nodes,
        node_state: w.node_state,
        versions: w.versions,
        version_state: w.version_state,
        edges: w.edges,
        edge_state: w.edge_state,
        acl_sets: w.acl_sets,
        erasures: w.erasures,
        withdrawals: w.withdrawals,
    })
}

/// A read context `(T, D, A, labels, L, min_tier)` (spec 01 §5.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OracleContext {
    /// The pinned commit `T`.
    pub tx: Tx,
    /// The valid-time day `D`.
    pub as_of: Day,
    /// The assertion cutoff `A`; `None` is unbounded.
    pub cutoff: Option<Day>,
    /// The caller's labels after narrowing; `public` is implied.
    pub labels: BTreeSet<String>,
    /// The lifecycle filter `L`.
    pub lifecycle: Vec<Lifecycle>,
    /// The minimum tier rank (0: none).
    pub min_tier_rank: u8,
}

/// A scan as the oracle evaluates it (spec 06 §10.1): every version
/// eligible on `as_of` (`in_force`), or on at least one day of the window
/// (`timeline`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OracleScan {
    /// `timeline` rather than `in_force`.
    pub timeline: bool,
    /// Inclusive start of the window; unbounded when `None`.
    pub window_from: Option<Day>,
    /// Exclusive end of the window; unbounded when `None`.
    pub window_to: Option<Day>,
    /// Also keep versions effective on no day of the window.
    pub include_superseded: bool,
    /// Keep `valid_from ≥` this.
    pub valid_from_min: Option<Day>,
    /// Keep `valid_from <` this.
    pub valid_from_end: Option<Day>,
    /// Descending order.
    pub desc: bool,
    /// Node kinds; empty for all.
    pub kinds: Vec<String>,
    /// Scopes, each matching itself and every scope under it; empty for
    /// all.
    pub scopes: Vec<String>,
    /// Variants; empty for all.
    pub variants: Vec<String>,
    /// Node URIs, each standing for its survivor's redirect group; empty
    /// for all.
    pub nodes: Vec<String>,
    /// Flags whose versions are excluded.
    pub exclude_flags: Vec<String>,
}

/// One scan row as the oracle sees it, ordered by
/// `(valid_from, node, version)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OracleScanRow {
    /// The current `valid_from`.
    pub valid_from: Day,
    /// The version's own node.
    pub node: NodeId,
    /// The version.
    pub version: VersionId,
    /// Effective on no day of the window.
    pub superseded: bool,
}

fn scope_within(scope: &str, parent: &str) -> bool {
    parent.is_empty()
        || scope
            .strip_prefix(parent)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

fn subtract_interval(pieces: &[(Day, Day)], from: Day, to: Day) -> Vec<(Day, Day)> {
    let mut out = Vec::with_capacity(pieces.len() + 1);
    for &(f, t) in pieces {
        if to <= f || from >= t {
            out.push((f, t));
            continue;
        }
        if f < from {
            out.push((f, from));
        }
        if to < t {
            out.push((to, t));
        }
    }
    out
}

/// The label every caller holds.
pub const PUBLIC: &str = "public";

/// The state of an item at a commit: the state row with the greatest
/// `tx ≤ T` (spec 01 §5.1).
fn state_at<S>(rows: &[S], t: Tx, tx_of: impl Fn(&S) -> Tx) -> Option<&S> {
    rows.iter()
        .filter(|r| tx_of(r) <= t)
        .max_by_key(|r| tx_of(r))
}

/// The canonical tables of every live segment of one manifest, merged.
#[derive(Clone, Debug, Default)]
pub struct CanonicalOracle {
    /// The manifest's commit.
    pub head_tx: Option<Tx>,
    /// Per segment, in manifest order.
    pub segments: Vec<SegmentTables>,
    nodes: BTreeMap<NodeId, NodeRow>,
    node_states: BTreeMap<NodeId, Vec<NodeStateRow>>,
    versions: BTreeMap<VersionId, (SegmentId, VersionRow)>,
    /// Version keys, node first so that a lookup borrows the variant
    /// instead of allocating a `(NodeId, String)` key.
    keys: BTreeMap<NodeId, BTreeMap<String, BTreeSet<VersionId>>>,
    version_states: BTreeMap<VersionId, Vec<VersionStateRow>>,
    edges: BTreeMap<EdgeId, EdgeRow>,
    edge_states: BTreeMap<EdgeId, Vec<(SegmentId, EdgeStateRow)>>,
    acl: BTreeMap<u32, (Vec<String>, Vec<String>, Tx)>,
    /// Earliest erasure `tx` per target type and ID (type first, so a
    /// lookup borrows the type name).
    erasures: BTreeMap<String, BTreeMap<u64, Tx>>,
    withdrawals: BTreeMap<String, Tx>,
}

/// A traversable edge as the oracle sees it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OracleEdge {
    /// The edge.
    pub edge_id: EdgeId,
    /// Its kind.
    pub kind: String,
    /// The far node (survivor identity).
    pub far: NodeId,
}

impl CanonicalOracle {
    /// Loads every live segment and write-ahead log entry of `manifest`
    /// straight from its canonical files, in ascending ID order.
    ///
    /// # Errors
    ///
    /// As [`load_segment`] and [`load_wal`].
    pub async fn load(store: &DatabaseStore, manifest: &Manifest) -> Result<Self> {
        let mut segments = Vec::with_capacity(manifest.segments.len() + manifest.wal.len());
        for s in &manifest.segments {
            segments.push(load_segment(store, s).await?);
        }
        for w in &manifest.wal {
            segments.push(load_wal(store, w).await?);
        }
        segments.sort_by_key(|t| t.id);
        Ok(Self::from_tables(Some(manifest.tx), segments))
    }

    /// Merges per-segment tables (a table without a segment ID counts as
    /// segment 1).
    #[must_use]
    pub fn from_tables(head_tx: Option<Tx>, segments: Vec<SegmentTables>) -> Self {
        let mut o = Self {
            head_tx,
            ..Self::default()
        };
        for t in &segments {
            let seg = t.id.unwrap_or(SegmentId::MIN);
            for n in &t.nodes {
                o.nodes.insert(n.node_id, n.clone());
            }
            for s in &t.node_state {
                o.node_states.entry(s.node_id).or_default().push(s.clone());
            }
            for v in &t.versions {
                o.versions.insert(v.version_id, (seg, v.clone()));
                let variants = o.keys.entry(v.node_id).or_default();
                match variants.get_mut(v.variant.as_str()) {
                    Some(set) => {
                        set.insert(v.version_id);
                    }
                    None => {
                        variants.insert(v.variant.clone(), BTreeSet::from([v.version_id]));
                    }
                }
            }
            for s in &t.version_state {
                o.version_states
                    .entry(s.version_id)
                    .or_default()
                    .push(s.clone());
            }
            for e in &t.edges {
                o.edges.insert(e.edge_id, e.clone());
            }
            for s in &t.edge_state {
                o.edge_states
                    .entry(s.edge_id)
                    .or_default()
                    .push((seg, s.clone()));
            }
            for a in &t.acl_sets {
                o.acl.insert(
                    a.acl_set_id.get(),
                    (a.allow.clone(), a.deny.clone(), a.created_tx),
                );
            }
            for e in &t.erasures {
                let by_id = match o.erasures.get_mut(e.target_type.as_str()) {
                    Some(m) => m,
                    None => o.erasures.entry(e.target_type.clone()).or_default(),
                };
                by_id
                    .entry(e.target_id)
                    .and_modify(|t0| *t0 = (*t0).min(e.tx))
                    .or_insert(e.tx);
            }
            for w in &t.withdrawals {
                match o.withdrawals.get_mut(w.batch_id.as_str()) {
                    Some(t0) => *t0 = (*t0).min(w.tx),
                    None => {
                        o.withdrawals.insert(w.batch_id.clone(), w.tx);
                    }
                }
            }
        }
        for (ty, ids) in &o.erasures {
            let whole = ty.as_str() == TargetType::Node.as_str();
            if !whole && ty.as_str() != TargetType::NodeAttrs.as_str() {
                continue;
            }
            for id in ids.keys() {
                let Some(n) = u32::try_from(*id).ok().and_then(NodeId::new) else {
                    continue;
                };
                if let Some(row) = o.nodes.get_mut(&n) {
                    if whole {
                        row.uri = erased_node_uri(n);
                    }
                    row.attrs.clear();
                }
            }
        }
        o.segments = segments;
        o
    }

    /// Every node ID.
    pub fn node_ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.keys().copied()
    }

    /// Every version ID.
    pub fn version_ids(&self) -> impl Iterator<Item = VersionId> + '_ {
        self.versions.keys().copied()
    }

    /// Every edge ID.
    pub fn edge_ids(&self) -> impl Iterator<Item = EdgeId> + '_ {
        self.edges.keys().copied()
    }

    /// A node row.
    #[must_use]
    pub fn node(&self, n: NodeId) -> Option<&NodeRow> {
        self.nodes.get(&n)
    }

    /// The node with this URI.
    #[must_use]
    pub fn node_by_uri(&self, uri: &str) -> Option<NodeId> {
        self.nodes
            .values()
            .find(|n| n.uri == uri)
            .map(|n| n.node_id)
    }

    /// A version row.
    #[must_use]
    pub fn version(&self, v: VersionId) -> Option<&VersionRow> {
        self.versions.get(&v).map(|x| &x.1)
    }

    /// The segment holding a version's content.
    #[must_use]
    pub fn version_segment(&self, v: VersionId) -> Option<SegmentId> {
        self.versions.get(&v).map(|x| x.0)
    }

    /// An edge row.
    #[must_use]
    pub fn edge(&self, e: EdgeId) -> Option<&EdgeRow> {
        self.edges.get(&e)
    }

    fn erased_at(&self, ty: &str, id: u64, t: Tx) -> bool {
        self.erasures
            .get(ty)
            .and_then(|m| m.get(&id))
            .is_some_and(|&x| x <= t)
    }

    /// The versions sharing `row`'s version key (any lifecycle, any `tx`).
    fn key_versions(&self, row: &VersionRow) -> impl Iterator<Item = VersionId> + '_ {
        self.keys
            .get(&row.node_id)
            .and_then(|m| m.get(row.variant.as_str()))
            .into_iter()
            .flatten()
            .copied()
    }

    /// The members of `row`'s resolution set at `t`, lazily, in ID order.
    fn resolution_members<'a>(
        &'a self,
        pack: &'a DomainPack,
        row: &VersionRow,
        t: Tx,
    ) -> impl Iterator<Item = VersionId> + 'a {
        self.key_versions(row)
            .filter(move |&w| self.in_resolution_set(pack, w, t))
    }

    fn withdrawn_at(&self, batch: &str, t: Tx) -> bool {
        self.withdrawals.get(batch).is_some_and(|&x| x <= t)
    }

    /// The batch that created a version: its state row at `created_tx`.
    fn version_created_batch(&self, v: VersionId) -> Option<&str> {
        let created = self.version(v)?.created_tx;
        self.version_states
            .get(&v)?
            .iter()
            .find(|s| s.tx == created)
            .map(|s| s.batch_id.as_str())
    }

    fn edge_created_batch(&self, e: EdgeId) -> Option<&str> {
        let created = self.edge(e)?.created_tx;
        self.edge_states
            .get(&e)?
            .iter()
            .find(|s| s.1.tx == created)
            .map(|s| s.1.batch_id.as_str())
    }

    /// Whether a version is erased or withdrawn at `t`.
    #[must_use]
    pub fn version_gone(&self, v: VersionId, t: Tx) -> bool {
        self.erased_at("version", v.get(), t)
            || self
                .version_created_batch(v)
                .is_some_and(|b| self.withdrawn_at(b, t))
    }

    /// Whether an edge is erased or withdrawn at `t`.
    #[must_use]
    pub fn edge_gone(&self, e: EdgeId, t: Tx) -> bool {
        self.erased_at("edge", e.get(), t)
            || self
                .edge_created_batch(e)
                .is_some_and(|b| self.withdrawn_at(b, t))
    }

    /// The state of a version at `t`.
    #[must_use]
    pub fn version_state(&self, v: VersionId, t: Tx) -> Option<&VersionStateRow> {
        state_at(self.version_states.get(&v)?, t, |s| s.tx)
    }

    /// The state of an edge at `t`.
    #[must_use]
    pub fn edge_state(&self, e: EdgeId, t: Tx) -> Option<&EdgeStateRow> {
        let rows = self.edge_states.get(&e)?;
        rows.iter()
            .map(|x| &x.1)
            .filter(|s| s.tx <= t)
            .max_by_key(|s| s.tx)
    }

    /// Whether `labels` (plus `public`) satisfy ACL set `id`: some allow
    /// label held and no deny label held (spec 01 §8.1).
    #[must_use]
    pub fn acl_ok(&self, id: u32, labels: &BTreeSet<String>) -> bool {
        let Some((allow, deny, _)) = self.acl.get(&id) else {
            return false;
        };
        let holds = |l: &String| l == PUBLIC || labels.contains(l);
        allow.iter().any(holds) && !deny.iter().any(holds)
    }

    /// The lifecycle, tier and ACL tests of spec 01 §5.4.
    fn filters_ok(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        lifecycle: Lifecycle,
        tier: &str,
        acl: u32,
    ) -> bool {
        ctx.lifecycle.contains(&lifecycle)
            && pack.tier_by_name(tier).unwrap_or(0) >= ctx.min_tier_rank
            && self.acl_ok(acl, &ctx.labels)
    }

    /// Whether `node`'s kind uses supersession (an unknown kind counts as
    /// superseding, the pack default).
    #[must_use]
    pub fn kind_supersedes(&self, pack: &DomainPack, node: NodeId) -> bool {
        self.node(node)
            .and_then(|n| pack.node_kind_by_name(&n.kind))
            .is_none_or(|k| k.supersession)
    }

    /// Whether `v` is a member of its key's resolution set at `t`: created
    /// by `t`, latest state `verified`, creating batch not withdrawn (erased
    /// versions stay in; spec 01 §5.6).
    #[must_use]
    pub fn in_resolution_set(&self, pack: &DomainPack, v: VersionId, t: Tx) -> bool {
        let Some(row) = self.version(v) else {
            return false;
        };
        row.created_tx <= t
            && self.kind_supersedes(pack, row.node_id)
            && self
                .version_state(v, t)
                .is_some_and(|s| s.lifecycle == Lifecycle::Verified)
            && !self
                .version_created_batch(v)
                .is_some_and(|b| self.withdrawn_at(b, t))
    }

    /// The resolution set of `v`'s version key at `t` (empty for a kind
    /// without supersession).
    #[must_use]
    pub fn resolution_set(&self, pack: &DomainPack, v: VersionId, t: Tx) -> Vec<VersionId> {
        let Some(row) = self.version(v) else {
            return Vec::new();
        };
        self.resolution_members(pack, row, t).collect()
    }

    /// Brute-force supersession: whether some other member of `v`'s
    /// resolution set at `t` covers `day`, is asserted at or before
    /// `cutoff`, and strictly after `v`. A version outside the set is
    /// never superseded.
    #[must_use]
    pub fn superseded(
        &self,
        pack: &DomainPack,
        v: VersionId,
        t: Tx,
        day: Day,
        cutoff: Option<Day>,
    ) -> bool {
        if !self.in_resolution_set(pack, v, t) {
            return false;
        }
        let (Some(row), Some(mine)) = (
            self.version(v),
            self.version_state(v, t)
                .and_then(|s| s.asserted_at.as_day()),
        ) else {
            return false;
        };
        self.resolution_members(pack, row, t).any(|w| {
            if w == v {
                return false;
            }
            let Some(s) = self.version_state(w, t) else {
                return false;
            };
            let Some(theirs) = s.asserted_at.as_day() else {
                return false;
            };
            s.valid_from <= day
                && day < s.valid_to
                && theirs > mine
                && cutoff.is_none_or(|a| theirs <= a)
        })
    }

    /// Whether `v` is effective at `(T, D, A)` by time alone: covers `D`,
    /// asserted at or before `A` (known when `A` is bounded), and not
    /// superseded on `D` under `A` (spec 01 §5.6).
    #[must_use]
    pub fn version_effective(&self, pack: &DomainPack, ctx: &OracleContext, v: VersionId) -> bool {
        let Some(s) = self.version_state(v, ctx.tx) else {
            return false;
        };
        s.valid_from <= ctx.as_of
            && ctx.as_of < s.valid_to
            && passes_cutoff(s.asserted_at, ctx.cutoff)
            && !self.superseded(pack, v, ctx.tx, ctx.as_of, ctx.cutoff)
    }

    /// Whether version `v` is eligible in `ctx` (spec 01 §5.4): created by
    /// `T`, not erased or withdrawn, not void, effective, and passing the
    /// lifecycle, tier and ACL tests.
    #[must_use]
    pub fn version_eligible(&self, pack: &DomainPack, ctx: &OracleContext, v: VersionId) -> bool {
        let Some(row) = self.version(v) else {
            return false;
        };
        if row.created_tx > ctx.tx || row.void {
            return false;
        }
        let Some(s) = self.version_state(v, ctx.tx) else {
            return false;
        };
        !self.version_gone(v, ctx.tx)
            && self.filters_ok(pack, ctx, s.lifecycle, &s.tier, s.acl_set_id.get())
            && self.version_effective(pack, ctx, v)
    }

    /// Every eligible version in `ctx`.
    #[must_use]
    pub fn eligible_versions(&self, pack: &DomainPack, ctx: &OracleContext) -> BTreeSet<VersionId> {
        self.version_ids()
            .filter(|&v| self.version_eligible(pack, ctx, v))
            .collect()
    }

    /// The days on which `v` is effective at `t` under `cutoff`, as
    /// disjoint intervals: its valid interval, when its assertion passes the
    /// cutoff, minus the valid interval of every member of its resolution
    /// set that supersedes it there by brute force (the predicate of
    /// [`CanonicalOracle::superseded`]).
    #[must_use]
    pub fn effective_days(
        &self,
        pack: &DomainPack,
        v: VersionId,
        t: Tx,
        cutoff: Option<Day>,
    ) -> Vec<(Day, Day)> {
        let Some(s) = self.version_state(v, t) else {
            return Vec::new();
        };
        if s.valid_from >= s.valid_to || !passes_cutoff(s.asserted_at, cutoff) {
            return Vec::new();
        }
        let mut pieces = vec![(s.valid_from, s.valid_to)];
        if !self.in_resolution_set(pack, v, t) {
            return pieces;
        }
        let (Some(row), Some(mine)) = (self.version(v), s.asserted_at.as_day()) else {
            return pieces;
        };
        for w in self.resolution_members(pack, row, t) {
            if w == v {
                continue;
            }
            let Some(ws) = self.version_state(w, t) else {
                continue;
            };
            let Some(theirs) = ws.asserted_at.as_day() else {
                continue;
            };
            if theirs > mine && cutoff.is_none_or(|a| theirs <= a) {
                pieces = subtract_interval(&pieces, ws.valid_from, ws.valid_to);
            }
        }
        pieces
    }

    /// The rows of a scan in `ctx` (spec 06 §10.1), in scan order: versions
    /// created by `T`, not erased or withdrawn, not void, passing the
    /// filters and the lifecycle, tier and ACL tests, with `valid_from` in
    /// range, and eligible on `as_of` (`in_force`) or effective on some day
    /// of the window (`timeline`; with `include_superseded`, covering a day
    /// of the window suffices and `superseded` reports the difference).
    #[must_use]
    pub fn scan(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        spec: &OracleScan,
    ) -> Vec<OracleScanRow> {
        let t = ctx.tx;
        let mask = spec
            .exclude_flags
            .iter()
            .filter_map(|f| pack.flag_mask(f))
            .fold(0u32, |m, b| m | b);
        let nodes: Option<BTreeSet<NodeId>> = (!spec.nodes.is_empty()).then(|| {
            spec.nodes
                .iter()
                .filter_map(|u| self.node_by_uri(u))
                .flat_map(|n| self.members(self.resolve(n, t), t))
                .collect()
        });
        let from = spec.window_from.unwrap_or(DAY_MIN);
        let to = spec.window_to.unwrap_or(DAY_MAX);
        let mut out = Vec::new();
        for (&v, (_, row)) in &self.versions {
            if row.created_tx > t || row.void || self.version_gone(v, t) {
                continue;
            }
            let Some(node) = self.node(row.node_id) else {
                continue;
            };
            let filtered = (!spec.kinds.is_empty() && !spec.kinds.contains(&node.kind))
                || (!spec.scopes.is_empty()
                    && !spec.scopes.iter().any(|p| scope_within(&node.scope, p)))
                || (!spec.variants.is_empty() && !spec.variants.contains(&row.variant))
                || nodes.as_ref().is_some_and(|ns| !ns.contains(&row.node_id));
            if filtered {
                continue;
            }
            let Some(s) = self.version_state(v, t) else {
                continue;
            };
            if s.flags.bits() & mask != 0
                || !self.filters_ok(pack, ctx, s.lifecycle, &s.tier, s.acl_set_id.get())
                || spec.valid_from_min.is_some_and(|m| s.valid_from < m)
                || spec.valid_from_end.is_some_and(|e| s.valid_from >= e)
            {
                continue;
            }
            let superseded = if spec.timeline {
                if !passes_cutoff(s.asserted_at, ctx.cutoff)
                    || from.max(s.valid_from) >= to.min(s.valid_to)
                {
                    continue;
                }
                let hit = self
                    .effective_days(pack, v, t, ctx.cutoff)
                    .iter()
                    .any(|&(f, e)| f.max(from) < e.min(to));
                if !hit && !spec.include_superseded {
                    continue;
                }
                !hit
            } else {
                if !self.version_effective(pack, ctx, v) {
                    continue;
                }
                false
            };
            out.push(OracleScanRow {
                valid_from: s.valid_from,
                node: row.node_id,
                version: v,
                superseded,
            });
        }
        out.sort_unstable();
        if spec.desc {
            out.reverse();
        }
        out
    }

    /// `omitted.undated_versions` of an unfiltered query in `ctx` (spec 06
    /// §3): under a bounded cutoff, the versions that pass every Stage 1
    /// test (created by `T`, not gone, not void, cover `D`, lifecycle, tier,
    /// ACL) but whose `asserted_at` is unknown. `0` when unbounded.
    #[must_use]
    pub fn undated_versions(&self, pack: &DomainPack, ctx: &OracleContext) -> u64 {
        if ctx.cutoff.is_none() {
            return 0;
        }
        let n = self
            .versions
            .iter()
            .filter(|(v, (_, row))| {
                if row.created_tx > ctx.tx || row.void || self.version_gone(**v, ctx.tx) {
                    return false;
                }
                self.version_state(**v, ctx.tx).is_some_and(|s| {
                    s.asserted_at.as_day().is_none()
                        && s.valid_from <= ctx.as_of
                        && ctx.as_of < s.valid_to
                        && self.filters_ok(pack, ctx, s.lifecycle, &s.tier, s.acl_set_id.get())
                })
            })
            .count();
        n as u64
    }

    /// Whether edge `e` is eligible in `ctx` (its own state, spec 01 §5.4,
    /// §6): `valid_from ≤ D`, asserted at or before `A`, and either
    /// `D < valid_to` or the end was asserted after `A`.
    #[must_use]
    pub fn edge_eligible(&self, pack: &DomainPack, ctx: &OracleContext, e: EdgeId) -> bool {
        let Some(row) = self.edge(e) else {
            return false;
        };
        if row.created_tx > ctx.tx {
            return false;
        }
        let Some(s) = self.edge_state(e, ctx.tx) else {
            return false;
        };
        let end_unknown_at_cutoff = match (ctx.cutoff, s.end_asserted_at.as_day()) {
            (Some(a), Some(end)) => end > a,
            _ => false,
        };
        !self.edge_gone(e, ctx.tx)
            && s.valid_from <= ctx.as_of
            && passes_cutoff(s.asserted_at, ctx.cutoff)
            && (ctx.as_of < s.valid_to || end_unknown_at_cutoff)
            && self.filters_ok(pack, ctx, s.lifecycle, &s.tier, s.acl_set_id.get())
    }

    /// The truncation of this database at commit `t` and cutoff `a` (spec
    /// 09 §9, *Cutoff equals truncation*): every version and edge whose
    /// `asserted_at` at `t` is unknown or after `a` is removed, and every
    /// edge whose end was asserted after `a` is reopened (`valid_to =
    /// DAY_MAX`, `end_asserted_at` unknown). State rows after `t` are
    /// dropped, so the result answers contexts at `t` only.
    #[must_use]
    pub fn truncated(&self, t: Tx, a: Day) -> Self {
        let mut o = self.clone();
        let late = |x: Assertion| x.as_day().is_none_or(|d| d > a);
        for states in o.version_states.values_mut() {
            states.retain(|s| s.tx <= t);
        }
        for (&v, (_, row)) in &self.versions {
            if !self
                .version_state(v, t)
                .is_some_and(|s| late(s.asserted_at))
            {
                continue;
            }
            o.versions.remove(&v);
            if let Some(k) = o
                .keys
                .get_mut(&row.node_id)
                .and_then(|m| m.get_mut(row.variant.as_str()))
            {
                k.remove(&v);
            }
            o.version_states.remove(&v);
        }
        for states in o.edge_states.values_mut() {
            states.retain(|(_, s)| s.tx <= t);
        }
        for &e in self.edges.keys() {
            let Some(s) = self.edge_state(e, t) else {
                continue;
            };
            if late(s.asserted_at) {
                o.edges.remove(&e);
                o.edge_states.remove(&e);
                continue;
            }
            if s.end_asserted_at.as_day().is_some_and(|d| d > a) {
                if let Some(rows) = o.edge_states.get_mut(&e) {
                    for (_, r) in rows.iter_mut().filter(|(_, r)| r.tx == s.tx) {
                        r.valid_to = DAY_MAX;
                        r.end_asserted_at = Assertion::UNKNOWN;
                    }
                }
            }
        }
        o
    }

    fn node_exists(&self, n: NodeId, t: Tx) -> bool {
        self.node(n).is_some_and(|r| r.created_tx <= t)
    }

    /// The redirect target of `n` at `t`, if any.
    fn redirect(&self, n: NodeId, t: Tx) -> Option<NodeId> {
        state_at(self.node_states.get(&n)?, t, |s| s.tx).and_then(|s| s.redirect_to)
    }

    /// The survivor of `n` at `t`: redirects followed to the end (spec 01
    /// §9.2). Cycles are impossible (K11); a bound guards anyway.
    #[must_use]
    pub fn resolve(&self, n: NodeId, t: Tx) -> NodeId {
        let mut cur = n;
        for _ in 0..=self.nodes.len() {
            match self.redirect(cur, t) {
                Some(next) => cur = next,
                None => return cur,
            }
        }
        cur
    }

    /// Every node whose survivor at `t` is `s` (including `s`).
    #[must_use]
    pub fn members(&self, s: NodeId, t: Tx) -> BTreeSet<NodeId> {
        self.nodes
            .keys()
            .copied()
            .filter(|&n| self.node_exists(n, t) && self.resolve(n, t) == s)
            .collect()
    }

    /// The class of a node, by its kind in `pack`.
    #[must_use]
    pub fn class(&self, pack: &DomainPack, n: NodeId) -> Option<NodeClass> {
        let kind = &self.node(n)?.kind;
        pack.node_kind_by_name(kind).map(|k| k.class)
    }

    /// The eligible versions of survivor `s` and its redirected members.
    #[must_use]
    pub fn survivor_versions(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        s: NodeId,
    ) -> BTreeSet<VersionId> {
        let members = self.members(s, ctx.tx);
        self.versions
            .iter()
            .filter(|(_, (_, r))| members.contains(&r.node_id))
            .map(|(v, _)| *v)
            .filter(|&v| self.version_eligible(pack, ctx, v))
            .collect()
    }

    /// Whether survivor `s` is visible: a container or entity, or with at
    /// least one eligible version among its members (spec 01 §5.4).
    #[must_use]
    pub fn visible(&self, pack: &DomainPack, ctx: &OracleContext, s: NodeId) -> bool {
        if !self.node_exists(s, ctx.tx) {
            return false;
        }
        matches!(
            self.class(pack, s),
            Some(NodeClass::Container | NodeClass::Entity)
        ) || !self.survivor_versions(pack, ctx, s).is_empty()
    }

    /// What a lookup of node `n` returns: `None` when the node is unknown
    /// or invisible, else its survivor and the eligible versions.
    #[must_use]
    pub fn lookup(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        n: NodeId,
    ) -> Option<(NodeId, BTreeSet<VersionId>)> {
        if !self.node_exists(n, ctx.tx) {
            return None;
        }
        let s = self.resolve(n, ctx.tx);
        if !self.node_exists(s, ctx.tx) {
            return None;
        }
        let versions = self.survivor_versions(pack, ctx, s);
        if versions.is_empty() && !self.visible(pack, ctx, s) {
            return None;
        }
        Some((s, versions))
    }

    /// The traversable edges of node `n` in `direction` (`out` follows
    /// `src → dst`, `in` the reverse), restricted to `kinds` when not empty
    /// (spec 01 §5.4: eligible, and the far endpoint is visible). An
    /// invisible anchor has no traversable edges.
    #[must_use]
    pub fn traversable(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        n: NodeId,
        outgoing: bool,
        kinds: &BTreeSet<String>,
    ) -> BTreeSet<OracleEdge> {
        let mut out = BTreeSet::new();
        if !self.node_exists(n, ctx.tx) {
            return out;
        }
        let s = self.resolve(n, ctx.tx);
        if !self.visible(pack, ctx, s) {
            return out;
        }
        let members = self.members(s, ctx.tx);
        for (id, e) in &self.edges {
            if !kinds.is_empty() && !kinds.contains(&e.kind) {
                continue;
            }
            let (near, far) = if outgoing {
                (Some(e.src_node), e.dst_node)
            } else {
                (e.dst_node, Some(e.src_node))
            };
            let (Some(near), Some(far)) = (near, far) else {
                continue;
            };
            if !members.contains(&near) || !self.edge_eligible(pack, ctx, *id) {
                continue;
            }
            if !self.node_exists(far, ctx.tx) {
                continue;
            }
            let far = self.resolve(far, ctx.tx);
            if far == s || !self.visible(pack, ctx, far) {
                continue;
            }
            out.insert(OracleEdge {
                edge_id: *id,
                kind: e.kind.clone(),
                far,
            });
        }
        out
    }

    /// The negative treatment of node `n`: its traversable incoming edges
    /// of the pack's negative kinds.
    #[must_use]
    pub fn negative_treatment(
        &self,
        pack: &DomainPack,
        ctx: &OracleContext,
        n: NodeId,
    ) -> BTreeSet<OracleEdge> {
        let kinds: BTreeSet<String> = pack
            .definition()
            .edge_kind
            .iter()
            .filter(|k| k.negative)
            .map(|k| k.name.clone())
            .collect();
        if kinds.is_empty() {
            return BTreeSet::new();
        }
        self.traversable(pack, ctx, n, false, &kinds)
    }

    /// The latest `tx` at which a version of `v`'s key was created, got a
    /// state row or was withdrawn, at or before `t`; `None` for a kind
    /// without supersession (spec 04 §11, key-activity rule).
    fn key_activity(&self, pack: &DomainPack, v: VersionId, t: Tx) -> Option<Tx> {
        let row = self.version(v)?;
        if !self.kind_supersedes(pack, row.node_id) {
            return None;
        }
        self.key_versions(row)
            .filter_map(|w| {
                let r = self.version(w)?;
                if r.created_tx > t {
                    return None;
                }
                let changed = self
                    .version_states
                    .get(&w)
                    .into_iter()
                    .flatten()
                    .map(|s| s.tx)
                    .filter(|x| *x <= t)
                    .max();
                let withdrawn = self
                    .version_created_batch(w)
                    .and_then(|b| self.withdrawals.get(b).copied())
                    .filter(|x| *x <= t);
                [Some(r.created_tx), changed, withdrawn]
                    .into_iter()
                    .flatten()
                    .max()
            })
            .max()
    }

    /// Rebuilds the state patch of segment `seg` as of commit `tx` from the
    /// canonical state rows (spec 04 §11): each version whose content the
    /// segment holds and that has a later state row, is erased or
    /// withdrawn, or whose version key (of a superseding kind) saw activity
    /// after the segment, with its latest state and complete shadow list;
    /// and a tombstone for each edge with a state row in the segment that
    /// is superseded, erased or withdrawn. `None` when the segment needs no
    /// patch.
    ///
    /// # Errors
    ///
    /// `rows_sidecar` is not a valid rows sidecar, or the patch cannot be
    /// encoded.
    pub fn rebuild_patch(
        &self,
        pack: &DomainPack,
        seg: &SegmentEntry,
        rows_sidecar: &[u8],
        layout_epoch: normadb_types::LayoutEpoch,
        tx: Tx,
    ) -> Result<Option<Vec<u8>>> {
        let rows = RowsSidecar::open(rows_sidecar.to_vec())?;
        let mut overrides = Vec::new();
        for (v, (holder, _)) in &self.versions {
            if *holder != seg.id {
                continue;
            }
            let Some(latest) = self.version_state(*v, tx) else {
                continue;
            };
            let gone = self.version_gone(*v, tx);
            let changed = self
                .version_states
                .get(v)
                .is_some_and(|rows| rows.iter().any(|s| s.tx > seg.tx_max && s.tx <= tx));
            let key_active = self
                .key_activity(pack, *v, tx)
                .is_some_and(|a| a > seg.tx_max);
            if !(changed || gone || key_active) {
                continue;
            }
            let Some(vord) = rows.find_version_ord(*v) else {
                continue;
            };
            let shadows = if gone || !self.in_resolution_set(pack, *v, tx) {
                Vec::new()
            } else {
                let members: Vec<ResolutionMember> = self
                    .version(*v)
                    .into_iter()
                    .flat_map(|row| self.resolution_members(pack, row, tx))
                    .filter_map(|w| {
                        let s = self.version_state(w, tx)?;
                        Some(ResolutionMember {
                            version_id: w,
                            valid_from: s.valid_from,
                            valid_to: s.valid_to,
                            asserted_at: s.asserted_at,
                            void: self.version(w)?.void,
                        })
                    })
                    .collect();
                compute_shadows(&members)
                    .into_iter()
                    .find(|(id, _)| id == v)
                    .map(|(_, r)| r)
                    .unwrap_or_default()
            };
            overrides.push(PatchOverride {
                ord: vord,
                state: VersionStateOverride {
                    valid_from: latest.valid_from,
                    valid_to: latest.valid_to,
                    asserted_at: latest.asserted_at,
                    acl_set_id: latest.acl_set_id.get(),
                    flags: latest.flags.bits(),
                    lifecycle: latest.lifecycle,
                    tier: pack.tier_by_name(&latest.tier).unwrap_or(0),
                    gone,
                },
                shadows,
            });
        }
        let mut tomb = RoaringBitmap::new();
        for (e, states) in &self.edge_states {
            if !states.iter().any(|(s, _)| *s == seg.id) {
                continue;
            }
            let superseded = states.iter().any(|(_, s)| s.tx > seg.tx_max && s.tx <= tx);
            if !superseded && !self.edge_gone(*e, tx) {
                continue;
            }
            if let Some(eord) = rows.find_edge_ord(*e) {
                tomb.insert(eord.get());
            }
        }
        if overrides.is_empty() && tomb.is_empty() {
            return Ok(None);
        }
        let params = ContainerParams::new(layout_epoch, seg.id, pack.hash());
        Ok(Some(build_patch(params, tx, &overrides, &tomb)?))
    }
}

/// Whether an assertion day passes a cutoff: always when unbounded, else
/// known and at or before it.
fn passes_cutoff(a: Assertion, cutoff: Option<Day>) -> bool {
    match cutoff {
        None => true,
        Some(c) => a.as_day().is_some_and(|d| d <= c),
    }
}
