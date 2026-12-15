//! Server-side declarative scoped sync (decision D47).
//!
//! [`plan_sync`] diffs a declarative [`SyncRequest`] against the head state
//! and returns the [`StagedBatch`] that brings the database to the requested
//! state, with the [`SyncCounts`] of what it changes. An unchanged item
//! emits no row, so a repeated sync commits nothing and never grows a
//! resolution set (K9). The batch then goes through the planning,
//! validation (K1–K15, pack invariants, review rules) and triggers of any
//! other batch: [`execute_sync_wal`] commits it through the group
//! committer, [`execute_sync_bulk`] through the staged segment path, and a
//! `dry_run` evaluates it on a discarded tentative state.
//!
//! Every map and set of the planner is ordered, and items, edges and scope
//! entries are visited in request or key order, so a plan is a pure
//! function of the request, the head state and the batch ID.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_build::{
    plan_batch, row_of, AssignedIds, BatchMetadata, CompactSnapshot, IdRange, IdReservation,
    InputAcl, InputEdge, InputEdgeState, InputNode, InputPassage, InputReview, InputSpan,
    InputState, InputStateChange, InputStatePatchSet, InputTable, InputVersion, ItemRef,
    ReservationRequest, SegmentData, SnapshotView, StagedBatch, TargetId, TargetRef,
};
use normadb_canonical::{EdgeRow, EdgeStateRow, NodeRow, VersionRow, VersionStateRow};
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, Manifest, NextIds};
use normadb_types::model::{FIRST_PACK_FLAG_BIT, LAST_PACK_FLAG_BIT};
use normadb_types::{
    jcs, AclSet, AclSetId, Assertion, BatchId, Day, EdgeId, ErrorCode, ErrorDetail, Flags,
    Identity, Lifecycle, NodeId, NormaError, Result, SegmentId, Sha256, Source, Span, TargetType,
    Tx, Verdict, VersionId, VersionKey, DAY_MAX, DAY_MIN,
};
use serde::{Deserialize, Serialize};

use crate::attrs::{AttrIndex, AttrIndexSpec};
use crate::committer::{
    check_pinned_head, estimate_ids, head_adjacency, head_attrs, CommitOutcome, Committer,
    StageOptions, MAX_BUILD_ATTEMPTS,
};
use crate::context::{
    edge_alive, load_older_texts, policy_of, version_alive, Adjacency, AdjacencySpec,
};
use crate::group::{GroupCommitOutcome, GroupCommitter, GroupOp, StateHash};
use crate::idempotency::value_digest;
use crate::triggers::run_triggers;
use crate::validate::{validate, ValidationInput, ValidationMode};
use crate::wal_commit::{current_state_hash, MAX_WAL_ATTEMPTS};

/// The most bytes of an `idempotency_key`.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;

/// The edge attribute that stores the `sync_key` of a synced edge.
pub const SYNC_KEY_ATTR: &str = "sync_key";

/// What a sync does with the items it leaves out.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Adds and updates the items of the request; nothing else changes.
    #[default]
    Upsert,
    /// Also applies `missing_policy` to every active version and edge
    /// within `scope_filter` that the request leaves out.
    ScopedReconcile,
}

/// How an item is matched against the current version of its key.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchBy {
    /// Text hash and `void`.
    TextSha256,
    /// Text hash, `title`, `void`, `attrs` and `evidence`.
    #[default]
    TextAndAttrs,
    /// `source.sha256` and `void`; every item needs a `source.sha256`.
    SourceSha256,
}

/// What replaces a current version whose content changed.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStrategy {
    /// A new version; supersession (K9, D30) shadows the current one.
    #[default]
    Supersede,
    /// Closes the current version at the new `valid_from` (retracts it when
    /// it starts on or after that day), then adds the new version.
    CloseAndReplace,
    /// Retracts the current version (a proposed one is rejected), then adds
    /// the new version.
    RetractAndReplace,
}

/// What happens when an existing node has other attributes than its item.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeAttrsMismatch {
    /// The sync fails with `invariant_violation` (K3).
    #[default]
    Error,
    /// The stored attributes are kept.
    Ignore,
}

/// What a `scoped_reconcile` sync does with an active version or edge in
/// scope that the request leaves out.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum MissingPolicy {
    /// Leaves it untouched.
    #[default]
    Ignore,
    /// Retracts it (a proposed item is rejected).
    Retract,
    /// Adds one void version per version key (K15), and closes edges at
    /// `valid_from` with `end_asserted_at = asserted_at`.
    Void {
        /// Start of the void version.
        valid_from: Day,
        /// Assertion day of the void version.
        #[serde(default)]
        asserted_at: Option<Day>,
    },
    /// Closes it at `valid_to` (retracts it when it starts on or after that
    /// day).
    CloseValidTo {
        /// The new end of validity.
        valid_to: Day,
        /// For edges: the day the end became known (D32, K14).
        #[serde(default)]
        end_asserted_at: Option<Day>,
        /// Correction note for dated items (K13).
        #[serde(default)]
        correction: Option<String>,
    },
}

/// The part of the database a `scoped_reconcile` sync owns.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncScopeFilter {
    /// Canonical URI prefix of the nodes in scope; required unless
    /// `allow_full_scan`.
    #[serde(default)]
    pub uri_prefix: Option<String>,
    /// Only versions of this variant.
    #[serde(default)]
    pub variant: Option<String>,
    /// Only nodes of these kinds (empty for every kind).
    #[serde(default)]
    pub node_kinds: Vec<String>,
    /// Only nodes with exactly this scope.
    #[serde(default)]
    pub scope: Option<String>,
    /// Only versions and edges whose `source.producer` is this.
    #[serde(default)]
    pub source_producer: Option<String>,
    /// Allows a scope without `uri_prefix`, which visits every node.
    #[serde(default)]
    pub allow_full_scan: bool,
}

/// A passage of a synced version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPassage {
    /// 0-based order within the version.
    pub seq: u32,
    /// First byte.
    pub byte_start: u32,
    /// Length in bytes.
    pub byte_len: u32,
    /// Vectors by space name; each a JSON array or a base64 string
    /// ([`normadb_build::deserialize_vectors`]).
    #[serde(default, deserialize_with = "normadb_build::deserialize_vectors")]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// One node of a sync, with the version of one of its keys when `state` is
/// present.
///
/// Spans name versions by ID, or by `{"ref": "<uri>#<variant>"}` for the
/// version of an earlier item of the same request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncItem {
    /// Canonical URI (or an alias of an existing node).
    pub uri: String,
    /// Node kind.
    pub kind: String,
    /// Scope path (`""` for global).
    #[serde(default)]
    pub scope: String,
    /// Node attributes.
    #[serde(default)]
    pub node_attrs: BTreeMap<String, String>,
    /// Alias URIs.
    #[serde(default)]
    pub aliases: Vec<String>,
    /// Variant of the version.
    #[serde(default)]
    pub variant: String,
    /// Heading.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Full text; absent is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Version attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Supporting spans.
    #[serde(default)]
    pub evidence: Vec<InputSpan>,
    /// Provenance; required with `state`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// A void version (K15).
    #[serde(default)]
    pub void: bool,
    /// The desired state of the version; without it only the node is
    /// synced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<InputState>,
    /// Passages with inline vectors, written with a new version.
    #[serde(default)]
    pub passages: Vec<SyncPassage>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
}

/// One edge of a sync, matched by `(kind, src_uri, dst_uri, sync_key)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncEdge {
    /// Edge kind.
    pub kind: String,
    /// Source node URI.
    pub src_uri: String,
    /// Target node URI.
    pub dst_uri: String,
    /// 0 to 255.
    #[serde(default)]
    pub severity: u8,
    /// Supporting excerpt.
    #[serde(default)]
    pub evidence: Option<InputSpan>,
    /// The part of the target referred to.
    #[serde(default)]
    pub target_span: Option<InputSpan>,
    /// Attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The desired state.
    pub state: InputEdgeState,
    /// Distinguishes parallel edges of one kind between two nodes; stored
    /// as the `sync_key` attribute.
    #[serde(default)]
    pub sync_key: Option<String>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default)]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default)]
    pub state_note: Option<String>,
}

/// A declarative sync request (`POST /v1/db/{db}/sync`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncRequest {
    /// Makes the sync idempotent: a ULID is the batch ID, anything else is
    /// hashed into one (see [`sync_batch_id`]).
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// `upsert` or `scoped_reconcile`.
    #[serde(default)]
    pub mode: SyncMode,
    /// Plans, validates and runs triggers without committing.
    #[serde(default)]
    pub dry_run: bool,
    /// Commit only while the head is this commit.
    #[serde(default)]
    pub expected_head_tx: Option<Tx>,
    /// The scope of `scoped_reconcile`.
    #[serde(default)]
    pub scope_filter: Option<SyncScopeFilter>,
    /// How items match current versions.
    #[serde(default)]
    pub match_by: MatchBy,
    /// What replaces a changed version.
    #[serde(default)]
    pub update_strategy: UpdateStrategy,
    /// What happens when node attributes differ.
    #[serde(default)]
    pub node_attrs_mismatch: NodeAttrsMismatch,
    /// What happens to what `scoped_reconcile` leaves out.
    #[serde(default)]
    pub missing_policy: MissingPolicy,
    /// Default correction note (K13).
    #[serde(default)]
    pub correction: Option<String>,
    /// Default audit note on state changes.
    #[serde(default)]
    pub state_note: Option<String>,
    /// Batch producer; defaults to the caller's principal.
    #[serde(default)]
    pub producer: Option<String>,
    /// Version of the producer.
    #[serde(default)]
    pub producer_version: Option<String>,
    /// The nodes and versions.
    #[serde(default)]
    pub items: Vec<SyncItem>,
    /// The edges.
    #[serde(default)]
    pub edges: Vec<SyncEdge>,
}

/// What a sync changes.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncCounts {
    /// New nodes.
    pub nodes_added: u64,
    /// New non-void versions.
    pub versions_added: u64,
    /// Current versions replaced by `supersede` or closed by
    /// `close_and_replace`.
    pub versions_superseded: u64,
    /// Versions whose state alone changed (closes of `close_valid_to`
    /// included).
    pub versions_state_updated: u64,
    /// Versions retracted or rejected.
    pub versions_retracted: u64,
    /// New void versions.
    pub versions_voided: u64,
    /// Items whose version and state already match.
    pub versions_unchanged: u64,
    /// New edges.
    pub edges_added: u64,
    /// Edges whose state alone changed.
    pub edges_state_updated: u64,
    /// Edges retracted or rejected.
    pub edges_retracted: u64,
    /// Edges closed by the missing policy.
    pub edges_closed: u64,
    /// Edges whose content and state already match.
    pub edges_unchanged: u64,
}

/// The planned batch of a sync.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPlan {
    /// The batch to commit.
    pub batch: StagedBatch,
    /// What it changes.
    pub counts: SyncCounts,
    /// Whether the batch holds no row (nothing to commit).
    pub is_empty: bool,
}

/// The state hashes of a sync outcome, one per version or edge whose state
/// the sync set.
pub type StateHashMap = Vec<StateHash>;

/// The result of a sync.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncOutcome {
    /// The commit holding the sync; the head when nothing changed; `None`
    /// for a dry run.
    pub tx: Option<Tx>,
    /// Hash of that manifest.
    pub manifest_sha256: Option<Sha256>,
    /// The batch, when one was planned.
    pub batch_id: Option<BatchId>,
    /// Whether nothing was committed on purpose.
    pub dry_run: bool,
    /// Whether the idempotency key was already committed.
    pub idempotent_replay: bool,
    /// What the sync changes.
    pub counts: SyncCounts,
    /// IDs assigned to the refs of the batch (`<uri>#<variant>` for
    /// versions, `<kind>|<src>|<dst>[|<sync_key>]` for edges).
    pub assigned: AssignedIds,
    /// State hashes of the versions and edges the sync set.
    pub state_hashes: StateHashMap,
    /// State rows produced by triggers.
    pub triggered: u64,
    /// For a dry run: every invariant or review violation found.
    pub violations: Vec<ErrorDetail>,
}

/// The batch ID of a sync: the `idempotency_key` when it is a ULID, else a
/// ULID made of the first 16 bytes of the SHA-256 of the key; a fresh ULID
/// without a key.
///
/// # Errors
///
/// `invalid_request` when the key is empty, longer than
/// [`MAX_IDEMPOTENCY_KEY_BYTES`] or not printable ASCII.
pub fn sync_batch_id(idempotency_key: Option<&str>) -> Result<BatchId> {
    let Some(key) = idempotency_key else {
        return Ok(BatchId::generate());
    };
    if key.is_empty()
        || key.len() > MAX_IDEMPOTENCY_KEY_BYTES
        || !key.bytes().all(|b| (0x20..=0x7e).contains(&b))
    {
        return Err(NormaError::invalid_request(format!(
            "idempotency_key must be 1 to {MAX_IDEMPOTENCY_KEY_BYTES} printable ASCII characters"
        )));
    }
    if let Ok(id) = BatchId::parse(key) {
        return Ok(id);
    }
    let mut input = Vec::with_capacity(key.len() + 13);
    input.extend_from_slice(b"normadb-sync\0");
    input.extend_from_slice(key.as_bytes());
    let digest = Sha256::digest(&input);
    let mut bytes = [0u8; 16];
    for (b, d) in bytes.iter_mut().zip(digest.as_bytes()) {
        *b = *d;
    }
    BatchId::parse(&ulid::Ulid::from_bytes(bytes).to_string())
}

/// The request digest of a sync sent by `identity` (see
/// [`request_digest`](crate::request_digest), endpoint `sync`): the
/// canonical JSON of the request without `idempotency_key`, `dry_run` and
/// `expected_head_tx`, with `producer` set to the effective producer (the
/// caller's principal when absent). The principal is not hashed otherwise,
/// so callers sharing a key and an explicit producer share the sync.
///
/// # Errors
///
/// `invalid_request` when the request has no canonical JSON form.
pub fn sync_request_digest(req: &SyncRequest, identity: &Identity) -> Result<Sha256> {
    let mut v = jcs::to_json_value(req)?;
    if let serde_json::Value::Object(o) = &mut v {
        for retry_volatile in ["idempotency_key", "dry_run", "expected_head_tx"] {
            o.remove(retry_volatile);
        }
        let producer = req.producer.as_deref().unwrap_or(&identity.principal);
        o.insert("producer".to_owned(), producer.into());
    }
    value_digest("sync", &v)
}

fn digest_of(req: &SyncRequest, identity: &Identity) -> Result<Option<Sha256>> {
    req.idempotency_key
        .as_ref()
        .map(|_| sync_request_digest(req, identity))
        .transpose()
}

/// Plans a sync under the batch ID of [`sync_batch_id`].
///
/// # Errors
///
/// As [`plan_sync_as`].
pub fn plan_sync(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncPlan> {
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    plan_sync_as(pack, snap, req, identity, batch_id)
}

/// Plans a sync as batch `batch_id` against `snap`: the rows that bring
/// the database to the request's state, and what they change. Nothing is
/// validated beyond the request itself; committing the batch does that.
///
/// # Errors
///
/// `invalid_request` for a malformed request (a duplicate item or edge, a
/// missing source, a `scoped_reconcile` without a scope, an undeclared
/// flag, a span ref that names no earlier item); `invariant_violation`
/// when an item names an existing node with another kind or scope (K1) or,
/// under `node_attrs_mismatch = "error"`, other attributes (K3).
pub fn plan_sync_as(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    req: &SyncRequest,
    identity: &Identity,
    batch_id: BatchId,
) -> Result<SyncPlan> {
    check_request(req)?;
    let producer = req
        .producer
        .clone()
        .unwrap_or_else(|| identity.principal.clone());
    let mut meta = BatchMetadata::new(batch_id, producer.clone());
    meta.producer_version.clone_from(&req.producer_version);
    let mut p = Planner {
        pack,
        snap,
        req,
        producer,
        batch: StagedBatch::new(meta),
        counts: SyncCounts::default(),
        kinds: BTreeMap::new(),
        node_rows: BTreeMap::new(),
        present: BTreeMap::new(),
        refs: BTreeMap::new(),
        matched: BTreeSet::new(),
    };
    for item in &req.items {
        p.item(item)?;
    }
    let reconcile = req.mode == SyncMode::ScopedReconcile;
    let scope = match (&req.scope_filter, reconcile) {
        (Some(f), true) => scope_nodes(snap, f)?,
        _ => Vec::new(),
    };
    let mut srcs: BTreeSet<NodeId> = req
        .edges
        .iter()
        .filter_map(|e| snap.resolve_uri(&e.src_uri))
        .collect();
    if reconcile && !req.edges.is_empty() {
        srcs.extend(scope.iter().map(|n| n.id));
    }
    let index = edge_index(snap, &srcs);
    p.edges(&index)?;
    if reconcile {
        p.reconcile_versions(&scope);
        p.reconcile_edges(&scope, &index);
    }
    let is_empty = InputTable::ALL
        .into_iter()
        .all(|t| p.batch.table_len(t) == 0);
    Ok(SyncPlan {
        batch: p.batch,
        counts: p.counts,
        is_empty,
    })
}

/// Runs a sync through the group committer `group`, whose committer is
/// `committer`: plans it on the head, then submits the batch pinned to that
/// head (re-planned on a newer head unless `expected_head_tx` is set). An
/// empty plan commits nothing and returns the head; a `dry_run` plans,
/// validates and runs triggers on a discarded tentative state and reports
/// violations instead of failing. With an idempotency key the
/// [`sync_request_digest`] is recorded with the batch.
///
/// # Errors
///
/// The errors of [`plan_sync_as`]; `invalid_request` when `group` serves
/// another committer; `conflict` with rule `expected_head_tx` when the head
/// is not `expected_head_tx`, and with rule
/// [`IDEMPOTENCY_MISMATCH_RULE`](crate::IDEMPOTENCY_MISMATCH_RULE) when the
/// key was committed with another request; and the commit's own errors
/// (invariant or review violations, `unavailable`, store errors).
pub async fn execute_sync_wal(
    group: &GroupCommitter,
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncOutcome> {
    if !std::ptr::eq(Arc::as_ptr(group.committer()), committer) {
        return Err(NormaError::invalid_request(
            "the group committer serves another committer",
        ));
    }
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    if req.dry_run {
        return Box::pin(dry_run(committer, req, identity, batch_id)).await;
    }
    let digest = digest_of(req, identity)?;
    if req.idempotency_key.is_some() && Box::pin(already_committed(committer, &batch_id)).await? {
        let meta = BatchMetadata::new(batch_id, identity.principal.clone());
        let mut op = GroupOp::new(StagedBatch::new(meta), identity.clone());
        op.request_digest = digest;
        let o = Box::pin(group.submit(op)).await?;
        return Ok(SyncOutcome::committed(o, SyncCounts::default()));
    }
    let mut last = None;
    for _ in 0..MAX_WAL_ATTEMPTS {
        let head = Box::pin(head_of(committer)).await?;
        check_pinned_head(head.manifest.tx, req.expected_head_tx)?;
        let plan = plan_sync_as(&head.pack, &*head.snap, req, identity, batch_id.clone())?;
        if plan.is_empty {
            return Ok(SyncOutcome::unchanged(&head, plan.counts));
        }
        let pinned = req.expected_head_tx.unwrap_or(head.manifest.tx);
        drop(head);
        let mut op = GroupOp::new(plan.batch, identity.clone()).with_expected_head_tx(pinned);
        op.request_digest = digest;
        match Box::pin(group.submit(op)).await {
            Ok(o) => return Ok(SyncOutcome::committed(o, plan.counts)),
            Err(e) if req.expected_head_tx.is_none() && is_head_moved(&e) => last = Some(e),
            Err(e) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "sync attempts exhausted")))
}

/// Runs a sync through the staged segment path
/// ([`Committer::stage_build_and_commit_with`]), for syncs above the
/// interactive limits: plans it on the head, then commits the batch pinned
/// to that head, atomically with the commit. When the head moved in
/// between, the sync fails with `conflict` if `expected_head_tx` is set and
/// is otherwise planned again on the new head, up to
/// [`MAX_BUILD_ATTEMPTS`] times. With an idempotency key the
/// [`sync_request_digest`] is recorded with the batch.
///
/// # Errors
///
/// The errors of [`plan_sync_as`]; `conflict` with rule `expected_head_tx`
/// when the head is not `expected_head_tx` (or still moves after the last
/// attempt), and with rule
/// [`IDEMPOTENCY_MISMATCH_RULE`](crate::IDEMPOTENCY_MISMATCH_RULE) when the
/// key was committed with another request; and the errors of
/// [`Committer::stage_build_and_commit_with`].
pub async fn execute_sync_bulk(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncOutcome> {
    Box::pin(execute_sync_bulk_with(committer, req, identity, |_| {
        std::future::ready(Ok(()))
    }))
    .await
}

#[doc(hidden)]
/// [`execute_sync_bulk`], awaiting `before_commit(attempt)` after each
/// attempt is planned and before its batch is committed; an error it
/// returns ends the sync.
///
/// # Errors
///
/// As [`execute_sync_bulk`], and the errors of `before_commit`.
pub async fn execute_sync_bulk_with<F, Fut>(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
    mut before_commit: F,
) -> Result<SyncOutcome>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    if req.dry_run {
        return Box::pin(dry_run(committer, req, identity, batch_id)).await;
    }
    let digest = digest_of(req, identity)?;
    let base = StageOptions {
        expected_head_tx: None,
        request_digest: digest,
    };
    if req.idempotency_key.is_some() && Box::pin(already_committed(committer, &batch_id)).await? {
        let batch = StagedBatch::new(BatchMetadata::new(batch_id, identity.principal.clone()));
        let o = Box::pin(committer.stage_build_and_commit_with(&batch, identity, base)).await?;
        return Ok(SyncOutcome::bulk(
            o,
            SyncCounts::default(),
            Vec::new(),
            true,
        ));
    }
    let mut last = None;
    for attempt in 0..MAX_BUILD_ATTEMPTS {
        let head = Box::pin(head_of(committer)).await?;
        check_pinned_head(head.manifest.tx, req.expected_head_tx)?;
        let plan = plan_sync_as(&head.pack, &*head.snap, req, identity, batch_id.clone())?;
        if plan.is_empty {
            return Ok(SyncOutcome::unchanged(&head, plan.counts));
        }
        let opts = base.with_expected_head_tx(req.expected_head_tx.unwrap_or(head.manifest.tx));
        drop(head);
        before_commit(attempt).await?;
        match Box::pin(committer.stage_build_and_commit_with(&plan.batch, identity, opts)).await {
            Ok(o) => {
                let snap = Box::pin(committer.snapshot()).await?;
                let hashes = state_hashes_of(&*snap, &o.assigned, &plan.batch);
                drop(snap);
                return Ok(SyncOutcome::bulk(o, plan.counts, hashes, false));
            }
            Err(e) if req.expected_head_tx.is_none() && is_head_moved(&e) => last = Some(e),
            Err(e) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| NormaError::new(ErrorCode::Conflict, "sync attempts exhausted")))
}

impl SyncOutcome {
    fn dry(plan: &SyncPlan) -> Self {
        Self {
            tx: None,
            manifest_sha256: None,
            batch_id: Some(plan.batch.meta.batch_id.clone()),
            dry_run: true,
            idempotent_replay: false,
            counts: plan.counts,
            assigned: AssignedIds::default(),
            state_hashes: Vec::new(),
            triggered: 0,
            violations: Vec::new(),
        }
    }

    fn unchanged(head: &Head, counts: SyncCounts) -> Self {
        Self {
            tx: Some(head.manifest.tx),
            manifest_sha256: Some(head.sha),
            batch_id: None,
            dry_run: false,
            idempotent_replay: false,
            counts,
            assigned: AssignedIds::default(),
            state_hashes: Vec::new(),
            triggered: 0,
            violations: Vec::new(),
        }
    }

    fn committed(o: GroupCommitOutcome, counts: SyncCounts) -> Self {
        Self {
            tx: Some(o.tx),
            manifest_sha256: Some(o.manifest_sha256),
            batch_id: Some(o.batch_id),
            dry_run: false,
            idempotent_replay: o.idempotent_replay,
            counts,
            assigned: o.assigned,
            state_hashes: o.state_hashes,
            triggered: o.triggered,
            violations: Vec::new(),
        }
    }

    fn bulk(o: CommitOutcome, counts: SyncCounts, hashes: StateHashMap, replay: bool) -> Self {
        Self {
            tx: Some(o.tx),
            manifest_sha256: Some(o.manifest_sha256),
            batch_id: Some(o.batch_id),
            dry_run: false,
            idempotent_replay: replay,
            counts,
            assigned: o.assigned,
            state_hashes: hashes,
            triggered: o.triggered,
            violations: Vec::new(),
        }
    }
}

struct Head {
    manifest: Manifest,
    sha: Sha256,
    pack: DomainPack,
    snap: Arc<CompactSnapshot>,
}

async fn head_of(committer: &Committer) -> Result<Head> {
    let mut st = committer.lock().await;
    let (manifest, sha) = committer.load_head(&mut st).await?;
    let snap = committer.head_snapshot(&mut st, &manifest, sha).await?;
    drop(st);
    let pack = committer.store().read_pack(&manifest.pack).await?;
    Ok(Head {
        manifest,
        sha,
        pack,
        snap,
    })
}

async fn already_committed(committer: &Committer, batch_id: &BatchId) -> Result<bool> {
    let mut st = committer.lock().await;
    committer.load_head(&mut st).await?;
    let prior = committer.prior_commit(&mut st, batch_id.as_str()).await?;
    drop(st);
    Ok(prior.is_some())
}

fn is_head_moved(e: &NormaError) -> bool {
    e.code() == ErrorCode::Conflict
        && e.details()
            .iter()
            .any(|d| d.rule.as_deref() == Some("expected_head_tx"))
}

fn state_hashes_of(
    snap: &dyn SnapshotView,
    assigned: &AssignedIds,
    batch: &StagedBatch,
) -> StateHashMap {
    let mut targets: BTreeSet<(TargetType, u64)> = BTreeSet::new();
    targets.extend(
        assigned
            .versions
            .values()
            .map(|v| (TargetType::Version, v.get())),
    );
    targets.extend(assigned.edges.values().map(|e| (TargetType::Edge, e.get())));
    targets.extend(
        batch
            .state_changes
            .iter()
            .map(|c| (c.target.target_type, c.target.id)),
    );
    targets
        .into_iter()
        .filter_map(|(target_type, target_id)| {
            current_state_hash(snap, target_type, target_id).map(|state_hash| StateHash {
                target_type,
                target_id,
                state_hash,
            })
        })
        .collect()
}

async fn dry_run(
    committer: &Committer,
    req: &SyncRequest,
    identity: &Identity,
    batch_id: BatchId,
) -> Result<SyncOutcome> {
    let (head, pack, snap, adj, attrs, floor) = {
        let mut st = committer.lock().await;
        let (head, sha) = committer.load_head(&mut st).await?;
        let snap = committer.head_snapshot(&mut st, &head, sha).await?;
        let pack = committer.store().read_pack(&head.pack).await?;
        let adj = head_adjacency(&mut st, &snap, &AdjacencySpec::from_pack(&pack));
        let attrs = head_attrs(&mut st, &snap, &AttrIndexSpec::from_pack(&pack));
        let floor = st.wal_floor;
        drop(st);
        (head, pack, snap, adj, attrs, floor)
    };
    check_pinned_head(head.tx, req.expected_head_tx)?;
    let plan = plan_sync_as(&pack, &*snap, req, identity, batch_id)?;
    let mut out = SyncOutcome::dry(&plan);
    if plan.is_empty {
        return Ok(out);
    }
    let probe = Probe {
        store: committer.store(),
        wal_id: SegmentId::try_new(head.next.segment_id.max(floor))?,
        head: &head,
        pack: &pack,
        snap: &snap,
        adj: &adj,
        attrs: &attrs,
    };
    let (assigned, triggered, violations) = Box::pin(probe.evaluate(&plan.batch, identity)).await?;
    out.assigned = assigned;
    out.triggered = triggered;
    out.violations = violations;
    Ok(out)
}

struct Probe<'a> {
    store: &'a DatabaseStore,
    wal_id: SegmentId,
    head: &'a Manifest,
    pack: &'a DomainPack,
    snap: &'a CompactSnapshot,
    adj: &'a Adjacency,
    attrs: &'a AttrIndex,
}

impl Probe<'_> {
    async fn evaluate(
        &self,
        batch: &StagedBatch,
        identity: &Identity,
    ) -> Result<(AssignedIds, u64, Vec<ErrorDetail>)> {
        let (head, pack) = (self.head, self.pack);
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let wal_id = self.wal_id;
        let mut tent = CompactSnapshot::clone(self.snap);
        tent.set_supersession_policy(policy_of(pack));
        tent.advance_as_of(tx)?;
        let reservation = reservation_for(&head.next, &estimate_ids(batch), wal_id)?;
        let planned = plan_batch(batch, pack, &tent, tx, reservation, identity)?;
        let data = planned.data;
        let spans = foreign_spans(&data);
        let older = load_older_texts(self.store, &tent, &head.segments, &head.wal, &spans).await?;
        let existing = crate::context::load_existing_passages(
            self.store,
            &head.segments,
            &head.wal,
            None,
            &data,
        )
        .await?;
        let mut post = tent.clone();
        post.apply_segment_data(wal_id, &data);
        let adj = self.adj.advanced(&tent, &post, &[&data]);
        let attrs = self.attrs.advanced(&tent, &post, &[&data]);
        let checked = validate(&ValidationInput {
            pack,
            pre: &tent,
            post: &post,
            adj: &adj,
            pre_attrs: self.attrs,
            attrs: &attrs,
            data: &data,
            tx,
            head_next: &head.next,
            reservation: None,
            segment_id: wal_id,
            older_texts: &older,
            existing: &existing,
            mode: ValidationMode::Full,
        });
        let (triggered, violations) = match checked {
            Ok(()) => match run_triggers(
                pack,
                &tent,
                &post,
                &adj,
                &data,
                tx,
                batch.meta.batch_id.as_str(),
            ) {
                Ok(t) => (t.triggered_count(), Vec::new()),
                Err(e) => (0, violations_of(e)?),
            },
            Err(e) => (0, violations_of(e)?),
        };
        Ok((planned.assigned, triggered, violations))
    }
}

fn violations_of(e: NormaError) -> Result<Vec<ErrorDetail>> {
    match e.code() {
        ErrorCode::InvariantViolation | ErrorCode::ReviewRequired | ErrorCode::TriggerTooLarge => {
            let mut details = e.details().to_vec();
            if details.is_empty() {
                details.push(ErrorDetail::new(e.message()));
            }
            Ok(details)
        }
        _ => Err(e),
    }
}

fn reservation_for(
    next: &NextIds,
    est: &ReservationRequest,
    wal_id: SegmentId,
) -> Result<IdReservation> {
    let range = |start: u64, n: u64| -> Result<IdRange> {
        let end = start
            .checked_add(n)
            .ok_or_else(|| NormaError::invalid_request("ID mark overflow"))?;
        Ok(IdRange { start, end })
    };
    Ok(IdReservation {
        node_id: range(u64::from(next.node_id), est.node_id)?,
        version_id: range(next.version_id, est.version_id)?,
        edge_id: range(next.edge_id, est.edge_id)?,
        mention_id: range(next.mention_id, est.mention_id)?,
        review_id: range(next.review_id, est.review_id)?,
        acl_set_id: range(u64::from(next.acl_set_id), est.acl_set_id)?,
        segment_id: range(wal_id.get(), 1)?,
    })
}

fn foreign_spans(data: &SegmentData) -> BTreeSet<VersionId> {
    let own: BTreeSet<VersionId> = data.versions.iter().map(|v| v.version_id).collect();
    let mut spans: BTreeSet<VersionId> = BTreeSet::new();
    for v in &data.versions {
        spans.extend(v.evidence.iter().map(|s| s.version_id));
    }
    for e in &data.edges {
        spans.extend(
            e.evidence
                .iter()
                .chain(e.target_span.iter())
                .map(|s| s.version_id),
        );
    }
    spans.extend(data.mentions.iter().map(|m| m.span.version_id));
    spans.retain(|v| !own.contains(v));
    spans
}

fn check_request(req: &SyncRequest) -> Result<()> {
    if req.mode == SyncMode::ScopedReconcile {
        let f = req
            .scope_filter
            .as_ref()
            .ok_or_else(|| NormaError::invalid_request("scoped_reconcile needs a scope_filter"))?;
        if f.uri_prefix.as_deref().is_none_or(str::is_empty) && !f.allow_full_scan {
            return Err(NormaError::invalid_request(
                "scope_filter.uri_prefix must not be empty unless allow_full_scan is true",
            ));
        }
    }
    let mut keys: BTreeSet<(&str, &str)> = BTreeSet::new();
    for item in &req.items {
        if item.state.is_none() {
            continue;
        }
        if !keys.insert((item.uri.as_str(), item.variant.as_str())) {
            return Err(NormaError::invalid_request(format!(
                "item {:?} variant {:?} appears twice",
                item.uri, item.variant
            )));
        }
        let Some(source) = &item.source else {
            return Err(NormaError::invalid_request(format!(
                "item {:?} syncs a version without a source",
                item.uri
            )));
        };
        if req.match_by == MatchBy::SourceSha256 && source.sha256.is_none() {
            return Err(NormaError::invalid_request(format!(
                "item {:?} has no source.sha256, which match_by = \"source_sha256\" needs",
                item.uri
            )));
        }
    }
    Ok(())
}

struct ScopeNode {
    id: NodeId,
    uri: String,
}

fn scope_nodes(snap: &dyn SnapshotView, filter: &SyncScopeFilter) -> Result<Vec<ScopeNode>> {
    let prefix = filter.uri_prefix.as_deref().unwrap_or("");
    if prefix.is_empty() && !filter.allow_full_scan {
        return Err(NormaError::invalid_request(
            "scope_filter.uri_prefix must not be empty unless allow_full_scan is true",
        ));
    }
    let candidates: Box<dyn Iterator<Item = NodeId> + '_> = if prefix.is_empty() {
        Box::new(snap.nodes().map(|n| n.row.node_id))
    } else {
        Box::new(snap.uris_with_prefix(prefix).map(|(_, id)| id))
    };
    let mut seen: BTreeSet<NodeId> = BTreeSet::new();
    let mut out = Vec::new();
    for id in candidates {
        if !seen.insert(id) || snap.redirect_target(id).is_some() {
            continue;
        }
        let Some(row) = snap.node_content(id) else {
            continue;
        };
        if !row.uri.starts_with(prefix)
            || (!filter.node_kinds.is_empty() && !filter.node_kinds.contains(&row.kind))
            || filter.scope.as_ref().is_some_and(|s| *s != row.scope)
        {
            continue;
        }
        out.push(ScopeNode {
            id,
            uri: row.uri.clone(),
        });
    }
    Ok(out)
}

fn edge_index(snap: &dyn SnapshotView, srcs: &BTreeSet<NodeId>) -> BTreeMap<NodeId, Vec<EdgeId>> {
    let mut out: BTreeMap<NodeId, Vec<EdgeId>> = BTreeMap::new();
    if srcs.is_empty() {
        return out;
    }
    for (id, entry) in snap.edges() {
        let Some(row) = row_of(entry) else {
            continue;
        };
        if srcs.contains(&row.src_node) {
            out.entry(row.src_node).or_default().push(id);
        }
    }
    out
}

fn active_version_state(
    snap: &dyn SnapshotView,
    id: VersionId,
) -> Option<Cow<'_, VersionStateRow>> {
    if !version_alive(snap, id) {
        return None;
    }
    let s = snap.version_state(id)?;
    if matches!(s.lifecycle, Lifecycle::Retracted | Lifecycle::Rejected) {
        return None;
    }
    Some(s)
}

fn active_edge_state(snap: &dyn SnapshotView, id: EdgeId) -> Option<Cow<'_, EdgeStateRow>> {
    if !edge_alive(snap, id) {
        return None;
    }
    let s = snap.edge_state(id)?;
    if matches!(s.lifecycle, Lifecycle::Retracted | Lifecycle::Rejected) {
        return None;
    }
    Some(s)
}

fn current_version(
    snap: &dyn SnapshotView,
    key: &VersionKey,
) -> Option<(VersionId, VersionStateRow)> {
    let mut best: Option<((i32, Day, VersionId), VersionStateRow)> = None;
    for id in snap.versions_of_key(key) {
        let Some(s) = active_version_state(snap, id) else {
            continue;
        };
        let rank = (s.asserted_at.raw(), s.valid_from, id);
        if best.as_ref().is_none_or(|(r, _)| rank > *r) {
            best = Some((rank, s.into_owned()));
        }
    }
    best.map(|((_, _, id), s)| (id, s))
}

const fn retracted(l: Lifecycle) -> Option<Lifecycle> {
    match l {
        Lifecycle::Verified => Some(Lifecycle::Retracted),
        Lifecycle::Proposed => Some(Lifecycle::Rejected),
        Lifecycle::Retracted | Lifecycle::Rejected => None,
    }
}

fn day_of(s: Option<&str>, sentinel: Day) -> Result<Day> {
    s.map_or(Ok(sentinel), Day::parse_iso)
}

fn version_ref(uri: &str, variant: &str) -> String {
    format!("{uri}#{variant}")
}

fn edge_ref(e: &SyncEdge) -> String {
    let key = e.sync_key.as_deref().unwrap_or("");
    let mut s =
        String::with_capacity(e.kind.len() + e.src_uri.len() + e.dst_uri.len() + key.len() + 3);
    s.push_str(&e.kind);
    s.push('|');
    s.push_str(&e.src_uri);
    s.push('|');
    s.push_str(&e.dst_uri);
    if e.sync_key.is_some() {
        s.push('|');
        s.push_str(key);
    }
    s
}

fn edge_needs_correction(cur: &Cur<'_>, vf: Day, vt: Day, at: Assertion, end: Assertion) -> bool {
    if cur.asserted_at.is_unknown() {
        return false;
    }
    let moved = (
        cur.valid_from,
        cur.valid_to,
        cur.asserted_at,
        cur.end_asserted_at,
    ) != (vf, vt, at, end);
    let closes_open_end = cur.valid_to == DAY_MAX
        && cur.end_asserted_at.is_unknown()
        && vt != DAY_MAX
        && end.is_known()
        && vf == cur.valid_from
        && at == cur.asserted_at;
    moved && !closes_open_end
}

enum SpanCmp {
    Known(Span),
    New,
}

fn span_matches(have: Option<&Span>, want: Option<&SpanCmp>) -> bool {
    match (have, want) {
        (None, None) => true,
        (Some(h), Some(SpanCmp::Known(w))) => h == w,
        _ => false,
    }
}

fn edge_content_matches(
    row: &EdgeRow,
    severity: u8,
    attrs: &BTreeMap<String, String>,
    evidence: Option<&SpanCmp>,
    target_span: Option<&SpanCmp>,
) -> bool {
    row.severity == severity
        && span_matches(row.evidence.as_ref(), evidence)
        && span_matches(row.target_span.as_ref(), target_span)
        && row.attrs == *attrs
}

enum VersionRes {
    New,
    Existing(VersionId),
}

struct Cur<'r> {
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    lifecycle: Lifecycle,
    tier: &'r str,
    flags: Flags,
    acl_set_id: AclSetId,
}

impl<'r> Cur<'r> {
    fn version(s: &'r VersionStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
            lifecycle: s.lifecycle,
            tier: &s.tier,
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }

    fn edge(s: &'r EdgeStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: s.end_asserted_at,
            lifecycle: s.lifecycle,
            tier: &s.tier,
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }
}

#[derive(Clone, Copy)]
struct Times {
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
}

struct Wanted<'r> {
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
    lifecycle: Lifecycle,
    tier: &'r str,
    flags: u32,
    acl: AclSet,
}

struct Diff {
    set: InputStatePatchSet,
    changed: bool,
    moved: bool,
    approve: bool,
}

struct Missing {
    id: VersionId,
    state: VersionStateRow,
    void: bool,
    source_uri: String,
}

struct Planner<'a> {
    pack: &'a DomainPack,
    snap: &'a dyn SnapshotView,
    req: &'a SyncRequest,
    producer: String,
    batch: StagedBatch,
    counts: SyncCounts,
    kinds: BTreeMap<&'a str, (&'a str, &'a str)>,
    node_rows: BTreeMap<String, usize>,
    present: BTreeMap<NodeId, BTreeSet<String>>,
    refs: BTreeMap<String, VersionRes>,
    matched: BTreeSet<EdgeId>,
}

impl<'a> Planner<'a> {
    fn note(&self, own: Option<&str>) -> Option<String> {
        own.or(self.req.state_note.as_deref()).map(str::to_owned)
    }

    fn correction(&self, own: Option<&str>) -> Option<String> {
        own.or(self.req.correction.as_deref()).map(str::to_owned)
    }

    fn flag_mask(&self, names: &[String]) -> Result<u32> {
        let mut mask = 0u32;
        for n in names {
            mask |= self.pack.flag_mask(n).ok_or_else(|| {
                NormaError::invalid_request(format!("flag {n:?} is not declared by the pack"))
            })?;
        }
        Ok(Flags(mask).pack_bits())
    }

    fn flag_names(&self, mask: u32) -> Vec<String> {
        (FIRST_PACK_FLAG_BIT..=LAST_PACK_FLAG_BIT)
            .filter(|b| {
                1u32.checked_shl(u32::from(*b))
                    .is_some_and(|m| mask & m != 0)
            })
            .filter_map(|b| self.pack.flag_name_by_bit(b).map(str::to_owned))
            .collect()
    }

    fn wanted<'r>(
        &self,
        times: Times,
        lifecycle: Lifecycle,
        tier: &'r str,
        flags: &[String],
        acl: &InputAcl,
    ) -> Result<Wanted<'r>> {
        Ok(Wanted {
            valid_from: times.valid_from,
            valid_to: times.valid_to,
            asserted_at: times.asserted_at,
            end_asserted_at: times.end_asserted_at,
            lifecycle,
            tier,
            flags: self.flag_mask(flags)?,
            acl: AclSet::new(
                acl.allow.iter().map(String::as_str),
                acl.deny.iter().map(String::as_str),
            )?,
        })
    }

    fn wanted_version<'r>(&self, s: &'r InputState) -> Result<Wanted<'r>> {
        let times = Times {
            valid_from: day_of(s.valid_from.as_deref(), DAY_MIN)?,
            valid_to: day_of(s.valid_to.as_deref(), DAY_MAX)?,
            asserted_at: s.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
        };
        self.wanted(times, s.lifecycle, &s.tier, &s.flags, &s.acl)
    }

    fn wanted_edge<'r>(&self, s: &'r InputEdgeState) -> Result<Wanted<'r>> {
        let times = Times {
            valid_from: day_of(s.valid_from.as_deref(), DAY_MIN)?,
            valid_to: day_of(s.valid_to.as_deref(), DAY_MAX)?,
            asserted_at: s.asserted_at,
            end_asserted_at: s.end_asserted_at,
        };
        self.wanted(times, s.lifecycle, &s.tier, &s.flags, &s.acl)
    }

    fn diff(&self, cur: &Cur<'_>, want: &Wanted<'_>, edge: bool) -> Diff {
        let mut set = InputStatePatchSet::default();
        if want.valid_from != cur.valid_from {
            set.valid_from = Some(want.valid_from.to_iso_string());
        }
        if want.valid_to != cur.valid_to {
            set.valid_to = Some(want.valid_to.to_iso_string());
        }
        if want.asserted_at != cur.asserted_at {
            set.asserted_at = Some(want.asserted_at);
        }
        if edge && want.end_asserted_at != cur.end_asserted_at {
            set.end_asserted_at = Some(want.end_asserted_at);
        }
        let reviewed =
            want.lifecycle == Lifecycle::Proposed && cur.lifecycle == Lifecycle::Verified;
        if !reviewed {
            if want.lifecycle != cur.lifecycle {
                set.lifecycle = Some(want.lifecycle);
            }
            if want.tier != cur.tier {
                set.tier = Some(want.tier.to_owned());
            }
        }
        let have = cur.flags.pack_bits();
        set.flags_set = self.flag_names(want.flags & !have);
        set.flags_clear = self.flag_names(have & !want.flags);
        if self.snap.acl_set_id(&want.acl) != Some(cur.acl_set_id) {
            set.acl = Some(InputAcl {
                allow: want.acl.allow().to_vec(),
                deny: want.acl.deny().to_vec(),
            });
        }
        let moved = set.valid_from.is_some()
            || set.valid_to.is_some()
            || set.asserted_at.is_some()
            || set.end_asserted_at.is_some();
        let lifecycle = set.lifecycle.unwrap_or(cur.lifecycle);
        let tier = set.tier.as_deref().unwrap_or(cur.tier);
        let approve = lifecycle == Lifecycle::Verified
            && (cur.lifecycle != Lifecycle::Verified || tier != cur.tier);
        let changed = set != InputStatePatchSet::default();
        Diff {
            set,
            changed,
            moved,
            approve,
        }
    }

    fn push_change(
        &mut self,
        target_type: TargetType,
        id: u64,
        set: InputStatePatchSet,
        correction: Option<String>,
        state_note: Option<String>,
    ) {
        self.batch.state_changes.push(InputStateChange {
            target: TargetId { target_type, id },
            set,
            correction,
            state_note,
            expect_tx: None,
        });
    }

    fn retract(
        &mut self,
        target_type: TargetType,
        id: u64,
        lifecycle: Lifecycle,
        note: Option<String>,
    ) {
        if let Some(to) = retracted(lifecycle) {
            let set = InputStatePatchSet {
                lifecycle: Some(to),
                ..InputStatePatchSet::default()
            };
            self.push_change(target_type, id, set, None, note);
        }
    }

    fn approve(&mut self, target_type: TargetType, item: ItemRef) {
        self.batch.reviews.push(InputReview {
            target: TargetRef { target_type, item },
            verdict: Verdict::Approve,
            tier: None,
            note: None,
        });
    }

    fn resolve_span(&self, s: &InputSpan) -> Result<(InputSpan, SpanCmp)> {
        match &s.version {
            ItemRef::Id(id) => {
                let vid = VersionId::new(*id).ok_or_else(|| {
                    NormaError::invalid_request(format!("unknown version id {id}"))
                })?;
                Ok((
                    s.clone(),
                    SpanCmp::Known(Span::new(vid, s.byte_start, s.byte_len)),
                ))
            }
            ItemRef::Ref(name) => match self.refs.get(name) {
                Some(VersionRes::New) => Ok((s.clone(), SpanCmp::New)),
                Some(VersionRes::Existing(vid)) => Ok((
                    InputSpan {
                        version: ItemRef::Id(vid.get()),
                        byte_start: s.byte_start,
                        byte_len: s.byte_len,
                    },
                    SpanCmp::Known(Span::new(*vid, s.byte_start, s.byte_len)),
                )),
                None => Err(NormaError::invalid_request(format!(
                    "span ref {name:?} names no earlier item; refs are \"<uri>#<variant>\""
                ))),
            },
        }
    }

    fn node(&mut self, item: &'a SyncItem) -> Result<Option<NodeId>> {
        let (kind, scope) = *self
            .kinds
            .entry(item.uri.as_str())
            .or_insert((item.kind.as_str(), item.scope.as_str()));
        if kind != item.kind || scope != item.scope {
            return Err(NormaError::invalid_request(format!(
                "items for {:?} disagree on kind or scope",
                item.uri
            )));
        }
        let snap = self.snap;
        let Some(id) = snap.resolve_uri(&item.uri) else {
            self.new_node(item)?;
            return Ok(None);
        };
        if let Some(row) = snap.node_content(id) {
            if row.kind != item.kind || row.scope != item.scope {
                return Err(NormaError::invariant(
                    "K1",
                    format!(
                        "node {:?} exists with kind {:?} and scope {:?}; a URI never changes its node",
                        item.uri, row.kind, row.scope
                    ),
                ));
            }
            if row.attrs != item.node_attrs
                && self.req.node_attrs_mismatch == NodeAttrsMismatch::Error
            {
                return Err(NormaError::invariant(
                    "K3",
                    format!(
                        "node {:?} exists with other attributes, which are immutable",
                        item.uri
                    ),
                ));
            }
            let fresh: Vec<String> = item
                .aliases
                .iter()
                .filter(|a| snap.resolve_uri(a) != Some(id))
                .cloned()
                .collect();
            if !fresh.is_empty() {
                self.add_aliases(&row, fresh);
            }
        }
        Ok(Some(id))
    }

    fn add_aliases(&mut self, row: &NodeRow, fresh: Vec<String>) {
        match self.node_rows.get(row.uri.as_str()) {
            Some(&i) => {
                if let Some(n) = self.batch.nodes.get_mut(i) {
                    for a in fresh {
                        if !n.aliases.contains(&a) {
                            n.aliases.push(a);
                        }
                    }
                }
            }
            None => {
                self.node_rows
                    .insert(row.uri.clone(), self.batch.nodes.len());
                self.batch.nodes.push(InputNode {
                    uri: row.uri.clone(),
                    kind: row.kind.clone(),
                    scope: row.scope.clone(),
                    attrs: row.attrs.clone(),
                    aliases: fresh,
                });
            }
        }
    }

    fn new_node(&mut self, item: &SyncItem) -> Result<()> {
        match self.node_rows.get(item.uri.as_str()) {
            Some(&i) => {
                if let Some(n) = self.batch.nodes.get_mut(i) {
                    if n.attrs != item.node_attrs {
                        return Err(NormaError::invalid_request(format!(
                            "items for {:?} disagree on node_attrs",
                            item.uri
                        )));
                    }
                    for a in &item.aliases {
                        if !n.aliases.contains(a) {
                            n.aliases.push(a.clone());
                        }
                    }
                }
            }
            None => {
                self.node_rows
                    .insert(item.uri.clone(), self.batch.nodes.len());
                self.batch.nodes.push(InputNode {
                    uri: item.uri.clone(),
                    kind: item.kind.clone(),
                    scope: item.scope.clone(),
                    attrs: item.node_attrs.clone(),
                    aliases: item.aliases.clone(),
                });
                self.counts.nodes_added += 1;
            }
        }
        Ok(())
    }

    fn fingerprint(
        &self,
        row: &VersionRow,
        item: &SyncItem,
        text_sha: Sha256,
        source: &Source,
        evidence: &[SpanCmp],
    ) -> bool {
        if row.void != item.void {
            return false;
        }
        match self.req.match_by {
            MatchBy::TextSha256 => row.text_sha256 == text_sha,
            MatchBy::TextAndAttrs => {
                row.text_sha256 == text_sha
                    && row.title == item.title
                    && row.attrs == item.attrs
                    && row.evidence.len() == evidence.len()
                    && row
                        .evidence
                        .iter()
                        .zip(evidence)
                        .all(|(h, w)| span_matches(Some(h), Some(w)))
            }
            MatchBy::SourceSha256 => source.sha256.is_some() && row.source.sha256 == source.sha256,
        }
    }

    fn item(&mut self, item: &'a SyncItem) -> Result<()> {
        let node_id = self.node(item)?;
        let Some(state) = &item.state else {
            return Ok(());
        };
        let Some(source) = &item.source else {
            return Err(NormaError::invalid_request(format!(
                "item {:?} syncs a version without a source",
                item.uri
            )));
        };
        let name = version_ref(&item.uri, &item.variant);
        let text = item.text.as_deref().unwrap_or("");
        let text_sha = Sha256::digest(text.as_bytes());
        let want = self.wanted_version(state)?;
        let mut evidence = Vec::with_capacity(item.evidence.len());
        let mut evidence_cmp = Vec::with_capacity(item.evidence.len());
        for s in &item.evidence {
            let (out, cmp) = self.resolve_span(s)?;
            evidence.push(out);
            evidence_cmp.push(cmp);
        }
        let snap = self.snap;
        let cur = match node_id {
            Some(n) => {
                self.present
                    .entry(n)
                    .or_default()
                    .insert(item.variant.clone());
                current_version(snap, &VersionKey::new(n, item.variant.as_str()))
            }
            None => None,
        };
        if let Some((vid, cs)) = cur {
            let same = snap
                .version_content(vid)
                .is_some_and(|row| self.fingerprint(&row, item, text_sha, source, &evidence_cmp));
            if same {
                let d = self.diff(&Cur::version(&cs), &want, false);
                if d.changed {
                    let correction = if d.moved && cs.asserted_at.is_known() {
                        self.correction(item.correction.as_deref())
                    } else {
                        None
                    };
                    let note = self.note(item.state_note.as_deref());
                    self.push_change(TargetType::Version, vid.get(), d.set, correction, note);
                    if d.approve {
                        self.approve(TargetType::Version, ItemRef::Id(vid.get()));
                    }
                    self.counts.versions_state_updated += 1;
                } else {
                    self.counts.versions_unchanged += 1;
                }
                self.refs.insert(name, VersionRes::Existing(vid));
                return Ok(());
            }
            self.replace(vid, &cs, &want, item);
        }
        self.push_version(item, state, source, name, evidence);
        Ok(())
    }

    fn replace(
        &mut self,
        vid: VersionId,
        cs: &VersionStateRow,
        want: &Wanted<'_>,
        item: &SyncItem,
    ) {
        let note = self.note(item.state_note.as_deref());
        match self.req.update_strategy {
            UpdateStrategy::Supersede => self.counts.versions_superseded += 1,
            UpdateStrategy::CloseAndReplace if cs.valid_from < want.valid_from => {
                if cs.valid_to > want.valid_from {
                    let set = InputStatePatchSet {
                        valid_to: Some(want.valid_from.to_iso_string()),
                        ..InputStatePatchSet::default()
                    };
                    let correction = if cs.asserted_at.is_known() {
                        self.correction(item.correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(TargetType::Version, vid.get(), set, correction, note);
                }
                self.counts.versions_superseded += 1;
            }
            UpdateStrategy::CloseAndReplace | UpdateStrategy::RetractAndReplace => {
                self.retract(TargetType::Version, vid.get(), cs.lifecycle, note);
                self.counts.versions_retracted += 1;
            }
        }
    }

    fn push_version(
        &mut self,
        item: &SyncItem,
        state: &InputState,
        source: &Source,
        name: String,
        evidence: Vec<InputSpan>,
    ) {
        let version = ItemRef::Ref(name.clone());
        for p in &item.passages {
            self.batch.passages.push(InputPassage {
                version: version.clone(),
                seq: p.seq,
                byte_start: p.byte_start,
                byte_len: p.byte_len,
                vectors: p.vectors.clone(),
            });
        }
        self.batch.versions.push(InputVersion {
            ref_: Some(name.clone()),
            node: item.uri.clone(),
            variant: item.variant.clone(),
            title: item.title.clone(),
            text: item.text.clone().unwrap_or_default(),
            void: item.void,
            attrs: item.attrs.clone(),
            evidence,
            source: source.clone(),
            state: state.clone(),
        });
        if state.lifecycle == Lifecycle::Verified {
            self.approve(TargetType::Version, version);
        }
        if item.void {
            self.counts.versions_voided += 1;
        } else {
            self.counts.versions_added += 1;
        }
        self.refs.insert(name, VersionRes::New);
    }

    fn edges(&mut self, index: &BTreeMap<NodeId, Vec<EdgeId>>) -> Result<()> {
        let req = self.req;
        let mut keys: BTreeSet<(&str, &str, &str, Option<&str>)> = BTreeSet::new();
        for e in &req.edges {
            let key = (
                e.kind.as_str(),
                e.src_uri.as_str(),
                e.dst_uri.as_str(),
                e.sync_key.as_deref(),
            );
            if !keys.insert(key) {
                return Err(NormaError::invalid_request(format!(
                    "edge {:?} from {:?} to {:?} with sync_key {:?} appears twice",
                    e.kind, e.src_uri, e.dst_uri, e.sync_key
                )));
            }
            self.edge(e, index)?;
        }
        Ok(())
    }

    fn find_edge(
        &self,
        e: &SyncEdge,
        attrs: &BTreeMap<String, String>,
        evidence: Option<&SpanCmp>,
        target_span: Option<&SpanCmp>,
        index: &BTreeMap<NodeId, Vec<EdgeId>>,
    ) -> Option<(EdgeId, bool)> {
        let snap = self.snap;
        let src = snap.resolve_uri(&e.src_uri)?;
        let dst = snap.resolve_uri(&e.dst_uri)?;
        let mut fallback = None;
        for &id in index.get(&src)? {
            if self.matched.contains(&id) || active_edge_state(snap, id).is_none() {
                continue;
            }
            let Some(row) = snap.edge_content(id) else {
                continue;
            };
            if row.kind != e.kind
                || row.dst_node != Some(dst)
                || row.attrs.get(SYNC_KEY_ATTR).map(String::as_str) != e.sync_key.as_deref()
            {
                continue;
            }
            if edge_content_matches(&row, e.severity, attrs, evidence, target_span) {
                return Some((id, true));
            }
            fallback = Some(id);
        }
        fallback.map(|id| (id, false))
    }

    fn edge(&mut self, e: &SyncEdge, index: &BTreeMap<NodeId, Vec<EdgeId>>) -> Result<()> {
        if e.attrs.contains_key(SYNC_KEY_ATTR) {
            return Err(NormaError::invalid_request(format!(
                "edge {:?} from {:?} sets the {SYNC_KEY_ATTR:?} attribute; use sync_key",
                e.kind, e.src_uri
            )));
        }
        let mut attrs = e.attrs.clone();
        if let Some(k) = &e.sync_key {
            attrs.insert(SYNC_KEY_ATTR.to_owned(), k.clone());
        }
        let want = self.wanted_edge(&e.state)?;
        let evidence = e
            .evidence
            .as_ref()
            .map(|s| self.resolve_span(s))
            .transpose()?;
        let target_span = e
            .target_span
            .as_ref()
            .map(|s| self.resolve_span(s))
            .transpose()?;
        let found = self.find_edge(
            e,
            &attrs,
            evidence.as_ref().map(|x| &x.1),
            target_span.as_ref().map(|x| &x.1),
            index,
        );
        let note = self.note(e.state_note.as_deref());
        let snap = self.snap;
        match found {
            Some((id, true)) => {
                self.matched.insert(id);
                let Some(cs) = snap.edge_state(id) else {
                    return Ok(());
                };
                let cur = Cur::edge(&cs);
                let d = self.diff(&cur, &want, true);
                if d.changed {
                    let correction = if edge_needs_correction(
                        &cur,
                        want.valid_from,
                        want.valid_to,
                        want.asserted_at,
                        want.end_asserted_at,
                    ) {
                        self.correction(e.correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(TargetType::Edge, id.get(), d.set, correction, note);
                    if d.approve {
                        self.approve(TargetType::Edge, ItemRef::Id(id.get()));
                    }
                    self.counts.edges_state_updated += 1;
                } else {
                    self.counts.edges_unchanged += 1;
                }
                return Ok(());
            }
            Some((id, false)) => {
                self.matched.insert(id);
                if let Some(cs) = snap.edge_state(id) {
                    self.retract(TargetType::Edge, id.get(), cs.lifecycle, note);
                }
                self.counts.edges_retracted += 1;
            }
            None => {}
        }
        let name = edge_ref(e);
        if e.state.lifecycle == Lifecycle::Verified {
            self.approve(TargetType::Edge, ItemRef::Ref(name.clone()));
        }
        self.batch.edges.push(InputEdge {
            ref_: Some(name),
            kind: e.kind.clone(),
            src: e.src_uri.clone(),
            dst: Some(e.dst_uri.clone()),
            dst_mention: None,
            severity: e.severity,
            evidence: evidence.map(|x| x.0),
            target_span: target_span.map(|x| x.0),
            attrs,
            source: e.source.clone(),
            state: e.state.clone(),
        });
        self.counts.edges_added += 1;
        Ok(())
    }

    fn reconcile_versions(&mut self, scope: &[ScopeNode]) {
        let req = self.req;
        let snap = self.snap;
        let Some(filter) = &req.scope_filter else {
            return;
        };
        if req.missing_policy == MissingPolicy::Ignore {
            return;
        }
        for node in scope {
            let mut keys: BTreeMap<String, Vec<Missing>> = BTreeMap::new();
            for vid in snap.versions_of_node(node.id) {
                let Some(key) = snap.version_key(vid) else {
                    continue;
                };
                if filter.variant.as_ref().is_some_and(|v| *v != key.variant)
                    || self
                        .present
                        .get(&node.id)
                        .is_some_and(|s| s.contains(&key.variant))
                {
                    continue;
                }
                let Some(state) = active_version_state(snap, vid) else {
                    continue;
                };
                let Some(row) = snap.version_content(vid) else {
                    continue;
                };
                if filter
                    .source_producer
                    .as_ref()
                    .is_some_and(|p| *p != row.source.producer)
                {
                    continue;
                }
                keys.entry(key.variant.clone()).or_default().push(Missing {
                    id: vid,
                    state: state.into_owned(),
                    void: row.void,
                    source_uri: row.source.uri.clone(),
                });
            }
            for (variant, versions) in &keys {
                self.missing_versions(node, variant, versions);
            }
        }
    }

    fn missing_versions(&mut self, node: &ScopeNode, variant: &str, versions: &[Missing]) {
        let req = self.req;
        let note = req.state_note.clone();
        match &req.missing_policy {
            MissingPolicy::Ignore => {}
            MissingPolicy::Retract => {
                for m in versions.iter().filter(|m| !m.void) {
                    self.retract(
                        TargetType::Version,
                        m.id.get(),
                        m.state.lifecycle,
                        note.clone(),
                    );
                    self.counts.versions_retracted += 1;
                }
            }
            MissingPolicy::Void {
                valid_from,
                asserted_at,
            } => self.void_key(node, variant, versions, *valid_from, *asserted_at),
            MissingPolicy::CloseValidTo {
                valid_to,
                correction: policy_correction,
                ..
            } => {
                for m in versions
                    .iter()
                    .filter(|m| !m.void && m.state.valid_to > *valid_to)
                {
                    if m.state.valid_from >= *valid_to {
                        self.retract(
                            TargetType::Version,
                            m.id.get(),
                            m.state.lifecycle,
                            note.clone(),
                        );
                        self.counts.versions_retracted += 1;
                        continue;
                    }
                    let set = InputStatePatchSet {
                        valid_to: Some(valid_to.to_iso_string()),
                        ..InputStatePatchSet::default()
                    };
                    let correction = if m.state.asserted_at.is_known() {
                        self.correction(policy_correction.as_deref())
                    } else {
                        None
                    };
                    self.push_change(
                        TargetType::Version,
                        m.id.get(),
                        set,
                        correction,
                        note.clone(),
                    );
                    self.counts.versions_state_updated += 1;
                }
            }
        }
    }

    fn void_key(
        &mut self,
        node: &ScopeNode,
        variant: &str,
        versions: &[Missing],
        valid_from: Day,
        asserted_at: Option<Day>,
    ) {
        let Some(cur) = versions
            .iter()
            .max_by_key(|m| (m.state.asserted_at.raw(), m.state.valid_from, m.id))
        else {
            return;
        };
        if cur.void
            || !versions
                .iter()
                .any(|m| !m.void && m.state.valid_to > valid_from)
        {
            return;
        }
        let acl = self
            .snap
            .acl_set(cur.state.acl_set_id)
            .map_or_else(InputAcl::default, |a| InputAcl {
                allow: a.allow().to_vec(),
                deny: a.deny().to_vec(),
            });
        let verified = cur.state.lifecycle == Lifecycle::Verified;
        let name = version_ref(&node.uri, variant);
        let state = InputState {
            valid_from: valid_from.to_iso_string(),
            valid_to: None,
            asserted_at: Assertion::from_option(asserted_at),
            lifecycle: if verified {
                Lifecycle::Verified
            } else {
                Lifecycle::Proposed
            },
            tier: cur.state.tier.clone(),
            flags: Vec::new(),
            acl,
        };
        if verified {
            self.approve(TargetType::Version, ItemRef::Ref(name.clone()));
        }
        self.batch.versions.push(InputVersion {
            ref_: Some(name),
            node: node.uri.clone(),
            variant: variant.to_owned(),
            title: None,
            text: String::new(),
            void: true,
            attrs: BTreeMap::new(),
            evidence: Vec::new(),
            source: Source {
                uri: cur.source_uri.clone(),
                locator: None,
                retrieved_at: None,
                sha256: None,
                producer: self.producer.clone(),
                producer_version: self.req.producer_version.clone(),
            },
            state,
        });
        self.counts.versions_voided += 1;
    }

    fn reconcile_edges(&mut self, scope: &[ScopeNode], index: &BTreeMap<NodeId, Vec<EdgeId>>) {
        let req = self.req;
        let snap = self.snap;
        if req.missing_policy == MissingPolicy::Ignore || req.edges.is_empty() {
            return;
        }
        let kinds: BTreeSet<&str> = req.edges.iter().map(|e| e.kind.as_str()).collect();
        let producer = req
            .scope_filter
            .as_ref()
            .and_then(|f| f.source_producer.as_deref());
        for node in scope {
            let Some(ids) = index.get(&node.id) else {
                continue;
            };
            for &id in ids {
                if self.matched.contains(&id) {
                    continue;
                }
                let Some(cs) = active_edge_state(snap, id) else {
                    continue;
                };
                let Some(row) = snap.edge_content(id) else {
                    continue;
                };
                if !kinds.contains(row.kind.as_str())
                    || producer.is_some_and(|p| p != row.source.producer)
                {
                    continue;
                }
                let cur = Cur::edge(&cs);
                match &req.missing_policy {
                    MissingPolicy::Ignore => {}
                    MissingPolicy::Retract => {
                        self.retract(
                            TargetType::Edge,
                            id.get(),
                            cur.lifecycle,
                            req.state_note.clone(),
                        );
                        self.counts.edges_retracted += 1;
                    }
                    MissingPolicy::Void {
                        valid_from,
                        asserted_at,
                    } => self.close_edge(id, &cur, *valid_from, *asserted_at, None),
                    MissingPolicy::CloseValidTo {
                        valid_to,
                        end_asserted_at,
                        correction,
                    } => self.close_edge(
                        id,
                        &cur,
                        *valid_to,
                        *end_asserted_at,
                        correction.as_deref(),
                    ),
                }
            }
        }
    }

    fn close_edge(
        &mut self,
        id: EdgeId,
        cur: &Cur<'_>,
        valid_to: Day,
        end: Option<Day>,
        correction: Option<&str>,
    ) {
        if cur.valid_to <= valid_to {
            return;
        }
        let note = self.req.state_note.clone();
        if cur.valid_from >= valid_to {
            self.retract(TargetType::Edge, id.get(), cur.lifecycle, note);
            self.counts.edges_retracted += 1;
            return;
        }
        let end = end
            .and_then(Assertion::try_known)
            .unwrap_or(cur.end_asserted_at);
        let set = InputStatePatchSet {
            valid_to: Some(valid_to.to_iso_string()),
            end_asserted_at: (end != cur.end_asserted_at).then_some(end),
            ..InputStatePatchSet::default()
        };
        let k13 = if edge_needs_correction(cur, cur.valid_from, valid_to, cur.asserted_at, end) {
            self.correction(correction)
        } else {
            None
        };
        self.push_change(TargetType::Edge, id.get(), set, k13, note);
        self.counts.edges_closed += 1;
    }
}
