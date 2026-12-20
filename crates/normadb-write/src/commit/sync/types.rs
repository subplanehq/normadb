use std::collections::BTreeMap;

use crate::build::{AssignedIds, InputEdgeState, InputSpan, InputState, StagedBatch};
use normadb_types::{
    jcs, BatchId, Day, ErrorDetail, Identity, NormaError, Result, Sha256, Source, Tx,
};
use serde::{Deserialize, Serialize};

use super::origins::{RowOrigins, SyncLocator};
use crate::commit::group::StateHash;
use crate::commit::idempotency::{is_idempotency_key, value_digest, MAX_IDEMPOTENCY_KEY_BYTES};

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
    /// ([`crate::build::deserialize_vectors`]).
    #[serde(default, deserialize_with = "crate::build::deserialize_vectors")]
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
    /// Current versions closed by `close_and_replace`, or that the new
    /// version shadows under `supersede` (both verified and dated, the new
    /// one asserted later over an overlapping interval, of a kind using
    /// supersession). A replacement that shadows nothing counts only as
    /// added.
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
    /// The part of the request each row of `batch` comes from.
    #[serde(skip)]
    pub(crate) origins: RowOrigins,
}

impl SyncPlan {
    /// Points the errors of committing `batch` at the request field at
    /// fault.
    pub(crate) fn locator(&self) -> SyncLocator {
        SyncLocator::new(&self.batch, &self.origins)
    }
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
/// `invalid_request` when [`is_idempotency_key`] rejects the key.
pub fn sync_batch_id(idempotency_key: Option<&str>) -> Result<BatchId> {
    let Some(key) = idempotency_key else {
        return Ok(BatchId::generate());
    };
    if !is_idempotency_key(key) {
        return Err(NormaError::invalid_request(format!(
            "idempotency_key must be 1 to {MAX_IDEMPOTENCY_KEY_BYTES} printable ASCII characters \
             that do not start or end with a space"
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
/// [`request_digest`](crate::commit::request_digest), endpoint `sync`): the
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

pub(super) fn digest_of(req: &SyncRequest, identity: &Identity) -> Result<Option<Sha256>> {
    req.idempotency_key
        .as_ref()
        .map(|_| sync_request_digest(req, identity))
        .transpose()
}
