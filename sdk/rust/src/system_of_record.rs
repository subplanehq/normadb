//! System-of-Record models: interactive mutations (spec 08 §6.5), WIP
//! drafts (§6.6), declarative sync and database lifecycle administration.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::client::redact_url;
use crate::error::ErrorDetail;
use crate::types::{
    AssignedIds, Day, EdgeId, InputAcl, InputEdge, InputErasure, InputMention, InputNode,
    InputPassage, InputRedirect, InputResolution, InputReview, InputSpan, InputState,
    InputStateChange, InputVector, InputVersion, NodeId, PackEcho, Source, StatePatchSet, TargetId,
    TargetType, TimestampUs, Tx, Verdict, VersionId,
};

fn is_false(b: &bool) -> bool {
    !*b
}

/// `POST /v1/databases`.
///
/// Its `Debug` output never shows a password in `storage_url`.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CreateDatabaseRequest {
    /// The database name.
    pub name: String,
    /// The pack (TOML source).
    pub pack_toml: String,
    /// Storage URL (`file:///…`, `s3://…`); default the server's
    /// `db_root` or `data_dir`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_url: Option<String>,
    /// Initial settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<Value>,
    /// Starts the committer now (default: unless created under `db_root`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_committer: Option<bool>,
}

impl std::fmt::Debug for CreateDatabaseRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateDatabaseRequest")
            .field("name", &self.name)
            .field("pack_toml_len", &self.pack_toml.len())
            .field("storage_url", &self.storage_url.as_deref().map(redact_url))
            .field("settings", &self.settings)
            .field("start_committer", &self.start_committer)
            .finish()
    }
}

impl CreateDatabaseRequest {
    /// A database `name` with pack `pack_toml`.
    #[must_use]
    pub fn new(name: impl Into<String>, pack_toml: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            pack_toml: pack_toml.into(),
            ..Self::default()
        }
    }

    /// Sets `storage_url`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn storage_url(mut self, url: impl Into<String>) -> Self {
        self.storage_url = Some(url.into());
        self
    }

    /// Sets `settings`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn settings(mut self, settings: Value) -> Self {
        self.settings = Some(settings);
        self
    }

    /// Sets `start_committer`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn start_committer(mut self, on: bool) -> Self {
        self.start_committer = Some(on);
        self
    }
}

/// Query of `GET /v1/databases`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListDatabasesOptions {
    /// Only names starting with this prefix.
    pub prefix: Option<String>,
    /// Only names after this one (the previous page's `next_cursor`).
    pub cursor: Option<String>,
    /// Page size.
    pub limit: Option<u32>,
    /// Also lists the databases under `db_root` the caller administers.
    pub scan_root: bool,
}

impl ListDatabasesOptions {
    /// Sets `prefix`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Sets `cursor`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    /// Sets `limit`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Sets `scan_root`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn scan_root(mut self, on: bool) -> Self {
        self.scan_root = on;
        self
    }

    pub(crate) fn query(&self) -> Vec<(&'static str, String)> {
        let mut q = Vec::with_capacity(4);
        if let Some(p) = &self.prefix {
            q.push(("prefix", p.clone()));
        }
        if let Some(c) = &self.cursor {
            q.push(("cursor", c.clone()));
        }
        if let Some(l) = self.limit {
            q.push(("limit", l.to_string()));
        }
        if self.scan_root {
            q.push(("scan_root", "true".to_owned()));
        }
        q
    }
}

/// One database of `GET /v1/databases`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseEntry {
    /// The name.
    pub name: String,
    /// Whether it is open in this process.
    #[serde(default)]
    pub open: bool,
    /// Whether its committer runs.
    #[serde(default)]
    pub committer_active: bool,
    /// Whether it is configured (not discovered under `db_root`).
    #[serde(default)]
    pub configured: bool,
    /// Whether this process knows it.
    #[serde(default)]
    pub known: bool,
}

/// The result of `GET /v1/databases`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseList {
    /// One page, sorted by name.
    pub databases: Vec<DatabaseEntry>,
    /// The cursor of the next page.
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// The result of `GET /v1/databases/{db}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatabaseInfo {
    /// The name.
    pub database: String,
    /// The database ID.
    pub db_id: String,
    /// The head commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// Whether it is open in this process.
    #[serde(default)]
    pub open: bool,
    /// Whether its committer runs.
    #[serde(default)]
    pub committer_active: bool,
    /// Whether it is configured.
    #[serde(default)]
    pub configured: bool,
    /// Write-ahead-log entries not yet flushed.
    #[serde(default)]
    pub wal_entries: u64,
    /// Live segments.
    #[serde(default)]
    pub segments: u64,
    /// The pack in force.
    pub pack: PackEcho,
    /// The settings in force.
    #[serde(default)]
    pub settings: Value,
}

/// The result of `DELETE /v1/databases/{db}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseDeleted {
    /// The name.
    pub database: String,
    /// Always `true`.
    pub deleted: bool,
    /// Whether its objects were deleted.
    #[serde(default)]
    pub data_deleted: bool,
    /// Whether a published lease was released.
    #[serde(default)]
    pub lease_released: bool,
    /// Objects deleted.
    #[serde(default)]
    pub objects_deleted: u64,
    /// Whether an interrupted deletion was resumed.
    #[serde(default)]
    pub resumed: bool,
}

/// `POST /v1/databases/{db}/mount`: where the database lives.
///
/// Its `Debug` output never shows a password in `storage`.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountDatabaseRequest {
    /// The storage URL: `file:///…`, `memory:///…`, `s3://bucket/prefix`.
    pub storage: String,
    /// Read-cache ring capacity in 1 `MiB` blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_ring_blocks: Option<u64>,
    /// Files at or below this size are verified whole on a cold miss.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_small_file_limit: Option<u64>,
    /// Directory holding read-cache ring blocks as files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ring_dir: Option<String>,
    /// How many commits' query state the engine keeps cached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cached_commits: Option<u64>,
}

impl std::fmt::Debug for MountDatabaseRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountDatabaseRequest")
            .field("storage", &redact_url(&self.storage))
            .field("cache_ring_blocks", &self.cache_ring_blocks)
            .field("cache_small_file_limit", &self.cache_small_file_limit)
            .field("ring_dir", &self.ring_dir)
            .field("max_cached_commits", &self.max_cached_commits)
            .finish()
    }
}

impl MountDatabaseRequest {
    /// A database at `storage` with default cache sizes.
    #[must_use]
    pub fn new(storage: impl Into<String>) -> Self {
        Self {
            storage: storage.into(),
            ..Self::default()
        }
    }

    /// Sets `cache_ring_blocks`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn cache_ring_blocks(mut self, n: u64) -> Self {
        self.cache_ring_blocks = Some(n);
        self
    }

    /// Sets `cache_small_file_limit`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn cache_small_file_limit(mut self, n: u64) -> Self {
        self.cache_small_file_limit = Some(n);
        self
    }

    /// Sets `ring_dir`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn ring_dir(mut self, dir: impl Into<String>) -> Self {
        self.ring_dir = Some(dir.into());
        self
    }

    /// Sets `max_cached_commits`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn max_cached_commits(mut self, n: u64) -> Self {
        self.max_cached_commits = Some(n);
        self
    }
}

/// The result of `POST /v1/databases/{db}/mount`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseMounted {
    /// The name.
    pub database: String,
    /// Always `true`.
    pub mounted: bool,
    /// Whether it was already mounted from the same storage URL.
    #[serde(default)]
    pub already_mounted: bool,
    /// The database ID.
    pub db_id: String,
    /// The head commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
}

/// The result of `POST /v1/databases/{db}/unmount`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseUnmounted {
    /// The name.
    pub database: String,
    /// Always `true`.
    pub unmounted: bool,
    /// Whether a published lease was released.
    #[serde(default)]
    pub lease_released: bool,
}

/// A passage given inline on a version: the whole text unless
/// `byte_start` / `byte_len` say otherwise.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InlinePassage {
    /// Sequence number (default: its position).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u32>,
    /// Start, in UTF-8 bytes (default 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_start: Option<u32>,
    /// Length, in UTF-8 bytes (default: to the end of the text).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_len: Option<u32>,
    /// One vector per space, sent as base64 ([`encode_vector_base64`](crate::encode_vector_base64)).
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        serialize_with = "crate::vector::serialize_vectors",
        deserialize_with = "crate::vector::deserialize_vectors"
    )]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

impl InlinePassage {
    /// A passage over the whole text.
    #[must_use]
    pub fn whole() -> Self {
        Self::default()
    }

    /// A passage over `byte_len` bytes from `byte_start`.
    #[must_use]
    pub fn span(byte_start: u32, byte_len: u32) -> Self {
        Self {
            byte_start: Some(byte_start),
            byte_len: Some(byte_len),
            ..Self::default()
        }
    }

    /// Adds a vector.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, space: impl Into<String>, v: Vec<f32>) -> Self {
        self.vectors.insert(space.into(), v);
        self
    }
}

/// A version of a mutation: a `versions` row plus inline passages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MutateVersion {
    /// The version row.
    #[serde(flatten)]
    pub version: InputVersion,
    /// Inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InlinePassage>,
}

impl From<InputVersion> for MutateVersion {
    fn from(version: InputVersion) -> Self {
        Self {
            version,
            passages: Vec::new(),
        }
    }
}

impl MutateVersion {
    /// Adds an inline passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, p: InlinePassage) -> Self {
        self.passages.push(p);
        self
    }
}

/// A state change of a mutation: a `state_changes` row plus
/// `state_note` and `expect_state_hash`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MutateStateChange {
    /// The state change row.
    #[serde(flatten)]
    pub change: InputStateChange,
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
}

impl From<InputStateChange> for MutateStateChange {
    fn from(change: InputStateChange) -> Self {
        Self {
            change,
            state_note: None,
            expect_state_hash: None,
        }
    }
}

impl MutateStateChange {
    /// Sets `state_note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_note(mut self, note: impl Into<String>) -> Self {
        self.state_note = Some(note.into());
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }
}

/// `POST /v1/db/{db}/mutate`, and the payload of a draft.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MutateRequest {
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// Nodes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<InputNode>,
    /// Versions, with inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<MutateVersion>,
    /// Passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InputPassage>,
    /// Vectors for passages of existing versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vectors: Vec<InputVector>,
    /// Edges.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<InputEdge>,
    /// Mentions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<InputMention>,
    /// State changes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state_changes: Vec<MutateStateChange>,
    /// Reviews.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reviews: Vec<InputReview>,
    /// Mention resolutions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolutions: Vec<InputResolution>,
    /// Redirects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redirects: Vec<InputRedirect>,
    /// Erasures.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub erasures: Vec<InputErasure>,
}

impl MutateRequest {
    /// An empty mutation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every row the request adds, inline passages included.
    #[must_use]
    pub fn row_count(&self) -> usize {
        let inline: usize = self.versions.iter().map(|v| v.passages.len()).sum();
        self.nodes.len()
            + self.versions.len()
            + inline
            + self.passages.len()
            + self.vectors.len()
            + self.edges.len()
            + self.mentions.len()
            + self.state_changes.len()
            + self.reviews.len()
            + self.resolutions.len()
            + self.redirects.len()
            + self.erasures.len()
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Sets `producer`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// Adds a node.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn node(mut self, node: InputNode) -> Self {
        self.nodes.push(node);
        self
    }

    /// Adds a version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn version(mut self, version: impl Into<MutateVersion>) -> Self {
        self.versions.push(version.into());
        self
    }

    /// Adds a passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, passage: InputPassage) -> Self {
        self.passages.push(passage);
        self
    }

    /// Adds a vector for a passage of an existing version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn vector(mut self, vector: InputVector) -> Self {
        self.vectors.push(vector);
        self
    }

    /// Adds an edge.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn edge(mut self, edge: InputEdge) -> Self {
        self.edges.push(edge);
        self
    }

    /// Adds a mention.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn mention(mut self, mention: InputMention) -> Self {
        self.mentions.push(mention);
        self
    }

    /// Adds a state change.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_change(mut self, change: impl Into<MutateStateChange>) -> Self {
        self.state_changes.push(change.into());
        self
    }

    /// Adds a review.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn review(mut self, review: InputReview) -> Self {
        self.reviews.push(review);
        self
    }

    /// Adds an erasure.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn erasure(mut self, erasure: InputErasure) -> Self {
        self.erasures.push(erasure);
        self
    }
}

/// `POST /v1/db/{db}/versions`: one version of a new node (`node`) or an
/// existing one (`node_uri`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CreateVersionRequest {
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// A node row, created if absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<InputNode>,
    /// The URI of an existing node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uri: Option<String>,
    /// Variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// `true` for a void version (K15).
    #[serde(default, skip_serializing_if = "is_false")]
    pub void: bool,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Evidence spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<InputSpan>,
    /// Provenance.
    pub source: Source,
    /// State.
    pub state: InputState,
    /// Inline passages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<InlinePassage>,
}

impl CreateVersionRequest {
    /// A version of the existing node `node_uri`.
    #[must_use]
    pub fn for_node_uri(
        node_uri: impl Into<String>,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            node_uri: Some(node_uri.into()),
            text: Some(text.into()),
            source,
            state,
            ..Self::default()
        }
    }

    /// A version of `node`, created if absent.
    #[must_use]
    pub fn for_node(
        node: InputNode,
        text: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            node: Some(node),
            text: Some(text.into()),
            source,
            state,
            ..Self::default()
        }
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Sets the variant.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn variant(mut self, v: impl Into<String>) -> Self {
        self.variant = Some(v.into());
        self
    }

    /// Sets the title.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn title(mut self, t: impl Into<String>) -> Self {
        self.title = Some(t.into());
        self
    }

    /// Adds an inline passage.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn passage(mut self, p: InlinePassage) -> Self {
        self.passages.push(p);
        self
    }
}

/// `PATCH /v1/db/{db}/versions/{id}/state` and `…/edges/{id}/state`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StatePatchRequest {
    /// What to change.
    pub set: StatePatchSet,
    /// A K13 correction note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl StatePatchRequest {
    /// A patch applying `set`.
    #[must_use]
    pub fn new(set: StatePatchSet) -> Self {
        Self {
            set,
            ..Self::default()
        }
    }

    /// Sets `correction`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn correction(mut self, note: impl Into<String>) -> Self {
        self.correction = Some(note.into());
        self
    }

    /// Sets `state_note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn state_note(mut self, note: impl Into<String>) -> Self {
        self.state_note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// `POST /v1/db/{db}/versions/{id}/retract` and `…/edges/{id}/retract`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetractRequest {
    /// Audit note of the state row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

impl RetractRequest {
    /// Sets `note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// One review of `POST /reviews` with preconditions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewItem {
    /// The item.
    pub target: TargetId,
    /// The verdict.
    pub verdict: Verdict,
    /// The tier reviewed at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// A note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
}

impl ReviewItem {
    /// An approval of `target`.
    #[must_use]
    pub fn approve(target: TargetId) -> Self {
        Self {
            target,
            verdict: Verdict::Approve,
            tier: None,
            note: None,
            expect_tx: None,
            expect_state_hash: None,
        }
    }

    /// A rejection of `target`.
    #[must_use]
    pub fn reject(target: TargetId) -> Self {
        Self {
            verdict: Verdict::Reject,
            ..Self::approve(target)
        }
    }

    /// Sets `tier`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn tier(mut self, tier: impl Into<String>) -> Self {
        self.tier = Some(tier.into());
        self
    }

    /// Sets `note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }
}

/// `POST /reviews` with an idempotency key and preconditions (spec 08
/// §6.3), committed atomically with its checks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InteractiveReviewsRequest {
    /// The reviews.
    pub reviews: Vec<ReviewItem>,
    /// Move targets to `verified` (or `rejected`) per the review rules.
    #[serde(default, skip_serializing_if = "is_false")]
    pub apply: bool,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
}

impl InteractiveReviewsRequest {
    /// A request for `reviews`.
    #[must_use]
    pub fn new(reviews: Vec<ReviewItem>) -> Self {
        Self {
            reviews,
            ..Self::default()
        }
    }

    /// Sets `apply`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn apply(mut self, on: bool) -> Self {
        self.apply = on;
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }
}

/// New state hashes by ID (decimal string) of the versions and edges whose
/// state a commit wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateHashes {
    /// Version ID → state hash.
    #[serde(default)]
    pub versions: BTreeMap<String, String>,
    /// Edge ID → state hash.
    #[serde(default)]
    pub edges: BTreeMap<String, String>,
}

impl StateHashes {
    /// The new state hash of version `id`.
    #[must_use]
    pub fn version(&self, id: VersionId) -> Option<&str> {
        self.versions.get(&id.to_string()).map(String::as_str)
    }

    /// The new state hash of edge `id`.
    #[must_use]
    pub fn edge(&self, id: EdgeId) -> Option<&str> {
        self.edges.get(&id.to_string()).map(String::as_str)
    }
}

/// The synchronous result of an interactive write (spec 08 §6.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MutationOutcome {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The batch.
    pub batch_id: String,
    /// The commit kind.
    #[serde(default)]
    pub kind: Option<String>,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// IDs assigned to batch-local names.
    #[serde(default)]
    pub assigned: AssignedIds,
    /// New state hashes.
    #[serde(default)]
    pub state_hashes: StateHashes,
    /// State rows produced by triggers.
    #[serde(default)]
    pub triggered: u64,
    /// The version created by `POST /versions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<VersionId>,
    /// The submitted draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
    /// Whether the submitted draft was deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_deleted: Option<bool>,
}

impl MutationOutcome {
    /// The ID assigned to version ref `r`.
    #[must_use]
    pub fn version(&self, r: &str) -> Option<VersionId> {
        self.assigned.versions.get(r).copied()
    }

    /// The ID assigned to edge ref `r`.
    #[must_use]
    pub fn edge(&self, r: &str) -> Option<EdgeId> {
        self.assigned.edges.get(r).copied()
    }

    /// The ID assigned to the new node `uri`.
    #[must_use]
    pub fn node(&self, uri: &str) -> Option<NodeId> {
        self.assigned.nodes.get(uri).copied()
    }
}

/// `POST /v1/db/{db}/drafts`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CreateDraftRequest {
    /// The draft ID (default: a new ULID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
    /// Who else may see it (default: the owner only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// The draft content.
    pub payload: MutateRequest,
}

impl CreateDraftRequest {
    /// A draft of `payload`.
    #[must_use]
    pub fn new(payload: MutateRequest) -> Self {
        Self {
            payload,
            ..Self::default()
        }
    }

    /// Sets `draft_id`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn draft_id(mut self, id: impl Into<String>) -> Self {
        self.draft_id = Some(id.into());
        self
    }

    /// Sets `acl`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn acl(mut self, acl: InputAcl) -> Self {
        self.acl = Some(acl);
        self
    }
}

/// `PUT /v1/db/{db}/drafts/{id}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SaveDraftRequest {
    /// The revision being replaced.
    pub expect_rev: u64,
    /// A new ACL (default: unchanged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// The new content.
    pub payload: MutateRequest,
}

impl SaveDraftRequest {
    /// Replaces revision `expect_rev` with `payload`.
    #[must_use]
    pub fn new(expect_rev: u64, payload: MutateRequest) -> Self {
        Self {
            expect_rev,
            acl: None,
            payload,
        }
    }

    /// Sets `acl`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn acl(mut self, acl: InputAcl) -> Self {
        self.acl = Some(acl);
        self
    }
}

/// The result of `POST /drafts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DraftCreated {
    /// The draft ID.
    pub draft_id: String,
    /// The revision (1).
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Save time (µs).
    pub updated_at: TimestampUs,
}

/// A draft without its payload (`GET /drafts`, `PUT /drafts/{id}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DraftSummary {
    /// The draft ID.
    pub draft_id: String,
    /// The revision.
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Who else may see it.
    pub acl: InputAcl,
    /// Last save time (µs).
    pub updated_at: TimestampUs,
}

/// A draft with its payload (`GET /drafts/{id}`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Draft {
    /// The draft ID.
    pub draft_id: String,
    /// The revision.
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Who else may see it.
    pub acl: InputAcl,
    /// Last save time (µs).
    pub updated_at: TimestampUs,
    /// The content, a mutation request.
    pub payload: Value,
}

impl Draft {
    /// The payload as a [`MutateRequest`].
    ///
    /// # Errors
    ///
    /// A JSON error when the payload is not a mutation request.
    pub fn mutation(&self) -> crate::error::Result<MutateRequest> {
        Ok(MutateRequest::deserialize(&self.payload)?)
    }
}

/// The result of `DELETE /drafts/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DraftDeleted {
    /// The draft ID.
    pub draft_id: String,
    /// Always `true`.
    pub deleted: bool,
}

/// The result of `POST /drafts/{id}/preview` without a query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DraftPreview {
    /// The draft ID.
    pub draft_id: String,
    /// The revision previewed.
    pub draft_rev: u64,
    /// Whether the draft would commit.
    pub valid: bool,
    /// The error code when invalid.
    #[serde(default)]
    pub code: Option<String>,
    /// The error message when invalid.
    #[serde(default)]
    pub message: Option<String>,
    /// Every violation found.
    #[serde(default)]
    pub violations: Vec<ErrorDetail>,
    /// State rows triggers would produce.
    #[serde(default)]
    pub triggered: u64,
    /// The commit the preview is based on.
    #[serde(default)]
    pub base_tx: Option<Tx>,
    /// IDs the commit would assign.
    #[serde(default)]
    pub assigned: Option<AssignedIds>,
}

/// What a sync does with the items it leaves out.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    /// Adds and updates the items of the request.
    #[default]
    Upsert,
    /// Also applies `missing_policy` to every active version and edge in
    /// `scope_filter` that the request leaves out.
    ScopedReconcile,
}

/// How an item is matched against the current version of its key.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchBy {
    /// Text hash and `void`.
    TextSha256,
    /// Text hash, title, `void`, attributes and evidence.
    #[default]
    TextAndAttrs,
    /// The source hash and `void`.
    SourceSha256,
}

/// What replaces a current version whose content changed.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStrategy {
    /// A new version superseding the current one.
    #[default]
    Supersede,
    /// Closes the current version, then adds the new one.
    CloseAndReplace,
    /// Retracts the current version, then adds the new one.
    RetractAndReplace,
}

/// What happens when an existing node has other attributes than its item.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeAttrsMismatch {
    /// The sync fails (K3).
    #[default]
    Error,
    /// The stored attributes are kept.
    Ignore,
}

/// What a `scoped_reconcile` sync does with an active item in scope that
/// the request leaves out.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum MissingPolicy {
    /// Leaves it untouched.
    #[default]
    Ignore,
    /// Retracts it (a proposed item is rejected).
    Retract,
    /// Adds one void version per version key and closes edges.
    Void {
        /// Start of the void version.
        valid_from: Day,
        /// Assertion day of the void version.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asserted_at: Option<Day>,
    },
    /// Closes it at `valid_to`.
    CloseValidTo {
        /// The new end of validity.
        valid_to: Day,
        /// For edges: the day the end became known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end_asserted_at: Option<Day>,
        /// Correction note for dated items (K13).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        correction: Option<String>,
    },
}

/// The part of the database a `scoped_reconcile` sync owns.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncScopeFilter {
    /// Canonical URI prefix of the nodes in scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri_prefix: Option<String>,
    /// Only versions of this variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Only nodes of these kinds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_kinds: Vec<String>,
    /// Only nodes with exactly this scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Only versions and edges of this producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_producer: Option<String>,
    /// Allows a scope without `uri_prefix`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_full_scan: bool,
}

impl SyncScopeFilter {
    /// The nodes whose URI starts with `prefix`.
    #[must_use]
    pub fn uri_prefix(prefix: impl Into<String>) -> Self {
        Self {
            uri_prefix: Some(prefix.into()),
            ..Self::default()
        }
    }
}

/// A passage of a synced version.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncPassage {
    /// Sequence number.
    pub seq: u32,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
    /// One vector per space, sent as base64 ([`encode_vector_base64`](crate::encode_vector_base64)).
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        serialize_with = "crate::vector::serialize_vectors",
        deserialize_with = "crate::vector::deserialize_vectors"
    )]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// One node of a sync, with the version of one of its keys when `state`
/// is present.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncItem {
    /// Canonical URI (or an alias of an existing node).
    pub uri: String,
    /// Node kind.
    pub kind: String,
    /// Scope path.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    /// Node attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_attrs: BTreeMap<String, String>,
    /// Alias URIs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Variant of the version.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub variant: String,
    /// Title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Full text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Version attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Evidence spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<InputSpan>,
    /// Provenance; required with `state`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,
    /// A void version (K15).
    #[serde(default, skip_serializing_if = "is_false")]
    pub void: bool,
    /// The desired state of the version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<InputState>,
    /// Passages, written with a new version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passages: Vec<SyncPassage>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
}

impl SyncItem {
    /// A node only.
    #[must_use]
    pub fn node(uri: impl Into<String>, kind: impl Into<String>, scope: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            kind: kind.into(),
            scope: scope.into(),
            ..Self::default()
        }
    }

    /// Sets the version: `text`, `source` and `state`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn version(mut self, text: impl Into<String>, source: Source, state: InputState) -> Self {
        self.text = Some(text.into());
        self.source = Some(source);
        self.state = Some(state);
        self
    }

    /// Sets the variant.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn variant(mut self, v: impl Into<String>) -> Self {
        self.variant = v.into();
        self
    }

    /// Sets the title.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn title(mut self, t: impl Into<String>) -> Self {
        self.title = Some(t.into());
        self
    }
}

/// One edge of a sync, matched by `(kind, src_uri, dst_uri, sync_key)`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncEdge {
    /// Edge kind.
    pub kind: String,
    /// Source node URI.
    pub src_uri: String,
    /// Target node URI.
    pub dst_uri: String,
    /// 0 to 255.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<u8>,
    /// Supporting excerpt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<InputSpan>,
    /// The part of the target referred to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_span: Option<InputSpan>,
    /// Attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// The desired state (may carry `end_asserted_at`).
    pub state: InputState,
    /// Distinguishes parallel edges of one kind between two nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_key: Option<String>,
    /// Correction note for moved time coordinates (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
}

impl SyncEdge {
    /// An edge `src_uri -[kind]-> dst_uri`.
    #[must_use]
    pub fn new(
        kind: impl Into<String>,
        src_uri: impl Into<String>,
        dst_uri: impl Into<String>,
        source: Source,
        state: InputState,
    ) -> Self {
        Self {
            kind: kind.into(),
            src_uri: src_uri.into(),
            dst_uri: dst_uri.into(),
            source,
            state,
            ..Self::default()
        }
    }

    /// Sets `sync_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn sync_key(mut self, key: impl Into<String>) -> Self {
        self.sync_key = Some(key.into());
        self
    }
}

/// A declarative sync request (`POST /v1/db/{db}/sync` and `/sync/bulk`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SyncRequest {
    /// Makes the sync idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// `upsert` (default) or `scoped_reconcile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<SyncMode>,
    /// Plans, validates and runs triggers without committing.
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
    /// The scope of `scoped_reconcile`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_filter: Option<SyncScopeFilter>,
    /// How items match current versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_by: Option<MatchBy>,
    /// What replaces a changed version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_strategy: Option<UpdateStrategy>,
    /// What happens when node attributes differ.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_attrs_mismatch: Option<NodeAttrsMismatch>,
    /// What happens to what `scoped_reconcile` leaves out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_policy: Option<MissingPolicy>,
    /// Default correction note (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Default audit note on state changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// Batch producer (default: the caller's principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<String>,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// The nodes and versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<SyncItem>,
    /// The edges.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<SyncEdge>,
}

impl SyncRequest {
    /// An `upsert` of `items`.
    #[must_use]
    pub fn upsert(items: Vec<SyncItem>) -> Self {
        Self {
            items,
            ..Self::default()
        }
    }

    /// A `scoped_reconcile` of `items` within `scope`, applying `missing`
    /// to what they leave out.
    #[must_use]
    pub fn scoped_reconcile(
        items: Vec<SyncItem>,
        scope: SyncScopeFilter,
        missing: MissingPolicy,
    ) -> Self {
        Self {
            mode: Some(SyncMode::ScopedReconcile),
            scope_filter: Some(scope),
            missing_policy: Some(missing),
            items,
            ..Self::default()
        }
    }

    /// Sets `dry_run`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn dry_run(mut self, on: bool) -> Self {
        self.dry_run = on;
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `producer`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// Adds an edge.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn edge(mut self, edge: SyncEdge) -> Self {
        self.edges.push(edge);
        self
    }
}

/// What a sync changes.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SyncCounts {
    /// New nodes.
    pub nodes_added: u64,
    /// New non-void versions.
    pub versions_added: u64,
    /// Versions replaced or closed.
    pub versions_superseded: u64,
    /// Versions whose state alone changed.
    pub versions_state_updated: u64,
    /// Versions retracted or rejected.
    pub versions_retracted: u64,
    /// New void versions.
    pub versions_voided: u64,
    /// Items already matching.
    pub versions_unchanged: u64,
    /// New edges.
    pub edges_added: u64,
    /// Edges whose state alone changed.
    pub edges_state_updated: u64,
    /// Edges retracted or rejected.
    pub edges_retracted: u64,
    /// Edges closed by the missing policy.
    pub edges_closed: u64,
    /// Edges already matching.
    pub edges_unchanged: u64,
}

/// The state hash of one version or edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateHashEntry {
    /// `version` or `edge`.
    pub target_type: TargetType,
    /// The item.
    pub target_id: u64,
    /// The state hash.
    pub state_hash: String,
}

/// The result of a sync.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SyncOutcome {
    /// The commit holding the sync; the head when nothing changed; `None`
    /// for a dry run.
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The batch, when one was planned.
    #[serde(default)]
    pub batch_id: Option<String>,
    /// Whether nothing was committed on purpose.
    #[serde(default)]
    pub dry_run: bool,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// What the sync changes.
    #[serde(default)]
    pub counts: SyncCounts,
    /// IDs assigned to the refs of the batch (`<uri>#<variant>` for
    /// versions).
    #[serde(default)]
    pub assigned: AssignedIds,
    /// State hashes of the versions and edges the sync set.
    #[serde(default)]
    pub state_hashes: Vec<StateHashEntry>,
    /// State rows produced by triggers.
    #[serde(default)]
    pub triggered: u64,
    /// For a dry run: every violation found.
    #[serde(default)]
    pub violations: Vec<ErrorDetail>,
}

impl SyncOutcome {
    /// The version ID assigned to item `uri` and `variant`.
    #[must_use]
    pub fn version(&self, uri: &str, variant: &str) -> Option<VersionId> {
        let mut key = String::with_capacity(uri.len() + 1 + variant.len());
        key.push_str(uri);
        key.push('#');
        key.push_str(variant);
        self.assigned.versions.get(&key).copied()
    }
}
