//! Database lifecycle, pin, pack, settings, compaction and verify types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::common::{is_false, redact_url, PackEcho, TimestampUs, Tx, VerifyCheck};

/// `POST /v1/databases`.
///
/// Its `Debug` output never shows a password in `storage_url`.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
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

/// One database of `GET /v1/databases`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DatabaseList {
    /// One page, sorted by name.
    pub databases: Vec<DatabaseEntry>,
    /// The cursor of the next page.
    #[serde(default)]
    pub next_cursor: Option<String>,
}

/// The result of `GET /v1/databases/{db}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MountDatabaseRequest {
    /// The storage URL: `file:///…`, `memory:///…`, `s3://bucket/prefix`.
    pub storage: String,
    /// Read-cache ring capacity in 256 `KiB` blocks.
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DatabaseUnmounted {
    /// The name.
    pub database: String,
    /// Always `true`.
    pub unmounted: bool,
    /// Whether a published lease was released.
    #[serde(default)]
    pub lease_released: bool,
}

/// `POST /pins`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreatePinRequest {
    /// The pin ID.
    pub pin_id: String,
    /// The commit to pin.
    pub tx: Tx,
    /// Why.
    pub reason: String,
    /// Expiry (µs), or `None`.
    #[serde(default)]
    pub expires_at: Option<TimestampUs>,
}

/// A pin.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Pin {
    /// The pin ID.
    pub pin_id: String,
    /// The pinned commit.
    pub tx: Tx,
    /// Who created it.
    #[serde(default)]
    pub created_by: Option<String>,
    /// Why.
    pub reason: String,
    /// When (µs).
    #[serde(default)]
    pub created_at: Option<TimestampUs>,
    /// Expiry (µs).
    #[serde(default)]
    pub expires_at: Option<TimestampUs>,
}

/// The result of `PUT /pack`, and the database's pack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PackInfo {
    /// The commit (absent when read from `head`).
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The layout epoch.
    #[serde(default)]
    pub layout_epoch: Option<u64>,
    /// The pack in force.
    pub pack: PackEcho,
}

/// The result of `PATCH /settings`, and the database's settings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SettingsInfo {
    /// The commit (absent when read from `head`).
    #[serde(default)]
    pub tx: Option<Tx>,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The settings in force.
    pub settings: Value,
}

/// `POST /compact`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CompactRequest {
    /// Compact every live segment into one.
    #[serde(default, skip_serializing_if = "is_false")]
    pub all: bool,
    /// Compact these segments (16 hex digits each).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_ids: Vec<String>,
}

impl CompactRequest {
    /// Compact everything.
    #[must_use]
    pub fn all() -> Self {
        Self {
            all: true,
            segment_ids: Vec::new(),
        }
    }
}

/// The result of `POST /compact`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CompactReport {
    /// Whether anything was compacted.
    pub compacted: bool,
    /// The commit (the head when nothing was compacted).
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The commit compacted.
    #[serde(default)]
    pub base_tx: Option<Tx>,
    /// Why.
    #[serde(default)]
    pub reason: Option<Value>,
    /// Segments removed.
    #[serde(default)]
    pub removed_segments: Vec<Value>,
    /// Segments added.
    #[serde(default)]
    pub added_segments: Vec<Value>,
    /// Rows written.
    #[serde(default)]
    pub rows: Option<Value>,
}

/// One issue found by a check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct VerifyIssue {
    /// The rule.
    pub rule: String,
    /// What it is about.
    #[serde(default)]
    pub target: Option<String>,
    /// What is wrong.
    pub message: String,
}

/// The result of one check.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CheckResult {
    /// The check.
    pub check: VerifyCheck,
    /// Whether it passed.
    pub passed: bool,
    /// Objects examined.
    pub checked: u64,
    /// Issues.
    #[serde(default)]
    pub issues: Vec<VerifyIssue>,
    /// Findings that do not fail the check, such as a store that keeps
    /// object versions (`bucket_versioning`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<VerifyIssue>,
}

/// The result of `POST /verify`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct VerifyReport {
    /// Whether every check passed.
    pub passed: bool,
    /// The head verified.
    pub tx: Tx,
    /// One result per check.
    pub checks: Vec<CheckResult>,
}

/// The result of `POST /v1/databases`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DatabaseCreated {
    /// The name.
    pub name: String,
    /// The database ID.
    pub db_id: String,
    /// The first commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The pack.
    pub pack: PackEcho,
    /// Whether it is configured (not discovered under `db_root`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configured: Option<bool>,
    /// Whether its committer runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committer_active: Option<bool>,
}

/// Liveness / readiness result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct HealthStatus {
    /// Whether the probe returned 2xx.
    pub ok: bool,
    /// HTTP status.
    pub status: u16,
    /// The body (parsed JSON, or the raw text as a string).
    pub body: Value,
}
