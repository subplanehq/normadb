use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use normadb_maint::VerifyCheck;
use normadb_store::{CacheConfig, FenceTiming, DEFAULT_MANIFEST_CACHE_BYTES};
use serde::{Deserialize, Serialize};

use super::parse::validate_db_name;
use super::types::{
    default_true, AuthConfig, DatabaseConfig, DbRootConfig, MetricsDbLabelMode, Role,
};

/// How many background maintenance runs a process runs at once unless
/// `maintenance_concurrency` says otherwise.
pub const DEFAULT_MAINTENANCE_CONCURRENCY: usize = 4;

pub(super) fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}

fn default_roles() -> Vec<Role> {
    Role::ALL.to_vec()
}

fn default_max_body() -> usize {
    256 * 1024 * 1024
}

fn default_lease_renew_secs() -> u64 {
    60
}

fn default_request_timeout_secs() -> u64 {
    60
}

fn default_verify_checks() -> Vec<VerifyCheck> {
    vec![
        VerifyCheck::Chain,
        VerifyCheck::Files,
        VerifyCheck::Invariants,
    ]
}

/// Automatic background maintenance (committer role only). Every interval
/// defaults to `None`: nothing runs unless configured.
///
/// Intervals are given in seconds; the `*_ms` fields, when set, take
/// precedence (mainly for tests that need sub-second loops).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    /// Run policy compaction on every database this often.
    #[serde(default)]
    pub compact_interval_secs: Option<u64>,
    /// Run garbage collection (plan, then a grace-respecting sweep) this
    /// often.
    #[serde(default)]
    pub gc_interval_secs: Option<u64>,
    /// Run verification this often.
    #[serde(default)]
    pub verify_interval_secs: Option<u64>,
    /// Flush the write-ahead log to a level-0 segment this often, when the
    /// database's `wal.flush_max_*` thresholds are met.
    /// Defaults to the compaction interval.
    #[serde(default)]
    pub wal_flush_interval_secs: Option<u64>,
    /// When the database's compaction policy picks nothing but at least
    /// this many segments are live (minimum 2), compact them all into one.
    #[serde(default)]
    pub compact_min_segments: Option<usize>,
    /// Millisecond override of `compact_interval_secs`.
    #[serde(default)]
    pub compact_interval_ms: Option<u64>,
    /// Millisecond override of `gc_interval_secs`.
    #[serde(default)]
    pub gc_interval_ms: Option<u64>,
    /// Millisecond override of `verify_interval_secs`.
    #[serde(default)]
    pub verify_interval_ms: Option<u64>,
    /// Millisecond override of `wal_flush_interval_secs`.
    #[serde(default)]
    pub wal_flush_interval_ms: Option<u64>,
    /// The checks of the verify loop (default: chain, files, invariants;
    /// rebuild and oracle are expensive and opt-in).
    #[serde(default = "default_verify_checks")]
    pub verify_checks: Vec<VerifyCheck>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            compact_interval_secs: None,
            gc_interval_secs: None,
            verify_interval_secs: None,
            wal_flush_interval_secs: None,
            compact_min_segments: None,
            compact_interval_ms: None,
            gc_interval_ms: None,
            verify_interval_ms: None,
            wal_flush_interval_ms: None,
            verify_checks: default_verify_checks(),
        }
    }
}

fn interval(ms: Option<u64>, secs: Option<u64>) -> Option<std::time::Duration> {
    let d = match (ms, secs) {
        (Some(ms), _) => std::time::Duration::from_millis(ms),
        (None, Some(s)) => std::time::Duration::from_secs(s),
        (None, None) => return None,
    };
    (!d.is_zero()).then_some(d)
}

fn duration_ms(d: std::time::Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
}

impl MaintenanceConfig {
    /// Every loop enabled at the same `interval` (sub-second allowed).
    #[must_use]
    pub fn every(interval: std::time::Duration) -> Self {
        let ms = Some(duration_ms(interval));
        Self {
            compact_interval_ms: ms,
            gc_interval_ms: ms,
            verify_interval_ms: ms,
            wal_flush_interval_ms: ms,
            ..Self::default()
        }
    }

    /// The compaction loop's interval, when enabled.
    #[must_use]
    pub fn compact_interval(&self) -> Option<std::time::Duration> {
        interval(self.compact_interval_ms, self.compact_interval_secs)
    }

    /// The GC loop's interval, when enabled.
    #[must_use]
    pub fn gc_interval(&self) -> Option<std::time::Duration> {
        interval(self.gc_interval_ms, self.gc_interval_secs)
    }

    /// The verify loop's interval, when enabled.
    #[must_use]
    pub fn verify_interval(&self) -> Option<std::time::Duration> {
        interval(self.verify_interval_ms, self.verify_interval_secs)
    }

    /// The write-ahead log flush loop's interval, when enabled. Without one
    /// of its own the loop takes the compaction loop's: compaction rewrites
    /// segments only, so erased content in the log would otherwise stay.
    #[must_use]
    pub fn wal_flush_interval(&self) -> Option<std::time::Duration> {
        interval(self.wal_flush_interval_ms, self.wal_flush_interval_secs)
            .or_else(|| self.compact_interval())
    }

    /// Whether any loop is enabled.
    #[must_use]
    pub fn any_enabled(&self) -> bool {
        self.compact_interval().is_some()
            || self.gc_interval().is_some()
            || self.verify_interval().is_some()
            || self.wal_flush_interval().is_some()
    }
}

fn default_writer_id() -> String {
    format!("normad-{}", ulid::Ulid::new())
}

/// The whole server configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Listen address (default `127.0.0.1:8080`).
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// Roles held by this process (default: all four).
    #[serde(default = "default_roles")]
    pub roles: Vec<Role>,
    /// Database name → storage.
    #[serde(default)]
    pub databases: BTreeMap<String, DatabaseConfig>,
    /// Where `POST /v1/databases` creates new local databases when the
    /// request names no storage URL. Databases found here at start-up are
    /// served under their directory name. Without it, such databases are
    /// created in memory (development only).
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    /// The token verifier.
    #[serde(default)]
    pub auth: AuthConfig,
    /// Largest accepted request body, in bytes (default 256 MiB). The bodies
    /// the process holds at once take at most twice as much.
    #[serde(default = "default_max_body")]
    pub max_body_bytes: usize,
    /// The writer ID recorded in manifests by this process's committer.
    #[serde(default = "default_writer_id")]
    pub writer_id: String,
    /// The reader ID of this process's leases (spec 07 §3.1), suffixed with
    /// `-<db>` per database. Default: the writer ID.
    #[serde(default)]
    pub reader_id: Option<String>,
    /// How often reader leases are renewed, in seconds (default 60, the
    /// spec's maximum).
    #[serde(default = "default_lease_renew_secs")]
    pub lease_renew_secs: u64,
    /// Serve `GET /metrics` (Prometheus text format; default on).
    #[serde(default = "default_true")]
    pub metrics_enabled: bool,
    /// Requests running longer than this answer `503 unavailable`
    /// (default 60 s; 0 disables the limit).
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// Replaces the protocol timing of the delete fence
    /// ([`FenceTiming::protocol`]) for tests that need it in milliseconds.
    /// Never read from a configuration file, the environment or the
    /// command line: every node sharing a store must follow the protocol.
    #[doc(hidden)]
    #[serde(skip)]
    pub fence_timing_override: Option<FenceTiming>,
    /// Automatic background maintenance (default: disabled).
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    /// Ring capacity, in 256 `KiB` blocks, of the read cache shared by every
    /// database without cache settings of its own (default: the store's).
    #[serde(default)]
    pub cache_ring_blocks: Option<usize>,
    /// Small-file limit of the shared read cache (default: the store's).
    #[serde(default)]
    pub cache_small_file_limit: Option<u64>,
    /// Keep the shared read cache's ring blocks as files under this
    /// directory instead of in memory.
    #[serde(default)]
    pub ring_dir: Option<PathBuf>,
    /// Blocks (256 `KiB` each) of the shared read cache's RAM tier above a
    /// disk ring (`ring_dir`): blocks served without re-reading or
    /// re-hashing their files (default: the store's, 512 blocks).
    #[serde(default)]
    pub cache_ram_blocks: Option<usize>,
    /// Byte budget of the shared read cache's resident tier: hot whole
    /// files held contiguously, 0 to disable (default: the store's,
    /// 256 `MiB`).
    #[serde(default)]
    pub cache_resident_bytes: Option<u64>,
    /// Most database handles kept open at once (at least 1). Beyond it the
    /// least recently used idle handles are evicted and reopened on their
    /// next request. Default: no limit.
    #[serde(default)]
    pub max_open_databases: Option<usize>,
    /// Byte budget of the decoded-manifest cache shared by every database
    /// (default 256 MiB).
    #[serde(default)]
    pub shared_manifest_cache_bytes: Option<usize>,
    /// A storage root whose databases are opened on demand (default: none).
    #[serde(default)]
    pub db_root: Option<DbRootConfig>,
    /// Most committers kept running at once (at least 1); beyond it the
    /// least recently written idle committers are stopped while their
    /// handles stay open. Default: no limit.
    #[serde(default)]
    pub max_active_committers: Option<usize>,
    /// Stop a committer after this many seconds without a write, keeping
    /// its handle open for reads. Default: never.
    #[serde(default)]
    pub committer_idle_secs: Option<u64>,
    /// Evict an idle database handle after this many seconds without a
    /// request. Default: never.
    #[serde(default)]
    pub handle_idle_secs: Option<u64>,
    /// Delete a published reader lease after this many seconds without a
    /// read, keeping the handle open. Default: never.
    #[serde(default)]
    pub lease_idle_secs: Option<u64>,
    /// How long, in milliseconds, a read without `tx` may serve the newest
    /// head this process confirmed (by listing the manifest log or by
    /// committing) instead of listing again. Responses name the `tx` they
    /// served. Default 0: every such read lists the log.
    #[serde(default)]
    pub read_max_staleness_ms: u64,
    /// Whether each database whose engine holds an adopted commit adopts
    /// every new head this process learns of (from its own commits or a
    /// read's listing) in the background, on the maintenance permits, so
    /// the next read finds it ready. Evicted databases stop with their
    /// handle. Default true.
    #[serde(default = "default_true")]
    pub background_adoption: bool,
    /// How many commits' query state each database without its own
    /// `max_cached_commits` caches (default: the engine's).
    #[serde(default)]
    pub default_max_cached_commits: Option<usize>,
    /// How many background maintenance runs (maintenance passes, the
    /// final flush of a stopped committer, soft-threshold flushes) the
    /// process runs at once (default
    /// [`DEFAULT_MAINTENANCE_CONCURRENCY`]).
    #[serde(default)]
    pub maintenance_concurrency: Option<usize>,
    /// How the `db` metric label is filled (default `configured_only` with
    /// a `db_root`, else `all`).
    #[serde(default)]
    pub metrics_db_label_mode: Option<MetricsDbLabelMode>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            roles: default_roles(),
            databases: BTreeMap::new(),
            data_dir: None,
            auth: AuthConfig::default(),
            max_body_bytes: default_max_body(),
            writer_id: default_writer_id(),
            reader_id: None,
            lease_renew_secs: default_lease_renew_secs(),
            metrics_enabled: true,
            request_timeout_secs: default_request_timeout_secs(),
            fence_timing_override: None,
            maintenance: MaintenanceConfig::default(),
            cache_ring_blocks: None,
            cache_small_file_limit: None,
            ring_dir: None,
            cache_ram_blocks: None,
            cache_resident_bytes: None,
            max_open_databases: None,
            shared_manifest_cache_bytes: None,
            db_root: None,
            max_active_committers: None,
            committer_idle_secs: None,
            handle_idle_secs: None,
            lease_idle_secs: None,
            read_max_staleness_ms: 0,
            background_adoption: true,
            default_max_cached_commits: None,
            maintenance_concurrency: None,
            metrics_db_label_mode: None,
        }
    }
}

impl ServerConfig {
    /// The lease reader ID of database `db`.
    #[must_use]
    pub fn reader_id_for(&self, db: &str) -> String {
        format!(
            "{}-{db}",
            self.reader_id.as_deref().unwrap_or(&self.writer_id)
        )
    }

    /// The timing of the delete fence: the protocol's, unless a test
    /// overrides it.
    #[must_use]
    pub fn fence_timing(&self) -> FenceTiming {
        self.fence_timing_override
            .unwrap_or_else(FenceTiming::protocol)
    }

    /// How long a request may run: `request_timeout_secs`, plus the fixed
    /// fence wait for a database `DELETE`; `None` without a limit.
    #[must_use]
    pub fn request_timeout(&self, deletes_database: bool) -> Option<Duration> {
        let base = (self.request_timeout_secs > 0)
            .then(|| Duration::from_secs(self.request_timeout_secs))?;
        Some(if deletes_database {
            base.saturating_add(self.fence_timing().horizon())
        } else {
            base
        })
    }

    /// The roles as a set.
    #[must_use]
    pub fn role_set(&self) -> BTreeSet<Role> {
        self.roles.iter().copied().collect()
    }

    /// The settings of the read cache shared by every database without
    /// cache settings of its own.
    #[must_use]
    pub fn shared_cache_config(&self) -> CacheConfig {
        let mut cache = CacheConfig::default();
        if let Some(n) = self.cache_ring_blocks {
            cache.ring_blocks = n;
        }
        if let Some(n) = self.cache_small_file_limit {
            cache.small_file_limit = n;
        }
        cache.ring_dir.clone_from(&self.ring_dir);
        if let Some(n) = self.cache_ram_blocks {
            cache.ram_blocks = n;
        }
        if let Some(n) = self.cache_resident_bytes {
            cache.resident_bytes = n;
        }
        cache
    }

    /// The byte budget of the manifest cache shared by every database.
    #[must_use]
    pub fn manifest_cache_budget(&self) -> usize {
        self.shared_manifest_cache_bytes
            .unwrap_or(DEFAULT_MANIFEST_CACHE_BYTES)
    }

    /// The storage URL of database `name` under `db_root`; `None` without a
    /// `db_root` or for an invalid name.
    #[must_use]
    pub fn db_root_storage_url(&self, name: &str) -> Option<String> {
        let root = self.db_root.as_ref()?;
        validate_db_name(name).ok()?;
        Some(root.storage_url_for(name))
    }

    /// The effective metrics label mode: the configured one, else
    /// `configured_only` with a `db_root` and `all` without.
    #[must_use]
    pub fn effective_metrics_db_label_mode(&self) -> MetricsDbLabelMode {
        self.metrics_db_label_mode.unwrap_or_else(|| {
            if self.db_root.is_some() {
                MetricsDbLabelMode::ConfiguredOnly
            } else {
                MetricsDbLabelMode::All
            }
        })
    }

    /// How many background maintenance runs the process runs at once (at
    /// least 1).
    #[must_use]
    pub fn effective_maintenance_concurrency(&self) -> usize {
        self.maintenance_concurrency
            .unwrap_or(DEFAULT_MAINTENANCE_CONCURRENCY)
            .max(1)
    }
}
