//! Server configuration (spec 08 §2, §3): listen address, roles, databases
//! and the token verifier. Loadable from a TOML file and overridable from
//! the command line.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use normadb_maint::VerifyCheck;
use normadb_store::{CacheConfig, DEFAULT_MANIFEST_CACHE_BYTES};
use normadb_types::Permission;
use serde::{Deserialize, Serialize};

/// A role a `normad` process may hold (spec 08 §2).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Serves read endpoints.
    Query,
    /// Builds staged batches into segments.
    Builder,
    /// Serves write and admin endpoints; the single writer of a database.
    Committer,
    /// Runs compaction, garbage collection and erasure pipelines.
    Maintainer,
}

impl Role {
    /// Every role, the default of a single-process deployment.
    pub const ALL: [Self; 4] = [
        Self::Query,
        Self::Builder,
        Self::Committer,
        Self::Maintainer,
    ];

    /// The wire name of the role.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Builder => "builder",
            Self::Committer => "committer",
            Self::Maintainer => "maintainer",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Role {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let wanted = s.trim();
        Self::ALL
            .into_iter()
            .find(|r| r.as_str() == wanted)
            .ok_or_else(|| {
                format!("unknown role {s:?} (expected query, builder, committer or maintainer)")
            })
    }
}

/// Parses a comma-separated role list such as `query,committer`.
///
/// # Errors
///
/// Returns a message naming the first unknown role, or an error if the list
/// is empty.
pub fn parse_roles(s: &str) -> Result<Vec<Role>, String> {
    let roles: Vec<Role> = s
        .split(',')
        .filter(|p| !p.trim().is_empty())
        .map(Role::from_str)
        .collect::<Result<_, _>>()?;
    if roles.is_empty() {
        return Err("the role list is empty".to_owned());
    }
    Ok(roles)
}

/// Masks the parts of a storage URL that may carry credentials: the
/// userinfo (`user:password@`) and the query string (presigned tokens).
/// Used by every `Debug` impl and log line that shows a storage URL
/// (`obs-no-sensitive-data`).
#[must_use]
pub fn redact_url(url: &str) -> Cow<'_, str> {
    let (base, has_query) = match url.split_once('?') {
        Some((base, _)) => (base, true),
        None => (url, false),
    };
    let after_scheme = base.find("://").map_or(0, |i| i + 3);
    let authority_end = base[after_scheme..]
        .find('/')
        .map_or(base.len(), |i| after_scheme + i);
    let userinfo_end = base[after_scheme..authority_end]
        .rfind('@')
        .map(|i| after_scheme + i);
    if userinfo_end.is_none() && !has_query {
        return Cow::Borrowed(url);
    }
    let mut out = String::with_capacity(url.len());
    match userinfo_end {
        Some(at) => {
            out.push_str(&base[..after_scheme]);
            out.push_str("***");
            out.push_str(&base[at..]);
        }
        None => out.push_str(base),
    }
    if has_query {
        out.push_str("?***");
    }
    Cow::Owned(out)
}

/// Placeholder printed instead of a secret.
const REDACTED: &str = "<redacted>";

/// `Some(<redacted>)` / `None`, for optional secrets in `Debug` output.
fn redact_opt<T>(v: Option<&T>) -> Option<&'static str> {
    v.map(|_| REDACTED)
}

/// One database served by this process.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// The storage URL: `file:///…`, `memory:///…`, `s3://bucket/prefix`.
    pub storage: String,
    /// Read-cache ring capacity in 1 `MiB` blocks (default: the store's).
    #[serde(default)]
    pub cache_ring_blocks: Option<usize>,
    /// Files at or below this size are verified whole on a cold miss.
    #[serde(default)]
    pub cache_small_file_limit: Option<u64>,
    /// Keep read-cache ring blocks as files under this directory (local `NVMe`
    /// recommended) instead of in memory.
    #[serde(default)]
    pub ring_dir: Option<PathBuf>,
    /// How many commits' query state the engine keeps cached (default: the
    /// engine's).
    #[serde(default)]
    pub max_cached_commits: Option<usize>,
}

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("storage", &redact_url(&self.storage))
            .field("cache_ring_blocks", &self.cache_ring_blocks)
            .field("cache_small_file_limit", &self.cache_small_file_limit)
            .field("ring_dir", &self.ring_dir)
            .field("max_cached_commits", &self.max_cached_commits)
            .finish()
    }
}

impl DatabaseConfig {
    /// A database at `storage` with default cache sizes.
    #[must_use]
    pub fn new(storage: impl Into<String>) -> Self {
        Self {
            storage: storage.into(),
            cache_ring_blocks: None,
            cache_small_file_limit: None,
            ring_dir: None,
            max_cached_commits: None,
        }
    }

    /// The settings of this database's own read cache when it sets any
    /// cache field; `None` when it uses the server's shared cache.
    #[must_use]
    pub fn dedicated_cache_config(&self) -> Option<CacheConfig> {
        if self.cache_ring_blocks.is_none()
            && self.cache_small_file_limit.is_none()
            && self.ring_dir.is_none()
        {
            return None;
        }
        let mut cache = CacheConfig::default();
        if let Some(n) = self.cache_ring_blocks {
            cache.ring_blocks = n;
        }
        if let Some(n) = self.cache_small_file_limit {
            cache.small_file_limit = n;
        }
        cache.ring_dir.clone_from(&self.ring_dir);
        Some(cache)
    }
}

/// One entry of a static token file. Its `Debug` output never shows the
/// token.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticTokenEntry {
    /// The bearer token.
    pub token: String,
    /// A stable string identifying the caller.
    pub principal: String,
    /// One of the pack's principal classes.
    #[serde(default = "default_principal_class")]
    pub principal_class: String,
    /// ACL labels; `public` is always added.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Databases the caller may use; `"*"` means every database.
    #[serde(default)]
    pub databases: Vec<String>,
    /// Permissions granted.
    #[serde(default)]
    pub permissions: Vec<Permission>,
    /// Per-database scoped grants, in addition to the flat `databases`,
    /// `permissions` and `labels`.
    #[serde(default)]
    pub grants: Vec<StaticGrantEntry>,
}

/// One per-database scoped grant of a static token (spec 08 §3): the
/// permissions, and optionally the ACL labels, held on every database
/// matching `pattern` (an exact name, a `prefix*` or `*`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticGrantEntry {
    /// The database pattern.
    pub pattern: String,
    /// Permissions held on matching databases.
    #[serde(default)]
    pub permissions: Vec<Permission>,
    /// ACL labels held on matching databases; `None` falls back to the
    /// token's flat `labels`.
    #[serde(default)]
    pub labels: Option<Vec<String>>,
}

impl fmt::Debug for StaticTokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticTokenEntry")
            .field("token", &REDACTED)
            .field("principal", &self.principal)
            .field("principal_class", &self.principal_class)
            .field("labels", &self.labels)
            .field("databases", &self.databases)
            .field("permissions", &self.permissions)
            .field("grants", &self.grants)
            .finish()
    }
}

/// A static token file: `[[tokens]]` entries (TOML) or `{"tokens": [...]}`
/// (JSON).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticTokenFile {
    /// The tokens.
    #[serde(default)]
    pub tokens: Vec<StaticTokenEntry>,
}

impl StaticTokenFile {
    /// Loads a token file; `.json` files are parsed as JSON, everything else
    /// as TOML.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read token file {}: {e}", path.display()))?;
        if path.extension().is_some_and(|e| e == "json") {
            serde_json::from_str(&text)
                .map_err(|e| anyhow::anyhow!("bad token file {}: {e}", path.display()))
        } else {
            toml::from_str(&text)
                .map_err(|e| anyhow::anyhow!("bad token file {}: {e}", path.display()))
        }
    }
}

fn default_principal_class() -> String {
    "human".to_owned()
}

fn default_principal_claim() -> String {
    "sub".to_owned()
}

fn default_principal_class_claim() -> String {
    "principal_class".to_owned()
}

fn default_labels_claim() -> String {
    "labels".to_owned()
}

fn default_databases_claim() -> String {
    "databases".to_owned()
}

fn default_permissions_claim() -> String {
    "permissions".to_owned()
}

fn default_leeway() -> u64 {
    60
}

/// OIDC verification settings. Keys are loaded from local configuration:
/// `normad` makes no outbound network calls except to the object store
/// (spec 08 §2). Its `Debug` output never shows inline key material.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    /// Expected `iss` claim.
    pub issuer: String,
    /// Accepted `aud` values (at least one must match).
    pub audience: Vec<String>,
    /// A JWKS document (inline JSON).
    #[serde(default)]
    pub jwks_json: Option<String>,
    /// A JWKS document on disk.
    #[serde(default)]
    pub jwks_file: Option<PathBuf>,
    /// An HS256 shared secret.
    #[serde(default)]
    pub hs256_secret: Option<String>,
    /// An RSA public key (PEM, inline) for RS256/RS384/RS512/PS*.
    #[serde(default)]
    pub rsa_pem: Option<String>,
    /// An RSA public key (PEM) on disk.
    #[serde(default)]
    pub rsa_pem_file: Option<PathBuf>,
    /// An EC public key (PEM, inline) for ES256/ES384.
    #[serde(default)]
    pub ec_pem: Option<String>,
    /// An EC public key (PEM) on disk.
    #[serde(default)]
    pub ec_pem_file: Option<PathBuf>,
    /// Claim holding the principal.
    #[serde(default = "default_principal_claim")]
    pub principal_claim: String,
    /// Claim holding the principal class.
    #[serde(default = "default_principal_class_claim")]
    pub principal_class_claim: String,
    /// Principal class when the claim is absent.
    #[serde(default = "default_principal_class")]
    pub default_principal_class: String,
    /// Claim holding the ACL labels (array or space-separated string).
    #[serde(default = "default_labels_claim")]
    pub labels_claim: String,
    /// Claim holding the databases (array or space-separated string).
    #[serde(default = "default_databases_claim")]
    pub databases_claim: String,
    /// Claim holding the permissions (array or space-separated string).
    #[serde(default = "default_permissions_claim")]
    pub permissions_claim: String,
    /// Clock-skew leeway for `exp` / `nbf`, in seconds.
    #[serde(default = "default_leeway")]
    pub leeway_secs: u64,
    /// Claim holding per-database scoped grants: an array of
    /// `{"pattern" | "db", "permissions", "labels"?}` objects or a map from
    /// pattern to permissions. Unset: no scoped grants.
    #[serde(default)]
    pub grants_claim: Option<String>,
    /// Key ID of the `hs256_secret` key.
    #[serde(default)]
    pub hs256_kid: Option<String>,
    /// Key ID of the `rsa_pem` / `rsa_pem_file` key.
    #[serde(default)]
    pub rsa_pem_kid: Option<String>,
    /// Key ID of the `ec_pem` / `ec_pem_file` key.
    #[serde(default)]
    pub ec_pem_kid: Option<String>,
    /// The grant ceiling of each key, by key ID: a list of entries.
    #[serde(default)]
    pub key_ceilings: BTreeMap<String, Vec<CeilingEntry>>,
    /// The grant ceiling of every key without an entry in `key_ceilings`.
    /// Unset: such a key may grant anything.
    #[serde(default)]
    pub default_ceiling: Option<Vec<CeilingEntry>>,
}

/// One entry of an OIDC signing key's grant ceiling (spec 08 §3). Each
/// grant of a token, and its flat claims taken as one more grant, must fit
/// within a single entry of the ceiling of the key that signed it, or the
/// token is rejected. Empty lists admit nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CeilingEntry {
    /// Database patterns (`*`, a name, or a name prefix followed by `*`)
    /// the grant's databases must lie within.
    #[serde(default)]
    pub databases: Vec<String>,
    /// The permissions the grant may hold.
    #[serde(default)]
    pub permissions: Vec<Permission>,
    /// Every label of the grant other than `public` must start with one of
    /// these: `""` (every label) or a string starting `namespace:`.
    #[serde(default)]
    pub label_prefixes: Vec<String>,
    /// The principal classes the token may claim.
    #[serde(default)]
    pub principal_classes: Vec<String>,
}

impl fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcConfig")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("jwks_json", &redact_opt(self.jwks_json.as_ref()))
            .field("jwks_file", &self.jwks_file)
            .field("hs256_secret", &redact_opt(self.hs256_secret.as_ref()))
            .field("rsa_pem", &redact_opt(self.rsa_pem.as_ref()))
            .field("rsa_pem_file", &self.rsa_pem_file)
            .field("ec_pem", &redact_opt(self.ec_pem.as_ref()))
            .field("ec_pem_file", &self.ec_pem_file)
            .field("principal_claim", &self.principal_claim)
            .field("principal_class_claim", &self.principal_class_claim)
            .field("default_principal_class", &self.default_principal_class)
            .field("labels_claim", &self.labels_claim)
            .field("databases_claim", &self.databases_claim)
            .field("permissions_claim", &self.permissions_claim)
            .field("leeway_secs", &self.leeway_secs)
            .field("grants_claim", &self.grants_claim)
            .field("hs256_kid", &self.hs256_kid)
            .field("rsa_pem_kid", &self.rsa_pem_kid)
            .field("ec_pem_kid", &self.ec_pem_kid)
            .field("key_ceilings", &self.key_ceilings)
            .field("default_ceiling", &self.default_ceiling)
            .finish()
    }
}

impl OidcConfig {
    /// An HS256 configuration with default claim names.
    #[must_use]
    pub fn hs256(
        issuer: impl Into<String>,
        audience: impl Into<String>,
        secret: impl Into<String>,
    ) -> Self {
        Self {
            issuer: issuer.into(),
            audience: vec![audience.into()],
            jwks_json: None,
            jwks_file: None,
            hs256_secret: Some(secret.into()),
            rsa_pem: None,
            rsa_pem_file: None,
            ec_pem: None,
            ec_pem_file: None,
            principal_claim: default_principal_claim(),
            principal_class_claim: default_principal_class_claim(),
            default_principal_class: default_principal_class(),
            labels_claim: default_labels_claim(),
            databases_claim: default_databases_claim(),
            permissions_claim: default_permissions_claim(),
            leeway_secs: default_leeway(),
            grants_claim: None,
            hs256_kid: None,
            rsa_pem_kid: None,
            ec_pem_kid: None,
            key_ceilings: BTreeMap::new(),
            default_ceiling: None,
        }
    }
}

/// The token verifier (spec 08 §3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthConfig {
    /// A file (or inline list) mapping tokens to identities.
    Static {
        /// Inline tokens.
        #[serde(default)]
        tokens: Vec<StaticTokenEntry>,
        /// A token file (TOML or JSON), merged with `tokens`.
        #[serde(default)]
        tokens_file: Option<PathBuf>,
    },
    /// JWTs verified against locally configured issuer keys.
    Oidc(Box<OidcConfig>),
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self::Static {
            tokens: Vec::new(),
            tokens_file: None,
        }
    }
}

fn default_negative_cache_secs() -> u64 {
    5
}

/// A storage root under which databases are opened on demand, created and
/// deleted by name (spec 08 §2.5): database `name` lives at
/// `<storage>/<name>`. Its `Debug` output never shows URL credentials.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbRootConfig {
    /// The root storage URL: `file:///…`, `s3://bucket/prefix` or an S3
    /// endpoint URL. In-memory roots are refused.
    pub storage: String,
    /// Open an existing database under the root on its first authorized
    /// request (default on).
    #[serde(default = "default_true")]
    pub auto_open: bool,
    /// Let `POST /v1/databases` create databases under the root (default
    /// on).
    #[serde(default = "default_true")]
    pub allow_create: bool,
    /// Let `DELETE /v1/databases/{db}` delete a database's data (default
    /// off).
    #[serde(default)]
    pub allow_delete: bool,
    /// How long a probe that found no database is remembered, in seconds
    /// (default 5; 0 disables the negative cache).
    #[serde(default = "default_negative_cache_secs")]
    pub negative_cache_secs: u64,
}

impl fmt::Debug for DbRootConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbRootConfig")
            .field("storage", &redact_url(&self.storage))
            .field("auto_open", &self.auto_open)
            .field("allow_create", &self.allow_create)
            .field("allow_delete", &self.allow_delete)
            .field("negative_cache_secs", &self.negative_cache_secs)
            .finish()
    }
}

impl DbRootConfig {
    /// A root at `storage` with the default settings.
    #[must_use]
    pub fn new(storage: impl Into<String>) -> Self {
        Self {
            storage: storage.into(),
            auto_open: true,
            allow_create: true,
            allow_delete: false,
            negative_cache_secs: default_negative_cache_secs(),
        }
    }

    /// Checks the root URL: a `file`, `s3`, `s3a`, `http` or `https` URL
    /// naming a directory or bucket.
    ///
    /// # Errors
    ///
    /// Returns a message (with the URL redacted) for a malformed URL, an
    /// in-memory or unsupported scheme, or a URL naming no location.
    pub fn validate(&self) -> Result<(), String> {
        let base = self
            .storage
            .split_once('?')
            .map_or(self.storage.as_str(), |(b, _)| b);
        let Some((scheme, rest)) = base.split_once("://") else {
            return Err(format!(
                "db_root storage {:?} is not a URL",
                redact_url(&self.storage)
            ));
        };
        let scheme = scheme.to_ascii_lowercase();
        if !matches!(scheme.as_str(), "file" | "s3" | "s3a" | "http" | "https") {
            return Err(format!(
                "db_root storage {:?} has unsupported scheme {scheme:?} (expected file, s3, s3a, http or https)",
                redact_url(&self.storage)
            ));
        }
        if rest.trim_matches('/').is_empty() {
            return Err(format!(
                "db_root storage {:?} names no directory or bucket",
                redact_url(&self.storage)
            ));
        }
        Ok(())
    }

    /// The storage URL of database `name` under the root (the name is not
    /// checked; see [`ServerConfig::db_root_storage_url`]).
    #[must_use]
    pub fn storage_url_for(&self, name: &str) -> String {
        let (base, query) = match self.storage.split_once('?') {
            Some((b, q)) => (b, Some(q)),
            None => (self.storage.as_str(), None),
        };
        let base = base.trim_end_matches('/');
        let mut url = String::with_capacity(self.storage.len() + name.len() + 1);
        url.push_str(base);
        url.push('/');
        url.push_str(name);
        if let Some(q) = query {
            url.push('?');
            url.push_str(q);
        }
        url
    }
}

/// How the `db` label of per-database metrics is filled (spec 08 §2.1).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricsDbLabelMode {
    /// Every database under its own name.
    #[default]
    All,
    /// Configured databases under their own name, databases opened from
    /// `db_root` under `__dynamic__`.
    ConfiguredOnly,
    /// Every database under `__all__`.
    Aggregate,
}

fn default_listen() -> SocketAddr {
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

fn default_true() -> bool {
    true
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

    /// The write-ahead log flush loop's interval, when enabled.
    #[must_use]
    pub fn wal_flush_interval(&self) -> Option<std::time::Duration> {
        interval(self.wal_flush_interval_ms, self.wal_flush_interval_secs)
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
    /// Largest accepted request body, in bytes (default 256 MiB).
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
    /// Automatic background maintenance (default: disabled).
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    /// Ring capacity, in 1 `MiB` blocks, of the read cache shared by every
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
    /// How many commits' query state each database without its own
    /// `max_cached_commits` caches (default: the engine's).
    #[serde(default)]
    pub default_max_cached_commits: Option<usize>,
    /// How many dirty databases background maintenance processes at once
    /// (default 4).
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
            maintenance: MaintenanceConfig::default(),
            cache_ring_blocks: None,
            cache_small_file_limit: None,
            ring_dir: None,
            max_open_databases: None,
            shared_manifest_cache_bytes: None,
            db_root: None,
            max_active_committers: None,
            committer_idle_secs: None,
            handle_idle_secs: None,
            lease_idle_secs: None,
            default_max_cached_commits: None,
            maintenance_concurrency: None,
            metrics_db_label_mode: None,
        }
    }
}

impl ServerConfig {
    /// Parses a TOML configuration.
    ///
    /// # Errors
    ///
    /// Fails on a TOML syntax error or an unknown field.
    pub fn from_toml(text: &str) -> anyhow::Result<Self> {
        toml::from_str(text).map_err(|e| anyhow::anyhow!("bad configuration: {e}"))
    }

    /// Loads a TOML configuration file.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read or parsed.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", path.display()))?;
        Self::from_toml(&text)
    }

    /// The lease reader ID of database `db`.
    #[must_use]
    pub fn reader_id_for(&self, db: &str) -> String {
        format!(
            "{}-{db}",
            self.reader_id.as_deref().unwrap_or(&self.writer_id)
        )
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

    /// How many dirty databases background maintenance processes at once
    /// (at least 1).
    #[must_use]
    pub fn effective_maintenance_concurrency(&self) -> usize {
        self.maintenance_concurrency.unwrap_or(4).max(1)
    }

    /// Checks the settings that cannot be checked while parsing.
    ///
    /// # Errors
    ///
    /// Returns a message for an invalid `db_root`.
    pub fn validate(&self) -> Result<(), String> {
        match &self.db_root {
            Some(root) => root.validate(),
            None => Ok(()),
        }
    }
}

/// Validates a database name: 1 to 64 characters of `[A-Za-z0-9_-]`.
///
/// # Errors
///
/// Returns a message describing the problem.
pub fn validate_db_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("database name {name:?} must be 1 to 64 characters"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!(
            "database name {name:?} may contain only letters, digits, '_' and '-'"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_config() {
        let c = ServerConfig::from_toml(
            r#"
            listen = "0.0.0.0:9000"
            roles = ["query"]
            data_dir = "/tmp/x"
            [databases.law]
            storage = "memory:///law"
            cache_ring_blocks = 64
            ring_dir = "/tmp/ring"
            max_cached_commits = 4
            [auth]
            mode = "static"
            [[auth.tokens]]
            token = "t"
            principal = "alice"
            databases = ["*"]
            permissions = ["read", "admin"]
            "#,
        )
        .unwrap();
        assert_eq!(c.roles, vec![Role::Query]);
        assert_eq!(c.databases["law"].cache_ring_blocks, Some(64));
        assert_eq!(
            c.databases["law"].ring_dir.as_deref(),
            Some(Path::new("/tmp/ring"))
        );
        assert_eq!(c.databases["law"].max_cached_commits, Some(4));
        assert_eq!(c.lease_renew_secs, 60);
        assert!(c.metrics_enabled);
        assert_eq!(c.request_timeout_secs, 60);
        assert_eq!(c.max_open_databases, None);
        assert!(!c.maintenance.any_enabled());
        match &c.auth {
            AuthConfig::Static { tokens, .. } => {
                assert_eq!(tokens[0].principal_class, "human");
                assert_eq!(tokens[0].permissions.len(), 2);
            }
            AuthConfig::Oidc(_) => panic!("static expected"),
        }
        assert!(ServerConfig::from_toml("bogus = 1").is_err());
        let d = ServerConfig::from_toml("").unwrap();
        assert_eq!(d.roles.len(), 4);
        assert_eq!(d.listen, default_listen());
    }

    #[test]
    fn shared_and_dedicated_cache_configs() {
        let c = ServerConfig::from_toml(
            r#"
            cache_ring_blocks = 256
            cache_small_file_limit = 1024
            ring_dir = "/tmp/shared-ring"
            [databases.law]
            storage = "memory:///law"
            [databases.tax]
            storage = "memory:///tax"
            cache_ring_blocks = 8
            "#,
        )
        .unwrap();
        let shared = c.shared_cache_config();
        assert_eq!(shared.ring_blocks, 256);
        assert_eq!(shared.small_file_limit, 1024);
        assert_eq!(
            shared.ring_dir.as_deref(),
            Some(Path::new("/tmp/shared-ring"))
        );
        assert_eq!(c.databases["law"].dedicated_cache_config(), None);
        let tax = c.databases["tax"].dedicated_cache_config().unwrap();
        assert_eq!(tax.ring_blocks, 8);
        assert_eq!(
            tax.small_file_limit,
            CacheConfig::default().small_file_limit
        );
        assert_eq!(tax.ring_dir, None);
        assert_eq!(
            ServerConfig::default().shared_cache_config(),
            CacheConfig::default()
        );
    }

    #[test]
    fn maintenance_config() {
        let c = ServerConfig::from_toml(
            r#"
            metrics_enabled = false
            request_timeout_secs = 0
            max_open_databases = 3
            [maintenance]
            compact_interval_secs = 300
            gc_interval_secs = 0
            verify_interval_ms = 250
            compact_min_segments = 4
            verify_checks = ["chain"]
            "#,
        )
        .unwrap();
        assert!(!c.metrics_enabled);
        assert_eq!(c.request_timeout_secs, 0);
        assert_eq!(c.max_open_databases, Some(3));
        let m = &c.maintenance;
        assert_eq!(
            m.compact_interval(),
            Some(std::time::Duration::from_secs(300))
        );
        assert_eq!(m.gc_interval(), None, "0 disables");
        assert_eq!(
            m.verify_interval(),
            Some(std::time::Duration::from_millis(250))
        );
        assert_eq!(m.verify_checks, vec![VerifyCheck::Chain]);
        assert!(m.any_enabled());
        let e = MaintenanceConfig::every(std::time::Duration::from_millis(20));
        assert_eq!(e.gc_interval(), Some(std::time::Duration::from_millis(20)));
        assert!(!MaintenanceConfig::default().any_enabled());
        assert!(ServerConfig::from_toml("[maintenance]\nbogus = 1").is_err());
    }

    #[test]
    fn redacts_storage_urls() {
        assert_eq!(redact_url("s3://bucket/prefix"), "s3://bucket/prefix");
        assert_eq!(redact_url("file:///data/law"), "file:///data/law");
        assert_eq!(
            redact_url("https://AKIA:s3cr3t@minio:9000/bucket"),
            "https://***@minio:9000/bucket"
        );
        assert_eq!(
            redact_url("https://host/bucket?X-Amz-Signature=abc"),
            "https://host/bucket?***"
        );
        assert_eq!(redact_url("s3://k:v@b"), "s3://***@b");
    }

    /// `obs-no-sensitive-data`: no `Debug` output of the configuration
    /// shows a bearer token, an HMAC secret, inline key material or storage
    /// credentials.
    #[test]
    fn debug_never_prints_secrets() {
        let mut c = ServerConfig::from_toml(
            r#"
            [databases.law]
            storage = "https://AKIAEXAMPLE:storage-secret-1@minio:9000/law?sig=presigned-2"
            [auth]
            mode = "static"
            [[auth.tokens]]
            token = "bearer-secret-3"
            principal = "alice"
            "#,
        )
        .unwrap();
        let dbg = format!("{c:?} {c:#?}");
        for secret in [
            "AKIAEXAMPLE",
            "storage-secret-1",
            "presigned-2",
            "bearer-secret-3",
        ] {
            assert!(!dbg.contains(secret), "{secret} leaked in {dbg}");
        }
        assert!(dbg.contains("alice") && dbg.contains("minio"));
        let mut oidc = OidcConfig::hs256("https://idp", "normad", "hmac-secret-4");
        oidc.jwks_json = Some(r#"{"keys":[{"kty":"oct","k":"jwk-secret-5"}]}"#.to_owned());
        oidc.rsa_pem = Some("pem-6".to_owned());
        oidc.ec_pem = Some("pem-7".to_owned());
        c.auth = AuthConfig::Oidc(Box::new(oidc));
        let dbg = format!("{c:?} {c:#?}");
        for secret in ["hmac-secret-4", "jwk-secret-5", "pem-6", "pem-7"] {
            assert!(!dbg.contains(secret), "{secret} leaked in {dbg}");
        }
        assert!(dbg.contains("https://idp"));
    }

    #[test]
    fn oidc_and_roles() {
        let c = ServerConfig::from_toml(
            r#"
            [auth]
            mode = "oidc"
            issuer = "https://idp"
            audience = ["normad"]
            hs256_secret = "s"
            "#,
        )
        .unwrap();
        assert!(matches!(c.auth, AuthConfig::Oidc(ref o) if o.principal_claim == "sub"));
        assert_eq!(
            parse_roles("query, committer").unwrap(),
            vec![Role::Query, Role::Committer]
        );
        assert!(parse_roles("nope").is_err());
        assert!(validate_db_name("ny-law_1").is_ok());
        assert!(validate_db_name("a/b").is_err());
        assert!(validate_db_name("").is_err());
    }

    #[test]
    fn oidc_key_ceilings_from_toml() {
        let c = ServerConfig::from_toml(
            r#"
            [auth]
            mode = "oidc"
            issuer = "https://idp"
            audience = ["normad"]
            hs256_secret = "s"
            hs256_kid = "tenant-acme"
            [[auth.key_ceilings.tenant-acme]]
            databases = ["public-law"]
            permissions = ["read"]
            principal_classes = ["automation"]
            [[auth.key_ceilings.tenant-acme]]
            databases = ["tenant-acme-*"]
            permissions = ["read", "write"]
            label_prefixes = ["group:acme:"]
            principal_classes = ["automation"]
            "#,
        )
        .unwrap();
        let AuthConfig::Oidc(o) = c.auth else {
            panic!("oidc expected")
        };
        assert_eq!(o.hs256_kid.as_deref(), Some("tenant-acme"));
        assert_eq!(
            o.key_ceilings["tenant-acme"],
            vec![
                CeilingEntry {
                    databases: vec!["public-law".to_owned()],
                    permissions: vec![Permission::Read],
                    label_prefixes: Vec::new(),
                    principal_classes: vec!["automation".to_owned()],
                },
                CeilingEntry {
                    databases: vec!["tenant-acme-*".to_owned()],
                    permissions: vec![Permission::Read, Permission::Write],
                    label_prefixes: vec!["group:acme:".to_owned()],
                    principal_classes: vec!["automation".to_owned()],
                },
            ]
        );
        assert_eq!(o.default_ceiling, None);
        let oidc = |ceiling: &str| {
            ServerConfig::from_toml(&format!(
                "[auth]\nmode = \"oidc\"\nissuer = \"i\"\naudience = [\"a\"]\nhs256_secret = \"s\"\n{ceiling}"
            ))
        };
        let AuthConfig::Oidc(o) = oidc("default_ceiling = []").unwrap().auth else {
            panic!("oidc expected")
        };
        assert_eq!(o.default_ceiling, Some(Vec::new()));
        assert!(oidc("[[auth.default_ceiling]]\nprefixes = [\"x\"]").is_err());
    }

    #[test]
    fn db_root_and_pool_settings() {
        let c = ServerConfig::from_toml(
            r#"
            max_active_committers = 8
            committer_idle_secs = 300
            handle_idle_secs = 900
            lease_idle_secs = 180
            default_max_cached_commits = 4
            maintenance_concurrency = 2
            [db_root]
            storage = "s3://bucket/tenants/"
            allow_delete = true
            "#,
        )
        .unwrap();
        let root = c.db_root.as_ref().unwrap();
        assert!(root.auto_open && root.allow_create && root.allow_delete);
        assert_eq!(root.negative_cache_secs, 5);
        assert_eq!(c.max_active_committers, Some(8));
        assert_eq!(c.committer_idle_secs, Some(300));
        assert_eq!(c.handle_idle_secs, Some(900));
        assert_eq!(c.lease_idle_secs, Some(180));
        assert_eq!(c.default_max_cached_commits, Some(4));
        assert_eq!(c.effective_maintenance_concurrency(), 2);
        assert_eq!(
            c.effective_metrics_db_label_mode(),
            MetricsDbLabelMode::ConfiguredOnly
        );
        assert!(c.validate().is_ok());
        assert_eq!(
            c.db_root_storage_url("acme").as_deref(),
            Some("s3://bucket/tenants/acme")
        );
        assert_eq!(c.db_root_storage_url("a/b"), None);
        assert_eq!(ServerConfig::default().db_root_storage_url("acme"), None);
        assert_eq!(
            ServerConfig::default().effective_metrics_db_label_mode(),
            MetricsDbLabelMode::All
        );
        assert_eq!(
            ServerConfig::default().effective_maintenance_concurrency(),
            4
        );
        let aggregate = ServerConfig::from_toml("metrics_db_label_mode = \"aggregate\"").unwrap();
        assert_eq!(
            aggregate.effective_metrics_db_label_mode(),
            MetricsDbLabelMode::Aggregate
        );
        assert!(ServerConfig::from_toml("[db_root]\nstorage = \"x\"\nbogus = 1").is_err());
    }

    #[test]
    fn db_root_urls_are_checked_and_joined() {
        assert!(DbRootConfig::new("file:///var/lib/normad")
            .validate()
            .is_ok());
        assert!(DbRootConfig::new("s3://bucket").validate().is_ok());
        assert!(DbRootConfig::new("memory:///x").validate().is_err());
        assert!(DbRootConfig::new("not a url").validate().is_err());
        assert!(DbRootConfig::new("file:///").validate().is_err());
        assert!(DbRootConfig::new("ftp://host/x").validate().is_err());
        assert_eq!(
            DbRootConfig::new("file:///data/tenants").storage_url_for("t1"),
            "file:///data/tenants/t1"
        );
        assert_eq!(
            DbRootConfig::new("https://k:s@host/bucket/?sig=abc").storage_url_for("t1"),
            "https://k:s@host/bucket/t1?sig=abc"
        );
        let secret = DbRootConfig::new("https://AKIAROOT:root-secret@host/b?sig=presigned-root");
        let dbg = format!("{secret:?}");
        for leaked in ["AKIAROOT", "root-secret", "presigned-root"] {
            assert!(!dbg.contains(leaked), "{leaked} leaked in {dbg}");
        }
        let err = DbRootConfig::new("memory://AKIAROOT:root-secret@x")
            .validate()
            .unwrap_err();
        assert!(!err.contains("root-secret"), "{err}");
    }

    #[test]
    fn static_grants_parse() {
        let c = ServerConfig::from_toml(
            r#"
            [auth]
            mode = "static"
            [[auth.tokens]]
            token = "t"
            principal = "acme"
            databases = ["public-law"]
            permissions = ["read"]
            [[auth.tokens.grants]]
            pattern = "tenant-acme-*"
            permissions = ["read", "write", "erase"]
            labels = ["group:acme"]
            "#,
        )
        .unwrap();
        match &c.auth {
            AuthConfig::Static { tokens, .. } => {
                assert_eq!(tokens[0].grants.len(), 1);
                assert_eq!(tokens[0].grants[0].pattern, "tenant-acme-*");
                assert_eq!(tokens[0].grants[0].permissions.len(), 3);
            }
            AuthConfig::Oidc(_) => panic!("static expected"),
        }
    }
}
