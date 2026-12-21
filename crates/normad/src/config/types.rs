use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use normadb_store::CacheConfig;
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

/// One database served by this process.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// The storage URL: `file:///…`, `memory:///…`, `s3://bucket/prefix`.
    pub storage: String,
    /// Read-cache ring capacity in 256 `KiB` blocks (default: the store's).
    #[serde(default)]
    pub cache_ring_blocks: Option<usize>,
    /// Files at or below this size are verified whole on a cold miss.
    #[serde(default)]
    pub cache_small_file_limit: Option<u64>,
    /// Keep read-cache ring blocks as files under this directory (local `NVMe`
    /// recommended) instead of in memory.
    #[serde(default)]
    pub ring_dir: Option<PathBuf>,
    /// Blocks (256 `KiB` each) of the read cache's RAM tier above a disk
    /// ring (`ring_dir`) (default: the store's, 512 blocks).
    #[serde(default)]
    pub cache_ram_blocks: Option<usize>,
    /// Byte budget of the read cache's resident tier of hot whole files, 0
    /// to disable (default: the store's, 256 `MiB`).
    #[serde(default)]
    pub cache_resident_bytes: Option<u64>,
    /// How many commits' query state the engine keeps cached (default: the
    /// engine's).
    #[serde(default)]
    pub max_cached_commits: Option<usize>,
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
            cache_ram_blocks: None,
            cache_resident_bytes: None,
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
            && self.cache_ram_blocks.is_none()
            && self.cache_resident_bytes.is_none()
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
        if let Some(n) = self.cache_ram_blocks {
            cache.ram_blocks = n;
        }
        if let Some(n) = self.cache_resident_bytes {
            cache.resident_bytes = n;
        }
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

/// A static token file: `[[tokens]]` entries (TOML) or `{"tokens": [...]}`
/// (JSON).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticTokenFile {
    /// The tokens.
    #[serde(default)]
    pub tokens: Vec<StaticTokenEntry>,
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
/// token is rejected. Empty lists admit nothing. Two entries of one
/// ceiling that share a principal class and a database must be nested,
/// one allowing every permission and label the other allows, or start-up
/// fails: grants matching one database combine there.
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

    /// The storage URL of database `name` under the root (the name is not
    /// checked; see [`crate::config::ServerConfig::db_root_storage_url`]).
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

pub(super) fn default_true() -> bool {
    true
}
