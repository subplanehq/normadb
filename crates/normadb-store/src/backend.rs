//! The object-store client (spec 02 §2).
//!
//! [`ObjectStoreClient`] wraps any `object_store` backend under one database
//! root prefix and offers exactly the four guarantees NormaDB needs:
//! read-after-write consistency, byte-range reads, **create-if-absent** and
//! listing by prefix. All keys passed in are relative to the root
//! (see [`crate::layout`]).
//!
//! Create-if-absent is `PutMode::Create`:
//!
//! * in memory, a check-and-insert under the store's lock;
//! * on a local directory, a full write to a temporary file, `fsync`, then
//!   `link()`, which fails if the target exists, and an `fsync` of the
//!   parent directory (spec 02 §2, see [`crate::local`]);
//! * on S3 and compatible stores, a conditional `PUT` with `If-None-Match: *`.
//!
//! A backend that cannot do it (plain HTTP, S3 with conditional put
//! disabled) fails with `unavailable`; it never falls back to an unconditional
//! write.
//!
//! # S3 configuration
//!
//! Every S3 client built here ([`ObjectStoreClient::from_url`],
//! [`ObjectStoreClient::s3`], [`ObjectStoreClient::s3_compatible`]) has
//! conditional put pinned to [`S3ConditionalPut::ETagMatch`] unless the
//! operator explicitly sets `AWS_CONDITIONAL_PUT` (manifest fencing depends
//! on it), and a bounded retry policy ([`default_retry_config`]): transient
//! `5xx`, `429` and `408` responses and connection failures are retried with
//! exponential backoff before an error surfaces as `unavailable`.
//! [`ObjectStoreClient::s3`] takes an explicit [`S3Config`] and never reads
//! the process environment unless asked to, so parallel tests need no
//! `std::env::set_var`.
//!
//! # Multipart upload of segment files
//!
//! [`ObjectStoreClient::put_immutable_large`] uploads one large segment file
//! in parts (spec 02 §2.1): a `HEAD` first, then an unconditional multipart
//! upload whose admission is checked against the expected size and SHA-256.
//! On S3 and in memory every upload is journaled under `multipart/` so that
//! garbage collection can abort uploads orphaned by a crash
//! ([`ObjectStoreClient::list_multipart_uploads`],
//! [`ObjectStoreClient::abort_multipart_upload`]).

use std::fs::File;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use normadb_canonical::ByteRangeReader;
use normadb_types::{ErrorCode, NormaError, Result, Sha256, TimestampUs};
use object_store::memory::InMemory;
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{
    MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions,
    PutPayload,
};
use sha2::Digest as _;
use tracing::warn;

use crate::layout;
use crate::local::{DirSync, LocalDurable, LocalWriteProbe, Publish, Source};
use crate::multipart::{self, MultipartConfig};
use crate::records::{
    from_record_bytes, to_record_bytes, MultipartUploadRecord, PendingMultipartUpload,
};

pub use object_store::aws::S3ConditionalPut;
pub use object_store::{BackoffConfig, RetryConfig};

/// The environment variable that, when set, overrides the conditional-put
/// mode of S3 clients built from the environment.
const AWS_CONDITIONAL_PUT_ENV: &str = "AWS_CONDITIONAL_PUT";

/// The default retry policy for remote stores: at most 5 retries within
/// 30 seconds, with exponential backoff from 100 ms capped at 5 s.
///
/// Retried: `5xx`, `429 Too Many Requests`, `408 Request Timeout` and
/// connection errors (timeouts only for idempotent requests).
#[must_use]
pub fn default_retry_config() -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            base: 2.0,
        },
        max_retries: 5,
        retry_timeout: Duration::from_secs(30),
    }
}

/// Explicit configuration of an S3 (or S3-compatible: MinIO, R2, Ceph, ...)
/// database root.
///
/// Built programmatically, it never touches the process environment unless
/// [`S3Config::with_env`] is set, so concurrent tests can each point at
/// their own endpoint.
///
/// Its `Debug` output redacts the secret access key and the session token,
/// so a configuration can be logged safely.
#[derive(Clone)]
pub struct S3Config {
    /// Bucket name.
    pub bucket: String,
    /// Database root prefix inside the bucket (may be empty).
    pub prefix: String,
    /// Custom endpoint, for example `http://127.0.0.1:9000` for MinIO.
    /// `None` uses AWS.
    pub endpoint: Option<String>,
    /// Region; defaults to `us-east-1` when unset.
    pub region: Option<String>,
    /// Static access key id.
    pub access_key_id: Option<String>,
    /// Static secret access key.
    pub secret_access_key: Option<String>,
    /// Static session token.
    pub session_token: Option<String>,
    /// Permit plain-HTTP endpoints. Defaults to `true` exactly when the
    /// endpoint starts with `http://`.
    pub allow_http: Option<bool>,
    /// Virtual-hosted-style requests (`bucket.host/key`) instead of
    /// path-style (`host/bucket/key`, the default and what MinIO expects).
    pub virtual_hosted_style: bool,
    /// How create-if-absent is done. Keep [`S3ConditionalPut::ETagMatch`]:
    /// with `Disabled`, every create-if-absent fails with `unavailable`.
    pub conditional_put: S3ConditionalPut,
    /// Retry policy for transient failures.
    pub retry: RetryConfig,
    /// Layer the standard `AWS_*` environment variables underneath the
    /// explicit settings (explicit settings win).
    pub use_env: bool,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        /// Shows whether a secret is set, never its value.
        fn redacted(v: Option<&String>) -> Option<&'static str> {
            v.map(|_| "<redacted>")
        }
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &redacted(self.secret_access_key.as_ref()),
            )
            .field("session_token", &redacted(self.session_token.as_ref()))
            .field("allow_http", &self.allow_http)
            .field("virtual_hosted_style", &self.virtual_hosted_style)
            .field("conditional_put", &self.conditional_put)
            .field("retry", &self.retry)
            .field("use_env", &self.use_env)
            .finish()
    }
}

impl S3Config {
    /// A configuration for `bucket` with every other setting defaulted:
    /// no prefix, AWS endpoint, `ETag` conditional put, the default retry
    /// policy, no environment.
    #[must_use]
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            prefix: String::new(),
            endpoint: None,
            region: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            allow_http: None,
            virtual_hosted_style: false,
            conditional_put: S3ConditionalPut::ETagMatch,
            retry: default_retry_config(),
            use_env: false,
        }
    }

    /// Sets the database root prefix.
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Sets a custom endpoint (MinIO, R2, a local test server, ...).
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Sets the region.
    #[must_use]
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Sets static credentials.
    #[must_use]
    pub fn with_credentials(
        mut self,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        self.access_key_id = Some(access_key_id.into());
        self.secret_access_key = Some(secret_access_key.into());
        self
    }

    /// Sets a session token for temporary credentials.
    #[must_use]
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }

    /// Permits or forbids plain-HTTP endpoints.
    #[must_use]
    pub fn with_allow_http(mut self, allow: bool) -> Self {
        self.allow_http = Some(allow);
        self
    }

    /// Uses virtual-hosted-style requests.
    #[must_use]
    pub fn with_virtual_hosted_style(mut self, on: bool) -> Self {
        self.virtual_hosted_style = on;
        self
    }

    /// Sets the conditional-put mode.
    #[must_use]
    pub fn with_conditional_put(mut self, mode: S3ConditionalPut) -> Self {
        self.conditional_put = mode;
        self
    }

    /// Sets the retry policy.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
    }

    /// Layers the `AWS_*` environment underneath the explicit settings.
    #[must_use]
    pub fn with_env(mut self, use_env: bool) -> Self {
        self.use_env = use_env;
        self
    }

    fn builder(&self) -> object_store::aws::AmazonS3Builder {
        use object_store::aws::AmazonS3Builder;
        let mut b = if self.use_env {
            AmazonS3Builder::from_env()
        } else {
            AmazonS3Builder::new()
        };
        b = b
            .with_bucket_name(&self.bucket)
            .with_virtual_hosted_style_request(self.virtual_hosted_style)
            .with_conditional_put(self.conditional_put.clone())
            .with_retry(self.retry.clone());
        if let Some(endpoint) = &self.endpoint {
            b = b.with_endpoint(endpoint);
        }
        let allow_http = self.allow_http.unwrap_or_else(|| {
            self.endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://"))
        });
        if allow_http {
            b = b.with_allow_http(true);
        }
        match &self.region {
            Some(region) => b = b.with_region(region),
            None if !self.use_env => b = b.with_region("us-east-1"),
            None => {}
        }
        if let Some(k) = &self.access_key_id {
            b = b.with_access_key_id(k);
        }
        if let Some(k) = &self.secret_access_key {
            b = b.with_secret_access_key(k);
        }
        if let Some(t) = &self.session_token {
            b = b.with_token(t);
        }
        b
    }
}

/// Metadata of one stored object, with its key relative to the database root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Key relative to the database root, for example
    /// `manifests/00000000000000000001.json`.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// The store's last-modified time. Lease expiry is judged against this,
    /// never against a local clock (spec 07 §3.1).
    pub last_modified: TimestampUs,
    /// The store's entity tag, when it reports one.
    pub e_tag: Option<String>,
}

/// An object-store backend rooted at one database prefix.
///
/// Cheap to clone: the backend is shared behind an `Arc`.
#[derive(Clone)]
pub struct ObjectStoreClient {
    store: Arc<dyn ObjectStore>,
    multipart: Option<Arc<dyn MultipartStore>>,
    multipart_config: MultipartConfig,
    prefix: Path,
    description: String,
    local: Option<Arc<LocalDurable>>,
}

impl std::fmt::Debug for ObjectStoreClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreClient")
            .field("store", &self.store)
            .field("tracked_multipart", &self.multipart.is_some())
            .field("multipart_config", &self.multipart_config)
            .field("prefix", &self.prefix)
            .field("description", &self.description)
            .field("local", &self.local)
            .finish()
    }
}

impl ObjectStoreClient {
    /// Wraps an existing backend with a root prefix (may be empty).
    ///
    /// Large segment files are uploaded through the backend's
    /// [`ObjectStore::put_multipart_opts`] without a journal; use
    /// [`ObjectStoreClient::new_with_multipart`] for a backend whose orphaned
    /// uploads garbage collection must be able to abort.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        let description = format!("{store}/{prefix}");
        Self {
            store,
            multipart: None,
            multipart_config: MultipartConfig::default(),
            prefix,
            description,
            local: None,
        }
    }

    /// Wraps a backend together with its low-level multipart API (the same
    /// store, seen as a [`MultipartStore`]). Large segment-file uploads are
    /// then journaled under `multipart/` and can be listed and aborted.
    #[must_use]
    pub fn new_with_multipart(
        store: Arc<dyn ObjectStore>,
        multipart: Arc<dyn MultipartStore>,
        prefix: Path,
    ) -> Self {
        Self {
            multipart: Some(multipart),
            ..Self::new(store, prefix)
        }
    }

    /// The same client with another multipart configuration.
    #[must_use]
    pub fn with_multipart_config(mut self, config: MultipartConfig) -> Self {
        self.multipart_config = config;
        self
    }

    /// The multipart configuration.
    #[must_use]
    pub fn multipart_config(&self) -> MultipartConfig {
        self.multipart_config
    }

    /// Whether large segment-file uploads are journaled and abortable.
    #[must_use]
    pub fn tracks_multipart_uploads(&self) -> bool {
        self.multipart.is_some()
    }

    /// A fresh in-memory store under `prefix`. For tests and ephemeral use.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `prefix` is not a valid object-store path.
    pub fn in_memory(prefix: &str) -> Result<Self> {
        let memory = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&memory) as Arc<dyn ObjectStore>;
        let multipart: Arc<dyn MultipartStore> = memory;
        Ok(Self::new_with_multipart(
            store,
            multipart,
            parse_prefix(prefix)?,
        ))
    }

    /// A local directory, created if absent. Every write is durable before
    /// it returns: a full write to a temporary name, `fsync`, then `link()`
    /// for create-if-absent or `rename()` for an overwrite, and an `fsync`
    /// of the parent directory (spec 02 §2). Segment and WAL files defer
    /// their directory sync to the next manifest or other write.
    ///
    /// # Errors
    ///
    /// `unavailable` when the directory cannot be created, synced or opened.
    pub fn local_fs(root_dir: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::open_local(root_dir.as_ref(), None)
    }

    /// [`ObjectStoreClient::local_fs`] with a probe that observes every step
    /// of every write, for crash and power-loss tests.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::local_fs`].
    pub fn local_fs_with_probe(
        root_dir: impl AsRef<std::path::Path>,
        probe: Arc<dyn LocalWriteProbe>,
    ) -> Result<Self> {
        Self::open_local(root_dir.as_ref(), Some(probe))
    }

    fn open_local(
        root_dir: &std::path::Path,
        probe: Option<Arc<dyn LocalWriteProbe>>,
    ) -> Result<Self> {
        let local = LocalDurable::open(root_dir, probe)?;
        let fs = local.file_system();
        Ok(Self {
            local: Some(Arc::new(local)),
            ..Self::new(fs, Path::default())
        })
    }

    async fn write_local(
        &self,
        local: &Arc<LocalDurable>,
        rel_path: &str,
        source: Source,
        publish: Publish,
    ) -> Result<bool> {
        let dest = local.file_of(&self.full_path(rel_path)?)?;
        let names_no_manifest_yet =
            layout::is_segment_file(rel_path) || layout::parse_wal_path(rel_path).is_some();
        let sync = if publish == Publish::CreateIfAbsent && names_no_manifest_yet {
            DirSync::BeforeNextCommitVisibleWrite
        } else {
            DirSync::BeforeReturning
        };
        let local = Arc::clone(local);
        tokio::task::spawn_blocking(move || local.write(&dest, &source, publish, sync))
            .await
            .map_err(|e| task_err("local durable write task failed", &e))?
    }

    /// Opens a store from a URL with the [`default_retry_config`]:
    ///
    /// * `memory:///<prefix>`: a fresh in-memory store;
    /// * `file:///<dir>`: a local directory (created if absent);
    /// * `s3://<bucket>/<prefix>` (or `s3a://`): Amazon S3 or a compatible
    ///   store, configured from the standard `AWS_*` environment variables
    ///   (`AWS_ENDPOINT`, `AWS_ALLOW_HTTP`, credentials, region, ...), with
    ///   conditional put forced to `ETag` matching unless
    ///   `AWS_CONDITIONAL_PUT` is set;
    /// * `http(s)://...`: an S3 endpoint URL (AWS, R2, ...), configured like
    ///   `s3://`, or else a plain HTTP/WebDAV store (read-only for NormaDB,
    ///   since plain HTTP has no create-if-absent).
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::from_url_with_retry`].
    pub fn from_url(url_str: &str) -> Result<Self> {
        Self::from_url_with_retry(url_str, default_retry_config())
    }

    /// [`ObjectStoreClient::from_url`] with an explicit retry policy for
    /// remote stores (ignored by `memory:` and `file:`).
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed URL, prefix or unsupported scheme,
    /// `unavailable` when the backend cannot be configured, and the errors of
    /// [`ObjectStoreClient::local_fs`] for `file:` URLs.
    pub fn from_url_with_retry(url_str: &str, retry: RetryConfig) -> Result<Self> {
        let url = url::Url::parse(url_str)
            .map_err(|e| NormaError::invalid_request(format!("bad store URL {url_str:?}: {e}")))?;
        match url.scheme() {
            "memory" => Self::in_memory(url.path().trim_matches('/')),
            "file" => {
                let dir = url.to_file_path().map_err(|()| {
                    NormaError::invalid_request(format!("bad file URL {url_str:?}"))
                })?;
                Self::local_fs(dir)
            }
            "s3" | "s3a" => {
                let prefix = Path::from_url_path(url.path()).map_err(|e| {
                    NormaError::invalid_request(format!("bad prefix in {url_str:?}: {e}"))
                })?;
                Self::s3_from_env_url(url_str, prefix, retry)
            }
            "http" | "https" => {
                use object_store::ObjectStoreScheme;
                let (scheme, prefix) = ObjectStoreScheme::parse(&url).map_err(|e| {
                    let e: object_store::Error = e.into();
                    config_err(url_str, &e)
                })?;
                match scheme {
                    ObjectStoreScheme::AmazonS3 => Self::s3_from_env_url(url_str, prefix, retry),
                    _ => {
                        let store = object_store::http::HttpBuilder::new()
                            .with_url(url_str)
                            .with_retry(retry)
                            .build()
                            .map_err(|e| config_err(url_str, &e))?;
                        Ok(Self::new(Arc::new(store), prefix))
                    }
                }
            }
            other => Err(NormaError::invalid_request(format!(
                "unsupported store URL scheme {other:?} in {url_str:?} \
                 (expected memory, file, s3, http or https)"
            ))),
        }
    }

    /// An S3 client from the environment plus a URL. Precedence: URL
    /// settings over `AWS_*` variables; conditional put is `ETag` matching
    /// unless `AWS_CONDITIONAL_PUT` is set; the retry policy is `retry`.
    fn s3_from_env_url(url_str: &str, prefix: Path, retry: RetryConfig) -> Result<Self> {
        let mut builder = object_store::aws::AmazonS3Builder::from_env()
            .with_url(url_str)
            .with_retry(retry);
        if std::env::var_os(AWS_CONDITIONAL_PUT_ENV).is_none() {
            builder = builder.with_conditional_put(S3ConditionalPut::ETagMatch);
        }
        let s3 = builder.build().map_err(|e| config_err(url_str, &e))?;
        Ok(Self::from_s3(s3, prefix))
    }

    fn from_s3(s3: object_store::aws::AmazonS3, prefix: Path) -> Self {
        let s3 = Arc::new(s3);
        let store: Arc<dyn ObjectStore> = Arc::clone(&s3) as Arc<dyn ObjectStore>;
        let multipart: Arc<dyn MultipartStore> = s3;
        Self::new_with_multipart(store, multipart, prefix)
    }

    /// An S3 or S3-compatible store from an explicit [`S3Config`]. Performs
    /// no I/O.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an invalid prefix, and `unavailable` when the S3
    /// client cannot be built from `config`.
    pub fn s3(config: &S3Config) -> Result<Self> {
        let what = match &config.endpoint {
            Some(e) => format!("s3 bucket {:?} at {e}", config.bucket),
            None => format!("s3 bucket {:?}", config.bucket),
        };
        let s3 = config
            .builder()
            .build()
            .map_err(|e| config_err(&what, &e))?;
        Ok(Self::from_s3(s3, parse_prefix(&config.prefix)?))
    }

    /// A path-style S3-compatible store (MinIO, a local test server, ...)
    /// with static credentials, `ETag` conditional put and the default retry
    /// policy. Never reads the environment. `region` defaults to
    /// `us-east-1`.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::s3`].
    pub fn s3_compatible(
        endpoint: &str,
        bucket: &str,
        prefix: &str,
        access_key_id: &str,
        secret_access_key: &str,
        region: Option<&str>,
    ) -> Result<Self> {
        let mut cfg = S3Config::new(bucket)
            .with_endpoint(endpoint)
            .with_prefix(prefix)
            .with_credentials(access_key_id, secret_access_key);
        if let Some(r) = region {
            cfg = cfg.with_region(r);
        }
        Self::s3(&cfg)
    }

    /// The underlying backend. Writes made directly through it bypass the
    /// durable local write path of [`ObjectStoreClient::local_fs`].
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// The database root prefix inside the backend.
    #[must_use]
    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    /// The full backend key of a root-relative key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty, absolute or trailing-slash key, or one
    /// with `.`, `..` or empty segments.
    pub fn full_path(&self, rel_path: &str) -> Result<Path> {
        if rel_path.is_empty() || rel_path.starts_with('/') || rel_path.ends_with('/') {
            return Err(NormaError::invalid_request(format!(
                "bad object key {rel_path:?}"
            )));
        }
        let full = if self.prefix.as_ref().is_empty() {
            rel_path.to_owned()
        } else {
            format!("{}/{rel_path}", self.prefix)
        };
        let path = Path::parse(&full).map_err(|e| {
            NormaError::invalid_request(format!("bad object key {rel_path:?}: {e}"))
        })?;
        let could_escape_db_root = rel_path
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..");
        if could_escape_db_root {
            return Err(NormaError::invalid_request(format!(
                "bad object key {rel_path:?}"
            )));
        }
        Ok(path)
    }

    fn rel_of(&self, location: &Path) -> String {
        let full = location.as_ref();
        let prefix = self.prefix.as_ref();
        if prefix.is_empty() {
            return full.to_owned();
        }
        full.strip_prefix(prefix)
            .map(|s| s.trim_start_matches('/'))
            .unwrap_or(full)
            .to_owned()
    }

    fn meta_of(&self, m: object_store::ObjectMeta) -> ObjectMeta {
        ObjectMeta {
            path: self.rel_of(&m.location),
            size: m.size,
            last_modified: TimestampUs(m.last_modified.timestamp_micros()),
            e_tag: m.e_tag,
        }
    }

    /// Reads a whole object. A missing object is `not_found`.
    ///
    /// # Errors
    ///
    /// `not_found` when the object is missing, `invalid_request` for a bad key,
    /// and `unavailable` for backend failures.
    pub async fn get(&self, rel_path: &str) -> Result<Bytes> {
        let path = self.full_path(rel_path)?;
        let r = self
            .store
            .get(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        r.bytes().await.map_err(|e| map_err(e, rel_path))
    }

    /// Reads a whole object, or `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::get`], except that a missing object is
    /// `Ok(None)`.
    pub async fn get_opt(&self, rel_path: &str) -> Result<Option<Bytes>> {
        match self.get(rel_path).await {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.code() == ErrorCode::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Streams a whole object chunk by chunk.
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::get`]; the stream yields the same errors per
    /// chunk.
    pub async fn get_stream(
        &self,
        rel_path: &str,
    ) -> Result<futures::stream::BoxStream<'static, Result<Bytes>>> {
        let path = self.full_path(rel_path)?;
        let r = self
            .store
            .get(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        let rel = rel_path.to_owned();
        Ok(Box::pin(r.into_stream().map_err(move |e| map_err(e, &rel))))
    }

    /// Reads the bytes in `range` of an object.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a reversed range or a bad key, `corrupt` when the
    /// backend returns the wrong number of bytes, and the errors of
    /// [`ObjectStoreClient::get`].
    pub async fn get_range(&self, rel_path: &str, range: Range<u64>) -> Result<Bytes> {
        if range.start > range.end {
            return Err(NormaError::invalid_request(format!(
                "bad byte range {range:?} for {rel_path}"
            )));
        }
        if range.start == range.end {
            return Ok(Bytes::new());
        }
        let path = self.full_path(rel_path)?;
        let want = range.end - range.start;
        let b = self
            .store
            .get_range(&path, range.clone())
            .await
            .map_err(|e| map_err(e, rel_path))?;
        if u64::try_from(b.len()).ok() != Some(want) {
            return Err(NormaError::corrupt(format!(
                "{rel_path}: range {range:?} returned {} bytes",
                b.len()
            )));
        }
        Ok(b)
    }

    /// The size and last-modified time of an object.
    ///
    /// # Errors
    ///
    /// `not_found` when the object is missing, `invalid_request` for a bad key,
    /// and `unavailable` for backend failures.
    pub async fn head(&self, rel_path: &str) -> Result<ObjectMeta> {
        let path = self.full_path(rel_path)?;
        let m = self
            .store
            .head(&path)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        Ok(self.meta_of(m))
    }

    /// Atomically creates an object if no object has this key.
    ///
    /// Returns `Ok(true)` when this call created it and `Ok(false)` when an
    /// object already existed (it is left untouched).
    ///
    /// # Errors
    ///
    /// `unavailable` when the backend lacks create-if-absent or fails, and
    /// `invalid_request` for a bad key.
    pub async fn put_if_absent(&self, rel_path: &str, bytes: Bytes) -> Result<bool> {
        if let Some(local) = &self.local {
            return self
                .write_local(
                    local,
                    rel_path,
                    Source::Bytes(bytes),
                    Publish::CreateIfAbsent,
                )
                .await;
        }
        let path = self.full_path(rel_path)?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&path, PutPayload::from_bytes(bytes), opts)
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => Ok(false),
            Err(e @ object_store::Error::NotImplemented { .. })
            | Err(e @ object_store::Error::NotSupported { .. }) => Err(NormaError::new(
                ErrorCode::Unavailable,
                format!(
                    "{}: object store does not support create-if-absent, which NormaDB \
                     requires (spec 02 §2): {e}",
                    self.description
                ),
            )),
            Err(e) => Err(map_err(e, rel_path)),
        }
    }

    /// Unconditionally writes an object.
    ///
    /// Only for the mutable keys of the layout: `_head.json` and
    /// `leases/<reader_id>.json`. Every other file is immutable and is
    /// written with [`ObjectStoreClient::put_if_absent`].
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, and `unavailable` for backend failures.
    pub async fn put_overwrite(&self, rel_path: &str, bytes: Bytes) -> Result<()> {
        if let Some(local) = &self.local {
            self.write_local(local, rel_path, Source::Bytes(bytes), Publish::Overwrite)
                .await?;
            return Ok(());
        }
        let path = self.full_path(rel_path)?;
        self.store
            .put(&path, PutPayload::from_bytes(bytes))
            .await
            .map_err(|e| map_err(e, rel_path))?;
        Ok(())
    }

    /// Deletes an object. Deleting a missing object succeeds.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad key, and `unavailable` for backend failures.
    pub async fn delete(&self, rel_path: &str) -> Result<()> {
        let path = self.full_path(rel_path)?;
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(map_err(e, rel_path)),
        }
    }

    /// Lists every object under `rel_prefix` (a whole-component prefix such
    /// as `manifests` or `segments/00000000000000a1`; empty for the whole
    /// database), sorted by key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad prefix, and `unavailable` for backend
    /// failures.
    pub async fn list_prefix(&self, rel_prefix: &str) -> Result<Vec<ObjectMeta>> {
        let prefix = self.list_root(rel_prefix)?;
        let mut out: Vec<ObjectMeta> = self
            .store
            .list(Some(&prefix))
            .map_ok(|m| self.meta_of(m))
            .try_collect()
            .await
            .map_err(|e| map_err(e, rel_prefix))?;
        out.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// Lists the objects under `rel_prefix` whose key sorts strictly after
    /// `rel_offset`, sorted by key.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a bad prefix or offset, and `unavailable` for
    /// backend failures.
    pub async fn list_prefix_after(
        &self,
        rel_prefix: &str,
        rel_offset: &str,
    ) -> Result<Vec<ObjectMeta>> {
        let prefix = self.list_root(rel_prefix)?;
        let offset_hint_not_honoured_by_every_backend = self.full_path(rel_offset)?;
        let mut out: Vec<ObjectMeta> = self
            .store
            .list_with_offset(Some(&prefix), &offset_hint_not_honoured_by_every_backend)
            .map_ok(|m| self.meta_of(m))
            .try_collect()
            .await
            .map_err(|e| map_err(e, rel_prefix))?;
        out.retain(|m| m.path.as_str() > rel_offset);
        out.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    fn list_root(&self, rel_prefix: &str) -> Result<Path> {
        let rel_prefix = rel_prefix.trim_end_matches('/');
        if rel_prefix.is_empty() {
            Ok(self.prefix.clone())
        } else {
            self.full_path(rel_prefix)
        }
    }

    /// Uploads a large immutable segment file in parts (spec 02 §2.1).
    ///
    /// `bytes` must have exactly `expected_size` bytes and SHA-256
    /// `expected_sha256` before anything is written. The key is checked with
    /// a `HEAD` first: an existing object is left untouched and the call
    /// returns `Ok(false)`. Otherwise the parts are uploaded and the upload
    /// completed (unconditionally, which is why only freshly reserved
    /// segment files may use it), the stored size is checked, and the call
    /// returns `Ok(true)`. Any failure aborts the upload before the error is
    /// returned.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `rel_path` is not a segment file
    /// (`segments/<segment_id>/...`) or is a bad key; `corrupt` when `bytes`
    /// do not match the expected size or SHA-256, or the stored object has
    /// the wrong size; `unavailable` for backend failures, including a
    /// backend without multipart upload.
    pub async fn put_immutable_large(
        &self,
        rel_path: &str,
        bytes: Bytes,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<bool> {
        if !layout::is_segment_file(rel_path) {
            return Err(NormaError::invalid_request(format!(
                "{rel_path}: only segment files may be uploaded in parts (spec 02 §2.1)"
            )));
        }
        verify_bytes(rel_path, &bytes, expected_size, expected_sha256)?;
        let location = self.full_path(rel_path)?;
        match self.head(rel_path).await {
            Ok(_) => return Ok(false),
            Err(e) if e.code() == ErrorCode::NotFound => {}
            Err(e) => return Err(e),
        }
        if let Some(local) = &self.local {
            if !self
                .write_local(
                    local,
                    rel_path,
                    Source::Bytes(bytes),
                    Publish::CreateIfAbsent,
                )
                .await?
            {
                return Ok(false);
            }
            return self.check_stored_size(rel_path, expected_size).await;
        }
        let parts =
            multipart::split_parts(&bytes, self.multipart_config.part_size_for(bytes.len()));
        match &self.multipart {
            Some(mp) => {
                self.upload_tracked(mp.as_ref(), rel_path, &location, parts)
                    .await?;
            }
            None => self.upload_untracked(rel_path, &location, parts).await?,
        }
        self.check_stored_size(rel_path, expected_size).await
    }

    async fn check_stored_size(&self, rel_path: &str, expected_size: u64) -> Result<bool> {
        let stored = self.head(rel_path).await?;
        if stored.size != expected_size {
            if let Err(e) = self.delete(rel_path).await {
                warn!(path = rel_path, error = %e, "cannot delete a mis-sized multipart upload");
            }
            return Err(NormaError::corrupt(format!(
                "{rel_path}: multipart upload stored {} bytes, expected {expected_size}",
                stored.size
            )));
        }
        Ok(true)
    }

    async fn upload_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
        parts: Vec<Bytes>,
    ) -> Result<()> {
        let (upload_id, record_key) = self.start_tracked(mp, rel_path, location).await?;
        let window = self.multipart_config.window();
        let result = multipart::put_tracked_parts(mp, location, &upload_id, parts, window)
            .await
            .map_err(|e| map_err(e, rel_path));
        self.finish_tracked(mp, rel_path, location, &upload_id, &record_key, result)
            .await
    }

    async fn start_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
    ) -> Result<(object_store::MultipartId, String)> {
        let upload_id = mp
            .create_multipart(location)
            .await
            .map_err(|e| map_err(e, rel_path))?;
        let record_key = layout::multipart_record_path(rel_path, &upload_id);
        let journaled = match to_record_bytes(&MultipartUploadRecord::new(rel_path, &upload_id)) {
            Ok(b) => self.put_if_absent(&record_key, Bytes::from(b)).await,
            Err(e) => Err(e),
        };
        if let Err(e) = journaled {
            if let Err(abort) = mp.abort_multipart(location, &upload_id).await {
                warn!(path = rel_path, error = %abort, "cannot abort an unjournaled multipart upload");
            }
            return Err(e);
        }
        Ok((upload_id, record_key))
    }

    async fn finish_tracked(
        &self,
        mp: &dyn MultipartStore,
        rel_path: &str,
        location: &Path,
        upload_id: &object_store::MultipartId,
        record_key: &str,
        result: Result<()>,
    ) -> Result<()> {
        match result {
            Ok(()) => {
                self.forget_multipart_record(record_key).await;
                Ok(())
            }
            Err(err) => {
                match mp.abort_multipart(location, upload_id).await {
                    Ok(()) => self.forget_multipart_record(record_key).await,
                    Err(abort) => warn!(
                        path = rel_path,
                        error = %abort,
                        "cannot abort a failed multipart upload; garbage collection will retry"
                    ),
                }
                Err(err)
            }
        }
    }

    async fn upload_untracked(
        &self,
        rel_path: &str,
        location: &Path,
        parts: Vec<Bytes>,
    ) -> Result<()> {
        let mut upload = self
            .store
            .put_multipart_opts(location, PutMultipartOptions::default())
            .await
            .map_err(|e| map_err(e, rel_path))?;
        let window = self.multipart_config.window();
        match multipart::put_untracked_parts(upload.as_mut(), parts, window).await {
            Ok(()) => Ok(()),
            Err(e) => {
                let err = map_err(e, rel_path);
                if let Err(abort) = MultipartUpload::abort(upload.as_mut()).await {
                    warn!(path = rel_path, error = %abort, "cannot abort a failed multipart upload");
                }
                Err(err)
            }
        }
    }

    /// Uploads a large immutable segment file in parts read directly from
    /// `file` (spec 02 §2.1), so at most the configured window of parts is
    /// in memory at once. `file` is hashed first and must have exactly
    /// `expected_size` bytes and SHA-256 `expected_sha256` before anything
    /// is written; the rest is as [`ObjectStoreClient::put_immutable_large`].
    ///
    /// # Errors
    ///
    /// As [`ObjectStoreClient::put_immutable_large`], and `unavailable` when
    /// `file` cannot be read.
    pub async fn put_immutable_large_file(
        &self,
        rel_path: &str,
        file: Arc<File>,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<bool> {
        if !layout::is_segment_file(rel_path) {
            return Err(NormaError::invalid_request(format!(
                "{rel_path}: only segment files may be uploaded in parts (spec 02 §2.1)"
            )));
        }
        verify_file(rel_path, Arc::clone(&file), expected_size, expected_sha256).await?;
        let location = self.full_path(rel_path)?;
        match self.head(rel_path).await {
            Ok(_) => return Ok(false),
            Err(e) if e.code() == ErrorCode::NotFound => {}
            Err(e) => return Err(e),
        }
        if let Some(local) = &self.local {
            let source = Source::File {
                file,
                len: expected_size,
            };
            if !self
                .write_local(local, rel_path, source, Publish::CreateIfAbsent)
                .await?
            {
                return Ok(false);
            }
            return self.check_stored_size(rel_path, expected_size).await;
        }
        let len = usize::try_from(expected_size).map_err(|_| {
            NormaError::invalid_request(format!("{rel_path}: file exceeds the address space"))
        })?;
        let part_size = u64::try_from(self.multipart_config.part_size_for(len)).unwrap_or(u64::MAX);
        let parts = FileParts {
            file,
            len: expected_size,
            part_size,
        };
        match &self.multipart {
            Some(mp) => {
                let mp = mp.as_ref();
                let (upload_id, record_key) = self.start_tracked(mp, rel_path, &location).await?;
                let window = self.multipart_config.window();
                let result =
                    put_tracked_file_parts(mp, &location, &upload_id, &parts, window, rel_path)
                        .await;
                self.finish_tracked(mp, rel_path, &location, &upload_id, &record_key, result)
                    .await?;
            }
            None => {
                self.upload_untracked_file(rel_path, &location, &parts)
                    .await?;
            }
        }
        self.check_stored_size(rel_path, expected_size).await
    }

    async fn upload_untracked_file(
        &self,
        rel_path: &str,
        location: &Path,
        parts: &FileParts,
    ) -> Result<()> {
        let mut upload = self
            .store
            .put_multipart_opts(location, PutMultipartOptions::default())
            .await
            .map_err(|e| map_err(e, rel_path))?;
        let window = self.multipart_config.window();
        match put_untracked_file_parts(upload.as_mut(), parts, window, rel_path).await {
            Ok(()) => Ok(()),
            Err(err) => {
                if let Err(abort) = MultipartUpload::abort(upload.as_mut()).await {
                    warn!(path = rel_path, error = %abort, "cannot abort a failed multipart upload");
                }
                Err(err)
            }
        }
    }

    /// The size and SHA-256 of a stored object, streamed without holding it
    /// in memory.
    ///
    /// # Errors
    ///
    /// The errors of [`ObjectStoreClient::get_stream`].
    pub async fn digest_object(&self, rel_path: &str) -> Result<(u64, Sha256)> {
        let mut stream = self.get_stream(rel_path).await?;
        let mut hasher = sha2::Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size = size.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
            hasher.update(&chunk);
        }
        Ok((size, Sha256(hasher.finalize().into())))
    }

    async fn forget_multipart_record(&self, record_key: &str) {
        if let Err(e) = self.delete(record_key).await {
            warn!(record = record_key, error = %e, "cannot delete a multipart journal record");
        }
    }

    /// Every journaled multipart upload that has not completed or been
    /// aborted, sorted by record key.
    ///
    /// # Errors
    ///
    /// `corrupt` for an unreadable record, and store errors.
    pub async fn list_multipart_uploads(&self) -> Result<Vec<PendingMultipartUpload>> {
        let metas = self.list_prefix(layout::MULTIPART).await?;
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            if layout::json_stem(layout::MULTIPART, &meta.path).is_none() {
                continue;
            }
            let Some(bytes) = self.get_opt(&meta.path).await? else {
                continue;
            };
            let record: MultipartUploadRecord = from_record_bytes(&meta.path, &bytes)?;
            out.push(PendingMultipartUpload {
                record_key: meta.path,
                record,
                last_modified: meta.last_modified,
            });
        }
        Ok(out)
    }

    /// Aborts a journaled multipart upload and deletes its record. An upload
    /// the store no longer knows counts as aborted.
    ///
    /// # Errors
    ///
    /// `unavailable` when this client has no low-level multipart API or the
    /// backend fails, `invalid_request` for a bad key in the record.
    pub async fn abort_multipart_upload(&self, upload: &PendingMultipartUpload) -> Result<()> {
        let Some(mp) = &self.multipart else {
            return Err(NormaError::new(
                ErrorCode::Unavailable,
                format!(
                    "{}: cannot abort multipart upload of {} without the store's multipart API",
                    self.description, upload.record.path
                ),
            ));
        };
        let location = self.full_path(&upload.record.path)?;
        match mp
            .abort_multipart(&location, &upload.record.upload_id)
            .await
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(map_err(e, &upload.record.path)),
        }
        self.delete(&upload.record_key).await
    }

    /// Reads a whole object and verifies its size and SHA-256 (spec 02 §1).
    /// A mismatch is `corrupt`.
    ///
    /// # Errors
    ///
    /// The errors of [`ObjectStoreClient::get`], and `corrupt` when the size or
    /// SHA-256 does not match.
    pub async fn get_verified(
        &self,
        rel_path: &str,
        expected_size: u64,
        expected_sha256: Sha256,
    ) -> Result<Bytes> {
        let bytes = self.get(rel_path).await?;
        verify_bytes(rel_path, &bytes, expected_size, expected_sha256)?;
        Ok(bytes)
    }
}

impl std::fmt::Display for ObjectStoreClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.description)
    }
}

/// Checks `bytes` against a recorded size and SHA-256; a mismatch is
/// `corrupt`.
///
/// # Errors
///
/// `corrupt` when the size or SHA-256 of `bytes` does not match.
pub fn verify_bytes(
    rel_path: &str,
    bytes: &[u8],
    expected_size: u64,
    expected_sha256: Sha256,
) -> Result<()> {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: size {size} does not match the recorded size {expected_size}"
        )));
    }
    let actual = Sha256::digest(bytes);
    if actual != expected_sha256 {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: sha256 {actual} does not match the recorded sha256 {expected_sha256}"
        )));
    }
    Ok(())
}

const FILE_HASH_CHUNK: u64 = 8 * 1024 * 1024;

#[cold]
#[inline(never)]
fn task_err(what: &str, e: &tokio::task::JoinError) -> NormaError {
    NormaError::new(ErrorCode::Unavailable, format!("{what}: {e}"))
}

#[cold]
#[inline(never)]
fn file_err(what: &str, e: &std::io::Error) -> NormaError {
    NormaError::new(ErrorCode::Unavailable, format!("{what}: {e}"))
}

fn digest_file(file: &File) -> Result<(u64, Sha256)> {
    let len = file
        .metadata()
        .map_err(|e| file_err("cannot stat a local file", &e))?
        .len();
    let mut hasher = sha2::Sha256::new();
    let mut offset = 0u64;
    while offset < len {
        let end = offset.saturating_add(FILE_HASH_CHUNK).min(len);
        hasher.update(&file.read_range(offset..end)?);
        offset = end;
    }
    Ok((len, Sha256(hasher.finalize().into())))
}

async fn verify_file(
    rel_path: &str,
    file: Arc<File>,
    expected_size: u64,
    expected_sha256: Sha256,
) -> Result<()> {
    let (size, actual) = tokio::task::spawn_blocking(move || digest_file(&file))
        .await
        .map_err(|e| task_err("local file hashing task failed", &e))??;
    if size != expected_size {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: local file has {size} bytes, expected {expected_size}"
        )));
    }
    if actual != expected_sha256 {
        return Err(NormaError::corrupt(format!(
            "{rel_path}: local file sha256 {actual} does not match the expected sha256 \
             {expected_sha256}"
        )));
    }
    Ok(())
}

pub(crate) async fn read_local_file(file: Arc<File>) -> Result<Bytes> {
    tokio::task::spawn_blocking(move || -> Result<Bytes> {
        let len = file
            .metadata()
            .map_err(|e| file_err("cannot stat a local file", &e))?
            .len();
        Ok(file.read_range(0..len)?)
    })
    .await
    .map_err(|e| task_err("local file read task failed", &e))?
}

#[derive(Clone, Debug)]
struct FileParts {
    file: Arc<File>,
    len: u64,
    part_size: u64,
}

impl FileParts {
    fn count(&self) -> usize {
        usize::try_from(self.len.div_ceil(self.part_size.max(1))).unwrap_or(usize::MAX)
    }

    async fn read(&self, idx: usize) -> Result<Bytes> {
        let step = self.part_size.max(1);
        let start = u64::try_from(idx)
            .unwrap_or(u64::MAX)
            .saturating_mul(step)
            .min(self.len);
        let end = start.saturating_add(step).min(self.len);
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || -> Result<Bytes> { Ok(file.read_range(start..end)?) })
            .await
            .map_err(|e| task_err("local file part read task failed", &e))?
    }
}

async fn put_tracked_file_parts(
    mp: &dyn MultipartStore,
    location: &Path,
    upload_id: &object_store::MultipartId,
    parts: &FileParts,
    window: usize,
    rel_path: &str,
) -> Result<()> {
    let window = window.max(1);
    let mut read_stream = futures::stream::iter(0..parts.count())
        .map(|idx| {
            let parts = parts.clone();
            async move { Ok::<_, NormaError>((idx, parts.read(idx).await?)) }
        })
        .buffered(window);
    let mut in_flight = futures::stream::FuturesOrdered::new();
    let mut ids = Vec::with_capacity(parts.count());
    while let Some(item) = read_stream.next().await {
        let (idx, bytes) = item?;
        in_flight.push_back(async move {
            mp.put_part(location, upload_id, idx, PutPayload::from_bytes(bytes))
                .await
                .map_err(|e| map_err(e, rel_path))
        });
        if in_flight.len() >= window {
            if let Some(res) = in_flight.next().await {
                ids.push(res?);
            }
        }
    }
    while let Some(res) = in_flight.next().await {
        ids.push(res?);
    }
    mp.complete_multipart(location, upload_id, ids)
        .await
        .map_err(|e| map_err(e, rel_path))?;
    Ok(())
}

async fn put_untracked_file_parts(
    upload: &mut dyn MultipartUpload,
    parts: &FileParts,
    window: usize,
    rel_path: &str,
) -> Result<()> {
    let window = window.max(1);
    let mut in_flight = futures::stream::FuturesOrdered::new();
    for idx in 0..parts.count() {
        let bytes = parts.read(idx).await?;
        in_flight.push_back(upload.put_part(PutPayload::from_bytes(bytes)));
        while in_flight.len() >= window {
            if let Some(done) = in_flight.next().await {
                done.map_err(|e| map_err(e, rel_path))?;
            }
        }
    }
    while let Some(done) = in_flight.next().await {
        done.map_err(|e| map_err(e, rel_path))?;
    }
    upload.complete().await.map_err(|e| map_err(e, rel_path))?;
    Ok(())
}

fn parse_prefix(prefix: &str) -> Result<Path> {
    Path::parse(prefix.trim_matches('/'))
        .map_err(|e| NormaError::invalid_request(format!("bad store prefix {prefix:?}: {e}")))
}

fn config_err(url: &str, e: &object_store::Error) -> NormaError {
    NormaError::invalid_request(format!("cannot configure object store for {url:?}: {e}"))
}

/// Maps an `object_store` error to a NormaDB error.
///
/// Only a missing object, a lost precondition and a bad key have dedicated
/// codes; everything else (HTTP `5xx` / `429` after retries are exhausted,
/// connection failures, timeouts, unparseable responses) is `unavailable`,
/// which callers treat as retryable. Store failures are never `corrupt`:
/// corruption is only ever declared after verifying bytes that were read.
pub(crate) fn map_err(e: object_store::Error, what: &str) -> NormaError {
    use object_store::Error as E;
    match e {
        E::NotFound { .. } => NormaError::new(ErrorCode::NotFound, format!("{what}: not found")),
        E::AlreadyExists { .. } | E::Precondition { .. } => {
            NormaError::new(ErrorCode::Conflict, format!("{what}: {e}"))
        }
        E::InvalidPath { .. } => NormaError::invalid_request(format!("{what}: {e}")),
        other => NormaError::new(
            ErrorCode::Unavailable,
            format!("object store error on {what}: {other}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generic(msg: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "S3",
            source: msg.to_owned().into(),
        }
    }

    #[test]
    fn transient_errors_are_unavailable_never_corrupt() {
        for e in [
            generic("Server returned non-2xx status code: 503 Service Unavailable"),
            generic("Server returned non-2xx status code: 429 Too Many Requests"),
            generic("error sending request: connection refused"),
            object_store::Error::NotImplemented {
                operation: "x".into(),
                implementer: "y".into(),
            },
        ] {
            let n = map_err(e, "k");
            assert_eq!(n.code(), ErrorCode::Unavailable, "{n}");
        }
    }

    #[test]
    fn dedicated_codes() {
        let nf = object_store::Error::NotFound {
            path: "k".into(),
            source: "gone".into(),
        };
        assert_eq!(map_err(nf, "k").code(), ErrorCode::NotFound);
        let pre = object_store::Error::Precondition {
            path: "k".into(),
            source: "412".into(),
        };
        assert_eq!(map_err(pre, "k").code(), ErrorCode::Conflict);
        let ae = object_store::Error::AlreadyExists {
            path: "k".into(),
            source: "exists".into(),
        };
        assert_eq!(map_err(ae, "k").code(), ErrorCode::Conflict);
    }

    #[test]
    fn s3_config_builds_without_io() {
        let c = ObjectStoreClient::s3_compatible(
            "http://127.0.0.1:1",
            "bucket",
            "tenant/db",
            "ak",
            "sk",
            None,
        )
        .unwrap();
        assert_eq!(c.prefix().as_ref(), "tenant/db");
        let cfg = S3Config::new("b")
            .with_conditional_put(S3ConditionalPut::Disabled)
            .with_region("eu-west-1")
            .with_credentials("a", "b");
        assert!(ObjectStoreClient::s3(&cfg).is_ok());
        assert_eq!(default_retry_config().max_retries, 5);
    }

    #[test]
    fn s3_config_debug_redacts_secrets() {
        let cfg = S3Config::new("bucket")
            .with_credentials("AKIDEXAMPLE", "super-secret-key")
            .with_session_token("session-token-value");
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-key"), "{dbg}");
        assert!(!dbg.contains("session-token-value"), "{dbg}");
        assert!(dbg.contains("<redacted>"), "{dbg}");
        assert!(dbg.contains("bucket"), "{dbg}");
        assert!(matches!(cfg.conditional_put, S3ConditionalPut::ETagMatch));
    }

    #[tokio::test]
    async fn disabled_conditional_put_is_unavailable() {
        let cfg = S3Config::new("b")
            .with_endpoint("http://127.0.0.1:1")
            .with_credentials("a", "b")
            .with_conditional_put(S3ConditionalPut::Disabled);
        let c = ObjectStoreClient::s3(&cfg).unwrap();
        let e = c
            .put_if_absent("x", Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
    }
}
