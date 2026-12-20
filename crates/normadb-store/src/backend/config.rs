//! S3 configuration, secret redaction, and store URL parsing.

use std::sync::Arc;

use normadb_types::{NormaError, Result};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ClientConfigKey, ClientOptions, ObjectStore, RetryConfig};

use super::client::ObjectStoreClient;
use super::retry::{default_retry_config, STORE_REQUEST_TIMEOUT};

/// The environment variable that, when set, overrides the conditional-put
/// mode of S3 clients built from the environment.
const AWS_CONDITIONAL_PUT_ENV: &str = "AWS_CONDITIONAL_PUT";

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

    fn builder(&self) -> AmazonS3Builder {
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
        b = with_request_timeout(b);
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

impl ObjectStoreClient {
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
                            .with_client_options(
                                ClientOptions::new().with_timeout(STORE_REQUEST_TIMEOUT),
                            )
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
        builder = with_request_timeout(builder);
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
}

/// Pins the per-attempt timeout to [`STORE_REQUEST_TIMEOUT`], which the
/// write bound of fenced writes counts on.
fn with_request_timeout(builder: AmazonS3Builder) -> AmazonS3Builder {
    builder.with_config(
        AmazonS3ConfigKey::Client(ClientConfigKey::Timeout),
        format!("{}s", STORE_REQUEST_TIMEOUT.as_secs()),
    )
}

pub(super) fn parse_prefix(prefix: &str) -> Result<Path> {
    Path::parse(prefix.trim_matches('/'))
        .map_err(|e| NormaError::invalid_request(format!("bad store prefix {prefix:?}: {e}")))
}

fn config_err(url: &str, e: &object_store::Error) -> NormaError {
    NormaError::invalid_request(format!("cannot configure object store for {url:?}: {e}"))
}
