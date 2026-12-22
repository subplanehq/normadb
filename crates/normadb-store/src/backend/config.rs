//! Store URL parsing and S3 configuration from the environment.

use std::sync::Arc;

use normadb_types::{NormaError, Result};
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::multipart::MultipartStore;
use object_store::path::Path;
use object_store::{ClientConfigKey, ClientOptions, ObjectStore};

use super::client::ObjectStoreClient;
use super::retry::{default_retry_config, STORE_REQUEST_TIMEOUT};

/// The environment variable that, when set, overrides the conditional-put
/// mode of S3 clients built from the environment.
const AWS_CONDITIONAL_PUT_ENV: &str = "AWS_CONDITIONAL_PUT";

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
    /// `invalid_request` for a malformed URL, prefix or unsupported scheme,
    /// `unavailable` when the backend cannot be configured, and the errors of
    /// [`ObjectStoreClient::local_fs`] for `file:` URLs.
    pub fn from_url(url_str: &str) -> Result<Self> {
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
                Self::s3_from_env_url(url_str, prefix)
            }
            "http" | "https" => {
                use object_store::ObjectStoreScheme;
                let (scheme, prefix) = ObjectStoreScheme::parse(&url).map_err(|e| {
                    let e: object_store::Error = e.into();
                    config_err(url_str, &e)
                })?;
                match scheme {
                    ObjectStoreScheme::AmazonS3 => Self::s3_from_env_url(url_str, prefix),
                    _ => {
                        let store = object_store::http::HttpBuilder::new()
                            .with_url(url_str)
                            .with_retry(default_retry_config())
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
    /// unless `AWS_CONDITIONAL_PUT` is set.
    fn s3_from_env_url(url_str: &str, prefix: Path) -> Result<Self> {
        let mut builder = object_store::aws::AmazonS3Builder::from_env()
            .with_url(url_str)
            .with_retry(default_retry_config());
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
