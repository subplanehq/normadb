//! `NormaClient`: one `normad` deployment, its databases and their
//! lifecycle.

use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Method;
use serde_json::Value;
use url::Url;

use crate::database::Database;
use crate::error::{NormaError, Result};
use crate::transport::{
    enc, join, Body, Call, Safety, Transport, DEFAULT_MAX_RETRIES, DEFAULT_TIMEOUT, REDACTED,
};
use crate::view::DbTarget;
use normadb_protocol::{
    redact_url, CreateDatabaseRequest, DatabaseCreated, DatabaseDeleted, DatabaseEntry,
    DatabaseInfo, DatabaseList, DatabaseMounted, DatabaseUnmounted, HealthStatus,
    MountDatabaseRequest,
};

/// The shortest timeout of a
/// [`delete_database`](NormaClient::delete_database) call that deletes
/// data: long enough for the server to wait out its write fence.
pub const DELETE_DATA_TIMEOUT: Duration = Duration::from_secs(300);

/// Builds a [`NormaClient`].
///
/// Its `Debug` output never shows the bearer token, header values or a
/// password in the base URL.
pub struct NormaClientBuilder {
    base_url: String,
    token: Option<String>,
    timeout: Option<Duration>,
    max_retries: u32,
    headers: Vec<(String, String)>,
    http: Option<reqwest::Client>,
}

impl std::fmt::Debug for NormaClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NormaClientBuilder")
            .field("base_url", &redact_url(&self.base_url))
            .field("token", &self.token.as_ref().map(|_| REDACTED))
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| (name.as_str(), REDACTED))
                    .collect::<Vec<_>>(),
            )
            .field("http", &self.http.is_some())
            .finish()
    }
}

impl NormaClientBuilder {
    /// Sets the bearer token.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets the per-request timeout (default 60 s).
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sets how many times a failed request is retried (default 2; 0
    /// disables retries). Reads and requests with an idempotency key are
    /// retried on transport errors, timeouts and HTTP 429, 502, 503 and
    /// 504; other writes only on 429 and on 503 `wal_backpressure`, which
    /// the server refuses before doing any work. Waits follow `Retry-After`
    /// (capped at 30 s), or else a full-jitter backoff from 0.5 s, doubling,
    /// capped at 8 s.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Adds a header sent with every request.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Uses a preconfigured `reqwest::Client` (its own timeout applies;
    /// [`timeout`](Self::timeout) is ignored).
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http = Some(client);
        self
    }

    /// Builds the client.
    ///
    /// # Errors
    ///
    /// `invalid_config` for a bad base URL, header or token (one that is
    /// not a valid header value); `transport` when the HTTP client cannot
    /// be built.
    pub fn build(self) -> Result<NormaClient> {
        let base = Url::parse(&self.base_url)
            .map_err(|e| NormaError::config(format!("{}: {e}", redact_url(&self.base_url))))?;
        if base.cannot_be_a_base() || !matches!(base.scheme(), "http" | "https") {
            return Err(NormaError::config(format!(
                "{}: expected an http(s) base URL",
                redact_url(&self.base_url)
            )));
        }
        let mut headers = HeaderMap::with_capacity(self.headers.len());
        for (k, v) in &self.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| NormaError::config(format!("header {k:?}: {e}")))?;
            let value = HeaderValue::from_str(v)
                .map_err(|e| NormaError::config(format!("header {k:?}: {e}")))?;
            headers.insert(name, value);
        }
        let auth = self.token.as_deref().map(bearer).transpose()?;
        let (http, timeout) = match self.http {
            Some(c) => (c, None),
            None => {
                let timeout = self.timeout.unwrap_or(DEFAULT_TIMEOUT);
                let c = reqwest::Client::builder()
                    .timeout(timeout)
                    .user_agent(concat!("normadb-client-rust/", env!("CARGO_PKG_VERSION")))
                    .build()
                    .map_err(|e| NormaError::transport(e, "building the HTTP client"))?;
                (c, Some(timeout))
            }
        };
        Ok(NormaClient {
            transport: Arc::new(Transport {
                http,
                base: base.as_str().trim_end_matches('/').to_owned(),
                auth,
                headers,
                timeout,
                max_retries: self.max_retries,
            }),
        })
    }
}

/// The `Authorization` value for `token`, marked sensitive so that it is
/// never printed nor HPACK-indexed.
fn bearer(token: &str) -> Result<HeaderValue> {
    let mut value = HeaderValue::try_from(join("Bearer ", &[token]))
        .map_err(|_| NormaError::config("token: not a valid HTTP header value".to_owned()))?;
    value.set_sensitive(true);
    Ok(value)
}

/// Query of `GET /v1/databases`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListDatabasesOptions {
    /// Only names starting with this prefix.
    pub prefix: Option<String>,
    /// Page size of each request.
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

    /// Sets the page size.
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

    fn query(&self, cursor: Option<&str>) -> Vec<(&'static str, String)> {
        let mut q = Vec::with_capacity(4);
        if let Some(p) = &self.prefix {
            q.push(("prefix", p.clone()));
        }
        if let Some(c) = cursor {
            q.push(("cursor", c.to_owned()));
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

/// A client for one `normad` deployment. Cheap to clone.
///
/// Its `Debug` output never shows the bearer token or header values.
#[derive(Clone, Debug)]
pub struct NormaClient {
    transport: Arc<Transport>,
}

impl NormaClient {
    /// A builder for a client of `base_url` (e.g. `http://127.0.0.1:7700`).
    #[must_use = "a builder does nothing until `build` is called"]
    pub fn builder(base_url: impl Into<String>) -> NormaClientBuilder {
        NormaClientBuilder {
            base_url: base_url.into(),
            token: None,
            timeout: None,
            max_retries: DEFAULT_MAX_RETRIES,
            headers: Vec::new(),
            http: None,
        }
    }

    /// A client with a token and default settings.
    ///
    /// # Errors
    ///
    /// As [`NormaClientBuilder::build`].
    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        Self::builder(base_url).token(token).build()
    }

    /// Database `name`.
    #[must_use]
    pub fn database(&self, name: impl Into<String>) -> Database {
        let name = name.into();
        Database::new(Arc::new(DbTarget {
            transport: Arc::clone(&self.transport),
            prefix: join("/v1/db/", &[&enc(&name)]),
            name,
        }))
    }

    async fn health_at(&self, path: &str) -> Result<HealthStatus> {
        match self
            .transport
            .send(&Call::new(Method::GET, path.to_owned(), Safety::Probe))
            .await
        {
            Ok(r) => Ok(HealthStatus {
                ok: true,
                status: r.status.as_u16(),
                body: parse_loose(&r.response.data),
            }),
            Err(e) => match e.status() {
                Some(status) => Ok(HealthStatus {
                    ok: false,
                    status,
                    body: Value::String(e.message().to_owned()),
                }),
                None => Err(e),
            },
        }
    }

    /// `GET /v1/healthz`. An HTTP error status is `ok: false`, not an error.
    ///
    /// # Errors
    ///
    /// Transport failures.
    pub async fn health(&self) -> Result<HealthStatus> {
        self.health_at("/v1/healthz").await
    }

    /// `GET /v1/readyz`. An HTTP error status is `ok: false`, not an error.
    ///
    /// # Errors
    ///
    /// Transport failures.
    pub async fn ready(&self) -> Result<HealthStatus> {
        self.health_at("/v1/readyz").await
    }

    /// `GET /metrics`: the Prometheus text exposition.
    ///
    /// # Errors
    ///
    /// `not_found` when metrics are disabled; transport failures.
    pub async fn metrics(&self) -> Result<String> {
        let reply = self
            .transport
            .send(&Call::get("/metrics".to_owned()))
            .await?;
        Ok(reply.response.data)
    }

    /// `POST /v1/databases`: creates a database with a pack.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty name or pack; API errors.
    pub async fn create_database(&self, req: &CreateDatabaseRequest) -> Result<DatabaseCreated> {
        if req.name.is_empty() || req.pack_toml.is_empty() {
            return Err(NormaError::invalid(
                "create_database: name and pack_toml are required",
            ));
        }
        let call = Call::write(Method::POST, "/v1/databases".to_owned(), Body::json(req)?);
        Ok(self.transport.json(&call).await?.data)
    }

    /// `GET /v1/databases`: every database the caller may use, sorted by
    /// name, following `next_cursor`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_databases(&self, opts: &ListDatabasesOptions) -> Result<Vec<DatabaseEntry>> {
        let mut cursor: Option<String> = None;
        let mut out = Vec::new();
        loop {
            let call = Call::get("/v1/databases".to_owned()).query(opts.query(cursor.as_deref()));
            let page: DatabaseList = self.transport.json(&call).await?.data;
            out.extend(page.databases);
            match page.next_cursor {
                Some(c) if Some(&c) != cursor.as_ref() => cursor = Some(c),
                _ => return Ok(out),
            }
        }
    }

    /// `GET /v1/databases/{db}`: the database's head and this process's
    /// state for it.
    ///
    /// # Errors
    ///
    /// `not_found` and other API errors.
    pub async fn get_database(&self, name: &str) -> Result<DatabaseInfo> {
        Ok(self
            .transport
            .json(&Call::get(databases_path(name, "")))
            .await?
            .data)
    }

    /// `DELETE /v1/databases/{db}`: unmounts the database and, with
    /// `delete_data`, deletes every object of it (needs a `db_root` with
    /// `allow_delete`).
    ///
    /// Deleting data first waits out the server's write fence (see
    /// `docs/semantics.md`), about 75 s with the default settings, so that
    /// request may run for up to [`DELETE_DATA_TIMEOUT`], or the client's
    /// own timeout when longer. A client built on a custom
    /// [`http_client`](NormaClientBuilder::http_client) keeps that client's
    /// timeout.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn delete_database(&self, name: &str, delete_data: bool) -> Result<DatabaseDeleted> {
        let body = serde_json::json!({"confirm_database": name, "delete_data": delete_data});
        let timeout = if delete_data {
            self.transport.at_least(DELETE_DATA_TIMEOUT)
        } else {
            None
        };
        let call = Call::write(Method::DELETE, databases_path(name, ""), Body::json(&body)?)
            .timeout(timeout);
        Ok(self.transport.json(&call).await?.data)
    }

    /// `POST /v1/databases/{db}/mount`: serves an existing database.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty storage URL; API errors.
    pub async fn mount_database(
        &self,
        name: &str,
        req: &MountDatabaseRequest,
    ) -> Result<DatabaseMounted> {
        if req.storage.is_empty() {
            return Err(NormaError::invalid("mount_database: storage is required"));
        }
        let call = Call::write(
            Method::POST,
            databases_path(name, "/mount"),
            Body::json(req)?,
        );
        Ok(self.transport.json(&call).await?.data)
    }

    /// `POST /v1/databases/{db}/unmount`: stops serving a database; its
    /// data stays in the store.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn unmount_database(&self, name: &str) -> Result<DatabaseUnmounted> {
        let call = Call::write(
            Method::POST,
            databases_path(name, "/unmount"),
            Body::empty_object(),
        );
        Ok(self.transport.json(&call).await?.data)
    }
}

fn parse_loose(text: &str) -> Value {
    if text.trim().is_empty() {
        return Value::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

/// `/v1/databases/{name}` followed by `suffix`.
fn databases_path(name: &str, suffix: &str) -> String {
    join("/v1/databases/", &[&enc(name), suffix])
}
