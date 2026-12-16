//! The HTTP client (spec 08 §4).

use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use url::Url;

use crate::batch::{BatchClient, BatchOptions};
use crate::error::{code_for_status, ErrorBody, NormaClientError, Result};
use crate::system_of_record::{
    CreateDatabaseRequest, CreateDraftRequest, CreateVersionRequest, DatabaseDeleted,
    DatabaseEntry, DatabaseInfo, DatabaseList, DatabaseMounted, DatabaseUnmounted, Draft,
    DraftCreated, DraftDeleted, DraftPreview, DraftSummary, InteractiveReviewsRequest,
    ListDatabasesOptions, MountDatabaseRequest, MutateRequest, MutationOutcome, RetractRequest,
    SaveDraftRequest, StatePatchRequest, SyncOutcome, SyncRequest,
};
use crate::types::{
    AuditRecord, ChangeRow, ChangesResponse, CommitOutcome, CommitResult, CompactReport,
    CompactRequest, CreatePinRequest, DatabaseCreated, EdgeId, EraseRequest, EvidencePack,
    HeadResponse, HealthStatus, LookupCurrentVersion, LookupHistoryVersion, LookupRequest,
    LookupResponse, OpenBatchRequest, PackInfo, Pin, QueryRequest, QueryResult, ReplayRequest,
    ReplayResponse, ReviewsOutcome, ReviewsRequest, RollbackRequest, ScanEdgeRow, ScanMentionRow,
    ScanRequest, ScanResponse, ScanRow, ScanTarget, SettingsInfo, TextRequest, TextResponse,
    TraverseEntry, TraverseRequest, TraverseResponse, Tx, VerifyCheck, VerifyReport, VersionId,
};

/// `x-normadb-tx`: the commit served.
pub const TX_HEADER: &str = "x-normadb-tx";
/// `x-normadb-request-id`.
pub const REQUEST_ID_HEADER: &str = "x-normadb-request-id";
/// `Idempotency-Key`: makes an interactive write idempotent (spec 08 §6.5).
pub const IDEMPOTENCY_HEADER: &str = "idempotency-key";
/// The longest idempotency key, in bytes.
pub const MAX_IDEMPOTENCY_KEY: usize = 128;

/// The default per-request timeout.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Shown in place of secrets (bearer tokens, header values) by `Debug`.
const REDACTED: &str = "[redacted]";

/// A request body.
pub(crate) enum Body {
    None,
    Json(Vec<u8>),
    Raw {
        bytes: Vec<u8>,
        content_type: &'static str,
    },
}

impl Body {
    pub(crate) fn json<T: Serialize + ?Sized>(v: &T) -> Result<Self> {
        Ok(Self::Json(serde_json::to_vec(v)?))
    }
}

/// A successful response.
pub(crate) struct RawResponse {
    pub(crate) status: StatusCode,
    pub(crate) text: String,
}

pub(crate) struct Transport {
    http: reqwest::Client,
    /// The base URL without its trailing `/`, ready for a path to be
    /// appended.
    base: String,
    /// `Authorization: Bearer …`, marked sensitive.
    auth: Option<HeaderValue>,
    headers: HeaderMap,
}

impl std::fmt::Debug for Transport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transport")
            .field("base", &redact_url(&self.base))
            .field("auth", &self.auth.as_ref().map(|_| REDACTED))
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl Transport {
    fn url(&self, path: &str, query: &[(&str, String)]) -> Result<Url> {
        let mut joined = String::with_capacity(self.base.len() + path.len());
        joined.push_str(&self.base);
        joined.push_str(path);
        let mut u = Url::parse(&joined)
            .map_err(|e| NormaClientError::InvalidUrl(format!("{joined}: {e}")))?;
        if !query.is_empty() {
            let mut q = u.query_pairs_mut();
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        Ok(u)
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Body,
    ) -> Result<RawResponse> {
        self.send_keyed(method, path, query, body, None).await
    }

    /// As [`send`](Self::send), with an optional `Idempotency-Key` header.
    pub(crate) async fn send_keyed(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Body,
        idempotency_key: Option<&str>,
    ) -> Result<RawResponse> {
        let url = self.url(path, query)?;
        let mut rb = self
            .http
            .request(method.clone(), url)
            .headers(self.headers.clone())
            .header(ACCEPT, "application/json");
        if let Some(auth) = &self.auth {
            rb = rb.header(AUTHORIZATION, auth.clone());
        }
        if let Some(key) = idempotency_key {
            rb = rb.header(IDEMPOTENCY_HEADER, idempotency_value(key)?);
        }
        rb = match body {
            Body::None => rb,
            Body::Json(b) => rb.header(CONTENT_TYPE, "application/json").body(b),
            Body::Raw {
                bytes,
                content_type,
            } => rb.header(CONTENT_TYPE, content_type).body(bytes),
        };
        let res = rb
            .send()
            .await
            .map_err(|e| map_transport(e, &method, path))?;
        let status = res.status();
        let tx = res
            .headers()
            .get(TX_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let request_id = res
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let text = res
            .text()
            .await
            .map_err(|e| map_transport(e, &method, path))?;
        if !status.is_success() {
            return Err(api_error(status.as_u16(), &text, request_id, tx));
        }
        Ok(RawResponse { status, text })
    }

    pub(crate) async fn json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Body,
    ) -> Result<T> {
        self.json_keyed(method, path, query, body, None).await
    }

    /// As [`json`](Self::json), with an optional `Idempotency-Key` header.
    pub(crate) async fn json_keyed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Body,
        idempotency_key: Option<&str>,
    ) -> Result<T> {
        let res = self
            .send_keyed(method, path, query, body, idempotency_key)
            .await?;
        let text = if res.text.trim().is_empty() {
            "null"
        } else {
            res.text.as_str()
        };
        Ok(serde_json::from_str(text)?)
    }
}

/// Checks an idempotency key locally (1 to 128 printable ASCII characters,
/// spec 08 §6.5) and makes it a header value.
fn idempotency_value(key: &str) -> Result<HeaderValue> {
    let ok = !key.is_empty()
        && key.len() <= MAX_IDEMPOTENCY_KEY
        && key.bytes().all(|b| b == b' ' || b.is_ascii_graphic());
    if !ok {
        return Err(invalid_key());
    }
    HeaderValue::from_str(key).map_err(|_| invalid_key())
}

#[cold]
#[inline(never)]
fn invalid_key() -> NormaClientError {
    NormaClientError::Validation(format!(
        "an idempotency key is 1 to {MAX_IDEMPOTENCY_KEY} printable ASCII characters"
    ))
}

#[cold]
#[inline(never)]
fn map_transport(e: reqwest::Error, method: &Method, path: &str) -> NormaClientError {
    if e.is_timeout() {
        NormaClientError::Timeout(format!("{method} {path}: {e}"))
    } else {
        NormaClientError::Http(e)
    }
}

/// Builds an API error from a non-2xx response (spec 08 §8).
#[cold]
#[inline(never)]
pub(crate) fn api_error(
    status: u16,
    text: &str,
    request_id: Option<String>,
    tx: Option<u64>,
) -> NormaClientError {
    #[derive(serde::Deserialize)]
    struct Envelope {
        error: ErrorBody,
    }
    match serde_json::from_str::<Envelope>(text) {
        Ok(Envelope { error }) => NormaClientError::Api {
            status,
            code: error.code,
            message: error.message,
            details: error.details,
            request_id,
            tx,
        },
        Err(_) => NormaClientError::Api {
            status,
            code: code_for_status(status).to_owned(),
            message: match text.trim() {
                "" => format!("HTTP {status}"),
                trimmed => trimmed.to_owned(),
            },
            details: Vec::new(),
            request_id,
            tx,
        },
    }
}

/// Percent-encodes a path segment (RFC 3986 unreserved characters pass).
fn enc(seg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(seg.len());
    for b in seg.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(char::from(b));
            }
            _ => {
                out.push('%');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 0x0f)]));
            }
        }
    }
    out
}

/// Builds a [`NormaClient`].
///
/// Its `Debug` output never shows the bearer token, header values or a
/// password in the base URL.
pub struct NormaClientBuilder {
    base_url: String,
    token: Option<String>,
    timeout: Option<Duration>,
    headers: Vec<(String, String)>,
    http: Option<reqwest::Client>,
}

impl std::fmt::Debug for NormaClientBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NormaClientBuilder")
            .field("base_url", &redact_url(&self.base_url))
            .field("token", &self.token.as_ref().map(|_| REDACTED))
            .field("timeout", &self.timeout)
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

/// `url` with any password replaced, for `Debug` output.
pub(crate) fn redact_url(url: &str) -> std::borrow::Cow<'_, str> {
    match Url::parse(url) {
        Ok(mut u) if u.password().is_some() => match u.set_password(Some("redacted")) {
            Ok(()) => std::borrow::Cow::Owned(u.into()),
            Err(()) => std::borrow::Cow::Borrowed(REDACTED),
        },
        _ => std::borrow::Cow::Borrowed(url),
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
    /// [`InvalidUrl`](NormaClientError::InvalidUrl) for a bad base URL,
    /// header or token (one that is not a valid header value);
    /// [`Http`](NormaClientError::Http) when the HTTP client cannot be built.
    pub fn build(self) -> Result<NormaClient> {
        let base = Url::parse(&self.base_url).map_err(|e| {
            NormaClientError::InvalidUrl(format!("{}: {e}", redact_url(&self.base_url)))
        })?;
        if base.cannot_be_a_base() || !matches!(base.scheme(), "http" | "https") {
            return Err(NormaClientError::InvalidUrl(format!(
                "{}: expected an http(s) base URL",
                redact_url(&self.base_url)
            )));
        }
        let mut headers = HeaderMap::with_capacity(self.headers.len());
        for (k, v) in &self.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| NormaClientError::InvalidUrl(format!("header {k:?}: {e}")))?;
            let value = HeaderValue::from_str(v)
                .map_err(|e| NormaClientError::InvalidUrl(format!("header {k:?}: {e}")))?;
            headers.insert(name, value);
        }
        let auth = self.token.as_deref().map(bearer).transpose()?;
        let http = match self.http {
            Some(c) => c,
            None => reqwest::Client::builder()
                .timeout(self.timeout.unwrap_or(DEFAULT_TIMEOUT))
                .user_agent(concat!("normadb-client-rust/", env!("CARGO_PKG_VERSION")))
                .build()?,
        };
        Ok(NormaClient {
            transport: Arc::new(Transport {
                http,
                base: base.as_str().trim_end_matches('/').to_owned(),
                auth,
                headers,
            }),
        })
    }
}

/// The `Authorization` value for `token`, marked sensitive so that it is
/// never printed nor HPACK-indexed.
fn bearer(token: &str) -> Result<HeaderValue> {
    const PREFIX: &str = "Bearer ";
    let mut raw = String::with_capacity(PREFIX.len() + token.len());
    raw.push_str(PREFIX);
    raw.push_str(token);
    let mut value = HeaderValue::try_from(raw).map_err(|_| {
        NormaClientError::InvalidUrl("token: not a valid HTTP header value".to_owned())
    })?;
    value.set_sensitive(true);
    Ok(value)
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

    /// A client for database `name`.
    #[must_use]
    pub fn database(&self, name: impl Into<String>) -> DatabaseClient {
        const PREFIX: &str = "/v1/db/";
        let name = name.into();
        let encoded = enc(&name);
        let mut db_path = String::with_capacity(PREFIX.len() + encoded.len());
        db_path.push_str(PREFIX);
        db_path.push_str(&encoded);
        DatabaseClient {
            transport: Arc::clone(&self.transport),
            db_path,
            name,
            batch_options: BatchOptions::default(),
        }
    }

    async fn health(&self, path: &str) -> Result<HealthStatus> {
        match self
            .transport
            .send(Method::GET, path, &[], Body::None)
            .await
        {
            Ok(r) => Ok(HealthStatus {
                ok: true,
                status: r.status.as_u16(),
                body: parse_loose(&r.text),
            }),
            Err(NormaClientError::Api {
                status, message, ..
            }) => Ok(HealthStatus {
                ok: false,
                status,
                body: Value::String(message),
            }),
            Err(e) => Err(e),
        }
    }

    /// `GET /v1/healthz`. An HTTP error status is `ok: false`, not an error.
    ///
    /// # Errors
    ///
    /// Transport failures.
    pub async fn healthz(&self) -> Result<HealthStatus> {
        self.health("/v1/healthz").await
    }

    /// `GET /v1/readyz`. An HTTP error status is `ok: false`, not an error.
    ///
    /// # Errors
    ///
    /// Transport failures.
    pub async fn readyz(&self) -> Result<HealthStatus> {
        self.health("/v1/readyz").await
    }

    /// `GET /metrics`: the Prometheus text exposition.
    ///
    /// # Errors
    ///
    /// `not_found` when metrics are disabled; transport failures.
    pub async fn metrics(&self) -> Result<String> {
        Ok(self
            .transport
            .send(Method::GET, "/metrics", &[], Body::None)
            .await?
            .text)
    }

    /// `POST /v1/databases`: creates a database with a pack.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty name or pack; API errors.
    pub async fn create_database(
        &self,
        name: &str,
        pack_toml: &str,
        settings: Option<Value>,
    ) -> Result<DatabaseCreated> {
        if name.is_empty() || pack_toml.is_empty() {
            return Err(NormaClientError::Validation(
                "create_database: name and pack_toml are required".into(),
            ));
        }
        let mut body = serde_json::json!({"name": name, "pack_toml": pack_toml});
        if let Some(s) = settings {
            body["settings"] = s;
        }
        self.transport
            .json(Method::POST, "/v1/databases", &[], Body::json(&body)?)
            .await
    }

    /// `POST /v1/databases` with every option: `storage_url`, `settings`
    /// and `start_committer`.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty name or pack; API errors.
    pub async fn create_database_with(
        &self,
        req: &CreateDatabaseRequest,
    ) -> Result<DatabaseCreated> {
        if req.name.is_empty() || req.pack_toml.is_empty() {
            return Err(NormaClientError::Validation(
                "create_database: name and pack_toml are required".into(),
            ));
        }
        self.transport
            .json(Method::POST, "/v1/databases", &[], Body::json(req)?)
            .await
    }

    /// `GET /v1/databases`: one page of the databases the caller may use,
    /// sorted by name.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_databases(&self, opts: &ListDatabasesOptions) -> Result<DatabaseList> {
        self.transport
            .json(Method::GET, "/v1/databases", &opts.query(), Body::None)
            .await
    }

    /// Every database the caller may use, following `next_cursor`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_all_databases(
        &self,
        opts: &ListDatabasesOptions,
    ) -> Result<Vec<DatabaseEntry>> {
        let mut o = opts.clone();
        let mut out = Vec::new();
        loop {
            let page = self.list_databases(&o).await?;
            out.extend(page.databases);
            match page.next_cursor {
                Some(c) if Some(&c) != o.cursor.as_ref() => o.cursor = Some(c),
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
        self.transport
            .json(Method::GET, &databases_path(name, ""), &[], Body::None)
            .await
    }

    /// `DELETE /v1/databases/{db}`: unmounts the database and, with
    /// `delete_data`, deletes every object of it (needs a `db_root` with
    /// `allow_delete`).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn delete_database(&self, name: &str, delete_data: bool) -> Result<DatabaseDeleted> {
        let body = serde_json::json!({"confirm_database": name, "delete_data": delete_data});
        self.transport
            .json(
                Method::DELETE,
                &databases_path(name, ""),
                &[],
                Body::json(&body)?,
            )
            .await
    }

    /// `POST /v1/databases/{db}/mount`: serves an existing database.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty storage URL; API errors.
    pub async fn mount_database(
        &self,
        name: &str,
        req: &MountDatabaseRequest,
    ) -> Result<DatabaseMounted> {
        if req.storage.is_empty() {
            return Err(NormaClientError::Validation(
                "mount_database: storage is required".into(),
            ));
        }
        self.transport
            .json(
                Method::POST,
                &databases_path(name, "/mount"),
                &[],
                Body::json(req)?,
            )
            .await
    }

    /// `POST /v1/databases/{db}/unmount`: stops serving a database; its data
    /// stays in the store.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn unmount_database(&self, name: &str) -> Result<DatabaseUnmounted> {
        self.transport
            .json(
                Method::POST,
                &databases_path(name, "/unmount"),
                &[],
                Body::json(&serde_json::json!({}))?,
            )
            .await
    }
}

/// `/v1/databases/{name}` followed by `suffix`.
fn databases_path(name: &str, suffix: &str) -> String {
    const PREFIX: &str = "/v1/databases/";
    let encoded = enc(name);
    let mut p = String::with_capacity(PREFIX.len() + encoded.len() + suffix.len());
    p.push_str(PREFIX);
    p.push_str(&encoded);
    p.push_str(suffix);
    p
}

fn parse_loose(text: &str) -> Value {
    if text.trim().is_empty() {
        return Value::Null;
    }
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

/// A client for one database. Cheap to clone.
#[derive(Clone, Debug)]
pub struct DatabaseClient {
    pub(crate) transport: Arc<Transport>,
    pub(crate) db_path: String,
    name: String,
    batch_options: BatchOptions,
}

impl DatabaseClient {
    /// The database name.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The same client with other default batch options (validation,
    /// upload chunk size, polling).
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn with_batch_options(mut self, opts: BatchOptions) -> Self {
        self.batch_options = opts;
        self
    }

    /// The database path followed by `suffix`.
    fn path(&self, suffix: &str) -> String {
        let mut p = String::with_capacity(self.db_path.len() + suffix.len());
        p.push_str(&self.db_path);
        p.push_str(suffix);
        p
    }

    async fn post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let body = Body::json(body)?;
        self.transport
            .json(Method::POST, &self.path(path), &[], body)
            .await
    }

    async fn post_keyed<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T> {
        let body = Body::json(body)?;
        self.transport
            .json_keyed(method, &self.path(path), &[], body, idempotency_key)
            .await
    }

    async fn get<T: DeserializeOwned>(&self, path: &str, query: &[(&str, String)]) -> Result<T> {
        self.transport
            .json(Method::GET, &self.path(path), query, Body::None)
            .await
    }

    /// `POST /query`: runs a query and returns its `EvidencePack`.
    ///
    /// # Errors
    ///
    /// `Validation` without `query.text` or `query.vectors`; API errors.
    pub async fn query(&self, req: &QueryRequest) -> Result<EvidencePack> {
        Ok(self.query_with_explain(req).await?.pack)
    }

    /// `POST /query`, keeping the explain report (set `explain`). The
    /// report is outside `result_sha256` and never part of the pack.
    ///
    /// # Errors
    ///
    /// As [`query`](Self::query).
    pub async fn query_with_explain(&self, req: &QueryRequest) -> Result<QueryResult> {
        if req.query.text.is_none() && req.query.vectors.is_empty() {
            return Err(NormaClientError::Validation(
                "query: at least one of query.text and query.vectors is required".into(),
            ));
        }
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        self.post("/query", req).await
    }

    /// The audit record of `pack`, which answered `request` (spec 06 §9).
    #[must_use]
    pub fn audit_record(&self, pack: &EvidencePack, request: &QueryRequest) -> AuditRecord {
        AuditRecord::new(pack, request)
    }

    /// `POST /lookup`. With `history: true` versions are
    /// [`LookupVersion::History`](crate::types::LookupVersion::History), otherwise
    /// [`LookupVersion::Current`](crate::types::LookupVersion::Current).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn lookup(&self, req: &LookupRequest) -> Result<LookupResponse> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        self.post("/lookup", req).await
    }

    /// `POST /lookup` with `history: false`: the effective versions, typed.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn lookup_current(
        &self,
        req: &LookupRequest,
    ) -> Result<LookupResponse<LookupCurrentVersion>> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        let mut r = req.clone();
        r.history = false;
        self.post("/lookup", &r).await
    }

    /// `POST /lookup` with `history: true`: every visible version asserted
    /// at or before the cutoff, void versions included, typed.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn lookup_history(
        &self,
        req: &LookupRequest,
    ) -> Result<LookupResponse<LookupHistoryVersion>> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        let mut r = req.clone();
        r.history = true;
        self.post("/lookup", &r).await
    }

    /// `POST /text`: fetches exact spans.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn text(&self, req: &TextRequest) -> Result<TextResponse> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        self.post("/text", req).await
    }

    /// `POST /traverse`: one hop of adjacency.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn traverse(&self, req: &TraverseRequest) -> Result<TraverseResponse> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        self.post("/traverse", req).await
    }

    /// Every traverse entry, following `next_cursor` page by page.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn traverse_all(&self, req: &TraverseRequest) -> Result<Vec<TraverseEntry>> {
        let mut r = req.clone();
        let mut out = Vec::new();
        loop {
            let page = self.traverse(&r).await?;
            out.extend(page.entries);
            match page.next_cursor {
                Some(c) if Some(&c) != r.cursor.as_ref() => r.cursor = Some(c),
                _ => return Ok(out),
            }
        }
    }

    /// `POST /scan`: one page of an exhaustive, ordered and counted read.
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed `assertion_cutoff`; API errors.
    pub async fn scan(&self, req: &ScanRequest) -> Result<ScanResponse> {
        check_cutoff(req.read.assertion_cutoff.as_deref())?;
        self.post("/scan", req).await
    }

    /// Every scan row, following `next_cursor` page by page. The first
    /// page pins the commit and day the later pages read.
    ///
    /// # Errors
    ///
    /// As [`scan`](Self::scan).
    pub async fn scan_all(&self, req: &ScanRequest) -> Result<Vec<ScanRow>> {
        let mut r = req.clone();
        r.target = None;
        self.scan_pages(r, |p| p.rows).await
    }

    /// Every row of an edge scan (`target: edges`), following `next_cursor`.
    ///
    /// # Errors
    ///
    /// As [`scan`](Self::scan).
    pub async fn scan_all_edges(&self, req: &ScanRequest) -> Result<Vec<ScanEdgeRow>> {
        let r = req.clone().target(ScanTarget::Edges);
        self.scan_pages(r, |p| p.edges.unwrap_or_default()).await
    }

    /// Every row of a mention scan (`target: mentions`), following
    /// `next_cursor`.
    ///
    /// # Errors
    ///
    /// As [`scan`](Self::scan).
    pub async fn scan_all_mentions(&self, req: &ScanRequest) -> Result<Vec<ScanMentionRow>> {
        let r = req.clone().target(ScanTarget::Mentions);
        self.scan_pages(r, |p| p.mentions.unwrap_or_default()).await
    }

    async fn scan_pages<T>(
        &self,
        mut r: ScanRequest,
        rows: impl Fn(ScanResponse) -> Vec<T> + Send,
    ) -> Result<Vec<T>> {
        let mut out = Vec::new();
        loop {
            let page = self.scan(&r).await?;
            let next = page.next_cursor.clone();
            out.extend(rows(page));
            let current = r.page.as_ref().and_then(|p| p.cursor.as_ref());
            match next {
                Some(c) if Some(&c) != current => {
                    r.page.get_or_insert_with(Default::default).cursor = Some(c);
                }
                _ => return Ok(out),
            }
        }
    }

    /// `POST /replay`: replays a recorded query. `matches` is set when
    /// `expect_result_sha256` is.
    ///
    /// # Errors
    ///
    /// `replay_unavailable` and other API errors.
    pub async fn replay(&self, req: &ReplayRequest) -> Result<ReplayResponse> {
        check_cutoff(req.request.read.assertion_cutoff.as_deref())?;
        self.post("/replay", req).await
    }

    /// Replays an [`AuditRecord`].
    ///
    /// # Errors
    ///
    /// As [`replay`](Self::replay).
    pub async fn replay_audit(&self, record: &AuditRecord) -> Result<ReplayResponse> {
        self.replay(&record.to_replay_request()).await
    }

    /// `GET /head`: head commit, pack, settings.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn head(&self) -> Result<HeadResponse> {
        self.get("/head", &[]).await
    }

    /// `GET /changes`: change-log rows after `from_tx`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn changes(
        &self,
        from_tx: Option<Tx>,
        limit: Option<u32>,
    ) -> Result<ChangesResponse> {
        let mut q = Vec::with_capacity(2);
        if let Some(t) = from_tx {
            q.push(("from_tx", t.to_string()));
        }
        if let Some(l) = limit {
            q.push(("limit", l.to_string()));
        }
        self.get("/changes", &q).await
    }

    /// Every change-log row after `from_tx`, following the cursor until
    /// caught up.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn changes_all(&self, from_tx: Option<Tx>) -> Result<Vec<ChangeRow>> {
        let mut from = from_tx;
        let mut out = Vec::new();
        loop {
            let page = self.changes(from, None).await?;
            let empty = page.changes.is_empty();
            out.extend(page.changes);
            match page.next_from_tx {
                Some(n) if !empty && Some(n) != from => from = Some(n),
                _ => return Ok(out),
            }
        }
    }

    /// `GET /manifests/{tx}` (audit).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn manifest(&self, tx: Tx) -> Result<Value> {
        self.get(&format!("/manifests/{tx}"), &[]).await
    }

    /// `GET /views/{tx}` (audit): canonical file list for external engines.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn view(&self, tx: Tx) -> Result<Value> {
        self.get(&format!("/views/{tx}"), &[]).await
    }

    /// `POST /batches`: opens a batch.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty producer; API errors.
    pub async fn open_batch(&self, req: &OpenBatchRequest) -> Result<BatchClient> {
        if req.producer.trim().is_empty() {
            return Err(NormaClientError::Validation(
                "open_batch: producer is required".into(),
            ));
        }
        #[derive(serde::Deserialize)]
        struct Opened {
            batch_id: String,
        }
        let o: Opened = self.post("/batches", req).await?;
        Ok(self.attach_batch(o.batch_id))
    }

    /// A client for an existing batch, e.g. to poll it from another process.
    #[must_use]
    pub fn attach_batch(&self, batch_id: impl Into<String>) -> BatchClient {
        BatchClient::new(
            Arc::clone(&self.transport),
            &self.db_path,
            batch_id.into(),
            self.batch_options.clone(),
        )
    }

    /// Opens a batch, lets `fill` add records, then commits it and waits
    /// for the result. When `fill` returns an error the batch is discarded
    /// and the error returned.
    ///
    /// ```no_run
    /// # async fn f(db: normadb_client::DatabaseClient) -> normadb_client::Result<()> {
    /// use normadb_client::*;
    /// let out = db
    ///     .with_batch(OpenBatchRequest::new("extractor"), async |b: &mut BatchClient| {
    ///         b.add_node(InputNode::new("/us/ny/lab/s201", "statute_section", "us/ny"))?;
    ///         Ok::<_, NormaClientError>(())
    ///     })
    ///     .await?;
    /// println!("committed tx {}", out.tx);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// `fill`'s error, `BatchRejected`, `Timeout`, API errors.
    pub async fn with_batch<E, F>(&self, req: OpenBatchRequest, fill: F) -> Result<CommitOutcome, E>
    where
        E: From<NormaClientError>,
        F: AsyncFnOnce(&mut BatchClient) -> Result<(), E>,
    {
        let mut b = self.open_batch(&req).await?;
        if let Err(e) = fill(&mut b).await {
            let _best_effort_discard = b.discard().await;
            return Err(e);
        }
        Ok(b.commit().await?)
    }

    /// `POST /reviews`: submits reviews and lifecycle changes.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn submit_reviews(&self, req: &ReviewsRequest) -> Result<ReviewsOutcome> {
        self.post("/reviews", req).await
    }

    /// `POST /rollback`: withdraws batches.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn rollback(&self, req: &RollbackRequest) -> Result<CommitResult> {
        self.post("/rollback", req).await
    }

    /// `POST /erase`: erases items.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn erase(&self, req: &EraseRequest) -> Result<CommitResult> {
        self.post("/erase", req).await
    }

    /// `POST /erase` with an `Idempotency-Key`: a repeat with the same key
    /// returns the original commit (`idempotent_replay` in
    /// [`CommitResult::extra`]).
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed key; API errors.
    pub async fn erase_with_key(
        &self,
        req: &EraseRequest,
        idempotency_key: Option<&str>,
    ) -> Result<CommitResult> {
        self.post_keyed(Method::POST, "/erase", req, idempotency_key)
            .await
    }

    /// `POST /reviews` with an idempotency key, `expected_head_tx` and per
    /// review `expect_tx` / `expect_state_hash`, all checked atomically with
    /// the commit.
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed key; `conflict` when a precondition no
    /// longer holds; API errors.
    pub async fn reviews(&self, req: &InteractiveReviewsRequest) -> Result<ReviewsOutcome> {
        self.post_keyed(
            Method::POST,
            "/reviews",
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `POST /mutate`: commits a small batch synchronously.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty request or a malformed key; `conflict`,
    /// `invariant_violation` and other API errors.
    pub async fn mutate(&self, req: &MutateRequest) -> Result<MutationOutcome> {
        if req.row_count() == 0 {
            return Err(NormaClientError::Validation(
                "mutate: the mutation adds no row".into(),
            ));
        }
        self.post_keyed(Method::POST, "/mutate", req, req.idempotency_key.as_deref())
            .await
    }

    /// `POST /versions`: creates one version synchronously; the outcome
    /// carries `version_id`.
    ///
    /// # Errors
    ///
    /// `Validation` unless exactly one of `node` and `node_uri` is set, or
    /// for a malformed key; API errors.
    pub async fn create_version(&self, req: &CreateVersionRequest) -> Result<MutationOutcome> {
        if req.node.is_some() == req.node_uri.is_some() {
            return Err(NormaClientError::Validation(
                "create_version: give exactly one of node and node_uri".into(),
            ));
        }
        self.post_keyed(
            Method::POST,
            "/versions",
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `PATCH /versions/{id}/state`.
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed key; `conflict` when a precondition no
    /// longer holds; API errors.
    pub async fn update_version_state(
        &self,
        version_id: VersionId,
        req: &StatePatchRequest,
    ) -> Result<MutationOutcome> {
        self.post_keyed(
            Method::PATCH,
            &format!("/versions/{version_id}/state"),
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `PATCH /edges/{id}/state`.
    ///
    /// # Errors
    ///
    /// As [`update_version_state`](Self::update_version_state).
    pub async fn update_edge_state(
        &self,
        edge_id: EdgeId,
        req: &StatePatchRequest,
    ) -> Result<MutationOutcome> {
        self.post_keyed(
            Method::PATCH,
            &format!("/edges/{edge_id}/state"),
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `POST /versions/{id}/retract`: sets `lifecycle = retracted`.
    ///
    /// # Errors
    ///
    /// As [`update_version_state`](Self::update_version_state).
    pub async fn retract_version(
        &self,
        version_id: VersionId,
        req: &RetractRequest,
    ) -> Result<MutationOutcome> {
        self.post_keyed(
            Method::POST,
            &format!("/versions/{version_id}/retract"),
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `POST /edges/{id}/retract`: sets `lifecycle = retracted`.
    ///
    /// # Errors
    ///
    /// As [`update_version_state`](Self::update_version_state).
    pub async fn retract_edge(
        &self,
        edge_id: EdgeId,
        req: &RetractRequest,
    ) -> Result<MutationOutcome> {
        self.post_keyed(
            Method::POST,
            &format!("/edges/{edge_id}/retract"),
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `POST /drafts`: saves a new work-in-progress draft (no commit).
    ///
    /// # Errors
    ///
    /// `conflict` when the draft ID exists; API errors.
    pub async fn create_draft(&self, req: &CreateDraftRequest) -> Result<DraftCreated> {
        self.post("/drafts", req).await
    }

    /// `GET /drafts`: the drafts the caller may see, without payloads.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_drafts(&self) -> Result<Vec<DraftSummary>> {
        #[derive(serde::Deserialize)]
        struct Drafts {
            drafts: Vec<DraftSummary>,
        }
        Ok(self.get::<Drafts>("/drafts", &[]).await?.drafts)
    }

    /// `GET /drafts/{id}`: a draft with its payload.
    ///
    /// # Errors
    ///
    /// `not_found` (also for a draft the caller may not see); API errors.
    pub async fn get_draft(&self, draft_id: &str) -> Result<Draft> {
        self.get(&draft_path(draft_id, ""), &[]).await
    }

    /// `PUT /drafts/{id}`: replaces revision `expect_rev`.
    ///
    /// # Errors
    ///
    /// `conflict` (rule `expect_rev`) when the draft changed; API errors.
    pub async fn save_draft(&self, draft_id: &str, req: &SaveDraftRequest) -> Result<DraftSummary> {
        self.post_keyed(Method::PUT, &draft_path(draft_id, ""), req, None)
            .await
    }

    /// `DELETE /drafts/{id}`: discards a draft.
    ///
    /// # Errors
    ///
    /// `not_found` and other API errors.
    pub async fn delete_draft(&self, draft_id: &str) -> Result<DraftDeleted> {
        self.transport
            .json(
                Method::DELETE,
                &self.path(&draft_path(draft_id, "")),
                &[],
                Body::None,
            )
            .await
    }

    /// `POST /drafts/{id}/preview`: validates the draft against the head
    /// without committing it.
    ///
    /// # Errors
    ///
    /// API errors (an invalid draft is `valid: false`, not an error).
    pub async fn preview_draft(&self, draft_id: &str) -> Result<DraftPreview> {
        self.post(&draft_path(draft_id, "/preview"), &serde_json::json!({}))
            .await
    }

    /// `POST /drafts/{id}/preview` with a query: its `EvidencePack` with the
    /// draft as an overlay.
    ///
    /// # Errors
    ///
    /// The draft's violations and other API errors.
    pub async fn preview_draft_query(
        &self,
        draft_id: &str,
        query: &QueryRequest,
    ) -> Result<EvidencePack> {
        self.post(
            &draft_path(draft_id, "/preview"),
            &serde_json::json!({ "query": query }),
        )
        .await
    }

    /// `POST /drafts/{id}/submit`: commits the draft as `POST /mutate`
    /// would and deletes it. The idempotency key defaults to the draft's ID
    /// and revision.
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed key; API errors.
    pub async fn submit_draft(
        &self,
        draft_id: &str,
        idempotency_key: Option<&str>,
    ) -> Result<MutationOutcome> {
        self.post_keyed(
            Method::POST,
            &draft_path(draft_id, "/submit"),
            &serde_json::json!({}),
            idempotency_key,
        )
        .await
    }

    /// `POST /sync`: diffs the declared state against the head and commits
    /// only what differs, through the write-ahead log.
    ///
    /// # Errors
    ///
    /// `Validation` for a malformed key; API errors.
    pub async fn sync(&self, req: &SyncRequest) -> Result<SyncOutcome> {
        self.post_keyed(Method::POST, "/sync", req, req.idempotency_key.as_deref())
            .await
    }

    /// `POST /sync/bulk`: as [`sync`](Self::sync), committed as a bulk
    /// batch without the interactive limits.
    ///
    /// # Errors
    ///
    /// As [`sync`](Self::sync).
    pub async fn sync_bulk(&self, req: &SyncRequest) -> Result<SyncOutcome> {
        self.post_keyed(
            Method::POST,
            "/sync/bulk",
            req,
            req.idempotency_key.as_deref(),
        )
        .await
    }

    /// `GET /pins`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_pins(&self) -> Result<Vec<Pin>> {
        #[derive(serde::Deserialize)]
        struct Pins {
            pins: Vec<Pin>,
        }
        Ok(self.get::<Pins>("/pins", &[]).await?.pins)
    }

    /// `POST /pins`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn create_pin(&self, req: &CreatePinRequest) -> Result<Pin> {
        self.post("/pins", req).await
    }

    /// `DELETE /pins/{id}`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn delete_pin(&self, pin_id: &str) -> Result<()> {
        self.transport
            .send(
                Method::DELETE,
                &self.path(&format!("/pins/{}", enc(pin_id))),
                &[],
                Body::None,
            )
            .await?;
        Ok(())
    }

    /// The pack in force (from `GET /head`).
    ///
    /// # Errors
    ///
    /// API errors; `Validation` when the head carries no pack.
    pub async fn pack(&self) -> Result<PackInfo> {
        let h = self.head().await?;
        let pack = h
            .pack
            .ok_or_else(|| NormaClientError::Validation("head has no pack".into()))?;
        Ok(PackInfo {
            tx: Some(h.tx),
            manifest_sha256: h.manifest_sha256,
            layout_epoch: h.layout_epoch,
            pack,
        })
    }

    /// `PUT /pack`: activates a pack version, given its TOML source.
    ///
    /// # Errors
    ///
    /// `pack_change_forbidden` and other API errors.
    pub async fn update_pack(&self, pack_toml: &str) -> Result<PackInfo> {
        self.transport
            .json(
                Method::PUT,
                &self.path("/pack"),
                &[],
                Body::Raw {
                    bytes: pack_toml.as_bytes().to_vec(),
                    content_type: "application/toml",
                },
            )
            .await
    }

    /// The settings in force (from `GET /head`).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn settings(&self) -> Result<SettingsInfo> {
        let h = self.head().await?;
        Ok(SettingsInfo {
            tx: Some(h.tx),
            manifest_sha256: h.manifest_sha256,
            settings: h.settings.unwrap_or(Value::Null),
        })
    }

    /// `PATCH /settings` with a partial settings document.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn update_settings(&self, patch: &Value) -> Result<SettingsInfo> {
        let body = Body::json(patch)?;
        self.transport
            .json(Method::PATCH, &self.path("/settings"), &[], body)
            .await
    }

    /// `POST /compact`: requests compaction.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn compact(&self, req: &CompactRequest) -> Result<CompactReport> {
        self.post("/compact", req).await
    }

    /// `POST /verify`: runs verification checks (all when `None`).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn verify(&self, checks: Option<&[VerifyCheck]>) -> Result<VerifyReport> {
        match checks {
            None => self.post("/verify", &serde_json::json!({})).await,
            Some(c) => {
                self.post("/verify", &serde_json::json!({ "checks": c }))
                    .await
            }
        }
    }
}

/// `/drafts/{id}` followed by `suffix`.
fn draft_path(draft_id: &str, suffix: &str) -> String {
    const PREFIX: &str = "/drafts/";
    let encoded = enc(draft_id);
    let mut p = String::with_capacity(PREFIX.len() + encoded.len() + suffix.len());
    p.push_str(PREFIX);
    p.push_str(&encoded);
    p.push_str(suffix);
    p
}

/// Checks a read's `assertion_cutoff` locally (spec 08 §5).
fn check_cutoff(cutoff: Option<&str>) -> Result<()> {
    match cutoff {
        Some(d) if !crate::batch::is_day(d) => Err(NormaClientError::Validation(format!(
            "assertion_cutoff {d:?} must be a YYYY-MM-DD day or None"
        ))),
        _ => Ok(()),
    }
}
