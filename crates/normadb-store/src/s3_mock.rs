//! A small, in-process, S3-compatible HTTP server for tests.
//!
//! [`MockS3Server`] listens on `127.0.0.1:0` and speaks the path-style
//! subset of the S3 REST API that `object_store::aws::AmazonS3` uses:
//!
//! * `PUT /{bucket}/{key}`: plain overwrite, or atomic create with
//!   `If-None-Match: *` (`412 Precondition Failed` when the key exists), or
//!   compare-and-swap with `If-Match: <etag>`;
//! * `GET /{bucket}/{key}`: whole object or `Range: bytes=a-b` / `a-` /
//!   `-n` (`206 Partial Content` with `Content-Range`);
//! * `HEAD /{bucket}/{key}`;
//! * `DELETE /{bucket}/{key}` (`204`, also for a missing key) and
//!   `POST /{bucket}?delete` (`DeleteObjects`, which `object_store` uses);
//! * `GET /{bucket}?list-type=2`: `ListObjectsV2` with `prefix`,
//!   `delimiter`, `start-after`, `continuation-token` and `max-keys`,
//!   paginated by [`MockS3Server::set_page_size`];
//! * multipart uploads: `POST /{bucket}/{key}?uploads` (create),
//!   `PUT /{bucket}/{key}?partNumber=N&uploadId=U` (upload part),
//!   `POST /{bucket}/{key}?uploadId=U` (complete, honouring
//!   `If-None-Match: *`), `DELETE /{bucket}/{key}?uploadId=U` (abort,
//!   `404 NoSuchUpload` when unknown) and `GET /{bucket}?uploads`
//!   (`ListMultipartUploads` with `prefix`).
//!
//! Signatures are not checked. Faults can be scripted
//! ([`MockS3Server::inject_faults`]): the next N matching requests answer
//! with the given status before touching any state, which is how a
//! transient `503` / `429` is simulated. [`MockS3Server::stats`] counts
//! requests, bytes served and conditional-put conflicts.
//!
//! Available to other crates through the `s3-mock` feature.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, Method, Request, StatusCode, Uri};
use axum::response::Response;
use axum::Router;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

/// The access key the mock accepts (any key is accepted; this is a
/// convenient constant for clients).
pub const MOCK_ACCESS_KEY: &str = "normadb-test";
/// The secret key matching [`MOCK_ACCESS_KEY`].
pub const MOCK_SECRET_KEY: &str = "normadb-test-secret";
/// The region the mock pretends to be in.
pub const MOCK_REGION: &str = "us-east-1";

#[derive(Clone)]
struct StoredObject {
    data: Bytes,
    e_tag: String,
    last_modified: DateTime<Utc>,
}

struct PendingUpload {
    key: String,
    parts: BTreeMap<u32, StoredObject>,
    initiated: DateTime<Utc>,
}

/// An incomplete multipart upload held by a [`MockS3Server`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockUpload {
    /// The upload ID.
    pub upload_id: String,
    /// The object key it will create.
    pub key: String,
    /// Part numbers received so far, ascending.
    pub parts: Vec<u32>,
}

/// A scripted fault: the next `remaining` requests matching `method` (any
/// method when `None`) and whose key contains `key_contains` answer with
/// `status`.
#[derive(Clone, Debug)]
struct FaultRule {
    method: Option<Method>,
    key_contains: Option<String>,
    status: StatusCode,
    remaining: usize,
}

/// Counters of a [`MockS3Server`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MockS3Stats {
    /// Every HTTP request received, faults included.
    pub requests: u64,
    /// `GET` requests (objects and listings).
    pub gets: u64,
    /// `PUT` requests.
    pub puts: u64,
    /// `HEAD` requests.
    pub heads: u64,
    /// `DELETE` requests.
    pub deletes: u64,
    /// `ListObjectsV2` requests.
    pub lists: u64,
    /// Object bytes served by `GET`.
    pub bytes_read: u64,
    /// Object bytes accepted by `PUT`.
    pub bytes_written: u64,
    /// Conditional `PUT`s rejected with `412`.
    pub put_conflicts: u64,
    /// Requests answered by an injected fault.
    pub faults_injected: u64,
    /// Multipart uploads created.
    pub uploads_created: u64,
    /// Multipart parts accepted.
    pub parts_uploaded: u64,
    /// Multipart uploads completed.
    pub uploads_completed: u64,
    /// Multipart uploads aborted.
    pub uploads_aborted: u64,
}

#[derive(Default)]
struct Counters {
    requests: AtomicU64,
    gets: AtomicU64,
    puts: AtomicU64,
    heads: AtomicU64,
    deletes: AtomicU64,
    lists: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    put_conflicts: AtomicU64,
    faults_injected: AtomicU64,
    uploads_created: AtomicU64,
    parts_uploaded: AtomicU64,
    uploads_completed: AtomicU64,
    uploads_aborted: AtomicU64,
}

struct Inner {
    bucket: String,
    objects: Mutex<BTreeMap<String, StoredObject>>,
    uploads: Mutex<BTreeMap<String, PendingUpload>>,
    next_upload: AtomicU64,
    faults: Mutex<Vec<FaultRule>>,
    page_size: AtomicU64,
    counters: Counters,
}

/// An in-process S3-compatible server; see the module docs. Shuts down when
/// dropped.
pub struct MockS3Server {
    addr: SocketAddr,
    inner: Arc<Inner>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl std::fmt::Debug for MockS3Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockS3Server")
            .field("addr", &self.addr)
            .field("bucket", &self.inner.bucket)
            .finish_non_exhaustive()
    }
}

impl MockS3Server {
    /// Starts a server for `bucket` on `127.0.0.1:0`. Must be called inside
    /// a Tokio runtime; the server runs as a task on it.
    ///
    /// # Errors
    ///
    /// I/O errors binding the local listener.
    pub async fn start(bucket: &str) -> std::io::Result<Self> {
        let inner = Arc::new(Inner {
            bucket: bucket.to_owned(),
            objects: Mutex::new(BTreeMap::new()),
            uploads: Mutex::new(BTreeMap::new()),
            next_upload: AtomicU64::new(1),
            faults: Mutex::new(Vec::new()),
            page_size: AtomicU64::new(1000),
            counters: Counters::default(),
        });
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let app = Router::new()
            .fallback(handle)
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::clone(&inner));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        Ok(Self {
            addr,
            inner,
            shutdown: Some(tx),
        })
    }

    /// The bound address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The endpoint URL, `http://127.0.0.1:<port>`.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The bucket this server serves.
    pub fn bucket(&self) -> &str {
        &self.inner.bucket
    }

    /// Sets the maximum number of keys per `ListObjectsV2` page (default
    /// 1000, like S3). A request's own `max-keys` can only lower it.
    pub fn set_page_size(&self, n: usize) {
        self.inner
            .page_size
            .store(u64::try_from(n.max(1)).unwrap_or(1000), Ordering::Relaxed);
    }

    /// Answers the next `count` requests with `method` (any method when
    /// `None`) with `status` and an S3 XML error body, before touching any
    /// state.
    pub fn inject_faults(&self, method: Option<Method>, status: StatusCode, count: usize) {
        self.inject_faults_for_key(method, None, status, count);
    }

    /// Like [`MockS3Server::inject_faults`], restricted to object keys that
    /// contain `key_contains`.
    pub fn inject_faults_for_key(
        &self,
        method: Option<Method>,
        key_contains: Option<&str>,
        status: StatusCode,
        count: usize,
    ) {
        if count == 0 {
            return;
        }
        self.inner.faults.lock().push(FaultRule {
            method,
            key_contains: key_contains.map(str::to_owned),
            status,
            remaining: count,
        });
    }

    /// Faults scripted but not yet served.
    pub fn pending_faults(&self) -> usize {
        self.inner.faults.lock().iter().map(|f| f.remaining).sum()
    }

    /// Drops every scripted fault.
    pub fn clear_faults(&self) {
        self.inner.faults.lock().clear();
    }

    /// A snapshot of the counters.
    pub fn stats(&self) -> MockS3Stats {
        let c = &self.inner.counters;
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        MockS3Stats {
            requests: l(&c.requests),
            gets: l(&c.gets),
            puts: l(&c.puts),
            heads: l(&c.heads),
            deletes: l(&c.deletes),
            lists: l(&c.lists),
            bytes_read: l(&c.bytes_read),
            bytes_written: l(&c.bytes_written),
            put_conflicts: l(&c.put_conflicts),
            faults_injected: l(&c.faults_injected),
            uploads_created: l(&c.uploads_created),
            parts_uploaded: l(&c.parts_uploaded),
            uploads_completed: l(&c.uploads_completed),
            uploads_aborted: l(&c.uploads_aborted),
        }
    }

    /// Every incomplete multipart upload, sorted by upload ID.
    pub fn uploads(&self) -> Vec<MockUpload> {
        self.inner
            .uploads
            .lock()
            .iter()
            .map(|(id, u)| MockUpload {
                upload_id: id.clone(),
                key: u.key.clone(),
                parts: u.parts.keys().copied().collect(),
            })
            .collect()
    }

    /// Every stored key, sorted.
    pub fn keys(&self) -> Vec<String> {
        self.inner.objects.lock().keys().cloned().collect()
    }

    /// The bytes stored under `key`, if any.
    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.inner.objects.lock().get(key).map(|o| o.data.clone())
    }

    /// Replaces the bytes under `key` behind the client's back (to simulate
    /// corruption or out-of-band writes).
    pub fn put_raw(&self, key: &str, data: Bytes) {
        let obj = new_object(data);
        self.inner.objects.lock().insert(key.to_owned(), obj);
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "in-memory S3 mock object metadata timestamp"
)]
fn new_object(data: Bytes) -> StoredObject {
    let digest = Sha256::digest(&data);
    let e_tag = format!("\"{}\"", hex32(&digest[..16]));
    StoredObject {
        data,
        e_tag,
        last_modified: Utc::now(),
    }
}

fn hex32(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        s.push(char::from(HEX[usize::from(b >> 4)]));
        s.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    s
}

/// Appends formatted text to `out` without an intermediate `String`
/// (`mem-write-over-format`). `fmt::Write` for `String` never fails, so the
/// result carries no information.
fn push_fmt(out: &mut String, args: std::fmt::Arguments<'_>) {
    use std::fmt::Write as _;
    if out.write_fmt(args).is_err() {
        debug_assert!(false, "formatting into a String cannot fail");
    }
}

/// Counters are independent statistics: `Relaxed` is enough
/// (`conc-atomic-ordering`).
fn bump(a: &AtomicU64, n: u64) {
    a.fetch_add(n, Ordering::Relaxed);
}

fn len64(b: &[u8]) -> u64 {
    u64::try_from(b.len()).unwrap_or(u64::MAX)
}

async fn handle(State(inner): State<Arc<Inner>>, req: Request<Body>) -> Response {
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, usize::MAX).await else {
        return error(StatusCode::BAD_REQUEST, "IncompleteBody", "bad body", "");
    };
    inner.serve(&parts.method, &parts.uri, &parts.headers, body)
}

impl Inner {
    fn serve(&self, method: &Method, uri: &Uri, headers: &HeaderMap, body: Bytes) -> Response {
        let c = &self.counters;
        bump(&c.requests, 1);

        let path = percent_decode(uri.path());
        let path = path.trim_start_matches('/');
        let (bucket, key) = match path.split_once('/') {
            Some((b, k)) => (b, k),
            None => (path, ""),
        };
        let query: BTreeMap<String, String> = uri
            .query()
            .map(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .into_owned()
                    .collect()
            })
            .unwrap_or_default();

        match *method {
            Method::GET if key.is_empty() => bump(&c.lists, 1),
            Method::GET => bump(&c.gets, 1),
            Method::PUT => bump(&c.puts, 1),
            Method::HEAD => bump(&c.heads, 1),
            Method::DELETE => bump(&c.deletes, 1),
            Method::POST if query.contains_key("delete") => bump(&c.deletes, 1),
            _ => {}
        }

        if let Some(status) = self.take_fault(method, key) {
            bump(&c.faults_injected, 1);
            let (code, msg) = match status {
                StatusCode::SERVICE_UNAVAILABLE => ("SlowDown", "Please reduce your request rate."),
                StatusCode::TOO_MANY_REQUESTS => ("TooManyRequests", "Too many requests."),
                StatusCode::INTERNAL_SERVER_ERROR => ("InternalError", "Injected failure."),
                _ => ("InjectedFault", "Injected failure."),
            };
            return error(status, code, msg, key);
        }

        if bucket != self.bucket {
            return error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The specified bucket does not exist",
                bucket,
            );
        }

        match (method.clone(), key.is_empty()) {
            (Method::GET, true) if query.get("list-type").map(String::as_str) == Some("2") => {
                self.list(&query)
            }
            (Method::GET, true) if query.contains_key("uploads") => self.list_uploads(&query),
            (Method::POST, false) if query.contains_key("uploads") => self.create_upload(key),
            (Method::PUT, false) if query.contains_key("uploadId") => {
                self.upload_part(key, &query, body)
            }
            (Method::POST, false) if query.contains_key("uploadId") => {
                self.complete_upload(key, &query, headers, &body)
            }
            (Method::DELETE, false) if query.contains_key("uploadId") => {
                self.abort_upload(key, &query)
            }
            (Method::GET, false) => self.get(key, headers, true),
            (Method::HEAD, false) => self.get(key, headers, false),
            (Method::POST, true) if query.contains_key("delete") => self.delete_objects(&body),
            (Method::PUT, false) if query.is_empty() => self.put(key, headers, body),
            (Method::DELETE, false) if query.is_empty() => {
                self.objects.lock().remove(key);
                Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Body::empty())
                    .unwrap_or_default()
            }
            _ => error(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "This operation is not supported by the mock S3 server",
                key,
            ),
        }
    }

    fn take_fault(&self, method: &Method, key: &str) -> Option<StatusCode> {
        let mut faults = self.faults.lock();
        let idx = faults.iter().position(|f| {
            f.method.as_ref().is_none_or(|m| m == method)
                && f.key_contains
                    .as_deref()
                    .is_none_or(|needle| key.contains(needle))
        })?;
        let rule = &mut faults[idx];
        let status = rule.status;
        rule.remaining = rule.remaining.saturating_sub(1);
        if rule.remaining == 0 {
            faults.remove(idx);
        }
        drop(faults);
        Some(status)
    }

    fn get(&self, key: &str, headers: &HeaderMap, with_body: bool) -> Response {
        let Some(obj) = self.objects.lock().get(key).cloned() else {
            return error(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                key,
            );
        };
        if let Some(inm) = header_str(headers, &header::IF_NONE_MATCH) {
            if etag_matches(inm, &obj.e_tag) {
                return Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(header::ETAG, &obj.e_tag)
                    .body(Body::empty())
                    .unwrap_or_default();
            }
        }
        if let Some(im) = header_str(headers, &header::IF_MATCH) {
            if !etag_matches(im, &obj.e_tag) {
                return error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                    key,
                );
            }
        }
        let total = len64(&obj.data);
        let builder = Response::builder()
            .header(header::ETAG, &obj.e_tag)
            .header(header::LAST_MODIFIED, http_date(obj.last_modified))
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_TYPE, "application/octet-stream");

        let range = match header_str(headers, &header::RANGE) {
            Some(r) => match parse_range(r, total) {
                Some(r) => Some(r),
                None => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                        .header(header::CONTENT_TYPE, "application/xml")
                        .body(Body::from(error_xml(
                            "InvalidRange",
                            "The requested range is not satisfiable",
                            key,
                        )))
                        .unwrap_or_default();
                }
            },
            None => None,
        };
        let (status, data, builder) = match range {
            Some((start, end)) => {
                let (s, e) = (to_usize(start), to_usize(end));
                (
                    StatusCode::PARTIAL_CONTENT,
                    obj.data.slice(s..e),
                    builder.header(
                        header::CONTENT_RANGE,
                        format!("bytes {start}-{}/{total}", end - 1),
                    ),
                )
            }
            None => (StatusCode::OK, obj.data, builder),
        };
        if with_body {
            bump(&self.counters.bytes_read, len64(&data));
        }
        builder
            .status(status)
            .body(Body::from(data))
            .unwrap_or_default()
    }

    fn put(&self, key: &str, headers: &HeaderMap, body: Bytes) -> Response {
        if headers.contains_key("x-amz-copy-source") {
            return error(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "CopyObject is not supported by the mock S3 server",
                key,
            );
        }
        let size = len64(&body);
        let if_none_match = header_str(headers, &header::IF_NONE_MATCH).map(str::to_owned);
        let if_match = header_str(headers, &header::IF_MATCH).map(str::to_owned);
        let obj = new_object(body);
        let e_tag = obj.e_tag.clone();
        {
            let mut objects = self.objects.lock();
            let existing = objects.get(key);
            let conflict = match (&if_none_match, &if_match, existing) {
                (Some(inm), _, Some(cur)) => inm.trim() == "*" || etag_matches(inm, &cur.e_tag),
                (_, Some(im), Some(cur)) => !etag_matches(im, &cur.e_tag),
                (_, Some(_), None) => {
                    return error(
                        StatusCode::NOT_FOUND,
                        "NoSuchKey",
                        "The specified key does not exist.",
                        key,
                    );
                }
                _ => false,
            };
            if conflict {
                drop(objects);
                bump(&self.counters.put_conflicts, 1);
                return error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                    key,
                );
            }
            objects.insert(key.to_owned(), obj);
        }
        bump(&self.counters.bytes_written, size);
        Response::builder()
            .status(StatusCode::OK)
            .header(header::ETAG, e_tag)
            .body(Body::empty())
            .unwrap_or_default()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "in-memory S3 mock object metadata timestamp"
    )]
    fn create_upload(&self, key: &str) -> Response {
        let n = self.next_upload.fetch_add(1, Ordering::Relaxed);
        let upload_id = format!("mock-upload-{n:08}");
        self.uploads.lock().insert(
            upload_id.clone(),
            PendingUpload {
                key: key.to_owned(),
                parts: BTreeMap::new(),
                initiated: Utc::now(),
            },
        );
        bump(&self.counters.uploads_created, 1);
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        push_fmt(
            &mut xml,
            format_args!(
                "<Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId>",
                xml_escape(&self.bucket),
                xml_escape(key),
                xml_escape(&upload_id)
            ),
        );
        xml.push_str("</InitiateMultipartUploadResult>");
        xml_response(xml)
    }

    fn upload_part(&self, key: &str, query: &BTreeMap<String, String>, body: Bytes) -> Response {
        let upload_id = query.get("uploadId").map_or("", String::as_str);
        let Some(part_number) = query
            .get("partNumber")
            .and_then(|p| p.parse::<u32>().ok())
            .filter(|p| (1..=10_000).contains(p))
        else {
            return error(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "Part number must be an integer between 1 and 10000",
                key,
            );
        };
        let size = len64(&body);
        let part = new_object(body);
        let e_tag = part.e_tag.clone();
        let accepted = {
            let mut uploads = self.uploads.lock();
            match uploads.get_mut(upload_id).filter(|u| u.key == key) {
                Some(upload) => {
                    upload.parts.insert(part_number, part);
                    true
                }
                None => false,
            }
        };
        if !accepted {
            return no_such_upload(upload_id);
        }
        bump(&self.counters.parts_uploaded, 1);
        bump(&self.counters.bytes_written, size);
        Response::builder()
            .status(StatusCode::OK)
            .header(header::ETAG, e_tag)
            .body(Body::empty())
            .unwrap_or_default()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "in-memory S3 mock object metadata timestamp"
    )]
    fn complete_upload(
        &self,
        key: &str,
        query: &BTreeMap<String, String>,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Response {
        let upload_id = query.get("uploadId").map_or("", String::as_str);
        let requested = parse_completed_parts(body);
        if requested.is_empty() {
            return error(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "The XML you provided was not well-formed",
                key,
            );
        }
        let create_only =
            header_str(headers, &header::IF_NONE_MATCH).is_some_and(|v| v.trim() == "*");
        let outcome = {
            let mut uploads = self.uploads.lock();
            let assembled = uploads
                .get(upload_id)
                .filter(|u| u.key == key)
                .map(|u| assemble_parts(u, &requested));
            match assembled {
                None => {
                    drop(uploads);
                    Err(CompleteFailure::NoSuchUpload)
                }
                Some(None) => {
                    drop(uploads);
                    Err(CompleteFailure::InvalidPart)
                }
                Some(Some(data)) => {
                    let digest = Sha256::digest(&data);
                    let e_tag = format!("\"{}-{}\"", hex32(&digest[..16]), requested.len());
                    let obj = StoredObject {
                        data: Bytes::from(data),
                        e_tag: e_tag.clone(),
                        last_modified: Utc::now(),
                    };
                    let inserted = {
                        let mut objects = self.objects.lock();
                        let free = !(create_only && objects.contains_key(key));
                        if free {
                            objects.insert(key.to_owned(), obj);
                        }
                        drop(objects);
                        free
                    };
                    if inserted {
                        uploads.remove(upload_id);
                        drop(uploads);
                        Ok(e_tag)
                    } else {
                        drop(uploads);
                        Err(CompleteFailure::Precondition)
                    }
                }
            }
        };
        let e_tag = match outcome {
            Ok(e_tag) => e_tag,
            Err(CompleteFailure::NoSuchUpload) => return no_such_upload(upload_id),
            Err(CompleteFailure::InvalidPart) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "InvalidPart",
                    "One or more of the specified parts could not be found",
                    key,
                )
            }
            Err(CompleteFailure::Precondition) => {
                bump(&self.counters.put_conflicts, 1);
                return error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                    key,
                );
            }
        };
        bump(&self.counters.uploads_completed, 1);
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        push_fmt(
            &mut xml,
            format_args!(
                "<Location>/{}/{}</Location><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag>",
                xml_escape(&self.bucket),
                xml_escape(key),
                xml_escape(&self.bucket),
                xml_escape(key),
                xml_escape(&e_tag)
            ),
        );
        xml.push_str("</CompleteMultipartUploadResult>");
        xml_response(xml)
    }

    fn abort_upload(&self, key: &str, query: &BTreeMap<String, String>) -> Response {
        let upload_id = query.get("uploadId").map_or("", String::as_str);
        let removed = {
            let mut uploads = self.uploads.lock();
            let known = uploads.get(upload_id).is_some_and(|u| u.key == key);
            if known {
                uploads.remove(upload_id);
            }
            drop(uploads);
            known
        };
        if !removed {
            return no_such_upload(upload_id);
        }
        bump(&self.counters.uploads_aborted, 1);
        Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Body::empty())
            .unwrap_or_default()
    }

    fn list_uploads(&self, query: &BTreeMap<String, String>) -> Response {
        let prefix = query.get("prefix").cloned().unwrap_or_default();
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        push_fmt(
            &mut xml,
            format_args!(
                "<Bucket>{}</Bucket><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>",
                xml_escape(&self.bucket),
                xml_escape(&prefix)
            ),
        );
        {
            let uploads = self.uploads.lock();
            for (id, u) in uploads.iter().filter(|(_, u)| u.key.starts_with(&prefix)) {
                push_fmt(
                    &mut xml,
                    format_args!(
                        "<Upload><Key>{}</Key><UploadId>{}</UploadId>\
                         <Initiated>{}</Initiated></Upload>",
                        xml_escape(&u.key),
                        xml_escape(id),
                        u.initiated
                            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
                    ),
                );
            }
            drop(uploads);
        }
        xml.push_str("</ListMultipartUploadsResult>");
        xml_response(xml)
    }

    /// `DeleteObjects` (`POST /{bucket}?delete`): deletes every
    /// `<Object><Key>` of the body; missing keys count as deleted, as on S3.
    fn delete_objects(&self, body: &[u8]) -> Response {
        let body = String::from_utf8_lossy(body);
        let mut keys = Vec::new();
        let mut rest = &body[..];
        while let Some(start) = rest.find("<Key>") {
            let after = &rest[start + 5..];
            let Some(end) = after.find("</Key>") else {
                break;
            };
            keys.push(xml_unescape(&after[..end]));
            rest = &after[end + 6..];
        }
        if keys.is_empty() {
            return error(StatusCode::BAD_REQUEST, "MalformedXML", "No keys", "");
        }
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        {
            let mut objects = self.objects.lock();
            for k in &keys {
                objects.remove(k);
                push_fmt(
                    &mut xml,
                    format_args!("<Deleted><Key>{}</Key></Deleted>", xml_escape(k)),
                );
            }
            drop(objects);
        }
        xml.push_str("</DeleteResult>");
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/xml")
            .body(Body::from(xml))
            .unwrap_or_default()
    }

    fn list(&self, query: &BTreeMap<String, String>) -> Response {
        let prefix = query.get("prefix").cloned().unwrap_or_default();
        let delimiter = query.get("delimiter").filter(|d| !d.is_empty()).cloned();
        let start_after = query.get("start-after").cloned().unwrap_or_default();
        let token = match query.get("continuation-token") {
            Some(t) => match unhex(t) {
                Some(k) => k,
                None => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "The continuation token provided is incorrect",
                        "",
                    )
                }
            },
            None => String::new(),
        };
        let page_size = usize::try_from(self.page_size.load(Ordering::Relaxed)).unwrap_or(1000);
        let max_keys = query
            .get("max-keys")
            .and_then(|m| m.parse::<usize>().ok())
            .map_or(page_size, |m| m.min(page_size));
        let after = if token > start_after {
            token
        } else {
            start_after
        };

        let mut contents: Vec<(String, StoredObject)> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        let mut last_key: Option<String> = None;
        let mut truncated = false;
        {
            let objects = self.objects.lock();
            let range = objects.range::<String, _>((
                std::ops::Bound::Excluded(&after),
                std::ops::Bound::Unbounded,
            ));
            for (k, obj) in range {
                if !k.starts_with(&prefix) {
                    let past_contiguous_prefixed_keys = k.as_str() > prefix.as_str();
                    if past_contiguous_prefixed_keys {
                        break;
                    }
                    continue;
                }
                let entry = match &delimiter {
                    Some(d) => k[prefix.len()..]
                        .find(d.as_str())
                        .map(|i| k[..prefix.len() + i + d.len()].to_owned()),
                    None => None,
                };
                if let Some(cp) = &entry {
                    if prefixes.last() == Some(cp) {
                        last_key = Some(k.clone());
                        continue;
                    }
                }
                if contents.len() + prefixes.len() >= max_keys {
                    truncated = true;
                    break;
                }
                match entry {
                    Some(cp) => prefixes.push(cp),
                    None => contents.push((k.clone(), obj.clone())),
                }
                last_key = Some(k.clone());
            }
            drop(objects);
        }

        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        push_fmt(
            &mut xml,
            format_args!("<Name>{}</Name>", xml_escape(&self.bucket)),
        );
        push_fmt(
            &mut xml,
            format_args!("<Prefix>{}</Prefix>", xml_escape(&prefix)),
        );
        if let Some(d) = &delimiter {
            push_fmt(
                &mut xml,
                format_args!("<Delimiter>{}</Delimiter>", xml_escape(d)),
            );
        }
        push_fmt(&mut xml, format_args!("<MaxKeys>{max_keys}</MaxKeys>"));
        push_fmt(
            &mut xml,
            format_args!("<KeyCount>{}</KeyCount>", contents.len() + prefixes.len()),
        );
        if let Some(t) = query.get("continuation-token") {
            push_fmt(
                &mut xml,
                format_args!("<ContinuationToken>{}</ContinuationToken>", xml_escape(t)),
            );
        }
        if let Some(sa) = query.get("start-after") {
            push_fmt(
                &mut xml,
                format_args!("<StartAfter>{}</StartAfter>", xml_escape(sa)),
            );
        }
        push_fmt(
            &mut xml,
            format_args!("<IsTruncated>{truncated}</IsTruncated>"),
        );
        if truncated {
            if let Some(k) = &last_key {
                push_fmt(
                    &mut xml,
                    format_args!(
                        "<NextContinuationToken>{}</NextContinuationToken>",
                        hex32(k.as_bytes())
                    ),
                );
            }
        }
        for (k, obj) in &contents {
            push_fmt(
                &mut xml,
                format_args!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified>\
                 <ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                    xml_escape(k),
                    obj.last_modified
                        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                    xml_escape(&obj.e_tag),
                    obj.data.len()
                ),
            );
        }
        for p in &prefixes {
            push_fmt(
                &mut xml,
                format_args!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    xml_escape(p)
                ),
            );
        }
        xml.push_str("</ListBucketResult>");
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/xml")
            .body(Body::from(xml))
            .unwrap_or_default()
    }
}

/// Why a `CompleteMultipartUpload` was refused.
enum CompleteFailure {
    NoSuchUpload,
    InvalidPart,
    Precondition,
}

/// The bytes of `upload` assembled from `requested` parts, which must be in
/// strictly ascending part-number order and match the stored entity tags.
fn assemble_parts(upload: &PendingUpload, requested: &[(u32, String)]) -> Option<Vec<u8>> {
    let mut data = Vec::new();
    let mut previous = 0u32;
    for (number, e_tag) in requested {
        let part = upload
            .parts
            .get(number)
            .filter(|p| *number > previous && etag_matches(e_tag, &p.e_tag))?;
        data.extend_from_slice(&part.data);
        previous = *number;
    }
    Some(data)
}

/// The `(PartNumber, ETag)` pairs of a `CompleteMultipartUpload` body, in
/// document order. Empty when the body is malformed.
fn parse_completed_parts(body: &[u8]) -> Vec<(u32, String)> {
    let body = String::from_utf8_lossy(body);
    let mut parts = Vec::new();
    let mut rest = &body[..];
    while let Some(start) = rest.find("<Part>") {
        let after = &rest[start + 6..];
        let Some(end) = after.find("</Part>") else {
            return Vec::new();
        };
        let part = &after[..end];
        let number = xml_field(part, "PartNumber").and_then(|n| n.trim().parse::<u32>().ok());
        let e_tag = xml_field(part, "ETag").map(|e| xml_unescape(e.trim()));
        match (number, e_tag) {
            (Some(n), Some(e)) => parts.push((n, e)),
            _ => return Vec::new(),
        }
        rest = &after[end + 7..];
    }
    parts
}

/// The text of the first `<tag>...</tag>` in `xml`.
fn xml_field<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let len = xml[start..].find(&close)?;
    Some(&xml[start..start + len])
}

fn xml_response(xml: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(xml))
        .unwrap_or_default()
}

fn no_such_upload(upload_id: &str) -> Response {
    error(
        StatusCode::NOT_FOUND,
        "NoSuchUpload",
        "The specified multipart upload does not exist.",
        upload_id,
    )
}

fn to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &header::HeaderName) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn etag_matches(condition: &str, e_tag: &str) -> bool {
    let bare = e_tag.trim_matches('"');
    condition
        .split(',')
        .map(str::trim)
        .any(|c| c == "*" || c.trim_start_matches("W/").trim_matches('"') == bare)
}

/// Parses one `bytes=` range against an object of `total` bytes into a
/// half-open `(start, end)`. `None` when unsatisfiable.
fn parse_range(spec: &str, total: u64) -> Option<(u64, u64)> {
    let spec = spec.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (a, b) = spec.split_once('-')?;
    let (a, b) = (a.trim(), b.trim());
    if a.is_empty() {
        let n: u64 = b.parse().ok()?;
        if n == 0 || total == 0 {
            return None;
        }
        return Some((total.saturating_sub(n), total));
    }
    let start: u64 = a.parse().ok()?;
    if start >= total {
        return None;
    }
    let end = if b.is_empty() {
        total
    } else {
        let last: u64 = b.parse().ok()?;
        if last < start {
            return None;
        }
        last.saturating_add(1).min(total)
    };
    Some((start, end))
}

fn http_date(t: DateTime<Utc>) -> String {
    t.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

fn xml_unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn error_xml(code: &str, message: &str, resource: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{}</Code>\
         <Message>{}</Message><Resource>{}</Resource><RequestId>mock</RequestId></Error>",
        xml_escape(code),
        xml_escape(message),
        xml_escape(resource)
    )
}

fn error(status: StatusCode, code: &str, message: &str, resource: &str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(error_xml(code, message, resource)))
        .unwrap_or_default()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push(h << 4 | l);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn unhex(s: &str) -> Option<String> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let bytes: Option<Vec<u8>> = s
        .as_bytes()
        .chunks_exact(2)
        .map(|p| Some(hex_val(p[0])? << 4 | hex_val(p[1])?))
        .collect();
    String::from_utf8(bytes?).ok()
}
