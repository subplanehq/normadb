//! `ObjectStoreClient` and `DatabaseStore` over real HTTP S3
//! (`AmazonS3` with `S3ConditionalPut::ETagMatch`).
//!
//! By default every test runs against an in-process S3-compatible server
//! (`src/s3_mock.rs`) on `127.0.0.1:0`, so nothing is skipped locally.
//!
//! With `NORMADB_S3_ENDPOINT` set (for example `http://127.0.0.1:9000` from a
//! `RustFS` container in CI) together with `NORMADB_S3_BUCKET`,
//! `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (optionally
//! `AWS_REGION`), the contract tests run against that live endpoint instead,
//! each under a unique random prefix. Fault-injection tests always use the
//! in-process server.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "../src/s3_mock.rs"]
#[expect(
    dead_code,
    unreachable_pub,
    reason = "mock server module shared with the library; only part is used here"
)]
mod s3_mock;

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use bytes::Bytes;
use normadb_store::*;
use normadb_types::{ErrorCode, Sha256};
use s3_mock::{MockS3Server, MOCK_ACCESS_KEY, MOCK_REGION, MOCK_SECRET_KEY};

const BUCKET: &str = "normadb-test";

/// Fast retries so fault-injection tests stay quick.
fn fast_retry(max_retries: usize) -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(50),
            base: 2.0,
        },
        max_retries,
        retry_timeout: Duration::from_secs(10),
    }
}

struct Live {
    endpoint: String,
    bucket: String,
    access_key: String,
    secret_key: String,
    region: String,
}

fn live() -> Option<Live> {
    let endpoint = std::env::var("NORMADB_S3_ENDPOINT")
        .ok()
        .filter(|e| !e.is_empty())?;
    let get =
        |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("NORMADB_S3_ENDPOINT needs {k}"));
    Some(Live {
        endpoint,
        bucket: get("NORMADB_S3_BUCKET"),
        access_key: get("AWS_ACCESS_KEY_ID"),
        secret_key: get("AWS_SECRET_ACCESS_KEY"),
        region: std::env::var("AWS_REGION").unwrap_or_else(|_| MOCK_REGION.to_owned()),
    })
}

#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
fn unique_prefix(test: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "normadb-it/{test}/{nanos:x}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

/// One test's S3 endpoint: the live one if configured, else a fresh mock.
struct Target {
    endpoint: String,
    bucket: String,
    access_key: String,
    secret_key: String,
    region: String,
    prefix: String,
    mock: Option<MockS3Server>,
}

impl Target {
    async fn new(test: &str) -> Self {
        match live() {
            Some(l) => Self {
                endpoint: l.endpoint,
                bucket: l.bucket,
                access_key: l.access_key,
                secret_key: l.secret_key,
                region: l.region,
                prefix: unique_prefix(test),
                mock: None,
            },
            None => Self::mock(test).await,
        }
    }

    /// Always the in-process server (fault injection, request counting).
    async fn mock(test: &str) -> Self {
        let m = MockS3Server::start(BUCKET).await.unwrap();
        Self {
            endpoint: m.endpoint(),
            bucket: BUCKET.to_owned(),
            access_key: MOCK_ACCESS_KEY.to_owned(),
            secret_key: MOCK_SECRET_KEY.to_owned(),
            region: MOCK_REGION.to_owned(),
            prefix: unique_prefix(test),
            mock: Some(m),
        }
    }

    fn server(&self) -> &MockS3Server {
        self.mock.as_ref().expect("mock target")
    }

    fn config(&self) -> S3Config {
        S3Config::new(&self.bucket)
            .with_endpoint(&self.endpoint)
            .with_prefix(&self.prefix)
            .with_credentials(&self.access_key, &self.secret_key)
            .with_region(&self.region)
    }

    fn client(&self) -> ObjectStoreClient {
        ObjectStoreClient::s3_compatible(
            &self.endpoint,
            &self.bucket,
            &self.prefix,
            &self.access_key,
            &self.secret_key,
            Some(&self.region),
        )
        .unwrap()
    }

    fn client_with_retry(&self, retry: RetryConfig) -> ObjectStoreClient {
        ObjectStoreClient::s3(&self.config().with_retry(retry)).unwrap()
    }

    /// The full key of a root-relative key, as the server stores it.
    fn key(&self, rel: &str) -> String {
        format!("{}/{rel}", self.prefix)
    }
}

#[tokio::test]
async fn object_contract_over_http() {
    let t = Target::new("contract").await;
    let c = t.client();

    assert_eq!(
        c.get("a/x.bin").await.unwrap_err().code(),
        ErrorCode::NotFound
    );
    assert_eq!(c.get_opt("a/x.bin").await.unwrap(), None);
    assert_eq!(
        c.head("a/x.bin").await.unwrap_err().code(),
        ErrorCode::NotFound
    );

    assert!(c
        .put_if_absent("a/x.bin", Bytes::from_static(b"hello world"))
        .await
        .unwrap());
    assert!(!c
        .put_if_absent("a/x.bin", Bytes::from_static(b"other"))
        .await
        .unwrap());
    assert_eq!(&c.get("a/x.bin").await.unwrap()[..], b"hello world");
    if let Some(m) = &t.mock {
        assert_eq!(m.stats().put_conflicts, 1);
    }

    assert_eq!(&c.get_range("a/x.bin", 6..11).await.unwrap()[..], b"world");
    assert_eq!(&c.get_range("a/x.bin", 0..1).await.unwrap()[..], b"h");
    assert!(c.get_range("a/x.bin", 3..3).await.unwrap().is_empty());
    assert_eq!(
        c.get_range("nope.bin", 0..1).await.unwrap_err().code(),
        ErrorCode::NotFound
    );

    let meta = c.head("a/x.bin").await.unwrap();
    assert_eq!(meta.size, 11);
    assert_eq!(meta.path, "a/x.bin");
    assert!(meta.last_modified.0 > 0);
    assert!(meta.e_tag.is_some());

    let sha = Sha256::digest(b"hello world");
    assert_eq!(
        &c.get_verified("a/x.bin", 11, sha).await.unwrap()[..],
        b"hello world"
    );
    let e = c
        .get_verified("a/x.bin", 11, Sha256::digest(b"x"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = c.get_verified("a/x.bin", 12, sha).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);

    use futures::TryStreamExt;
    let chunks: Vec<Bytes> = c
        .get_stream("a/x.bin")
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(chunks.concat(), b"hello world");

    c.put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":1}"))
        .await
        .unwrap();
    c.put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":2}"))
        .await
        .unwrap();
    assert_eq!(&c.get("_head.json").await.unwrap()[..], b"{\"tx\":2}");

    c.delete("a/x.bin").await.unwrap();
    c.delete("a/x.bin").await.unwrap();
    assert_eq!(c.get_opt("a/x.bin").await.unwrap(), None);
    assert!(c
        .put_if_absent("a/x.bin", Bytes::from_static(b"again"))
        .await
        .unwrap());
}

#[tokio::test]
async fn corruption_behind_the_clients_back_is_detected() {
    let t = Target::mock("corrupt").await;
    let c = t.client();
    let body = Bytes::from_static(b"segment bytes");
    let sha = Sha256::digest(&body);
    assert!(c
        .put_if_absent("segments/s1.bin", body.clone())
        .await
        .unwrap());
    t.server().put_raw(
        &t.key("segments/s1.bin"),
        Bytes::from_static(b"segment bytez"),
    );
    let e = c
        .get_verified("segments/s1.bin", 13, sha)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
}

#[tokio::test]
async fn concurrent_put_if_absent_has_exactly_one_winner() {
    let t = Target::new("race").await;
    let c = t.client();
    let mut tasks = Vec::new();
    for i in 0..16u32 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            let body = Bytes::from(format!("writer-{i}"));
            (
                i,
                c.put_if_absent("manifests/race.json", body).await.unwrap(),
            )
        }));
    }
    let mut winners = Vec::new();
    for t in tasks {
        let (i, won) = t.await.unwrap();
        if won {
            winners.push(i);
        }
    }
    assert_eq!(winners.len(), 1, "winners: {winners:?}");
    let stored = c.get("manifests/race.json").await.unwrap();
    assert_eq!(stored, Bytes::from(format!("writer-{}", winners[0])));
    if let Some(m) = &t.mock {
        assert_eq!(m.stats().put_conflicts, 15);
    }
}

#[tokio::test]
async fn listing_paginates_and_honours_offsets() {
    let t = Target::new("list").await;
    if let Some(m) = &t.mock {
        m.set_page_size(4);
    }
    let c = t.client();
    let n = 23u32;
    for i in (0..n).rev() {
        assert!(c
            .put_if_absent(
                &format!("manifests/{i:020}.json"),
                Bytes::from(i.to_string())
            )
            .await
            .unwrap());
    }
    c.put_if_absent("manifests_extra/x.json", Bytes::from_static(b"x"))
        .await
        .unwrap();
    c.put_if_absent("leases/r1.json", Bytes::from_static(b"l"))
        .await
        .unwrap();

    let lists_before = t.mock.as_ref().map(|m| m.stats().lists);
    let all = c.list_prefix("manifests").await.unwrap();
    let want: Vec<String> = (0..n).map(|i| format!("manifests/{i:020}.json")).collect();
    assert_eq!(all.iter().map(|m| m.path.clone()).collect::<Vec<_>>(), want);
    assert!(all.iter().all(|m| m.size > 0 && m.last_modified.0 > 0));
    if let (Some(m), Some(before)) = (&t.mock, lists_before) {
        assert_eq!(m.stats().lists - before, 6);
    }

    let after = c
        .list_prefix_after("manifests", &format!("manifests/{:020}.json", 9))
        .await
        .unwrap();
    assert_eq!(
        after.iter().map(|m| m.path.clone()).collect::<Vec<_>>(),
        want[10..].to_vec()
    );
    let none = c
        .list_prefix_after("manifests", &format!("manifests/{:020}.json", n - 1))
        .await
        .unwrap();
    assert!(none.is_empty());

    let whole = c.list_prefix("").await.unwrap();
    assert_eq!(whole.len(), usize::try_from(n).unwrap() + 2);
    assert!(whole.windows(2).all(|w| w[0].path < w[1].path));
    assert!(c.list_prefix("segments").await.unwrap().is_empty());
}

#[tokio::test]
async fn manifest_log_commits_and_races_over_http() {
    let t = Target::new("log").await;
    let store = DatabaseStore::new(t.client());
    assert_eq!(store.find_head_tx(None).await.unwrap(), None);

    let hashes = common::commit_chain(&store, 5).await;
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(common::tx(5)));
    let cold = DatabaseStore::new(t.client());
    assert_eq!(cold.find_head_tx(None).await.unwrap(), Some(common::tx(5)));
    assert_eq!(
        cold.find_head_tx(Some(common::tx(2))).await.unwrap(),
        Some(common::tx(5))
    );
    let (m3, h3) = cold.read_manifest(common::tx(3)).await.unwrap();
    assert_eq!(m3.tx, common::tx(3));
    assert_eq!(h3, hashes[2]);
    cold.verify_chain(common::tx(1), common::tx(5))
        .await
        .unwrap();

    let mut a = common::manifest(6, Some(hashes[4]));
    a.writer.id = "committer-a".into();
    let mut b = common::manifest(6, Some(hashes[4]));
    b.writer.id = "committer-b".into();
    let (sa, sb) = (
        DatabaseStore::new(t.client()),
        DatabaseStore::new(t.client()),
    );
    let (ra, rb) = tokio::join!(async { sa.commit_manifest(&a).await.unwrap() }, async {
        sb.commit_manifest(&b).await.unwrap()
    });
    assert!(
        ra.is_some() ^ rb.is_some(),
        "exactly one committer wins: {ra:?} / {rb:?}"
    );
    let winner = if ra.is_some() { &a } else { &b };
    let (head, hh) = cold.read_manifest(common::tx(6)).await.unwrap();
    assert_eq!(head.writer.id, winner.writer.id);
    assert_eq!(Some(hh), ra.or(rb));
    assert_eq!(cold.find_head_tx(None).await.unwrap(), Some(common::tx(6)));

    let loser = if ra.is_some() { &b } else { &a };
    let retry_store = DatabaseStore::new(t.client());
    assert_eq!(retry_store.commit_manifest(loser).await.unwrap(), None);
}

const MIB: usize = 1024 * 1024;

#[tokio::test]
async fn multipart_segment_upload_over_http() {
    let t = Target::new("multipart").await;
    let c = t
        .client()
        .with_multipart_config(common::small_parts(1024, 5 * MIB));
    assert!(c.tracks_multipart_uploads());
    let body = common::pattern(5 * MIB + 1000, 3);
    let size = u64::try_from(body.len()).unwrap();
    let sha = Sha256::digest(&body);

    assert!(c
        .put_immutable_large(common::SEGMENT_FILE, body.clone(), size, sha)
        .await
        .unwrap());
    assert_eq!(c.get(common::SEGMENT_FILE).await.unwrap(), body);
    assert_eq!(c.head(common::SEGMENT_FILE).await.unwrap().size, size);
    if let Some(m) = &t.mock {
        let st = m.stats();
        assert_eq!(st.uploads_created, 1);
        assert_eq!(st.parts_uploaded, 2);
        assert_eq!(st.uploads_completed, 1);
        assert_eq!(st.uploads_aborted, 0);
        assert!(m.uploads().is_empty());
        assert_eq!(m.object(&t.key(common::SEGMENT_FILE)), Some(body.clone()));
    }

    let rival = common::pattern(5 * MIB + 1000, 4);
    let rival_sha = Sha256::digest(&rival);
    assert!(!c
        .put_immutable_large(common::SEGMENT_FILE, rival, size, rival_sha)
        .await
        .unwrap());
    assert_eq!(c.get(common::SEGMENT_FILE).await.unwrap(), body);

    let sidecar = "segments/00000000000000a1/index/e1/rows.nrmx";
    assert_eq!(
        c.put_immutable_large(sidecar, body.clone(), size - 1, sha)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Corrupt
    );
    assert_eq!(
        c.put_immutable_large(
            "manifests/00000000000000000001.json",
            body.clone(),
            size,
            sha
        )
        .await
        .unwrap_err()
        .code(),
        ErrorCode::InvalidRequest
    );
    assert_eq!(c.get_opt(sidecar).await.unwrap(), None);
    if let Some(m) = &t.mock {
        assert_eq!(m.stats().uploads_created, 1);
    }
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());

    let store = DatabaseStore::new(c.clone());
    let file = store
        .put_segment_file(
            "segments/00000000000000a2/canonical/passages.parquet",
            body.clone(),
        )
        .await
        .unwrap();
    assert_eq!(file.size, size);
    assert_eq!(file.sha256, sha);
    assert_eq!(store.read_file(&file).await.unwrap(), body);
}

#[tokio::test]
async fn failed_multipart_uploads_are_aborted_over_http() {
    let t = Target::mock("multipart-faults").await;
    let s = t.server();
    let c = t
        .client_with_retry(fast_retry(0))
        .with_multipart_config(common::small_parts(16, 64));
    let body = common::pattern(300, 6);
    let size = u64::try_from(body.len()).unwrap();
    let sha = Sha256::digest(&body);

    let failing = "segments/00000000000000b1/canonical/fail-part.parquet";
    s.inject_faults_for_key(
        Some(Method::PUT),
        Some("fail-part"),
        StatusCode::INTERNAL_SERVER_ERROR,
        1,
    );
    let e = c
        .put_immutable_large(failing, body.clone(), size, sha)
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable);
    assert_eq!(s.pending_faults(), 0);
    assert!(s.uploads().is_empty());
    assert_eq!(s.stats().uploads_aborted, 1);
    assert_eq!(c.get_opt(failing).await.unwrap(), None);
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());

    let orphan = "segments/00000000000000b1/canonical/orphan.parquet";
    s.inject_faults_for_key(
        Some(Method::PUT),
        Some("orphan"),
        StatusCode::INTERNAL_SERVER_ERROR,
        1,
    );
    s.inject_faults_for_key(
        Some(Method::DELETE),
        Some("orphan"),
        StatusCode::INTERNAL_SERVER_ERROR,
        1,
    );
    assert!(c
        .put_immutable_large(orphan, body.clone(), size, sha)
        .await
        .is_err());
    assert_eq!(s.pending_faults(), 0);
    let stuck = s.uploads();
    assert_eq!(stuck.len(), 1);
    assert_eq!(stuck[0].key, t.key(orphan));
    let journal = c.list_multipart_uploads().await.unwrap();
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].record.path, orphan);
    assert_eq!(journal[0].record.upload_id, stuck[0].upload_id);

    c.abort_multipart_upload(&journal[0]).await.unwrap();
    assert!(s.uploads().is_empty());
    assert!(c.list_multipart_uploads().await.unwrap().is_empty());
    c.abort_multipart_upload(&journal[0]).await.unwrap();
    assert_eq!(s.stats().uploads_aborted, 2);

    assert!(c
        .put_immutable_large(orphan, body.clone(), size, sha)
        .await
        .unwrap());
    assert_eq!(c.get(orphan).await.unwrap(), body);
    assert_eq!(s.stats().uploads_completed, 1);
}

#[tokio::test]
async fn transient_503_and_429_are_retried_transparently() {
    let t = Target::mock("faults").await;
    let s = t.server();
    let c = t.client_with_retry(fast_retry(5));

    s.inject_faults(Some(Method::PUT), StatusCode::SERVICE_UNAVAILABLE, 2);
    s.inject_faults(Some(Method::PUT), StatusCode::TOO_MANY_REQUESTS, 1);
    assert!(c
        .put_if_absent("manifests/1.json", Bytes::from_static(b"m1"))
        .await
        .unwrap());
    assert_eq!(s.pending_faults(), 0);

    s.inject_faults(Some(Method::GET), StatusCode::TOO_MANY_REQUESTS, 1);
    s.inject_faults(Some(Method::GET), StatusCode::SERVICE_UNAVAILABLE, 1);
    assert_eq!(&c.get("manifests/1.json").await.unwrap()[..], b"m1");
    assert_eq!(s.pending_faults(), 0);

    s.inject_faults(Some(Method::GET), StatusCode::SERVICE_UNAVAILABLE, 2);
    assert_eq!(
        &c.get_range("manifests/1.json", 1..2).await.unwrap()[..],
        b"1"
    );
    s.inject_faults(Some(Method::HEAD), StatusCode::SERVICE_UNAVAILABLE, 2);
    assert_eq!(c.head("manifests/1.json").await.unwrap().size, 2);
    s.inject_faults(Some(Method::GET), StatusCode::TOO_MANY_REQUESTS, 2);
    assert_eq!(c.list_prefix("manifests").await.unwrap().len(), 1);
    s.inject_faults(Some(Method::PUT), StatusCode::SERVICE_UNAVAILABLE, 1);
    c.put_overwrite("_head.json", Bytes::from_static(b"{}"))
        .await
        .unwrap();
    s.inject_faults(Some(Method::POST), StatusCode::SERVICE_UNAVAILABLE, 1);
    c.delete("_head.json").await.unwrap();

    s.inject_faults(Some(Method::PUT), StatusCode::SERVICE_UNAVAILABLE, 1);
    assert!(!c
        .put_if_absent("manifests/1.json", Bytes::from_static(b"other"))
        .await
        .unwrap());
    assert_eq!(&c.get("manifests/1.json").await.unwrap()[..], b"m1");

    let st = s.stats();
    assert_eq!(st.faults_injected, 14);
    assert_eq!(s.pending_faults(), 0);
    assert!(st.requests >= 14 + 9);
    assert_eq!(st.put_conflicts, 1);
    assert!(st.bytes_read >= 3);
}

#[tokio::test]
async fn database_store_survives_transient_faults() {
    let t = Target::mock("faults-log").await;
    let s = t.server();
    let store = DatabaseStore::new(t.client_with_retry(fast_retry(8)));
    for _ in 0..3 {
        s.inject_faults(None, StatusCode::SERVICE_UNAVAILABLE, 1);
        s.inject_faults(None, StatusCode::TOO_MANY_REQUESTS, 1);
    }
    common::commit_chain(&store, 3).await;
    let cold = DatabaseStore::new(t.client_with_retry(fast_retry(5)));
    s.inject_faults(None, StatusCode::SERVICE_UNAVAILABLE, 2);
    assert_eq!(cold.find_head_tx(None).await.unwrap(), Some(common::tx(3)));
    cold.verify_chain(common::tx(1), common::tx(3))
        .await
        .unwrap();
    assert_eq!(s.pending_faults(), 0);
    assert_eq!(s.stats().faults_injected, 8);
}

#[tokio::test]
async fn exhausted_retries_are_unavailable_not_corrupt() {
    let t = Target::mock("exhaust").await;
    let s = t.server();
    let c = t.client_with_retry(fast_retry(2));
    assert!(c
        .put_if_absent("k.bin", Bytes::from_static(b"v"))
        .await
        .unwrap());

    s.inject_faults(Some(Method::GET), StatusCode::SERVICE_UNAVAILABLE, 3);
    let e = c.get("k.bin").await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e}");
    assert_eq!(s.pending_faults(), 0, "1 attempt + 2 retries");

    s.inject_faults(Some(Method::PUT), StatusCode::TOO_MANY_REQUESTS, 3);
    let e = c
        .put_if_absent("k2.bin", Bytes::from_static(b"v"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e}");

    s.inject_faults(Some(Method::GET), StatusCode::SERVICE_UNAVAILABLE, 3);
    let e = c
        .get_verified("k.bin", 1, Sha256::digest(b"v"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e}");

    let endpoint = t.endpoint.clone();
    drop(t);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let dead = ObjectStoreClient::s3(
        &S3Config::new(BUCKET)
            .with_endpoint(endpoint)
            .with_credentials("a", "b")
            .with_retry(fast_retry(1)),
    )
    .unwrap();
    assert_eq!(
        dead.get("k.bin").await.unwrap_err().code(),
        ErrorCode::Unavailable
    );
}

/// Env var that turns [`from_url_s3_child`] into the real test body.
const CHILD_ENV: &str = "NORMADB_S3_FROM_URL_CHILD_URL";

/// `ObjectStoreClient::from_url("s3://...")` reads `AWS_*` from the process
/// environment. Rather than mutate this process's environment (racy with
/// parallel tests), re-run this test binary with a clean `AWS_*` set that
/// points at the server, and run [`from_url_s3_child`] there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn from_url_s3_uses_env_and_conditional_put() {
    let t = Target::new("from-url").await;
    let url = format!("s3://{}/{}", t.bucket, t.prefix);
    let mut cmd = tokio::process::Command::new(std::env::current_exe().unwrap());
    cmd.args([
        "from_url_s3_child",
        "--exact",
        "--nocapture",
        "--test-threads=1",
    ]);
    for (k, _) in std::env::vars_os() {
        if k.to_str().is_some_and(|k| k.starts_with("AWS_")) {
            cmd.env_remove(k);
        }
    }
    cmd.env(CHILD_ENV, &url)
        .env("AWS_ENDPOINT", &t.endpoint)
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_ACCESS_KEY_ID", &t.access_key)
        .env("AWS_SECRET_ACCESS_KEY", &t.secret_key)
        .env("AWS_REGION", &t.region)
        .env_remove("NORMADB_S3_ENDPOINT");
    let out = cmd.output().await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("1 passed"), "child did not run:\n{stdout}");

    let c = t.client();
    assert_eq!(&c.get("manifests/1.json").await.unwrap()[..], b"from-url");
    if let Some(m) = &t.mock {
        assert_eq!(m.stats().put_conflicts, 1);
        assert!(m.keys().contains(&t.key("manifests/1.json")));
    }
}

/// The child half of [`from_url_s3_uses_env_and_conditional_put`]; passes
/// trivially when run on its own.
#[tokio::test]
async fn from_url_s3_child() {
    let Ok(url) = std::env::var(CHILD_ENV) else {
        return;
    };
    let c = ObjectStoreClient::from_url(&url).unwrap();
    assert!(c
        .put_if_absent("manifests/1.json", Bytes::from_static(b"from-url"))
        .await
        .unwrap());
    assert!(!c
        .put_if_absent("manifests/1.json", Bytes::from_static(b"other"))
        .await
        .unwrap());
    assert_eq!(c.list_prefix("manifests").await.unwrap().len(), 1);
    let c2 = ObjectStoreClient::from_url_with_retry(&url, fast_retry(3)).unwrap();
    assert_eq!(&c2.get("manifests/1.json").await.unwrap()[..], b"from-url");
}

#[tokio::test]
async fn s3_compatible_rejects_bad_config_without_io() {
    let e =
        ObjectStoreClient::s3_compatible("http://127.0.0.1:1", "b", "bad//prefix", "a", "s", None)
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
}
