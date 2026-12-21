use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use normadb_client::{ChangeSet, ErrorKind, NormaClient};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{api_error, ok, outcome_json, pack_json, Mock, Reply};

/// A mock answering the first `failures.len()` requests with those replies
/// and every later one with `success`.
async fn flaky(failures: Vec<Reply>, success: serde_json::Value) -> Mock {
    let n = Arc::new(AtomicUsize::new(0));
    Mock::start(move |_| {
        let i = n.fetch_add(1, Ordering::SeqCst);
        failures
            .get(i)
            .cloned()
            .unwrap_or_else(|| ok(success.clone()))
    })
    .await
}

fn changeset() -> ChangeSet {
    let mut cs = ChangeSet::new("alice");
    cs.node("/s", "k", "us").unwrap();
    cs
}

#[tokio::test]
async fn reads_retry_on_502_503_504_and_429() {
    let m = flaky(
        vec![
            api_error(503, "unavailable", None),
            api_error(502, "internal", None),
        ],
        pack_json(),
    )
    .await;
    let pack = m.client().database("d").query("x").await.unwrap();
    assert_eq!(pack.result_sha256, "res");
    assert_eq!(m.seen().len(), 3);

    let m = flaky(
        vec![
            api_error(504, "internal", None),
            api_error(429, "rate_limited", None),
        ],
        json!({"tx": 3}),
    )
    .await;
    assert_eq!(m.client().database("d").admin().info().await.unwrap().tx, 3);
    assert_eq!(m.seen().len(), 3);
}

#[tokio::test]
async fn retries_stop_after_max_retries() {
    let m = flaky(vec![api_error(503, "unavailable", None); 9], pack_json()).await;
    let e = m.client().database("d").query("x").await.unwrap_err();
    assert_eq!(e.status(), Some(503));
    assert_eq!(m.seen().len(), 3, "the first attempt and 2 retries");

    let m = flaky(vec![api_error(503, "unavailable", None); 9], pack_json()).await;
    let c = NormaClient::builder(&m.url).max_retries(0).build().unwrap();
    assert!(c.database("d").query("x").await.is_err());
    assert_eq!(m.seen().len(), 1, "max_retries(0) disables retries");

    let m = flaky(vec![api_error(503, "unavailable", None); 9], pack_json()).await;
    let c = NormaClient::builder(&m.url).max_retries(4).build().unwrap();
    assert!(c.database("d").query("x").await.is_err());
    assert_eq!(m.seen().len(), 5);
}

#[tokio::test]
async fn never_retries_500_or_other_4xx() {
    for (status, code) in [
        (500, "internal"),
        (400, "invalid_request"),
        (404, "not_found"),
        (409, "conflict"),
    ] {
        let m = flaky(vec![api_error(status, code, None); 3], pack_json()).await;
        let e = m.client().database("d").query("x").await.unwrap_err();
        assert_eq!(e.status(), Some(status));
        assert_eq!(m.seen().len(), 1, "{status}");
        let m = flaky(
            vec![api_error(status, code, None); 3],
            outcome_json(json!({})),
        )
        .await;
        assert!(m.client().database("d").mutate(&changeset()).await.is_err());
        assert_eq!(m.seen().len(), 1, "keyed write, {status}");
    }
}

#[tokio::test]
async fn keyed_writes_retry_and_reuse_their_key() {
    let m = flaky(
        vec![
            api_error(502, "internal", None),
            api_error(504, "internal", None),
        ],
        outcome_json(json!({})),
    )
    .await;
    let out = m.client().database("d").mutate(&changeset()).await.unwrap();
    assert_eq!(out.batch_id, "01JB");
    let keys: Vec<Option<String>> = m.seen().iter().map(crate::Seen::key).collect();
    assert_eq!(keys.len(), 3);
    assert!(keys[0].is_some());
    assert!(
        keys.iter().all(|k| k == &keys[0]),
        "one key for every attempt: {keys:?}"
    );

    let m = flaky(vec![api_error(503, "unavailable", None)], json!({})).await;
    let db = m.client().database("d");
    let sync = db
        .sync(normadb_client::SyncRequest::upsert(Vec::new()))
        .await;
    assert!(sync.is_ok(), "{sync:?}");
    let seen = m.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].key(), seen[1].key());
    assert_eq!(seen[0].json(), seen[1].json(), "the same body is resent");

    let m = flaky(
        vec![api_error(502, "internal", None)],
        outcome_json(json!({})),
    )
    .await;
    m.client()
        .database("d")
        .retract_version(1)
        .idempotency_key("r-1")
        .await
        .unwrap();
    assert_eq!(
        m.seen().len(),
        2,
        "a caller-keyed write retries like a read"
    );

    let m = flaky(
        vec![api_error(503, "unavailable", None)],
        outcome_json(json!({})),
    )
    .await;
    m.client()
        .database("d")
        .drafts()
        .submit("d1")
        .await
        .unwrap();
    let seen = m.seen();
    assert_eq!(seen.len(), 2, "draft submit is keyed");
    assert_eq!(seen[0].key(), seen[1].key());
}

#[tokio::test]
async fn unkeyed_writes_retry_only_when_refused_before_work() {
    let cases = [
        (api_error(503, "unavailable", None), 1),
        (api_error(502, "internal", None), 1),
        (api_error(504, "internal", None), 1),
        (api_error(503, "unavailable", Some("wal_backpressure")), 2),
        (api_error(429, "rate_limited", None), 2),
    ];
    for (reply, attempts) in cases {
        let status = reply.0;
        let m = flaky(vec![reply], outcome_json(json!({}))).await;
        let res = m.client().database("d").retract_version(1).await;
        assert_eq!(m.seen().len(), attempts, "{status}");
        assert_eq!(res.is_ok(), attempts == 2, "{status}");
        assert_eq!(m.seen()[0].key(), None);
    }
    let m = flaky(
        vec![api_error(503, "unavailable", Some("wal_backpressure")); 2],
        json!({"tx": 1, "manifest_sha256": "m", "batch_id": "b"}),
    )
    .await;
    m.client()
        .database("d")
        .erase([normadb_client::ErasureTarget::node(1)], "gdpr")
        .await
        .unwrap();
    assert_eq!(m.seen().len(), 3);
}

#[tokio::test]
async fn a_503_without_retry_after_is_never_retried() {
    for rule in [None, Some("wal_backpressure")] {
        let unclear = || {
            let (status, _, body) = api_error(503, "unavailable", rule);
            (status, Vec::new(), body)
        };
        let m = flaky(vec![unclear()], pack_json()).await;
        let e = m.client().database("d").query("x").await.unwrap_err();
        assert_eq!((e.status(), e.retry_after()), (Some(503), None));
        assert!(!e.is_retryable());
        assert_eq!(m.seen().len(), 1, "read, {rule:?}");

        let m = flaky(vec![unclear()], outcome_json(json!({}))).await;
        assert!(m.client().database("d").mutate(&changeset()).await.is_err());
        assert_eq!(m.seen().len(), 1, "keyed write, {rule:?}");

        let m = flaky(vec![unclear()], outcome_json(json!({}))).await;
        assert!(m.client().database("d").retract_version(1).await.is_err());
        assert_eq!(m.seen().len(), 1, "unkeyed write, {rule:?}");
    }
}

#[tokio::test]
async fn health_probes_never_retry() {
    let m = flaky(
        vec![
            api_error(503, "unavailable", None),
            api_error(429, "rate_limited", None),
        ],
        json!({}),
    )
    .await;
    let c = m.client();
    assert_eq!(c.ready().await.unwrap().status, 503);
    assert_eq!(c.ready().await.unwrap().status, 429);
    assert_eq!(m.seen().len(), 2);
}

#[tokio::test]
async fn retry_after_is_honoured() {
    let m = flaky(
        vec![(
            429,
            vec![("retry-after", "1".into())],
            json!({"error": {"code": "rate_limited", "message": "slow down"}}).to_string(),
        )],
        pack_json(),
    )
    .await;
    let started = Instant::now();
    m.client().database("d").query("x").await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(950));
    assert_eq!(m.seen().len(), 2);
}

/// A raw HTTP server that drops the first `drops` connections unanswered
/// and answers later ones with `body`; returns its URL and connection count.
async fn dropping_server(drops: usize, body: String) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let n = seen.fetch_add(1, Ordering::SeqCst);
            if n < drops {
                drop(sock);
                continue;
            }
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let mut got = Vec::new();
                loop {
                    let r = sock.read(&mut buf).await.unwrap_or(0);
                    if r == 0 {
                        return;
                    }
                    got.extend_from_slice(&buf[..r]);
                    if let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&got[..end]).to_lowercase();
                        let len = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if got.len() >= end + 4 + len {
                            break;
                        }
                    }
                }
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), count)
}

#[tokio::test]
async fn transport_errors_retry_reads_and_keyed_writes_only() {
    let (url, count) = dropping_server(1, pack_json().to_string()).await;
    let c = NormaClient::builder(&url).build().unwrap();
    c.database("d").query("x").await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);

    let (url, count) = dropping_server(1, outcome_json(json!({})).to_string()).await;
    let c = NormaClient::builder(&url).build().unwrap();
    c.database("d").mutate(&changeset()).await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);

    let (url, count) = dropping_server(1, outcome_json(json!({})).to_string()).await;
    let c = NormaClient::builder(&url).build().unwrap();
    let e = c.database("d").retract_version(1).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Transport, "{e}");
    assert_eq!(
        count.load(Ordering::SeqCst),
        1,
        "an unkeyed write may have landed"
    );
}
