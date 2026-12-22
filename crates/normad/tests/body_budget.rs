//! Request bodies are read only for an authenticated caller, and only
//! within one byte budget shared by the whole process.
#![expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use common::{create_legal, standard_tokens, start, static_config, Client};
use hyper::body::Frame;
use normad::{NormadApp, RunningServer, ServerConfig};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tower::ServiceExt;

const MAX_BODY: usize = 64 * 1024;

const DEADLINE: Duration = Duration::from_secs(20);

const BODY_ROUTES: [(&str, &str); 32] = [
    ("DELETE", "/v1/databases/law"),
    ("POST", "/v1/databases/law/mount"),
    ("POST", "/v1/databases/law/unmount"),
    ("POST", "/v1/db/law/query"),
    ("POST", "/v1/db/law/lookup"),
    ("POST", "/v1/db/law/text"),
    ("POST", "/v1/db/law/traverse"),
    ("POST", "/v1/db/law/scan"),
    ("POST", "/v1/db/law/replay"),
    ("POST", "/v1/db/law/batches"),
    ("PUT", "/v1/db/law/batches/b/records/nodes"),
    ("POST", "/v1/db/law/batches/b/commit"),
    ("POST", "/v1/db/law/batches/b/build"),
    ("POST", "/v1/db/law/reviews"),
    ("POST", "/v1/db/law/rollback"),
    ("POST", "/v1/db/law/erase"),
    ("POST", "/v1/db/law/mutate"),
    ("POST", "/v1/db/law/versions"),
    ("PATCH", "/v1/db/law/versions/1/state"),
    ("PATCH", "/v1/db/law/edges/1/state"),
    ("POST", "/v1/db/law/versions/1/retract"),
    ("POST", "/v1/db/law/edges/1/retract"),
    ("POST", "/v1/db/law/sync"),
    ("POST", "/v1/db/law/sync/bulk"),
    ("POST", "/v1/db/law/drafts"),
    ("PUT", "/v1/db/law/drafts/d"),
    ("POST", "/v1/db/law/drafts/d/preview"),
    ("POST", "/v1/db/law/drafts/d/submit"),
    ("POST", "/v1/db/law/pins"),
    ("PUT", "/v1/db/law/pack"),
    ("PATCH", "/v1/db/law/settings"),
    ("POST", "/v1/db/law/compact"),
];

struct Watched(Arc<AtomicBool>);

impl hyper::body::Body for Watched {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        self.0.store(true, Ordering::Relaxed);
        Poll::Ready(None)
    }
}

async fn status_and_read(app: &NormadApp, route: (&str, &str), token: &str) -> (u16, bool) {
    let read = Arc::new(AtomicBool::new(false));
    let request = axum::http::Request::builder()
        .method(route.0)
        .uri(route.1)
        .header("authorization", format!("Bearer {token}"))
        .body(axum::body::Body::new(Watched(Arc::clone(&read))))
        .unwrap();
    let response = app.router().oneshot(request).await.unwrap();
    (response.status().as_u16(), read.load(Ordering::Relaxed))
}

#[tokio::test(flavor = "multi_thread")]
async fn no_route_reads_a_body_before_the_token_and_the_grant_are_checked() {
    let app = NormadApp::new(static_config(standard_tokens()))
        .await
        .unwrap();
    let every = BODY_ROUTES
        .into_iter()
        .chain([("POST", "/v1/databases"), ("POST", "/v1/db/law/verify")]);
    for route in every {
        let seen = status_and_read(&app, route, "nobody").await;
        assert_eq!(seen, (401, false), "{route:?} without a valid token");
    }
    for route in BODY_ROUTES {
        let seen = status_and_read(&app, route, "outsider-token").await;
        assert_eq!(seen, (403, false), "{route:?} without a grant");
    }
    let seen = status_and_read(&app, ("POST", "/v1/databases"), "alice-token").await;
    assert_eq!(seen, (400, true), "an allowed caller's body is read");
}

async fn open(addr: SocketAddr, token: Option<&str>, framing: &str) -> TcpStream {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let auth = token.map_or_else(String::new, |t| format!("Authorization: Bearer {t}\r\n"));
    let head = format!(
        "POST /v1/db/law/lookup HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\n{framing}\r\n\r\n"
    );
    s.write_all(head.as_bytes()).await.unwrap();
    s
}

async fn stalled(addr: SocketAddr, framing: &str) -> TcpStream {
    let framing = format!("Expect: 100-continue\r\n{framing}");
    let mut s = open(addr, Some("alice-token"), &framing).await;
    assert_eq!(
        status_line(&mut s).await,
        "HTTP/1.1 100",
        "the body is read"
    );
    s
}

async fn status_line(s: &mut TcpStream) -> String {
    let mut line = [0u8; 12];
    tokio::time::timeout(DEADLINE, s.read_exact(&mut line))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&line).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_upload_without_a_token_is_refused_before_it_is_sent() {
    let server = start(static_config(standard_tokens())).await;
    let mut s = open(server.addr(), None, "Content-Length: 200000000").await;
    assert_eq!(status_line(&mut s).await, "HTTP/1.1 401");
    server.shutdown().await;
}

async fn small_budget() -> (RunningServer, Client) {
    let server = start(ServerConfig {
        max_body_bytes: MAX_BODY,
        ..static_config(standard_tokens())
    })
    .await;
    let alice = Client::new(server.addr(), Some("alice-token"));
    create_legal(&alice, "law", None).await;
    (server, alice)
}

async fn lookup(alice: &Client) -> common::Resp {
    let body = json!({"as_of": "2024-03-01", "uris": ["/us/ny/lab/h1"]});
    alice.post("/v1/db/law/lookup", &body).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_used_up_budget_refuses_bodies_at_once_until_the_clients_disconnect() {
    for framing in ["Content-Length: 65536", "Transfer-Encoding: chunked"] {
        let (server, alice) = small_budget().await;
        lookup(&alice).await.ok(200);
        let first = stalled(server.addr(), framing).await;
        let second = stalled(server.addr(), framing).await;

        let refused = lookup(&alice).await;
        assert_eq!(refused.status, 503, "{framing}");
        assert_eq!(refused.code(), "unavailable", "{framing}");
        assert_eq!(refused.header("retry-after"), Some("1"), "{framing}");
        let anon = Client::new(server.addr(), None);
        for path in ["/v1/healthz", "/v1/readyz", "/v1/metrics", "/metrics"] {
            assert_eq!(anon.get(path).await.status, 200, "{path}");
        }
        alice.get("/v1/db/law/head").await.ok(200);
        assert_eq!(lookup(&anon).await.status, 401);
        assert_eq!(lookup(&alice.as_("outsider-token")).await.status, 403);

        drop((first, second));
        let deadline = Instant::now() + DEADLINE;
        while lookup(&alice).await.status != 200 {
            assert!(Instant::now() < deadline, "{framing} is still reserved");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        server.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_request_gives_its_reservation_back() {
    let (server, alice) = small_budget().await;
    let unparsable = Value::String("x".repeat(MAX_BODY - 2));
    let oversized = Value::String("x".repeat(MAX_BODY));
    for _ in 0..4 {
        let r = alice.post("/v1/db/law/lookup", &unparsable).await;
        assert_eq!(r.status, 400);
        let r = alice.post("/v1/db/law/lookup", &oversized).await;
        assert_eq!(r.status, 413);
    }
    lookup(&alice).await.ok(200);
    server.shutdown().await;
}
