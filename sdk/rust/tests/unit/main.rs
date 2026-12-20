//! Unit tests against an in-process mock `normad` (axum on 127.0.0.1:0).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]
#![expect(
    clippy::needless_pass_by_value,
    reason = "test helpers take owned fixtures for readability"
)]

mod batch;
mod changeset;
mod client;
mod pack;
mod reads;
mod retries;
mod views;
mod writes;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use normadb_client::{NormaClient, Source};
use serde_json::{json, Value};

/// One request the mock received.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    query: Option<String>,
    headers: HeaderMap,
    body: String,
}

impl Seen {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }

    fn key(&self) -> Option<String> {
        self.headers
            .get("idempotency-key")
            .map(|v| v.to_str().unwrap().to_owned())
    }
}

type Reply = (u16, Vec<(&'static str, String)>, String);

type Responder = dyn Fn(&Seen) -> Reply + Send + Sync;

struct Mock {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

#[derive(Clone)]
struct MockState {
    seen: Arc<Mutex<Vec<Seen>>>,
    respond: Arc<Responder>,
}

async fn handle(State(st): State<MockState>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let body = to_bytes(body, usize::MAX).await.unwrap_or_default();
    let seen = Seen {
        method: parts.method.to_string(),
        path: parts.uri.path().to_owned(),
        query: parts.uri.query().map(str::to_owned),
        headers: parts.headers.clone(),
        body: String::from_utf8_lossy(&body).into_owned(),
    };
    st.seen.lock().unwrap().push(seen.clone());
    let (status, headers, body) = (st.respond)(&seen);
    let mut resp = Response::builder().status(StatusCode::from_u16(status).unwrap());
    for (k, v) in headers {
        resp = resp.header(k, v);
    }
    resp.header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
        .into_response()
}

impl Mock {
    async fn start<F>(respond: F) -> Self
    where
        F: Fn(&Seen) -> Reply + Send + Sync + 'static,
    {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            seen: Arc::clone(&seen),
            respond: Arc::new(respond),
        };
        let app = Router::new().fallback(handle).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            url: format!("http://{addr}"),
            seen,
        }
    }

    fn client(&self) -> NormaClient {
        NormaClient::builder(&self.url)
            .token("tok-123")
            .header("x-trace", "unit")
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap()
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

/// A client whose every request fails to connect.
fn offline() -> NormaClient {
    NormaClient::builder("http://127.0.0.1:9")
        .max_retries(0)
        .build()
        .unwrap()
}

const BIG: u64 = 9_007_199_254_740_993;

fn ok(body: Value) -> Reply {
    (200, vec![], body.to_string())
}

fn not_found() -> Reply {
    (404, vec![], String::new())
}

fn merge(mut base: Value, extra: Value) -> Value {
    for (k, v) in extra.as_object().unwrap() {
        base[k] = v.clone();
    }
    base
}

fn src() -> Source {
    Source::new("https://example.org", "alice")
}

fn ctx(cutoff: Value) -> Value {
    json!({"db_id": "db1", "tx": BIG, "manifest_sha256": "aa",
           "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb"},
           "as_of": "2024-05-01", "assertion_cutoff": cutoff, "lifecycle": ["verified"],
           "min_tier": null, "labels_sha256": "cc", "overlay": null})
}

fn node_json(uri: &str, id: u64) -> Value {
    json!({"uri": uri, "node_id": id, "kind": "k", "scope": "us", "authority": 1,
           "redirected_from": []})
}

fn version_json(id: u64, extra: Value) -> Value {
    merge(
        json!({"version_id": id, "variant": "en", "title": null,
            "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01",
            "lifecycle": "verified", "tier": "machine", "flags": [], "text_sha256": "dd",
            "source": {"uri": "https://example.org", "producer": "alice"}}),
        extra,
    )
}

fn item_json() -> Value {
    json!({"rank": 1,
        "node": {"uri": "/s", "node_id": 7, "kind": "statute_section", "scope": "us/ny",
                 "authority": 3, "redirected_from": []},
        "version": version_json(220_101, json!({"effective_from": "2020-01-01", "effective_to": null})),
        "passages": [], "scores": {"final": -5, "base": 10, "rrf": 3,
            "channels": {"lexical": {"rank": 1, "score": 42}}},
        "verification_required": true, "reasons": ["negative_treatment"],
        "treatment": [{"edge_id": 771_200, "kind": "invalidates", "category": 3, "severity": 200,
            "valid_from": "2024-03-01", "valid_to": null, "asserted_at": "2024-09-01",
            "end_asserted_at": null, "from": {"uri": "/j", "kind": "judgment", "version_id": null},
            "excerpt": null}],
        "closure": [], "variants": [], "restricted_context_omitted": false})
}

fn pack_json() -> Value {
    json!({"normadb": "0.1", "context": ctx(json!("2024-05-01")), "request_sha256": "r1",
        "replay": {"level": "exact", "token": "tok"},
        "items": [item_json()],
        "attached": [], "omitted": {"items": [], "closure": [], "undated_versions": 2},
        "budget": {"max_bytes": 24000, "used_bytes": 10}, "result_sha256": "res"})
}

fn outcome_json(extra: Value) -> Value {
    merge(
        json!({"tx": BIG, "manifest_sha256": "m", "batch_id": "01JB", "kind": "ingest",
            "idempotent_replay": false,
            "assigned": {"nodes": {"/s": 7}, "versions": {"~v1": BIG}, "edges": {"~e2": 5},
                         "mentions": {}},
            "state_hashes": {"versions": {BIG.to_string(): "h1"}, "edges": {"5": "h2"}},
            "triggered": 0}),
        extra,
    )
}

fn api_error(status: u16, code: &str, rule: Option<&str>) -> Reply {
    let mut error = json!({"code": code, "message": "refused", "details": []});
    if let Some(rule) = rule {
        error["rule"] = json!(rule);
    }
    (
        status,
        vec![("retry-after", "0".into())],
        json!({ "error": error }).to_string(),
    )
}
