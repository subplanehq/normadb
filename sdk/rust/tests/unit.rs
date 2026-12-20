//! Unit tests against an in-process mock `normad` (axum on 127.0.0.1:0).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]
#![expect(
    clippy::needless_pass_by_value,
    reason = "test helpers take owned fixtures for readability"
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use normadb_client::*;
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

type Responder = dyn Fn(&Seen) -> (u16, Vec<(&'static str, String)>, String) + Send + Sync;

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
        F: Fn(&Seen) -> (u16, Vec<(&'static str, String)>, String) + Send + Sync + 'static,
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

fn ok(body: Value) -> (u16, Vec<(&'static str, String)>, String) {
    (200, vec![], body.to_string())
}

fn ctx(cutoff: Value) -> Value {
    json!({"db_id": "db1", "tx": 9_007_199_254_740_993u64, "manifest_sha256": "aa",
           "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb"},
           "as_of": "2024-05-01", "assertion_cutoff": cutoff, "lifecycle": ["verified"],
           "min_tier": null, "labels_sha256": "cc", "overlay": null})
}

fn version_json(id: u64, extra: Value) -> Value {
    let mut v = json!({"version_id": id, "variant": "en", "title": null,
        "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01",
        "lifecycle": "verified", "tier": "machine", "flags": [], "text_sha256": "dd",
        "source": {"uri": "https://example.org", "producer": "alice"}});
    for (k, x) in extra.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

fn pack_json() -> Value {
    json!({"normadb": "0.1", "context": ctx(json!("2024-05-01")), "request_sha256": "r1",
        "replay": {"level": "exact", "token": "tok"},
        "items": [{"rank": 1,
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
            "closure": [], "variants": [], "restricted_context_omitted": false}],
        "attached": [], "omitted": {"items": [], "closure": [], "undated_versions": 2},
        "budget": {"max_bytes": 24000, "used_bytes": 10}, "result_sha256": "res"})
}

fn src() -> Source {
    Source::new("https://example.org", "alice")
}

fn offline_batch() -> BatchClient {
    NormaClient::builder("http://127.0.0.1:9")
        .build()
        .unwrap()
        .database("db")
        .attach_batch("01JTESTBATCH")
}

#[tokio::test]
async fn sends_auth_and_custom_headers() {
    let m = Mock::start(|_| {
        ok(
            json!({"tx": 12, "pack": {"id": "legal", "version": "1", "sha256": "x"},
        "settings": {"hidden_context": "flag"}, "future_member": true}),
        )
    })
    .await;
    let head = m.client().database("ny law").head().await.unwrap();
    assert_eq!(head.tx, 12);
    assert_eq!(head.pack.unwrap().id, "legal");
    assert_eq!(
        head.extra["future_member"],
        json!(true),
        "unknown fields are kept, not rejected"
    );
    let s = &m.seen()[0];
    assert_eq!(s.method, "GET");
    assert_eq!(s.path, "/v1/db/ny%20law/head");
    assert_eq!(s.headers["authorization"], "Bearer tok-123");
    assert_eq!(s.headers["x-trace"], "unit");
    assert_eq!(s.headers["accept"], "application/json");
}

#[tokio::test]
async fn maps_api_errors() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/db/x/head" => (
            422,
            vec![("x-normadb-request-id", "req-1".into()), ("x-normadb-tx", "41".into())],
            json!({"error": {"code": "invariant_violation", "message": "bad",
                "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlap"}]}})
                .to_string(),
        ),
        "/v1/db/y/head" => (503, vec![], "upstream down".into()),
        _ => (429, vec![], String::new()),
    })
    .await;
    let c = m.client();
    let e = c.database("x").head().await.unwrap_err();
    match &e {
        NormaClientError::Api {
            status,
            code,
            message,
            details,
            request_id,
            tx,
        } => {
            assert_eq!(*status, 422);
            assert_eq!(code, "invariant_violation");
            assert_eq!(message, "bad");
            assert_eq!(details[0].rule.as_deref(), Some("K9"));
            assert_eq!(request_id.as_deref(), Some("req-1"));
            assert_eq!(*tx, Some(41));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(e.has_rule("K9"));
    assert!(!e.is_retryable());
    let e = c.database("y").head().await.unwrap_err();
    assert_eq!((e.status(), e.code()), (Some(503), "unavailable"));
    assert!(e.is_retryable());
    let e = c.database("z").head().await.unwrap_err();
    assert_eq!(e.status(), Some(429));
    assert!(e.is_retryable());
}

#[tokio::test]
async fn health_metrics_and_create_database() {
    let m = Mock::start(|s| match s.path.as_str() {
        "/v1/healthz" => ok(json!({"status": "ok"})),
        "/v1/readyz" => (503, vec![], "not ready".into()),
        "/metrics" => (200, vec![], "# HELP normad_up 1\nnormad_up 1\n".into()),
        "/v1/databases" => (
            201,
            vec![],
            json!({"name": "law", "db_id": "d1", "tx": 1,
            "manifest_sha256": "m", "pack": {"id": "legal", "version": "1", "sha256": "s"}})
            .to_string(),
        ),
        _ => (404, vec![], String::new()),
    })
    .await;
    let c = m.client();
    let h = c.healthz().await.unwrap();
    assert!(h.ok);
    assert_eq!(h.body["status"], "ok");
    let r = c.readyz().await.unwrap();
    assert!(!r.ok);
    assert_eq!(r.status, 503);
    assert!(c.metrics().await.unwrap().contains("normad_up 1"));
    let created = c
        .create_database("law", "[pack]\n", Some(json!({"hidden_context": "flag"})))
        .await
        .unwrap();
    assert_eq!(created.pack.id, "legal");
    let body: Value = serde_json::from_str(&m.seen().last().unwrap().body).unwrap();
    assert_eq!(
        body,
        json!({"name": "law", "pack_toml": "[pack]\n", "settings": {"hidden_context": "flag"}})
    );
}

#[tokio::test]
async fn query_parses_pack_explain_and_u64_ids() {
    let m = Mock::start(|_| {
        let mut p = pack_json();
        p["explain"] = json!({"segments_total": 3, "segments_pruned": 1, "eligible_versions": 2,
            "eligible_passages": 2, "candidates_per_channel": {"lexical": 2}, "lists_probed": 0,
            "graph_entries_read": 4, "hint_pruned_nodes": 0});
        ok(p)
    })
    .await;
    let db = m.client().database("law");
    let req = QueryRequest::text("notice")
        .as_of("2024-05-01")
        .assertion_cutoff(Some("2024-05-01"))
        .nodes(["/s"])
        .lifecycle([Lifecycle::Proposed, Lifecycle::Verified])
        .explain(true);
    let r = db.query_with_explain(&req).await.unwrap();
    assert_eq!(
        r.pack.context.tx, 9_007_199_254_740_993,
        "IDs above 2^53 are exact"
    );
    assert_eq!(
        r.pack.context.assertion_cutoff.as_deref(),
        Some("2024-05-01")
    );
    assert_eq!(r.pack.omitted.undated_versions, 2);
    assert_eq!(r.explain.unwrap().segments_total, Some(3));
    let it = &r.pack.items[0];
    assert_eq!(it.scores.final_score, -5);
    assert_eq!(it.treatment[0].asserted_at.as_deref(), Some("2024-09-01"));
    assert_eq!(it.treatment[0].end_asserted_at, None);
    assert_eq!(it.version.effective_to, None);
    let sent: Value = serde_json::from_str(&m.seen()[0].body).unwrap();
    assert_eq!(
        sent,
        json!({"as_of": "2024-05-01", "assertion_cutoff": "2024-05-01",
        "lifecycle": ["proposed", "verified"], "query": {"text": "notice"},
        "filter": {"nodes": ["/s"]}, "explain": true})
    );

    let rec = db.audit_record(&r.pack, &req);
    assert_eq!(rec.request.read.tx, Some(9_007_199_254_740_993));
    let rt: AuditRecord = serde_json::from_str(&serde_json::to_string(&rec).unwrap()).unwrap();
    assert_eq!(rt, rec, "audit records round-trip through JSON");
}

#[test]
fn version_projection_builders_and_wire_shape() {
    let mut q = QueryRequest::text("x");
    assert!(!serde_json::to_value(&q)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("include_attrs"));
    q = q
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true)
        .include_created_tx(true);
    let v = serde_json::to_value(&q).unwrap();
    assert_eq!(v["include_attrs"], json!(true));
    assert_eq!(v["include_facets"], json!(true));
    assert_eq!(v["include_reviews"], json!(true));
    assert_eq!(v["include_created_by"], json!(true));
    assert_eq!(v["include_created_tx"], json!(true));

    let l = LookupRequest::uris(["/s"])
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true)
        .include_created_tx(true);
    let v = serde_json::to_value(&l).unwrap();
    for key in [
        "include_attrs",
        "include_facets",
        "include_reviews",
        "include_created_by",
        "include_created_tx",
    ] {
        assert_eq!(v[key], json!(true), "{key}");
    }

    let s = ScanRequest::in_force()
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true)
        .include_created_tx(true);
    let v = serde_json::to_value(&s).unwrap();
    for key in [
        "include_attrs",
        "include_facets",
        "include_reviews",
        "include_created_by",
        "include_created_tx",
    ] {
        assert_eq!(v[key], json!(true), "{key}");
    }
}

#[tokio::test]
async fn version_projections_round_trip() {
    let details = json!({
        "attrs": {"population": "100"},
        "facets": {"regulator": "fda"},
        "created_by": "alice",
        "created_tx": 9_007_199_254_740_995u64,
        "reviews": [{
            "review_id": 9_007_199_254_740_993u64,
            "principal": "bob",
            "principal_class": "human",
            "verdict": "approve",
            "tier": "reviewed",
            "note": "checked",
            "tx": 9_007_199_254_740_994u64
        }]
    });
    let m = Mock::start(move |s| match s.path.as_str() {
        "/v1/db/d/query" => {
            let mut p = pack_json();
            for (k, v) in details.as_object().unwrap() {
                p["items"][0]["version"][k] = v.clone();
            }
            ok(p)
        }
        "/v1/db/d/lookup" => {
            let mut v = version_json(
                1,
                json!({"effective_from": "2020-01-01", "effective_to": null}),
            );
            for (k, x) in details.as_object().unwrap() {
                v[k] = x.clone();
            }
            ok(json!({
                "context": ctx(Value::Null),
                "results": [{"node": {"uri": "/s", "node_id": 7, "kind": "k", "scope": "us",
                                       "authority": 1, "redirected_from": []},
                             "versions": [v]}]
            }))
        }
        "/v1/db/d/scan" => {
            let mut v = version_json(
                1,
                json!({
                    "node_id": 7,
                    "effective": [{"from": "2020-01-01", "to": null}],
                    "superseded": false
                }),
            );
            for (k, x) in details.as_object().unwrap() {
                v[k] = x.clone();
            }
            ok(json!({
                "normadb": "0.1", "context": ctx(Value::Null),
                "request_sha256": "ee", "replay": {"level": "exact", "token": "t"},
                "mode": "in_force", "order": "valid_from_asc",
                "rows": [{"node": {"uri": "/s", "node_id": 7, "kind": "k", "scope": "us",
                                   "authority": 1, "redirected_from": []},
                          "version": v}],
                "total_count": 1, "next_cursor": null,
                "budget": {"max_bytes": 100, "used_bytes": 50},
                "result_sha256": "ff"
            }))
        }
        _ => (404, vec![], String::new()),
    })
    .await;
    let db = m.client().database("d");
    let q = QueryRequest::text("x")
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true)
        .include_created_tx(true);
    let pack = db.query(&q).await.unwrap();
    let qv = &pack.items[0].version;
    assert_eq!(qv.details.created_tx, Some(9_007_199_254_740_995));
    assert_eq!(qv.details.attrs.as_ref().unwrap()["population"], "100");
    assert_eq!(qv.details.facets.as_ref().unwrap()["regulator"], "fda");
    assert_eq!(qv.details.created_by.as_deref(), Some("alice"));
    let re = &qv.details.reviews.as_ref().unwrap()[0];
    assert_eq!(re.review_id, 9_007_199_254_740_993);
    assert_eq!(re.principal, "bob");
    assert_eq!(re.verdict, Verdict::Approve);
    assert_eq!(re.tier.as_deref(), Some("reviewed"));
    assert_eq!(re.note.as_deref(), Some("checked"));
    assert_eq!(re.tx, 9_007_199_254_740_994);
    let sent: Value = serde_json::from_str(&m.seen()[0].body).unwrap();
    for key in [
        "include_attrs",
        "include_facets",
        "include_reviews",
        "include_created_by",
        "include_created_tx",
    ] {
        assert_eq!(sent[key], json!(true), "{key}");
    }

    let l = LookupRequest::uris(["/s"])
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true);
    let looked = db.lookup(&l).await.unwrap();
    let lv = &looked.results[0].as_ref().unwrap().versions[0]
        .as_current()
        .unwrap()
        .version;
    assert_eq!(lv.details.created_by.as_deref(), Some("alice"));
    assert_eq!(lv.details.created_tx, Some(9_007_199_254_740_995));

    let s = ScanRequest::in_force()
        .include_attrs(true)
        .include_facets(true)
        .include_reviews(true)
        .include_created_by(true);
    let scanned = db.scan(&s).await.unwrap();
    let sv = &scanned.rows[0].version;
    assert_eq!(sv.details.facets.as_ref().unwrap()["regulator"], "fda");
    assert_eq!(sv.details.reviews.as_ref().unwrap()[0].principal, "bob");
    assert_eq!(sv.details.created_tx, Some(9_007_199_254_740_995));
}

#[tokio::test]
async fn query_needs_text_or_vectors_and_valid_cutoff() {
    let db = NormaClient::builder("http://127.0.0.1:9")
        .build()
        .unwrap()
        .database("d");
    let e = db.query(&QueryRequest::default()).await.unwrap_err();
    assert!(matches!(e, NormaClientError::Validation(_)));
    let e = db
        .query(&QueryRequest::text("x").assertion_cutoff(Some("2024-5-1")))
        .await
        .unwrap_err();
    assert!(matches!(e, NormaClientError::Validation(_)), "{e}");
}

#[test]
fn closure_patch_field_on_query() {
    let mut q = QueryRequest::text("t");
    assert!(!serde_json::to_value(&q)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("closure"));
    q.closure = PatchField::Null;
    assert_eq!(serde_json::to_value(&q).unwrap()["closure"], Value::Null);
    q.closure = PatchField::Set(ClosureRef::Name("default".into()));
    assert_eq!(
        serde_json::to_value(&q).unwrap()["closure"],
        json!("default")
    );
    let back: QueryRequest =
        serde_json::from_value(json!({"query": {"text": "t"}, "closure": null})).unwrap();
    assert_eq!(back.closure, PatchField::Null);
    let back: QueryRequest = serde_json::from_value(json!({"query": {"text": "t"}})).unwrap();
    assert_eq!(back.closure, PatchField::Unset);
}

#[tokio::test]
async fn replay_reads_match_flag() {
    let m = Mock::start(|_| {
        let mut p = pack_json();
        p["match"] = json!(true);
        ok(p)
    })
    .await;
    let db = m.client().database("law");
    let rec = AuditRecord::new(
        &serde_json::from_value(pack_json()).unwrap(),
        &QueryRequest::text("x"),
    );
    let r = db.replay_audit(&rec).await.unwrap();
    assert_eq!(r.matches, Some(true));
    assert_eq!(r.pack.result_sha256, "res");
    let sent: Value = serde_json::from_str(&m.seen()[0].body).unwrap();
    assert_eq!(sent["expect_result_sha256"], "res");
    assert_eq!(sent["token"], "tok");
    assert_eq!(sent["request"]["as_of"], "2024-05-01");
}

#[tokio::test]
async fn lookup_current_and_history_parse() {
    let m = Mock::start(|s| {
        let body: Value = serde_json::from_str(&s.body).unwrap();
        let node = json!({"uri": "/s", "node_id": 7, "kind": "k", "scope": "us", "authority": 1, "redirected_from": []});
        if body["history"] == json!(true) {
            ok(json!({"context": ctx(Value::Null), "results": [
                {"node": node, "versions": [
                    version_json(1, json!({"void": false, "effective": [{"from": "2020-01-01", "to": "2024-01-01"}]})),
                    version_json(2, json!({"void": true, "valid_from": "2024-01-01", "effective": [{"from": "2024-01-01", "to": null}]})),
                ]}, null]}))
        } else {
            ok(json!({"context": ctx(Value::Null), "results": [
                {"node": node, "versions": [version_json(1, json!({"effective_from": "2020-01-01", "effective_to": null, "text": "hello"}))]}]}))
        }
    })
    .await;
    let db = m.client().database("d");
    let req = LookupRequest::uris(["/s", "/none"])
        .as_of("2024-05-01")
        .include_text(true);

    let any = db.lookup(&req).await.unwrap();
    let v = &any.results[0].as_ref().unwrap().versions[0];
    assert!(!v.is_history());
    assert_eq!(v.text(), Some("hello"));
    assert_eq!(
        v.as_current().unwrap().version.effective_from.as_deref(),
        Some("2020-01-01")
    );

    let cur = db.lookup_current(&req).await.unwrap();
    assert_eq!(
        cur.results[0].as_ref().unwrap().versions[0]
            .version
            .version_id,
        1
    );

    let hist = db.lookup_history(&req).await.unwrap();
    assert!(hist.results[1].is_none());
    let hv = &hist.results[0].as_ref().unwrap().versions;
    assert_eq!(
        hv[0].effective,
        vec![EffectiveInterval::new(
            Some("2020-01-01"),
            Some("2024-01-01")
        )]
    );
    assert!(hv[1].void);
    assert_eq!(
        hv[1].effective,
        vec![EffectiveInterval::new(Some("2024-01-01"), None)]
    );

    let untyped = db.lookup(&req.clone().history(true)).await.unwrap();
    let uv = &untyped.results[0].as_ref().unwrap().versions;
    assert!(uv.iter().all(LookupVersion::is_history));
    assert!(uv[1].as_history().unwrap().void);

    let bodies: Vec<Value> = m
        .seen()
        .iter()
        .map(|s| serde_json::from_str(&s.body).unwrap())
        .collect();
    assert!(
        bodies[1].get("history").is_none(),
        "lookup_current sends history: false (omitted)"
    );
    assert_eq!(bodies[2]["history"], json!(true));
}

#[tokio::test]
async fn traverse_all_and_changes_all_follow_cursors() {
    let m = Mock::start(|s| {
        let node = json!({"uri": "/f", "node_id": 2, "kind": "k", "scope": "us", "authority": 1, "redirected_from": []});
        let entry = |id: u64| json!({"edge_id": id, "kind": "cites", "severity": 0, "far": node,
            "state": {"valid_from": null, "valid_to": "2024-10-01", "asserted_at": "2024-09-01",
                      "end_asserted_at": "2025-02-01", "lifecycle": "verified", "tier": null, "flags": []},
            "evidence": null, "created_tx": 9_007_199_254_740_993u64,
            "source": {"uri": "https://example.org/e", "producer": "p"}});
        match s.path.as_str() {
            "/v1/db/d/traverse" => {
                let b: Value = serde_json::from_str(&s.body).unwrap();
                assert_eq!(b["include_source"], json!(true));
                if b.get("cursor").is_none() {
                    ok(json!({"context": ctx(Value::Null), "node": null, "entries": [entry(1)], "next_cursor": "c1"}))
                } else {
                    ok(json!({"context": ctx(Value::Null), "node": null, "entries": [entry(2)], "next_cursor": null}))
                }
            }
            _ => {
                let row = |tx: u64| json!({"tx": tx, "seq": 0, "op": "correct", "entity": "version",
                    "id": 5, "uri": null, "batch_id": "b", "cause": "request"});
                match s.query.as_deref() {
                    Some("from_tx=3") => ok(json!({"changes": [row(4)], "next_from_tx": 4, "head_tx": 4})),
                    Some("from_tx=4") => ok(json!({"changes": [], "next_from_tx": 4, "head_tx": 4})),
                    _ => ok(json!({"changes": [row(3)], "next_from_tx": 3, "head_tx": 4})),
                }
            }
        }
    })
    .await;
    let db = m.client().database("d");
    let all = db
        .traverse_all(
            &TraverseRequest::new("/s", Direction::In)
                .limit(1)
                .include_source(true),
        )
        .await
        .unwrap();
    assert_eq!(all[0].created_tx, 9_007_199_254_740_993);
    assert_eq!(
        all[1].source.as_ref().map(|s| s.uri.as_str()),
        Some("https://example.org/e")
    );
    assert_eq!(
        all.iter().map(|e| e.edge_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(all[0].state.end_asserted_at.as_deref(), Some("2025-02-01"));
    let rows = db.changes_all(Some(2)).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.tx).collect::<Vec<_>>(), vec![3, 4]);
    assert_eq!(rows[0].op, "correct");
}

#[tokio::test]
async fn scan_all_follows_cursors_and_serializes_the_request() {
    let m = Mock::start(|s| {
        let node = json!({"uri": "/f", "node_id": 2, "kind": "k", "scope": "us", "authority": 1, "redirected_from": []});
        let row = |id: u64, superseded: bool| json!({"node": node,
            "version": {"version_id": id, "node_id": 2, "variant": "en", "title": null,
                "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01",
                "effective": [{"from": "2020-01-01", "to": null}], "superseded": superseded,
                "lifecycle": "verified", "tier": null, "flags": [], "text_sha256": "dd",
                "source": {"uri": "https://example.org", "producer": "alice"}},
            "text": {"text": "abc", "truncated": true}});
        let page = |rows: Vec<Value>, next: Value| ok(json!({"normadb": "0.1", "context": ctx(Value::Null),
            "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "timeline",
            "order": "valid_from_desc", "rows": rows, "total_count": 2, "next_cursor": next,
            "budget": {"max_bytes": 100, "used_bytes": 50}, "result_sha256": "ff"}));
        let b: Value = serde_json::from_str(&s.body).unwrap();
        if b["page"].get("cursor").is_none() {
            page(vec![row(9_007_199_254_740_993, false)], json!("c1"))
        } else {
            page(vec![row(7, true)], Value::Null)
        }
    })
    .await;
    let db = m.client().database("d");
    let req = ScanRequest::timeline(Some("2024-01-01"), None::<&str>)
        .include_superseded(true)
        .order(ScanOrder::ValidFromDesc)
        .limit(1)
        .count(true)
        .text(3)
        .max_bytes(100)
        .assertion_cutoff(Some("2024-05-01"));
    let rows = db.scan_all(&req).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.version.version_id, r.version.superseded))
            .collect::<Vec<_>>(),
        vec![(9_007_199_254_740_993, false), (7, true)]
    );
    assert_eq!(rows[0].text.as_ref().unwrap().text, "abc");
    let seen = m.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].path, "/v1/db/d/scan");
    let first: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(
        first,
        json!({"assertion_cutoff": "2024-05-01", "mode": "timeline",
               "window": {"from": "2024-01-01"}, "include_superseded": true,
               "order": "valid_from_desc", "page": {"limit": 1}, "count": true,
               "text": {"max_bytes_per_row": 3}, "budget": {"max_bytes": 100}})
    );
    let second: Value = serde_json::from_str(&seen[1].body).unwrap();
    assert_eq!(second["page"], json!({"limit": 1, "cursor": "c1"}));
    let bad = ScanRequest::in_force().assertion_cutoff(Some("2024-5-1"));
    assert!(matches!(
        db.scan(&bad).await,
        Err(NormaClientError::Validation(_))
    ));
}

#[test]
fn patch_field_distinguishes_omitted_null_and_value() {
    let set = StatePatchSet {
        valid_to: PatchField::Set("2024-01-01".into()),
        asserted_at: PatchField::Null,
        ..Default::default()
    };
    let row = InputStateChange {
        target: TargetId::version(220_101),
        set,
        expect_tx: Some(41),
        correction: Some("entered as 2024-10-01".into()),
    };
    assert_eq!(
        serde_json::to_value(&row).unwrap(),
        json!({"target": {"type": "version", "id": 220_101},
               "set": {"valid_to": "2024-01-01", "asserted_at": null},
               "expect_tx": 41, "correction": "entered as 2024-10-01"})
    );
    let back: StatePatchSet =
        serde_json::from_value(json!({"valid_to": "2024-01-01", "asserted_at": null})).unwrap();
    assert_eq!(back.valid_to, PatchField::Set("2024-01-01".into()));
    assert_eq!(back.asserted_at, PatchField::Null);
    assert_eq!(back.valid_from, PatchField::Unset);
    assert!(back.changes_time());
    assert!(!StatePatchSet::default().changes_time());
}

#[test]
fn patch_field_in_batch_ndjson() {
    let mut b = offline_batch();
    b.add_state_change(InputStateChange::new(
        TargetId::edge(9),
        StatePatchSet {
            valid_to: "2024-10-01".into(),
            end_asserted_at: "2025-02-01".into(),
            ..Default::default()
        },
    ))
    .unwrap();
    b.add_correction(
        TargetId::version(1),
        StatePatchSet {
            asserted_at: PatchField::Null,
            ..Default::default()
        },
        "the gazette date was wrong",
        None,
    )
    .unwrap();
    let nd = b.pending_ndjson(InputTable::StateChanges).unwrap();
    let lines: Vec<Value> = nd
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        lines[0]["set"],
        json!({"valid_to": "2024-10-01", "end_asserted_at": "2025-02-01"})
    );
    assert!(lines[0].get("correction").is_none());
    assert_eq!(lines[1]["set"], json!({"asserted_at": null}));
    assert_eq!(lines[1]["correction"], "the gazette date was wrong");
}

#[test]
fn utf8_span_validation() {
    let ascii = "termination notice";
    assert!(validate_span(ascii, 0, 11).is_ok());
    assert!(validate_span(ascii, 12, 6).is_ok());
    assert!(validate_span(ascii, 0, 19)
        .unwrap_err()
        .contains("ends past"));
    assert!(validate_span(ascii, 18, 0).is_ok(), "empty span at the end");

    let arabic = "قانون العمل";
    assert_eq!(arabic.len(), 21);
    assert!(validate_span(arabic, 0, 10).is_ok());
    assert!(validate_span(arabic, 1, 4)
        .unwrap_err()
        .contains("byte_start 1"));
    assert!(validate_span(arabic, 0, 3)
        .unwrap_err()
        .contains("span end 3"));
    assert_eq!(char_span(arabic, 6, 5), Some((11, 10)));
    assert!(validate_span(arabic, 11, 10).is_ok());

    let emoji = "ok 👍🏽 done";
    let (s, l) = find_span(emoji, "👍🏽").unwrap();
    assert_eq!((s, l), (3, 8));
    assert!(validate_span(emoji, s, l).is_ok());
    for bad in 4..7 {
        assert!(
            validate_span(emoji, bad, 1).is_err(),
            "inside the emoji at {bad}"
        );
    }
    assert!(validate_span(emoji, 3, 2).is_err());
    assert_eq!(byte_len(emoji), u32::try_from(emoji.len()).unwrap());
}

#[test]
fn batch_checks_spans_including_deferred() {
    let text = "قانون العمل";
    let mut b = offline_batch();
    let v = b
        .add_version(
            InputVersion::new("/s", text, src(), InputState::tier("machine")).with_ref("v1"),
        )
        .unwrap();
    assert_eq!(v, ItemRef::local("v1"));
    b.add_passage(InputPassage::new(v.clone(), 0, 0, byte_len(text)))
        .unwrap();
    let e = b
        .add_passage(InputPassage::new(v.clone(), 1, 1, 2))
        .unwrap_err();
    assert!(e.to_string().contains("character boundary"), "{e}");
    let e = b.add_passage(InputPassage::new(v, 1, 0, 99)).unwrap_err();
    assert!(e.to_string().contains("ends past"), "{e}");
    assert_eq!(b.record_counts()["passages"], 1);

    b.add_passage(InputPassage::new(ItemRef::local("later"), 0, 1, 1))
        .unwrap();
    let e = b
        .add_version(
            InputVersion::new("/t", "ab", src(), InputState::tier("machine")).with_ref("later"),
        )
        .err();
    assert!(e.is_none(), "a valid deferred span passes");
    b.add_passage(InputPassage::new(ItemRef::local("ghost"), 0, 0, 1))
        .unwrap();
    let mut b2 = offline_batch();
    b2.add_passage(InputPassage::new(ItemRef::local("emoji"), 0, 1, 1))
        .unwrap();
    b2.add_version(InputVersion::new("/e", "👍", src(), InputState::tier("m")).with_ref("emoji"))
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let e = rt.block_on(b2.flush()).unwrap_err();
    assert!(e.to_string().contains("character boundary"), "{e}");
    let e = rt.block_on(b.flush()).unwrap_err();
    assert!(
        e.to_string().contains("unknown version ref \"ghost\""),
        "{e}"
    );
}

#[test]
fn void_version_rules_k15() {
    let mut b = offline_batch();
    let st = InputState::tier("machine")
        .valid_from("2023-01-01")
        .asserted_at("2022-11-15");
    let mut with_text = InputVersion::void("/r", src(), st.clone());
    with_text.text = Some("repealed".into());
    let e = b.add_void_version(with_text).unwrap_err();
    assert!(e.to_string().contains("K15"), "{e}");
    let with_ev =
        InputVersion::void("/r", src(), st.clone()).evidence(InputSpan::new(ItemRef::id(5), 0, 1));
    assert!(b
        .add_void_version(with_ev)
        .unwrap_err()
        .to_string()
        .contains("K15"));

    let v = b
        .add_void_version(InputVersion::void("/r", src(), st))
        .unwrap();
    let e = b
        .add_passage(InputPassage::new(v.clone(), 0, 0, 0))
        .unwrap_err();
    assert!(e.to_string().contains("void version"), "{e}");
    let e = b.add_vector(&v, 0, "default", vec![1.0]).unwrap_err();
    assert!(e.to_string().contains("K15"), "{e}");
    let rows = b.pending_ndjson(InputTable::Versions).unwrap();
    let row: Value = serde_json::from_str(rows.lines().next().unwrap()).unwrap();
    assert_eq!(row["void"], json!(true));
    assert!(row.get("text").is_none());
}

#[test]
fn edge_rules_k14_and_days() {
    let mut b = offline_batch();
    let e = |st: InputState| InputEdge::new("invalidates", "/j", "/s", src(), st);
    let err = b
        .add_edge(e(InputState::tier("m")
            .asserted_at("2024-01-01")
            .end_asserted_at("2024-06-01")))
        .unwrap_err();
    assert!(
        err.to_string().contains("K14") && err.to_string().contains("finite valid_to"),
        "{err}"
    );
    let err = b
        .add_edge(e(InputState::tier("m")
            .valid_to("2024-10-01")
            .asserted_at("2024-09-01")
            .end_asserted_at("2024-08-01")))
        .unwrap_err();
    assert!(err.to_string().contains("before asserted_at"), "{err}");
    let err = b
        .add_edge(e(InputState::tier("m").valid_from("2024/01/01")))
        .unwrap_err();
    assert!(err.to_string().contains("YYYY-MM-DD"), "{err}");
    let r = b
        .add_edge(e(InputState::tier("m")
            .valid_from("2019-01-01")
            .valid_to("2020-01-01")
            .asserted_at("2019-01-01")
            .end_asserted_at("2019-12-15")))
        .unwrap();
    assert!(r.starts_with('e'));
    let dup = e(InputState::tier("m")).with_ref(r);
    assert!(b
        .add_edge(dup)
        .unwrap_err()
        .to_string()
        .contains("duplicate ref"));

    let err = b
        .add_state_change(InputStateChange::new(
            TargetId::version(1),
            StatePatchSet {
                end_asserted_at: "2025-01-01".into(),
                ..Default::default()
            },
        ))
        .unwrap_err();
    assert!(err.to_string().contains("edges only"), "{err}");
    let err = b
        .add_state_change(InputStateChange::new(
            TargetId::edge(1),
            StatePatchSet {
                valid_to: PatchField::Null,
                end_asserted_at: "2025-01-01".into(),
                ..Default::default()
            },
        ))
        .unwrap_err();
    assert!(err.to_string().contains("K14"), "{err}");
    let err = b
        .add_version(InputVersion::new(
            "/s",
            "t",
            src(),
            InputState::tier("m").end_asserted_at("2020-01-01"),
        ))
        .unwrap_err();
    assert!(err.to_string().contains("edges only"), "{err}");
}

#[test]
fn correction_note_rules_k13() {
    let mut b = offline_batch();
    let set = || StatePatchSet {
        valid_to: "2023-01-01".into(),
        ..Default::default()
    };
    let e = b
        .add_correction(TargetId::version(1), set(), "   ", None)
        .unwrap_err();
    assert!(e.to_string().contains("K13"), "{e}");
    let mut c = InputStateChange::new(TargetId::version(1), set());
    c.correction = Some(String::new());
    assert!(b
        .add_state_change(c)
        .unwrap_err()
        .to_string()
        .contains("K13"));
    b.add_correction(
        TargetId::version(1),
        set(),
        "valid_to entered open",
        Some(7),
    )
    .unwrap();
    assert_eq!(b.pending_count(), 1);
}

#[test]
fn aliases_vectors_and_raw_rows() {
    let mut b = offline_batch();
    b.add_node(InputNode::new("/s", "statute_section", "us/ny").attr("instrument", "lab"))
        .unwrap();
    b.add_alias("/s", "/us/ny/labor/201").unwrap();
    assert!(b.add_alias("/missing", "/x").is_err());
    assert!(b.add_node(InputNode::default()).is_err());
    let v = b
        .add_version(InputVersion::new("/s", "abc", src(), InputState::tier("m")))
        .unwrap();
    b.add_passage(InputPassage::new(v.clone(), 0, 0, 3))
        .unwrap();
    b.add_vector(&v, 0, "default", vec![0.5, 0.25]).unwrap();
    assert!(b.add_vector(&v, 9, "default", vec![1.0]).is_err());
    b.add_raw(InputTable::Redirects, json!({"node": "/old", "to": "/s"}))
        .unwrap();
    assert!(b.add_raw(InputTable::Redirects, json!(1)).is_err());
    let node: Value =
        serde_json::from_str(b.pending_ndjson(InputTable::Nodes).unwrap().trim()).unwrap();
    assert_eq!(node["aliases"], json!(["/us/ny/labor/201"]));
    let p: Value =
        serde_json::from_str(b.pending_ndjson(InputTable::Passages).unwrap().trim()).unwrap();
    assert_eq!(p["vectors"]["default"], json!([0.5, 0.25]));
    assert_eq!(p["version"], json!({"ref": "v1"}));
}

fn batch_mock_status(state: &str, extra: Value) -> Value {
    let mut s = json!({"batch_id": "01JB", "state": state, "tx": null, "assigned":
        {"nodes": {}, "versions": {}, "edges": {}, "mentions": {}}, "triggered": 0, "error": null});
    for (k, v) in extra.as_object().unwrap() {
        s[k] = v.clone();
    }
    s
}

#[tokio::test]
async fn commit_uploads_ndjson_and_polls_until_committed() {
    let polls = Arc::new(AtomicUsize::new(0));
    let p2 = Arc::clone(&polls);
    let m = Mock::start(move |s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => (
            201,
            vec![],
            json!({"batch_id": "01JB", "state": "open"}).to_string(),
        ),
        ("PUT", _) => ok(json!({"rows_added": 1})),
        ("POST", "/v1/db/d/batches/01JB/commit") => (
            202,
            vec![],
            batch_mock_status("queued", json!({})).to_string(),
        ),
        ("GET", "/v1/db/d/batches/01JB") => {
            if p2.fetch_add(1, Ordering::SeqCst) < 2 {
                ok(batch_mock_status("building", json!({})))
            } else {
                ok(batch_mock_status(
                    "committed",
                    json!({"tx": 43, "manifest_sha256": "m",
                    "assigned": {"nodes": {"/s": 8812}, "versions": {"v1": 220_145u64},
                                 "edges": {}, "mentions": {}}, "triggered": 3}),
                ))
            }
        }
        _ => (404, vec![], String::new()),
    })
    .await;
    let opts = BatchOptions {
        poll_interval: Duration::from_millis(5),
        ..Default::default()
    };
    let db = m.client().database("d").with_batch_options(opts);
    let out = db
        .with_batch(
            OpenBatchRequest::new("alice").note("seed"),
            async |b: &mut BatchClient| {
                b.add_node(InputNode::new("/s", "statute_section", "us/ny"))?;
                let v = b.add_version(
                    InputVersion::new(
                        "/s",
                        "text",
                        src(),
                        InputState::tier("machine").valid_from("2019-01-01"),
                    )
                    .with_ref("v1"),
                )?;
                b.add_passage(InputPassage::new(v, 0, 0, 4).vector("default", vec![1.0]))?;
                Ok::<_, NormaClientError>(())
            },
        )
        .await
        .unwrap();
    assert_eq!((out.tx, out.triggered), (43, 3));
    assert_eq!(out.version("v1"), Some(220_145));
    assert_eq!(out.assigned.nodes["/s"], 8812);
    let seen = m.seen();
    let puts: Vec<&Seen> = seen.iter().filter(|s| s.method == "PUT").collect();
    assert_eq!(
        puts.iter()
            .map(|s| s.path.rsplit('/').next().unwrap())
            .collect::<Vec<_>>(),
        vec!["nodes", "versions", "passages"],
        "staging order"
    );
    assert!(puts
        .iter()
        .all(|s| s.headers["content-type"] == "application/x-ndjson"));
    assert!(puts.iter().all(|s| s.body.ends_with('\n')));
    let open: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(open, json!({"producer": "alice", "note": "seed"}));
    assert!(polls.load(Ordering::SeqCst) >= 3);
}

#[tokio::test]
async fn uploads_are_chunked() {
    let m = Mock::start(|s| match s.method.as_str() {
        "PUT" => ok(json!({"rows_added": 1})),
        _ => ok(batch_mock_status("committed", json!({"tx": 2}))),
    })
    .await;
    let opts = BatchOptions {
        max_upload_bytes: 120,
        ..Default::default()
    };
    let mut b = m
        .client()
        .database("d")
        .with_batch_options(opts)
        .attach_batch("01JB");
    for i in 0..10 {
        b.add_node(InputNode::new(
            format!("/n/{i}"),
            "statute_section",
            "us/ny",
        ))
        .unwrap();
    }
    b.flush().await.unwrap();
    let puts: Vec<Seen> = m.seen().into_iter().filter(|s| s.method == "PUT").collect();
    assert!(puts.len() > 1, "split into several requests");
    assert!(puts.iter().all(|s| s.body.len() <= 120));
    assert_eq!(
        puts.iter().map(|s| s.body.lines().count()).sum::<usize>(),
        10
    );
    assert_eq!(b.pending_count(), 0);
}

#[tokio::test]
async fn rejected_batch_is_an_error_with_details() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JB"})),
        _ => ok(batch_mock_status("rejected", json!({"error": {"code": "invariant_violation",
            "message": "1 violation", "details": [{"rule": "K13", "message": "needs a correction"}]}}))),
    })
    .await;
    let db = m.client().database("d");
    let mut b = db
        .open_batch(&OpenBatchRequest::new("alice"))
        .await
        .unwrap();
    b.add_state_change(InputStateChange::new(
        TargetId::version(1),
        StatePatchSet {
            valid_to: "2023-01-01".into(),
            ..Default::default()
        },
    ))
    .unwrap();
    let st = b.commit_status().await.unwrap();
    assert_eq!(st.state, BatchState::Rejected);
    let e = b.commit().await.unwrap_err();
    match &e {
        NormaClientError::BatchRejected {
            batch_id,
            code,
            details,
            ..
        } => {
            assert_eq!(batch_id, "01JB");
            assert_eq!(code, "invariant_violation");
            assert_eq!(details[0].rule.as_deref(), Some("K13"));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(e.has_rule("K13"));
}

#[derive(Debug)]
enum AppError {
    Norma(NormaClientError),
    Mine(&'static str),
}

impl From<NormaClientError> for AppError {
    fn from(e: NormaClientError) -> Self {
        Self::Norma(e)
    }
}

#[tokio::test]
async fn with_batch_discards_on_error() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JDISCARD"})),
        ("DELETE", _) => (204, vec![], String::new()),
        _ => (500, vec![], "should not be called".into()),
    })
    .await;
    let db = m.client().database("d");
    let e = db
        .with_batch(
            OpenBatchRequest::new("alice"),
            async |b: &mut BatchClient| {
                b.add_correction(TargetId::version(1), StatePatchSet::default(), "", None)
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(e, NormaClientError::Validation(_)));
    let e = db
        .with_batch(
            OpenBatchRequest::new("alice"),
            async |_b: &mut BatchClient| Err::<(), _>(AppError::Mine("extractor failed")),
        )
        .await
        .unwrap_err();
    assert!(matches!(e, AppError::Mine("extractor failed")));
    let seen = m.seen();
    let methods: Vec<(&str, &str)> = seen
        .iter()
        .map(|s| (s.method.as_str(), s.path.as_str()))
        .collect();
    assert_eq!(
        methods,
        vec![
            ("POST", "/v1/db/d/batches"),
            ("DELETE", "/v1/db/d/batches/01JDISCARD"),
            ("POST", "/v1/db/d/batches"),
            ("DELETE", "/v1/db/d/batches/01JDISCARD"),
        ],
        "nothing uploaded or committed; each batch discarded"
    );
    match AppError::from(NormaClientError::Timeout("t".into())) {
        AppError::Norma(e) => assert_eq!(e.code(), "timeout"),
        AppError::Mine(_) => unreachable!(),
    }
}

#[tokio::test]
async fn admin_endpoints_shapes() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("GET", "/v1/db/d/pins") => ok(json!({"pins": [{"pin_id": "p", "tx": 3, "created_by": "alice",
            "reason": "audit", "created_at": 1, "expires_at": null}]})),
        ("DELETE", _) => (204, vec![], String::new()),
        ("PUT", "/v1/db/d/pack") => ok(json!({"tx": 5, "manifest_sha256": "m", "layout_epoch": 1,
            "pack": {"id": "legal", "version": "1.0.1", "sha256": "s"}})),
        ("PATCH", _) => ok(json!({"tx": 6, "manifest_sha256": "m", "settings": {"hidden_context": "flag"}})),
        ("POST", "/v1/db/d/compact") => ok(json!({"compacted": true, "tx": 7, "manifest_sha256": "m",
            "base_tx": 6, "reason": "all", "removed_segments": ["a", "b"], "added_segments": ["c"], "rows": 10})),
        ("POST", "/v1/db/d/verify") => ok(json!({"passed": true, "tx": 7, "checks": [
            {"check": "chain", "passed": true, "checked": 7, "issues": []}]})),
        _ => (404, vec![], String::new()),
    })
    .await;
    let db = m.client().database("d");
    assert_eq!(db.list_pins().await.unwrap()[0].pin_id, "p");
    db.delete_pin("audit 2026/q4").await.unwrap();
    assert_eq!(
        db.update_pack("[pack]").await.unwrap().pack.version,
        "1.0.1"
    );
    assert_eq!(
        db.update_settings(&json!({"hidden_context": "flag"}))
            .await
            .unwrap()
            .settings["hidden_context"],
        "flag"
    );
    let c = db.compact(&CompactRequest::all()).await.unwrap();
    assert!(c.compacted);
    assert_eq!(c.removed_segments.len(), 2);
    let v = db.verify(Some(&[VerifyCheck::Chain])).await.unwrap();
    assert!(v.passed);
    let seen = m.seen();
    assert_eq!(seen[1].path, "/v1/db/d/pins/audit%202026%2Fq4");
    assert_eq!(seen[2].headers["content-type"], "application/toml");
    assert_eq!(seen[2].body, "[pack]");
    assert_eq!(
        serde_json::from_str::<Value>(&seen[4].body).unwrap(),
        json!({"all": true})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&seen[5].body).unwrap(),
        json!({"checks": ["chain"]})
    );
}

#[test]
fn invalid_base_url() {
    assert!(matches!(
        NormaClient::builder("not a url").build(),
        Err(NormaClientError::InvalidUrl(_))
    ));
    assert!(matches!(
        NormaClient::builder("ftp://x").build(),
        Err(NormaClientError::InvalidUrl(_))
    ));
}

#[test]
fn input_rows_serialize_to_wire_names() {
    let v = InputVersion::new(
        "/s",
        "t",
        src(),
        InputState::tier("machine").valid_from("2019-01-01"),
    )
    .with_ref("v1")
    .variant("en");
    let j = serde_json::to_value(&v).unwrap();
    assert_eq!(
        j,
        json!({"ref": "v1", "node": "/s", "variant": "en", "text": "t",
        "source": {"uri": "https://example.org", "producer": "alice"},
        "state": {"valid_from": "2019-01-01", "tier": "machine"}})
    );
    let r = InputReview::approve(TargetId::edge(3));
    assert_eq!(
        serde_json::to_value(&r).unwrap(),
        json!({"target": {"type": "edge", "id": 3}, "verdict": "approve"})
    );
    let mut m: BTreeMap<&str, Value> = BTreeMap::new();
    m.insert("id", serde_json::to_value(ItemRef::id(u64::MAX)).unwrap());
    assert_eq!(m["id"], json!({"id": u64::MAX}));
}

const BIG: u64 = 9_007_199_254_740_993;

fn outcome_json(extra: Value) -> Value {
    let mut v = json!({"tx": BIG, "manifest_sha256": "m", "batch_id": "01JB", "kind": "ingest",
        "idempotent_replay": false,
        "assigned": {"nodes": {"/s": 7}, "versions": {"v1": BIG}, "edges": {}, "mentions": {}},
        "state_hashes": {"versions": {BIG.to_string(): "h1"}, "edges": {"5": "h2"}},
        "triggered": 0});
    for (k, x) in extra.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

fn body_of(s: &Seen) -> Value {
    serde_json::from_str(&s.body).unwrap()
}

fn key_of(s: &Seen) -> Option<String> {
    s.headers
        .get("idempotency-key")
        .map(|v| v.to_str().unwrap().to_owned())
}

#[tokio::test]
async fn database_lifecycle_endpoints() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/databases") => (
            201,
            vec![],
            json!({"name": "law", "db_id": "d1", "tx": 1, "manifest_sha256": "m",
                "pack": {"id": "legal", "version": "1", "sha256": "s"},
                "configured": false, "committer_active": false})
            .to_string(),
        ),
        ("GET", "/v1/databases") if s.query.as_deref() == Some("prefix=la&limit=1") => {
            ok(json!({"databases": [{"name": "law", "open": true, "committer_active": true,
                "configured": true, "known": true}], "next_cursor": "law"}))
        }
        ("GET", "/v1/databases") => ok(json!({"databases": [{"name": "law2", "open": false,
            "committer_active": false, "configured": false, "known": false}], "next_cursor": null})),
        ("GET", "/v1/databases/ny%20law") => ok(json!({"database": "ny law", "db_id": "d1",
            "tx": BIG, "manifest_sha256": "m", "open": true, "committer_active": false,
            "configured": true, "wal_entries": 2, "segments": 3,
            "pack": {"id": "legal", "version": "1", "sha256": "s"}, "settings": {"a": 1}})),
        ("DELETE", "/v1/databases/law") => ok(json!({"database": "law", "deleted": true,
            "data_deleted": true, "lease_released": false, "objects_deleted": 12, "resumed": false})),
        ("POST", "/v1/databases/law/mount") => ok(json!({"database": "law", "mounted": true,
            "already_mounted": false, "db_id": "d1", "tx": 4, "manifest_sha256": "m"})),
        ("POST", "/v1/databases/law/unmount") => ok(json!({"database": "law", "unmounted": true,
            "lease_released": true})),
        _ => (404, vec![], String::new()),
    })
    .await;
    let c = m.client();
    let created = c
        .create_database_with(
            &CreateDatabaseRequest::new("law", "[pack]")
                .storage_url("file:///tmp/law")
                .start_committer(false),
        )
        .await
        .unwrap();
    assert_eq!(created.configured, Some(false));
    let page = c
        .list_databases(&ListDatabasesOptions::default().prefix("la").limit(1))
        .await
        .unwrap();
    assert_eq!(page.databases[0].name, "law");
    assert_eq!(page.next_cursor.as_deref(), Some("law"));
    let all = c
        .list_all_databases(&ListDatabasesOptions::default().scan_root(true))
        .await
        .unwrap();
    assert_eq!(all.len(), 1);
    let info = c.get_database("ny law").await.unwrap();
    assert_eq!(info.tx, BIG);
    assert_eq!(info.wal_entries, 2);
    let deleted = c.delete_database("law", true).await.unwrap();
    assert_eq!(deleted.objects_deleted, 12);
    let mounted = c
        .mount_database(
            "law",
            &MountDatabaseRequest::new("file:///tmp/law").max_cached_commits(8),
        )
        .await
        .unwrap();
    assert!(mounted.mounted && !mounted.already_mounted);
    let unmounted = c.unmount_database("law").await.unwrap();
    assert!(unmounted.lease_released);
    assert!(matches!(
        c.mount_database("law", &MountDatabaseRequest::default())
            .await
            .unwrap_err(),
        NormaClientError::Validation(_)
    ));
    let seen = m.seen();
    assert_eq!(
        body_of(&seen[0]),
        json!({"name": "law", "pack_toml": "[pack]", "storage_url": "file:///tmp/law",
            "start_committer": false})
    );
    assert_eq!(seen[2].query.as_deref(), Some("scan_root=true"));
    assert_eq!(seen[3].method, "GET");
    assert_eq!(
        body_of(&seen[4]),
        json!({"confirm_database": "law", "delete_data": true})
    );
    assert_eq!(
        body_of(&seen[5]),
        json!({"storage": "file:///tmp/law", "max_cached_commits": 8})
    );
    assert_eq!(body_of(&seen[6]), json!({}));
    assert_eq!(seen.len(), 7);
}

#[tokio::test]
async fn interactive_mutations_send_keys_and_parse_outcomes() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/mutate") => ok(outcome_json(json!({}))),
        ("POST", "/v1/db/d/versions") => ok(outcome_json(json!({"version_id": BIG}))),
        ("PATCH", p) if p.ends_with("/state") => ok(outcome_json(json!({"kind": "state"}))),
        ("POST", p) if p.ends_with("/retract") => ok(outcome_json(json!({"kind": "state"}))),
        ("POST", "/v1/db/d/reviews") => ok(json!({"tx": 9, "manifest_sha256": "m",
            "batch_id": "01JB", "kind": "state", "idempotent_replay": true,
            "review_ids": [BIG], "assigned": {}, "triggered": 0,
            "state_hashes": {"versions": {"1": "h"}, "edges": {}},
            "targets": [{"target_type": "version", "target_id": 1, "verified": true,
                "remaining_approvals": 0, "blocked_by_reject": false}],
            "rejected": [{"type": "edge", "id": 5}]})),
        ("POST", "/v1/db/d/erase") => ok(json!({"tx": 10, "manifest_sha256": "m",
            "batch_id": "01JE", "idempotent_replay": false})),
        _ => (404, vec![], String::new()),
    })
    .await;
    let db = m.client().database("d");
    let v = InputVersion::new("/s", "text", src(), InputState::tier("machine")).with_ref("v1");
    let req = MutateRequest::new()
        .idempotency_key("ed-7f3a")
        .expected_head_tx(BIG)
        .node(InputNode::new("/s", "statute_section", "us/ny"))
        .version(
            MutateVersion::from(v).passage(InlinePassage::whole().vector("default", vec![0.5])),
        )
        .state_change(
            MutateStateChange::from(InputStateChange::new(
                TargetId::version(BIG),
                StatePatchSet {
                    lifecycle: Some(Lifecycle::Retracted),
                    ..Default::default()
                },
            ))
            .expect_state_hash("abc"),
        );
    let out = db.mutate(&req).await.unwrap();
    assert_eq!(out.tx, BIG);
    assert_eq!(out.version("v1"), Some(BIG));
    assert_eq!(out.node("/s"), Some(7));
    assert_eq!(out.state_hashes.version(BIG), Some("h1"));
    assert_eq!(out.state_hashes.edge(5), Some("h2"));
    let created = db
        .create_version(
            &CreateVersionRequest::for_node_uri("/s", "t", src(), InputState::tier("machine"))
                .idempotency_key("cv-1"),
        )
        .await
        .unwrap();
    assert_eq!(created.version_id, Some(BIG));
    let patch = StatePatchRequest::new(StatePatchSet {
        tier: Some("counsel".into()),
        ..Default::default()
    })
    .expect_tx(3)
    .expect_state_hash("h1");
    db.update_version_state(BIG, &patch).await.unwrap();
    db.update_edge_state(5, &patch.clone().idempotency_key("pe-1"))
        .await
        .unwrap();
    db.retract_version(BIG, &RetractRequest::default().note("wrong"))
        .await
        .unwrap();
    db.retract_edge(5, &RetractRequest::default().idempotency_key("re-1"))
        .await
        .unwrap();
    let rv = db
        .reviews(
            &InteractiveReviewsRequest::new(vec![ReviewItem::approve(TargetId::version(1))
                .tier("counsel")
                .expect_state_hash("h")])
            .apply(true)
            .idempotency_key("rv-1"),
        )
        .await
        .unwrap();
    assert!(rv.idempotent_replay);
    assert_eq!(rv.review_ids, vec![BIG]);
    assert_eq!(rv.rejected, vec![TargetId::edge(5)]);
    assert_eq!(rv.state_hashes.unwrap().version(1), Some("h"));
    let er = db
        .erase_with_key(
            &EraseRequest {
                targets: vec![TargetId::node(7), TargetId::node_attrs(8)],
                reason: "gdpr".into(),
                immediate: false,
            },
            Some("er-1"),
        )
        .await
        .unwrap();
    assert_eq!(er.extra["idempotent_replay"], json!(false));

    let seen = m.seen();
    assert_eq!(key_of(&seen[0]).as_deref(), Some("ed-7f3a"));
    let b = body_of(&seen[0]);
    assert_eq!(b["idempotency_key"], "ed-7f3a");
    assert_eq!(b["expected_head_tx"], json!(BIG));
    assert_eq!(b["versions"][0]["ref"], "v1");
    assert_eq!(
        b["versions"][0]["passages"],
        json!([{"vectors": {"default": "AAAAPw=="}}])
    );
    assert_eq!(
        b["state_changes"][0],
        json!({"target": {"type": "version", "id": BIG}, "set": {"lifecycle": "retracted"},
            "expect_state_hash": "abc"})
    );
    assert_eq!(key_of(&seen[1]).as_deref(), Some("cv-1"));
    assert_eq!(body_of(&seen[1])["node_uri"], "/s");
    assert_eq!(seen[2].method, "PATCH");
    assert_eq!(seen[2].path, format!("/v1/db/d/versions/{BIG}/state"));
    assert_eq!(
        body_of(&seen[2]),
        json!({"set": {"tier": "counsel"}, "expect_tx": 3, "expect_state_hash": "h1"})
    );
    assert_eq!(key_of(&seen[2]), None);
    assert_eq!(seen[3].path, "/v1/db/d/edges/5/state");
    assert_eq!(key_of(&seen[3]).as_deref(), Some("pe-1"));
    assert_eq!(seen[4].path, format!("/v1/db/d/versions/{BIG}/retract"));
    assert_eq!(body_of(&seen[4]), json!({"note": "wrong"}));
    assert_eq!(seen[5].path, "/v1/db/d/edges/5/retract");
    assert_eq!(key_of(&seen[5]).as_deref(), Some("re-1"));
    assert_eq!(
        body_of(&seen[6]),
        json!({"reviews": [{"target": {"type": "version", "id": 1}, "verdict": "approve",
            "tier": "counsel", "expect_state_hash": "h"}], "apply": true,
            "idempotency_key": "rv-1"})
    );
    assert_eq!(key_of(&seen[6]).as_deref(), Some("rv-1"));
    assert_eq!(key_of(&seen[7]).as_deref(), Some("er-1"));
    assert_eq!(
        body_of(&seen[7]),
        json!({"targets": [{"type": "node", "id": 7}, {"type": "node_attrs", "id": 8}],
            "reason": "gdpr"})
    );
}

#[tokio::test]
async fn interactive_writes_validate_locally_and_propagate_errors() {
    let m = Mock::start(|_| {
        (
            409,
            vec![("x-normadb-tx", "41".into())],
            json!({"error": {"code": "conflict", "message": "stale",
                "details": [{"rule": "expect_state_hash", "message": "changed"}]}})
            .to_string(),
        )
    })
    .await;
    let db = m.client().database("d");
    assert!(matches!(
        db.mutate(&MutateRequest::new()).await.unwrap_err(),
        NormaClientError::Validation(_)
    ));
    let row = MutateRequest::new().node(InputNode::new("/s", "k", "us"));
    let long = "k".repeat(129);
    for bad in ["", "tab\there", "é", long.as_str()] {
        assert!(matches!(
            db.mutate(&row.clone().idempotency_key(bad))
                .await
                .unwrap_err(),
            NormaClientError::Validation(_)
        ));
    }
    let both = CreateVersionRequest {
        node: Some(InputNode::new("/s", "k", "us")),
        ..CreateVersionRequest::for_node_uri("/s", "t", src(), InputState::tier("machine"))
    };
    assert!(matches!(
        db.create_version(&both).await.unwrap_err(),
        NormaClientError::Validation(_)
    ));
    assert!(m.seen().is_empty());
    let e = db
        .retract_version(1, &RetractRequest::default().expect_state_hash("h"))
        .await
        .unwrap_err();
    assert_eq!((e.status(), e.code()), (Some(409), "conflict"));
    assert!(e.has_rule("expect_state_hash"));
    let e = db
        .sync(&SyncRequest::upsert(vec![SyncItem::node("/s", "k", "us")]))
        .await
        .unwrap_err();
    assert_eq!(e.code(), "conflict");
}

#[tokio::test]
async fn draft_endpoints() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/drafts") => (
            201,
            vec![],
            json!({"draft_id": "dr 1", "draft_rev": 1, "owner_principal": "alice",
                "updated_at": 1_700_000_000_000_000i64})
            .to_string(),
        ),
        ("GET", "/v1/db/d/drafts") => ok(json!({"drafts": [{"draft_id": "dr 1", "draft_rev": 2,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": ["public"]},
            "updated_at": 5}]})),
        ("GET", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "draft_rev": 2,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": []}, "updated_at": 5,
            "payload": {"nodes": [{"uri": "/s", "kind": "k", "scope": "us"}]}})),
        ("PUT", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "draft_rev": 3,
            "owner_principal": "alice", "acl": {"allow": ["public"], "deny": []}, "updated_at": 6})),
        ("DELETE", "/v1/db/d/drafts/dr%201") => ok(json!({"draft_id": "dr 1", "deleted": true})),
        ("POST", "/v1/db/d/drafts/dr%201/preview") if s.body.contains("query") => ok(pack_json()),
        ("POST", "/v1/db/d/drafts/dr%201/preview") => ok(json!({"draft_id": "dr 1",
            "draft_rev": 3, "valid": false, "code": "invariant_violation", "message": "bad",
            "violations": [{"rule": "K9", "message": "overlap"}], "triggered": 0})),
        ("POST", "/v1/db/d/drafts/dr%201/submit") => ok(outcome_json(json!({
            "draft_id": "dr 1", "draft_deleted": true}))),
        _ => (404, vec![], String::new()),
    })
    .await;
    let db = m.client().database("d");
    let payload = MutateRequest::new().node(InputNode::new("/s", "k", "us"));
    let created = db
        .create_draft(&CreateDraftRequest::new(payload.clone()))
        .await
        .unwrap();
    assert_eq!(created.draft_rev, 1);
    let list = db.list_drafts().await.unwrap();
    assert_eq!(list[0].acl.deny, vec!["public".to_owned()]);
    let draft = db.get_draft("dr 1").await.unwrap();
    assert_eq!(draft.mutation().unwrap(), payload);
    let saved = db
        .save_draft("dr 1", &SaveDraftRequest::new(2, payload.clone()))
        .await
        .unwrap();
    assert_eq!(saved.draft_rev, 3);
    let preview = db.preview_draft("dr 1").await.unwrap();
    assert!(!preview.valid);
    assert_eq!(preview.violations[0].rule.as_deref(), Some("K9"));
    let pack = db
        .preview_draft_query("dr 1", &QueryRequest::text("x"))
        .await
        .unwrap();
    assert_eq!(pack.items.len(), 1);
    let submitted = db.submit_draft("dr 1", Some("sub-1")).await.unwrap();
    assert_eq!(submitted.draft_deleted, Some(true));
    assert!(db.delete_draft("dr 1").await.unwrap().deleted);
    let seen = m.seen();
    assert_eq!(
        body_of(&seen[0]),
        json!({"payload": {"nodes": [{"uri": "/s", "kind": "k", "scope": "us"}]}})
    );
    assert_eq!(seen[3].method, "PUT");
    assert_eq!(body_of(&seen[3])["expect_rev"], json!(2));
    assert_eq!(body_of(&seen[4]), json!({}));
    assert_eq!(body_of(&seen[5])["query"]["query"]["text"], "x");
    assert_eq!(key_of(&seen[6]).as_deref(), Some("sub-1"));
    assert_eq!(body_of(&seen[6]), json!({}));
    assert_eq!(seen[7].method, "DELETE");
}

#[tokio::test]
async fn sync_endpoints() {
    let m = Mock::start(|s| {
        let dry = s.path.ends_with("/bulk");
        ok(json!({"tx": if dry { Value::Null } else { json!(BIG) },
            "manifest_sha256": if dry { Value::Null } else { json!("m") },
            "batch_id": "01JS", "dry_run": dry, "idempotent_replay": false,
            "counts": {"nodes_added": 1, "versions_added": 1, "versions_superseded": 0,
                "versions_state_updated": 0, "versions_retracted": 2, "versions_voided": 0,
                "versions_unchanged": 0, "edges_added": 0, "edges_state_updated": 0,
                "edges_retracted": 0, "edges_closed": 0, "edges_unchanged": 0},
            "assigned": {"nodes": {"/s": 7}, "versions": {"/s#en": BIG}, "edges": {}, "mentions": {}},
            "state_hashes": [{"target_type": "version", "target_id": BIG, "state_hash": "h"}],
            "triggered": 0, "violations": []}))
    })
    .await;
    let db = m.client().database("d");
    let item = SyncItem::node("/s", "statute_section", "us/ny")
        .variant("en")
        .version(
            "text",
            src(),
            InputState::tier("machine").valid_from("2020-01-01"),
        );
    let req = SyncRequest::scoped_reconcile(
        vec![item],
        SyncScopeFilter::uri_prefix("/s"),
        MissingPolicy::CloseValidTo {
            valid_to: "2024-01-01".into(),
            end_asserted_at: None,
            correction: Some("repealed".into()),
        },
    )
    .idempotency_key("sync-1")
    .edge(SyncEdge::new("cites", "/s", "/t", src(), InputState::tier("machine")).sync_key("a"));
    let out = db.sync(&req).await.unwrap();
    assert_eq!(out.tx, Some(BIG));
    assert_eq!(out.version("/s", "en"), Some(BIG));
    assert_eq!(out.counts.versions_retracted, 2);
    assert_eq!(out.state_hashes[0].target_id, BIG);
    let dry = db
        .sync_bulk(&SyncRequest::upsert(Vec::new()).dry_run(true))
        .await
        .unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.tx, None);
    let seen = m.seen();
    assert_eq!(seen[0].path, "/v1/db/d/sync");
    assert_eq!(key_of(&seen[0]).as_deref(), Some("sync-1"));
    let b = body_of(&seen[0]);
    assert_eq!(b["mode"], "scoped_reconcile");
    assert_eq!(b["scope_filter"], json!({"uri_prefix": "/s"}));
    assert_eq!(
        b["missing_policy"],
        json!({"action": "close_valid_to", "valid_to": "2024-01-01", "correction": "repealed"})
    );
    assert_eq!(b["items"][0]["variant"], "en");
    assert_eq!(b["items"][0]["state"]["valid_from"], "2020-01-01");
    assert_eq!(b["edges"][0]["sync_key"], "a");
    assert_eq!(seen[1].path, "/v1/db/d/sync/bulk");
    assert_eq!(body_of(&seen[1]), json!({"dry_run": true}));
    assert_eq!(key_of(&seen[1]), None);
    assert_eq!(
        serde_json::to_value(MissingPolicy::Retract).unwrap(),
        json!({"action": "retract"})
    );
}

#[tokio::test]
async fn lookup_exposes_state_hash() {
    let m = Mock::start(|_| {
        let node = json!({"uri": "/s", "node_id": 7, "kind": "k", "scope": "us", "authority": 1, "redirected_from": []});
        ok(json!({"context": ctx(Value::Null), "results": [{"node": node, "versions": [
            version_json(BIG, json!({"effective_from": null, "effective_to": null, "state_hash": "ab"}))]}]}))
    })
    .await;
    let db = m.client().database("d");
    let r = db.lookup(&LookupRequest::uris(["/s"])).await.unwrap();
    let v = &r.results[0].as_ref().unwrap().versions[0];
    assert_eq!(v.version_id(), BIG);
    assert_eq!(v.state_hash(), Some("ab"));
    let cur = db
        .lookup_current(&LookupRequest::uris(["/s"]))
        .await
        .unwrap();
    assert_eq!(
        cur.results[0].as_ref().unwrap().versions[0]
            .state_hash
            .as_deref(),
        Some("ab")
    );
}

#[tokio::test]
async fn edge_and_mention_scans_carry_the_target() {
    let m = Mock::start(|s| {
        let b: Value = serde_json::from_str(&s.body).unwrap();
        let node = json!({"uri": "/s", "node_id": 2, "kind": "k", "scope": "us", "authority": 1, "redirected_from": []});
        let source = json!({"uri": "https://example.org", "producer": "alice"});
        let mut page = json!({"normadb": "0.1", "context": ctx(Value::Null),
            "request_sha256": "ee", "replay": {"level": "exact", "token": "t"}, "mode": "in_force",
            "order": "valid_from_asc", "target": b["target"], "rows": [], "total_count": 1,
            "next_cursor": null, "budget": {"max_bytes": 100, "used_bytes": 50},
            "result_sha256": "ff"});
        if b["target"] == "edges" {
            page["edges"] = json!([{"edge": {"edge_id": 9_007_199_254_740_993_u64, "kind": "amends",
                "src_node": 2, "dst_node": null, "dst_mention": 5, "severity": 0,
                "evidence": null, "target_span": null, "attrs": {}, "source": source,
                "created_tx": 3, "state": {"valid_from": "2020-01-01", "valid_to": null,
                "asserted_at": null, "end_asserted_at": null, "lifecycle": "proposed",
                "tier": "machine", "flags": []}}, "src": node, "dst": null}]);
        } else {
            page["mentions"] = json!([{"mention": {"mention_id": 5,
                "span": {"version_id": 7, "byte_start": 0, "byte_len": 4}, "surface": "wage",
                "expected_kind": null, "source": source, "created_tx": 3,
                "state": {"node_id": 2, "lifecycle": "proposed", "confidence": 9000}},
                "node": node}]);
        }
        ok(page)
    })
    .await;
    let db = m.client().database("d");
    let req = ScanRequest::timeline(None::<&str>, None)
        .target(ScanTarget::Edges)
        .lifecycle(vec![Lifecycle::Proposed]);
    let r = db.scan(&req).await.unwrap();
    assert_eq!(r.target, ScanTarget::Edges);
    let edges = r.edges.unwrap();
    assert_eq!(edges[0].edge.edge_id, 9_007_199_254_740_993);
    assert_eq!(edges[0].edge.dst_mention, Some(5));
    assert!(edges[0].dst.is_none());
    let r = db
        .scan(&ScanRequest::in_force().target(ScanTarget::Mentions))
        .await
        .unwrap();
    assert_eq!(r.mentions.unwrap()[0].mention.state.confidence, 9000);
    let seen = m.seen();
    let first: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(first["target"], "edges");
    assert_eq!(first["lifecycle"], json!(["proposed"]));
    let second: Value = serde_json::from_str(&seen[1].body).unwrap();
    assert_eq!(second, json!({"target": "mentions"}));
    let edges = db.scan_all_edges(&ScanRequest::in_force()).await.unwrap();
    assert_eq!(edges[0].edge.created_tx, 3);
    let mentions = db
        .scan_all_mentions(&ScanRequest::in_force())
        .await
        .unwrap();
    assert_eq!(mentions[0].node.as_ref().unwrap().uri, "/s");
    let seen = m.seen();
    let third: Value = serde_json::from_str(&seen[2].body).unwrap();
    assert_eq!(third, json!({"target": "edges"}));
}

#[tokio::test]
async fn open_batch_import_flag_serializes() {
    let m = Mock::start(|s| match (s.method.as_str(), s.path.as_str()) {
        ("POST", "/v1/db/d/batches") => ok(json!({"batch_id": "01JB"})),
        _ => (404, vec![], String::new()),
    })
    .await;
    let db = m.client().database("d");
    let _b = db
        .open_batch(&OpenBatchRequest::new("alice").import(true))
        .await
        .unwrap();
    let seen = m.seen();
    let body: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(body, json!({"producer": "alice", "import": true}));
}

#[test]
fn scan_text_max_bytes_rejects_null_and_defaults_to_4096() {
    let absent: ScanRequest = serde_json::from_value(json!({"text": {}})).unwrap();
    assert_eq!(
        serde_json::to_value(absent).unwrap()["text"]["max_bytes_per_row"],
        4096
    );
    let err = serde_json::from_value::<ScanRequest>(json!({"text": {"max_bytes_per_row": null}}))
        .unwrap_err()
        .to_string();
    assert!(err.contains("text.max_bytes_per_row"), "{err}");
    assert!(err.contains("65536"), "{err}");
    assert_eq!(
        serde_json::to_value(ScanRequest::in_force().text(3)).unwrap()["text"]["max_bytes_per_row"],
        3
    );
}

#[tokio::test]
async fn deleting_data_waits_out_the_server_fence() {
    let app = Router::new().fallback(|| async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        json!({"database": "law", "deleted": true, "data_deleted": true, "objects_deleted": 3})
            .to_string()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let c = NormaClient::builder(format!("http://{addr}"))
        .timeout(Duration::from_millis(150))
        .build()
        .unwrap();
    assert!(DELETE_DATA_TIMEOUT >= Duration::from_secs(300));
    let deleted = c.delete_database("law", true).await.unwrap();
    assert_eq!(deleted.objects_deleted, 3);
    let unmount_only = c.delete_database("law", false).await.unwrap_err();
    assert_eq!(unmount_only.code(), "timeout", "{unmount_only}");
}

#[test]
fn edge_scan_uri_lists_serialize_beside_the_single_uri_form() {
    let lists = ScanRequest::in_force()
        .target(ScanTarget::Edges)
        .src_uris(["/a", "/b"])
        .dst_uris(["/c"]);
    let v = serde_json::to_value(&lists).unwrap();
    assert_eq!(
        v["filter"],
        json!({"src_uris": ["/a", "/b"], "dst_uris": ["/c"]})
    );
    let single = ScanRequest::in_force()
        .target(ScanTarget::Edges)
        .src_uri("/a");
    let v = serde_json::to_value(&single).unwrap();
    assert_eq!(v["filter"], json!({"src_uri": "/a"}));
    let parsed: QueryFilter =
        serde_json::from_value(json!({"src_uris": ["/a"], "dst_uri": "/b"})).unwrap();
    assert_eq!(parsed.src_uris, ["/a"]);
    assert_eq!(parsed.dst_uri.as_deref(), Some("/b"));
}
