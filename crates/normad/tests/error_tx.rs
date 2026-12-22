//! End-to-end tests of what every error response says about its database:
//! the last commit in `x-normadb-tx`, `0` when the request was refused
//! before a database was served, and the stale sidecar check it queues.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_store::layout::manifest_path;
use serde_json::{json, Value};

type Refused = (
    &'static str,
    &'static str,
    &'static str,
    Value,
    u16,
    &'static str,
);

const BATCH: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

/// Every answer has the status, code and commit it should.
#[track_caller]
fn check(answers: &[(String, [String; 3], [String; 3])]) {
    let wrong: Vec<_> = answers
        .iter()
        .filter(|(_, got, want)| got != want)
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

async fn answers(
    anon: &Client,
    cases: &[Refused],
    tx: u64,
) -> Vec<(String, [String; 3], [String; 3])> {
    let mut out = Vec::with_capacity(cases.len());
    for (token, method, path, body, status, code) in cases {
        let client = anon.as_(token);
        let r = match *method {
            "GET" => client.get(path).await,
            "DELETE" if body.is_null() => client.delete(path).await,
            _ => client.send_json(method, path, body).await,
        };
        out.push((
            format!("{token} {method} {path} {body}: {}", r.json()),
            [r.status.to_string(), r.code(), r.tx().to_string()],
            [status.to_string(), (*code).to_owned(), tx.to_string()],
        ));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_on_a_served_database_names_its_last_commit() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let alice = anon.as_("alice-token");
    let seed = json!({
        "nodes": [tnode(TS1)],
        "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01"))],
    });
    let seeded = alice.post("/v1/db/law/mutate", &seed).await.ok(200);
    let tx = seeded["tx"].as_u64().unwrap();
    let handle = server.state().database("law").unwrap();
    assert_eq!(handle.last_tx(), tx);

    let (a, r) = ("alice-token", "reader-token");
    let bad = || json!({"nonsense": 1});
    let far = 9_999;
    let approve = json!({"reviews": [
        {"target": {"type": "version", "id": far}, "verdict": "approve"}]});
    let keyed = json!({"idempotency_key": "k1", "reviews": approve["reviews"]});
    let erase = json!({"targets": [{"type": "version", "id": far}], "reason": "test"});
    let state = json!({"set": {"tier": "reviewed"}});
    let mut query_tx = tquery("x", "2024-01-01", None, &[]);
    query_tx["tx"] = json!(far);
    let (inv, nf) = ("invalid_request", "not_found");
    #[rustfmt::skip]
    let cases: Vec<Refused> = vec![
        ("writer-token", "GET", "/v1/db/law/manifests/1", Value::Null, 403, "forbidden"),
        (r, "POST", "/v1/db/law/mutate", bad(), 403, "forbidden"),
        (r, "POST", "/v1/db/law/reviews", bad(), 403, "forbidden"),
        (r, "PATCH", "/v1/db/law/settings", bad(), 403, "forbidden"),
        (a, "POST", "/v1/db/law/query", bad(), 400, inv),
        (a, "POST", "/v1/db/law/query", query_tx, 404, nf),
        (a, "POST", "/v1/db/law/lookup", bad(), 400, inv),
        (a, "POST", "/v1/db/law/text", bad(), 400, inv),
        (a, "POST", "/v1/db/law/traverse", bad(), 400, inv),
        (a, "POST", "/v1/db/law/scan", bad(), 400, inv),
        (a, "POST", "/v1/db/law/replay", bad(), 400, inv),
        (a, "GET", "/v1/db/law/changes?limit=0", Value::Null, 400, inv),
        (a, "GET", "/v1/db/law/changes?from_tx=x", Value::Null, 400, inv),
        (a, "GET", "/v1/db/law/changes?what=x", Value::Null, 400, inv),
        (a, "GET", "/v1/db/law/manifests/x", Value::Null, 404, nf),
        (a, "GET", "/v1/db/law/manifests/9999", Value::Null, 404, nf),
        (a, "GET", "/v1/db/law/views/9999", Value::Null, 404, nf),
        (a, "POST", "/v1/db/law/batches", bad(), 400, inv),
        (a, "POST", "/v1/db/law/batches", json!({"producer": ""}), 400, inv),
        (a, "GET", "/v1/db/law/batches/x", Value::Null, 404, nf),
        (a, "GET", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV", Value::Null, 404, nf),
        (a, "DELETE", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV", Value::Null, 404, nf),
        (a, "POST", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV/commit", json!({}), 404, nf),
        (a, "POST", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV/build", json!({}), 404, nf),
        (a, "PUT", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV/records/zz", json!({}), 400, inv),
        (a, "PUT", "/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV/records/nodes", json!({}), 404, nf),
        (a, "POST", "/v1/db/law/rollback", bad(), 400, inv),
        (a, "POST", "/v1/db/law/rollback", json!({"batch_ids": [BATCH], "reason": "x"}), 404, nf),
        (a, "POST", "/v1/db/law/reviews", bad(), 400, inv),
        (a, "POST", "/v1/db/law/reviews", approve, 404, nf),
        (a, "POST", "/v1/db/law/reviews", keyed, 404, nf),
        (a, "POST", "/v1/db/law/erase", bad(), 400, inv),
        (a, "POST", "/v1/db/law/erase", erase, 404, nf),
        (a, "POST", "/v1/db/law/mutate", bad(), 400, inv),
        (a, "POST", "/v1/db/law/mutate", json!({"expected_head_tx": 1, "nodes": [tnode(TS2)]}), 409, "conflict"),
        (a, "POST", "/v1/db/law/versions", bad(), 400, inv),
        (a, "PATCH", "/v1/db/law/versions/0/state", state.clone(), 404, nf),
        (a, "PATCH", "/v1/db/law/versions/9999/state", state.clone(), 400, inv),
        (a, "PATCH", "/v1/db/law/edges/9999/state", state, 400, inv),
        (a, "POST", "/v1/db/law/versions/9999/retract", json!({}), 400, inv),
        (a, "POST", "/v1/db/law/edges/9999/retract", bad(), 400, inv),
        (a, "POST", "/v1/db/law/sync", bad(), 400, inv),
        (a, "POST", "/v1/db/law/sync", json!({"expected_head_tx": 1, "items": []}), 409, "conflict"),
        (a, "POST", "/v1/db/law/sync/bulk", bad(), 400, inv),
        (a, "POST", "/v1/db/law/sync/bulk", json!({"expected_head_tx": 1, "items": []}), 409, "conflict"),
        (a, "POST", "/v1/db/law/drafts", bad(), 400, inv),
        (a, "GET", "/v1/db/law/drafts/x", Value::Null, 404, nf),
        (a, "PUT", "/v1/db/law/drafts/x", json!({"expect_rev": 1, "payload": {}}), 404, nf),
        (a, "DELETE", "/v1/db/law/drafts/x", Value::Null, 404, nf),
        (a, "POST", "/v1/db/law/drafts/x/preview", json!({}), 404, nf),
        (a, "POST", "/v1/db/law/drafts/x/submit", json!({}), 404, nf),
        (a, "POST", "/v1/db/law/pins", bad(), 400, inv),
        (a, "POST", "/v1/db/law/pins", json!({"pin_id": "p", "tx": 0, "reason": "x"}), 400, inv),
        (a, "DELETE", "/v1/db/law/pins/nope", Value::Null, 404, nf),
        (a, "PUT", "/v1/db/law/pack", json!({"pack_toml": "nonsense"}), 400, inv),
        (a, "PATCH", "/v1/db/law/settings", bad(), 400, inv),
        (a, "POST", "/v1/db/law/compact", json!({"segment_ids": ["x"]}), 400, inv),
        (a, "POST", "/v1/db/law/verify", json!({"checks": []}), 400, inv),
    ];
    check(&answers(&anon, &cases, tx).await);
    assert_eq!(handle.last_tx(), tx, "a refused request commits nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_before_a_database_is_served_names_no_commit() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let a = "alice-token";
    let elsewhere = json!({"storage": "memory:///elsewhere"});
    let unconfirmed = json!({"confirm_database": "x", "delete_data": false});
    let taken = json!({"name": "law", "pack_toml": LEGAL});
    let (inv, nf) = ("invalid_request", "not_found");
    #[rustfmt::skip]
    let cases: Vec<Refused> = vec![
        ("nobody", "GET", "/v1/db/law/head", Value::Null, 401, "unauthenticated"),
        ("outsider-token", "GET", "/v1/db/law/head", Value::Null, 403, "forbidden"),
        (a, "GET", "/v1/db/none/head", Value::Null, 404, nf),
        (a, "GET", "/v1/databases/none", Value::Null, 404, nf),
        (a, "GET", "/v1/none", Value::Null, 404, nf),
        (a, "POST", "/v1/db/law/head", json!({}), 400, inv),
        (a, "POST", "/v1/databases", taken, 409, "conflict"),
        (a, "POST", "/v1/databases/law/mount", json!({}), 400, inv),
        (a, "POST", "/v1/databases/law/mount", elsewhere, 409, "conflict"),
        (a, "POST", "/v1/databases/none/unmount", json!({}), 404, nf),
        (a, "DELETE", "/v1/databases/law", unconfirmed, 400, inv),
    ];
    check(&answers(&anon, &cases, 0).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn describing_a_database_without_permission_names_its_last_commit() {
    let mut tokens = standard_tokens();
    tokens.push(token(
        "auditor-token",
        "auditor",
        &[],
        &["law"],
        &[normadb_types::Permission::Audit],
    ));
    let server = start(static_config(tokens)).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let tx = server.state().database("law").unwrap().last_tx();
    assert!(tx > 0);
    let null = Value::Null;
    let case: Refused = (
        "auditor-token",
        "GET",
        "/v1/databases/law",
        null,
        403,
        "forbidden",
    );
    check(&answers(&anon, &[case], tx).await);
}

/// Rewrites the head's lexical sidecars to the known stale kind version 1.
async fn age_lexical_sidecars(handle: &normad::DbHandle) {
    let (head, _) = handle.store.read_head(None).await.unwrap();
    let client = handle.store.client();
    let mut aged = (*head).clone();
    let mut changed = 0;
    for file in aged.segments.iter_mut().flat_map(|s| &mut s.index) {
        if file.name.starts_with("lexical.") {
            let mut bytes = client.get(&file.path).await.unwrap().to_vec();
            bytes[8..12].copy_from_slice(&1u32.to_le_bytes());
            file.sha256 = normadb_types::Sha256::digest(&bytes);
            client
                .put_overwrite(&file.path, bytes.into())
                .await
                .unwrap();
            changed += 1;
        }
    }
    assert!(changed > 0);
    let bytes = aged.to_canonical_bytes().unwrap();
    client
        .put_overwrite(&manifest_path(head.tx), bytes.into())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_sidecar_error_queues_the_sidecar_check() {
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let mut c = static_config(standard_tokens());
        c.data_dir = Some(dir.path().to_path_buf());
        c
    };
    let server = start(config()).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let alice = anon.as_("alice-token");
    let seed = json!({
        "nodes": [tnode(TS1)],
        "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01"))],
    });
    alice.post("/v1/db/law/mutate", &seed).await.ok(200);
    alice.post("/v1/db/law/compact", &json!({})).await.ok(200);
    let handle = server.state().database("law").unwrap();
    age_lexical_sidecars(&handle).await;
    drop(handle);
    server.shutdown().await;

    let server = start(config()).await;
    let alice = Client::new(server.addr(), Some("alice-token"));
    let handle = server.state().database("law").unwrap();
    let query = tquery("fee", "2024-01-01", None, &[]);
    handle.take_sidecar_check();
    let r = alice.post("/v1/db/law/query", &query).await;
    assert_eq!(r.status, 503, "{}", r.json());
    assert_eq!(r.json()["error"]["rule"], "stale_sidecar");
    assert_eq!(r.tx(), handle.last_tx());
    assert!(handle.take_sidecar_check());
    let bad = json!({"nonsense": 1});
    alice.post("/v1/db/law/query", &bad).await.ok(400);
    assert!(
        !handle.take_sidecar_check(),
        "only a stale sidecar queues it"
    );
}
