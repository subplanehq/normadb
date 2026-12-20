//! End-to-end tests of declarative scoped sync over HTTP (spec 08 §6.7):
//! `POST /v1/db/{db}/sync` through the write-ahead log and
//! `POST /v1/db/{db}/sync/bulk` through the staged segment path, with
//! update strategies, scoped reconciliation, dry runs, idempotency, the
//! interactive limits and immediate read visibility.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::Schemas;
use common::*;
use serde_json::{json, Value};

const ANY: [&str; 2] = ["proposed", "verified"];
const EVERY: [&str; 4] = ["proposed", "verified", "rejected", "retracted"];
const SYNC: &str = "/v1/db/law/sync";
const BULK: &str = "/v1/db/law/sync/bulk";

fn merged(mut base: Value, extra: Value) -> Value {
    if let (Value::Object(a), Value::Object(b)) = (&mut base, extra) {
        for (k, v) in b {
            a.insert(k, v);
        }
    }
    base
}

fn item(uri: &str, text: &str, state: Value) -> Value {
    json!({
        "uri": uri,
        "kind": "statute_section",
        "scope": "us/ny",
        "variant": "en",
        "text": text,
        "source": source(&format!("https://example.org{uri}")),
        "state": merged(
            json!({"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"}),
            state,
        ),
        "passages": [{"seq": 0, "byte_start": 0, "byte_len": text.len()}],
    })
}

fn guidance(uri: &str, text: &str, state: Value) -> Value {
    merged(item(uri, text, state), json!({"kind": "guidance"}))
}

fn key(uri: &str) -> String {
    format!("{uri}#en")
}

async fn head_tx(c: &Client) -> u64 {
    c.as_("alice-token").get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap()
}

#[track_caller]
fn outcome(r: &Resp) -> Value {
    let out = r.ok(200);
    Schemas::load().check_ptr("sync-request", "/$defs/sync_outcome", &out);
    if let Some(tx) = out["tx"].as_u64() {
        assert_eq!(r.tx(), tx, "{out}");
    }
    assert!(out["violations"].as_array().unwrap().is_empty(), "{out}");
    out
}

async fn sync(c: &Client, path: &str, body: &Value) -> Value {
    Schemas::load().check("sync-request", body);
    outcome(&c.post(path, body).await)
}

fn count(out: &Value, name: &str) -> u64 {
    out["counts"][name].as_u64().unwrap()
}

fn version_id(out: &Value, uri: &str) -> u64 {
    let id = out["assigned"]["versions"][key(uri)].as_u64();
    assert!(id.is_some(), "no version assigned to {uri}: {out}");
    id.unwrap()
}

async fn lookup(c: &Client, uri: &str, lifecycle: &[&str]) -> Vec<u64> {
    let r = c
        .as_("reader-token")
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-06-01", "assertion_cutoff": null, "uris": [uri],
                    "lifecycle": lifecycle}),
        )
        .await
        .ok(200);
    r["results"][0]["versions"]
        .as_array()
        .map(|vs| vs.iter().filter_map(|v| v["version_id"].as_u64()).collect())
        .unwrap_or_default()
}

async fn query(c: &Client, text: &str) -> Vec<u64> {
    let q = json!({"query": {"text": text}, "as_of": "2024-06-01", "assertion_cutoff": null,
                   "lifecycle": ANY});
    item_ids(
        &c.as_("reader-token")
            .post("/v1/db/law/query", &q)
            .await
            .ok(200),
    )
}

async fn scan_count(c: &Client) -> u64 {
    let s = c
        .as_("reader-token")
        .post(
            "/v1/db/law/scan",
            &json!({"as_of": "2024-06-01", "assertion_cutoff": null, "lifecycle": ANY,
                    "count": true}),
        )
        .await
        .ok(200);
    s["total_count"].as_u64().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_upserts_replaces_and_reconciles_with_immediate_visibility() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let alice = anon.as_("alice-token");
    create_legal(&anon, "law", None).await;
    let before = head_tx(&anon).await;

    let seed = json!({"items": [item(TS1, T_ORIG, json!({})), item(TS2, T_OVERTIME, json!({}))]});
    let out = sync(&writer, SYNC, &seed).await;
    let tx = out["tx"].as_u64().unwrap();
    assert!(tx > before, "{out}");
    assert_eq!(out["dry_run"], false);
    assert_eq!(out["idempotent_replay"], false);
    assert!(out["batch_id"].is_string(), "{out}");
    assert_eq!(count(&out, "nodes_added"), 2);
    assert_eq!(count(&out, "versions_added"), 2);
    let v1 = version_id(&out, TS1);
    let v2 = version_id(&out, TS2);
    assert_eq!(head_tx(&anon).await, tx);
    assert_eq!(lookup(&anon, TS1, &ANY).await, vec![v1]);
    assert_eq!(lookup(&anon, TS2, &ANY).await, vec![v2]);
    assert_eq!(query(&anon, "monthly").await, vec![v1]);
    assert_eq!(scan_count(&anon).await, 2);

    for _ in 0..3 {
        let again = sync(&writer, SYNC, &seed).await;
        assert_eq!(again["tx"], tx, "{again}");
        assert!(again["batch_id"].is_null(), "{again}");
        assert_eq!(count(&again, "versions_unchanged"), 2);
        assert_eq!(count(&again, "versions_added"), 0);
        assert_eq!(count(&again, "nodes_added"), 0);
    }
    assert_eq!(head_tx(&anon).await, tx);

    let verified = json!({"items": [item(TS1, T_ORIG, json!({"lifecycle": "verified"}))]});
    assert_eq!(writer.post(SYNC, &verified).await.code(), "forbidden");
    assert_eq!(writer.post(BULK, &verified).await.code(), "forbidden");
    let r = alice.post(SYNC, &verified).await;
    assert_eq!(r.status, 422);
    assert_eq!(r.code(), "review_required");
    assert_eq!(r.json()["error"]["details"][0]["rule"], "K7");
    let reader = anon.as_("reader-token");
    assert_eq!(reader.post(SYNC, &seed).await.code(), "forbidden");
    assert_eq!(head_tx(&anon).await, tx);

    let amend = json!({"items": [item(
        TS1,
        T_AMEND,
        json!({"valid_from": "2024-01-01", "asserted_at": "2024-01-15"})
    )]});
    let out = sync(&alice, SYNC, &amend).await;
    assert_eq!(count(&out, "versions_superseded"), 0, "{out}");
    assert_eq!(count(&out, "versions_added"), 1, "{out}");
    let v1b = version_id(&out, TS1);
    let current = lookup(&anon, TS1, &ANY).await;
    assert!(
        current.contains(&v1) && current.contains(&v1b),
        "{current:?}"
    );
    assert_eq!(query(&anon, "weekly").await, vec![v1b]);

    let edit = |n: usize| {
        json!({
            "update_strategy": "retract_and_replace",
            "items": [item(TS3, &format!("{T_BREAKS} Edit {n}."), json!({}))]
        })
    };
    let first = sync(&writer, SYNC, &edit(0)).await;
    let mut current = version_id(&first, TS3);
    for n in 1..=3 {
        let out = sync(&writer, SYNC, &edit(n)).await;
        assert_eq!(count(&out, "versions_retracted"), 1, "edit {n}: {out}");
        assert_eq!(count(&out, "versions_added"), 1, "edit {n}: {out}");
        let next = version_id(&out, TS3);
        assert_ne!(next, current);
        current = next;
        assert_eq!(lookup(&anon, TS3, &ANY).await, vec![current]);
    }

    let rec = ["/us/ny/rec/a", "/us/ny/rec/b", "/us/ny/rec/c"];
    let items: Vec<Value> = rec
        .iter()
        .map(|u| item(u, &format!("Text of {u}."), json!({})))
        .collect();
    let out = sync(&writer, SYNC, &json!({"items": items})).await;
    let rb = version_id(&out, rec[1]);
    let reconcile = json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/us/ny/rec/"},
        "missing_policy": {"action": "retract"},
        "items": [item(rec[0], &format!("Text of {}.", rec[0]), json!({}))]
    });
    let out = sync(&writer, SYNC, &reconcile).await;
    assert_eq!(count(&out, "versions_unchanged"), 1, "{out}");
    assert_eq!(count(&out, "versions_retracted"), 2, "{out}");
    assert_eq!(lookup(&anon, rec[0], &ANY).await.len(), 1);
    assert!(lookup(&anon, rec[1], &ANY).await.is_empty());
    assert_eq!(lookup(&anon, rec[1], &EVERY).await, vec![rb]);
    assert!(lookup(&anon, TS1, &ANY).await.contains(&v1b));
    let again = sync(&writer, SYNC, &reconcile).await;
    assert!(again["batch_id"].is_null(), "{again}");

    let gone = ["/us/ny/void/a", "/us/ny/void/b"];
    let verified = json!({"lifecycle": "verified"});
    let items: Vec<Value> = gone
        .iter()
        .map(|u| guidance(u, &format!("Text of {u}."), verified.clone()))
        .collect();
    let out = sync(&alice, SYNC, &json!({"items": items})).await;
    let kept = version_id(&out, gone[1]);
    let void = json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/us/ny/void/"},
        "missing_policy": {"action": "void", "valid_from": "2024-01-01", "asserted_at": "2024-01-01"},
        "items": [guidance(gone[0], &format!("Text of {}.", gone[0]), verified.clone())]
    });
    let out = sync(&alice, SYNC, &void).await;
    assert_eq!(count(&out, "versions_voided"), 1, "{out}");
    assert_eq!(count(&out, "versions_unchanged"), 1, "{out}");
    let voided = version_id(&out, gone[1]);
    assert_ne!(voided, kept);
    assert_eq!(lookup(&anon, gone[0], &ANY).await.len(), 1);
    assert!(lookup(&anon, gone[1], &ANY).await.is_empty());
    let history = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-06-01", "assertion_cutoff": null, "uris": [gone[1]],
                    "lifecycle": ANY, "history": true}),
        )
        .await
        .ok(200);
    let vs = history["results"][0]["versions"].as_array().unwrap();
    assert!(
        vs.iter()
            .any(|v| v["version_id"] == voided && v["void"] == true),
        "{history}"
    );
    let tx = head_tx(&anon).await;
    let again = sync(&alice, SYNC, &void).await;
    assert!(again["batch_id"].is_null(), "{again}");
    assert_eq!(count(&again, "versions_voided"), 0, "{again}");
    assert_eq!(head_tx(&anon).await, tx);
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_dry_runs_replays_keys_and_routes_large_feeds_to_bulk() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let head = head_tx(&anon).await;

    let dry = json!({"dry_run": true, "items": [item(TS1, T_ORIG, json!({}))]});
    let r = writer.post(SYNC, &dry).await;
    let out = outcome(&r);
    assert_eq!(out["dry_run"], true);
    assert!(out["tx"].is_null(), "{out}");
    assert_eq!(count(&out, "versions_added"), 1);
    assert_eq!(r.tx(), head);
    assert_eq!(head_tx(&anon).await, head);
    assert!(lookup(&anon, TS1, &ANY).await.is_empty());

    let body = json!({"items": [item(TS1, T_ORIG, json!({}))]});
    let hdr = [("Idempotency-Key", "feed 2024-06/run-1")];
    let r = writer.send_with("POST", SYNC, &body, &hdr).await;
    let first = outcome(&r);
    let tx = first["tx"].as_u64().unwrap();
    assert!(tx > head);
    assert_eq!(first["idempotent_replay"], false);
    let r = writer.send_with("POST", SYNC, &body, &hdr).await;
    let replay = outcome(&r);
    assert_eq!(replay["idempotent_replay"], true, "{replay}");
    assert_eq!(replay["tx"], tx);
    assert_eq!(replay["batch_id"], first["batch_id"]);
    assert_eq!(head_tx(&anon).await, tx);
    let changed = json!({"items": [item(TS1, T_AMEND, json!({}))]});
    for path in [SYNC, BULK] {
        let r = writer.send_with("POST", path, &changed, &hdr).await;
        assert_eq!(r.status, 409, "{path}: {}", r.json());
        assert_eq!(r.code(), "conflict");
        assert_eq!(r.json()["error"]["details"][0]["rule"], "idempotency_key");
    }
    assert_eq!(head_tx(&anon).await, tx);
    let keyed = merged(
        body.clone(),
        json!({"idempotency_key": "feed 2024-06/run-2"}),
    );
    let r = writer.send_with("POST", SYNC, &keyed, &hdr).await;
    assert_eq!(r.status, 400);
    assert_eq!(r.code(), "invalid_request");
    let same = merged(
        body.clone(),
        json!({"idempotency_key": "feed 2024-06/run-1"}),
    );
    let r = writer.send_with("POST", SYNC, &same, &hdr).await;
    assert_eq!(outcome(&r)["idempotent_replay"], true);

    let feed: Vec<Value> = (0..1_001)
        .map(|i| {
            let uri = format!("/us/ny/feed/s{i:04}");
            item(&uri, &format!("Feed section {i} text."), json!({}))
        })
        .collect();
    let large = json!({"items": feed});
    let r = writer.post(SYNC, &large).await;
    assert_eq!(r.status, 400);
    assert_eq!(r.code(), "invalid_request");
    assert!(
        r.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("/sync/bulk"),
        "{}",
        r.json()
    );
    let huge = json!({"items": [item("/us/ny/huge", &"x".repeat(4 * 1024 * 1024 + 1), json!({}))]});
    let r = writer.post(SYNC, &huge).await;
    assert_eq!(r.status, 400);
    assert_eq!(r.code(), "invalid_request");
    assert_eq!(head_tx(&anon).await, tx);

    let out = sync(&writer, BULK, &large).await;
    let bulk_tx = out["tx"].as_u64().unwrap();
    assert!(bulk_tx > tx);
    assert_eq!(count(&out, "nodes_added"), 1_001, "{out}");
    assert_eq!(count(&out, "versions_added"), 1_001, "{out}");
    let probe = "/us/ny/feed/s0500";
    let vp = version_id(&out, probe);
    assert_eq!(lookup(&anon, probe, &ANY).await, vec![vp]);
    assert_eq!(scan_count(&anon).await, 1_002);
    let again = sync(&writer, BULK, &large).await;
    assert!(again["batch_id"].is_null(), "{again}");
    assert_eq!(again["tx"], bulk_tx);
    assert_eq!(count(&again, "versions_unchanged"), 1_001);

    let bulk_hdr = [("Idempotency-Key", "bulk-run-1")];
    let small = json!({"items": [item(TS2, T_OVERTIME, json!({}))]});
    let r = writer.send_with("POST", BULK, &small, &bulk_hdr).await;
    let first = outcome(&r);
    let r = writer.send_with("POST", BULK, &small, &bulk_hdr).await;
    let replay = outcome(&r);
    assert_eq!(replay["idempotent_replay"], true, "{replay}");
    assert_eq!(replay["tx"], first["tx"]);

    let dry_bulk = json!({"dry_run": true, "items": [item(TS4, T_REPEAL, json!({}))]});
    let out = sync(&writer, BULK, &dry_bulk).await;
    assert_eq!(out["dry_run"], true);
    assert!(lookup(&anon, TS4, &ANY).await.is_empty());
}
