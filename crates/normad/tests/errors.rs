//! End-to-end tests of the error contract: the `rule`, `param` and `hint`
//! members of the error body, `Retry-After` on retryable refusals, and the
//! head a client pins its first write to.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::Schemas;
use common::*;
use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{DbSettings, WalSettings};
use normadb_write::commit::create_database;
use serde_json::json;

async fn first_write_pinned_to_head(start_committer: bool) {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    alice
        .post(
            "/v1/databases",
            &json!({"name": "law", "pack_toml": LEGAL, "start_committer": start_committer}),
        )
        .await
        .ok(201);
    let head = alice.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    let body = json!({
        "expected_head_tx": head,
        "nodes": [tnode(TS1)],
        "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01"))],
    });
    let r = anon
        .as_("writer-token")
        .post("/v1/db/law/mutate", &body)
        .await;
    let out = r.ok(200);
    assert!(out["tx"].as_u64().unwrap() > head, "{out}");
}

#[tokio::test(flavor = "multi_thread")]
async fn head_pins_the_first_write_with_an_eager_committer() {
    first_write_pinned_to_head(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn head_pins_the_first_write_with_a_lazy_committer() {
    first_write_pinned_to_head(false).await;
}

async fn law_with_two_versions(server: &normad::RunningServer) -> (Client, [u64; 2]) {
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");
    let body = json!({
        "nodes": [tnode(TS1), tnode(TS2)],
        "versions": [
            tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01")),
            tversion("v2", TS2, T_ORIG, "2020-01-01", Some("2019-12-01")),
        ],
    });
    let out = writer.post("/v1/db/law/mutate", &body).await.ok(200);
    let id = |r: &str| out["assigned"]["versions"][r].as_u64().unwrap();
    (writer, [id("v1"), id("v2")])
}

#[track_caller]
fn check_error(r: &Resp, status: u16, code: &str) -> serde_json::Value {
    assert_eq!(r.status, status, "{}", r.json());
    let body = r.json();
    Schemas::load().check("error", &body);
    assert_eq!(body["error"]["code"], code, "{body}");
    body["error"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_k13_violation_names_its_rule_field_and_fix() {
    let server = start(static_config(standard_tokens())).await;
    let (writer, [id, other]) = law_with_two_versions(&server).await;

    let body = json!({"state_changes": [
        {"target": {"type": "version", "id": other}, "set": {"valid_to": "2030-01-01"},
         "correction": "Amended by the 2025 session law"},
        {"target": {"type": "version", "id": id}, "set": {"valid_to": "2030-01-01"}},
    ]});
    let r = writer.post("/v1/db/law/mutate", &body).await;
    let e = check_error(&r, 422, "invariant_violation");
    assert_eq!(e["rule"], "K13", "{e}");
    assert_eq!(e["param"], "state_changes[1].correction", "{e}");
    assert!(e["hint"].as_str().unwrap().contains("correction"), "{e}");
    assert_eq!(e["details"][0]["rule"], "K13", "{e}");
    assert!(r.header("retry-after").is_none());

    let patch = json!({"set": {"valid_to": "2030-01-01"}});
    let r = writer
        .patch(&format!("/v1/db/law/versions/{id}/state"), &patch)
        .await;
    let e = check_error(&r, 422, "invariant_violation");
    assert_eq!(
        (&e["rule"], &e["param"]),
        (&json!("K13"), &json!("correction")),
        "{e}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn violations_of_new_items_point_at_them_by_position() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");
    let verified = |r: &str, text: &str| {
        let mut v = tversion(r, TS1, text, "2020-01-01", Some("2019-12-01"));
        v["state"]["lifecycle"] = json!("verified");
        v["state"]["tier"] = json!("reviewed");
        v
    };
    let overlapping = json!({
        "nodes": [tnode(TS1)],
        "versions": [verified("v1", T_ORIG), verified("v2", T_REPEAL)],
    });
    let r = anon
        .as_("alice-token")
        .post("/v1/db/law/mutate", &overlapping)
        .await;
    let e = check_error(&r, 422, "invariant_violation");
    assert_eq!(e["rule"], "K9", "{e}");
    let named = e["details"][0]["target"]["ref"].as_str().unwrap();
    let at = if named == "v1" { 0 } else { 1 };
    assert_eq!(e["param"], format!("versions[{at}].state"), "{e}");
    assert!(e["hint"].is_string(), "{e}");

    let mut reversed = tversion("v2", TS1, T_ORIG, "2020-01-01", Some("2019-12-01"));
    reversed["state"]["valid_to"] = json!("2019-01-01");
    let body = json!({
        "nodes": [tnode(TS1)],
        "versions": [tversion("v1", TS1, T_ORIG, "2010-01-01", Some("2009-12-01")), reversed],
    });
    let r = writer.post("/v1/db/law/mutate", &body).await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "versions[1]", "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn validation_errors_name_the_offending_field() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");

    let mut v = tversion("v1", TS1, T_ORIG, "2020-01-01", None);
    v["state"]["valid_too"] = json!("2021-01-01");
    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"nodes": [tnode(TS1)], "versions": [v]}),
        )
        .await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "versions[0].state.valid_too", "{e}");
    assert!(
        e["hint"].as_str().unwrap().starts_with("remove the field"),
        "{e}"
    );
    assert!(e.get("rule").is_none(), "{e}");

    let r = writer
        .post("/v1/db/law/mutate", &json!({"versions": [{"node": TS1}]}))
        .await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "versions[0]", "{e}");
    assert!(
        e["message"].as_str().unwrap().contains("missing field"),
        "{e}"
    );

    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"expected_head_tx": 0, "nodes": [tnode(TS1)]}),
        )
        .await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "expected_head_tx", "{e}");

    let r = writer
        .post("/v1/db/law/mutate", &json!({"expected_head_tx": "x"}))
        .await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "expected_head_tx", "{e}");

    let r = request(
        server.addr(),
        "POST",
        "/v1/db/law/mutate",
        Some("writer-token"),
        Some("application/json"),
        b"{\"nodes\": [",
    )
    .await;
    let e = check_error(&r, 400, "invalid_request");
    assert_eq!(e["param"], "nodes", "{e}");
    assert_eq!(e["hint"], "send one well-formed JSON object", "{e}");

    writer
        .post("/v1/db/law/mutate", &json!({"nodes": [tnode(TS1)]}))
        .await
        .ok(200);
    let head = writer.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"expected_head_tx": head - 1, "nodes": [tnode(TS2)]}),
        )
        .await;
    let e = check_error(&r, 409, "conflict");
    assert_eq!(
        (&e["rule"], &e["param"]),
        (&json!("expected_head_tx"), &json!("expected_head_tx")),
        "{e}"
    );
    assert!(r.header("retry-after").is_none());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_full_write_ahead_log_refuses_before_writing_with_retry_after() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let law = dir.path().join("law");
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(&law).unwrap());
    let settings = DbSettings {
        wal: WalSettings {
            flush_max_entries: 1,
            hard_max_entries: 1,
            ..WalSettings::default()
        },
        ..DbSettings::default()
    };
    create_database(
        &store,
        &DomainPack::parse(LEGAL).unwrap(),
        Some(settings),
        "seeder",
    )
    .await
    .unwrap();
    let segments = law.join("segments");
    std::fs::create_dir_all(&segments).unwrap();
    std::fs::set_permissions(&segments, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(segments.join("probe"), b"").is_ok() {
        eprintln!("skipped: this user can write a read-only directory");
        return;
    }
    let mut cfg = static_config(standard_tokens());
    cfg.data_dir = Some(dir.path().to_path_buf());
    let server = start(cfg).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    let first = json!({"nodes": [tnode(TS1)],
                       "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", None)]});
    writer.post("/v1/db/law/mutate", &first).await.ok(200);
    let head = alice.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();

    let second = json!({"nodes": [tnode(TS2)],
                        "versions": [tversion("v2", TS2, T_REPEAL, "2020-01-01", None)]});
    let r = writer.post("/v1/db/law/mutate", &second).await;
    let e = check_error(&r, 503, "unavailable");
    assert_eq!(e["rule"], "wal_backpressure", "{e}");
    assert_eq!(r.header("retry-after"), Some("2"));
    assert!(e["hint"].is_string(), "{e}");
    let lookup = json!({"as_of": "2024-01-01", "uris": [TS1, TS2], "lifecycle": ["proposed"]});
    let found = alice.post("/v1/db/law/lookup", &lookup).await.ok(200);
    assert!(found["results"][0].is_object(), "{found}");
    assert!(
        found["results"][1].is_null(),
        "a refused write commits nothing: {found}"
    );

    let refused_head = alice.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    assert!(refused_head > head, "the refused write reserved its ids");

    std::fs::set_permissions(&segments, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut pinned = second.clone();
    pinned["expected_head_tx"] = json!(head);
    let out = writer.post("/v1/db/law/mutate", &pinned).await.ok(200);
    assert!(out["tx"].as_u64().unwrap() > head, "{out}");
    assert_eq!(
        out["assigned"]["nodes"].as_object().unwrap().len(),
        1,
        "{out}"
    );
}

fn sync_item(uri: &str, lifecycle: &str) -> serde_json::Value {
    let text = format!("Text of {uri}.");
    json!({
        "uri": uri,
        "kind": "statute_section",
        "scope": "us/ny",
        "variant": "en",
        "source": source(&format!("https://example.org{uri}")),
        "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine",
                  "lifecycle": lifecycle},
        "passages": [{"seq": 0, "byte_start": 0, "byte_len": text.len()}],
        "text": text,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_errors_name_the_item_and_field() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");

    for path in ["/v1/db/law/sync", "/v1/db/law/sync/bulk"] {
        let body = json!({"items": [sync_item(TS1, "proposed"), sync_item(TS2, "verified")]});
        let e = check_error(&alice.post(path, &body).await, 422, "review_required");
        assert_eq!(e["rule"], "K7", "{path}: {e}");
        assert_eq!(e["param"], "items[1].state", "{path}: {e}");
    }

    let rec = ["/us/ny/rec/a", "/us/ny/rec/b"];
    let seed = json!({"items": [sync_item(rec[0], "proposed"), sync_item(rec[1], "proposed")]});
    writer.post("/v1/db/law/sync", &seed).await.ok(200);
    let close = json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/us/ny/rec/"},
        "missing_policy": {"action": "close_valid_to", "valid_to": "2024-01-01"},
        "items": [sync_item(rec[0], "proposed")],
    });
    let e = check_error(
        &writer.post("/v1/db/law/sync", &close).await,
        422,
        "invariant_violation",
    );
    assert_eq!(e["rule"], "K13", "{e}");
    assert_eq!(e["param"], "missing_policy.correction", "{e}");

    let unbounded = json!({"mode": "scoped_reconcile", "missing_policy": {"action": "retract"}});
    let e = check_error(
        &writer.post("/v1/db/law/sync", &unbounded).await,
        400,
        "invalid_request",
    );
    assert_eq!(e["param"], "scope_filter", "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn draft_errors_name_the_payload_field() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");

    let mut v = tversion("v1", TS1, T_ORIG, "2020-01-01", None);
    v["state"]["valid_too"] = json!("2021-01-01");
    let bad = json!({"payload": {"nodes": [tnode(TS1)], "versions": [v]}});
    let e = check_error(
        &writer.post("/v1/db/law/drafts", &bad).await,
        400,
        "invalid_request",
    );
    assert_eq!(e["param"], "payload.versions[0].state.valid_too", "{e}");

    let payload = json!({"nodes": [tnode(TS1)],
                         "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", None)]});
    let d = writer
        .post("/v1/db/law/drafts", &json!({"payload": payload}))
        .await
        .ok(201);
    let path = format!("/v1/db/law/drafts/{}", d["draft_id"].as_str().unwrap());
    let stale = json!({"expect_rev": 7, "payload": payload});
    let e = check_error(
        &writer.send_json("PUT", &path, &stale).await,
        409,
        "conflict",
    );
    assert_eq!(e["param"], "expect_rev", "{e}");
    assert!(e["hint"].is_string(), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_errors_name_the_field_and_the_staged_row() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let alice = anon.as_("alice-token");

    let e = check_error(
        &alice
            .post("/v1/db/law/batches", &json!({"producer": ""}))
            .await,
        400,
        "invalid_request",
    );
    assert_eq!(e["param"], "producer", "{e}");
    let e = check_error(
        &alice
            .post(
                "/v1/db/law/batches",
                &json!({"producer": "p", "batch_id": "not a ulid"}),
            )
            .await,
        400,
        "invalid_request",
    );
    assert_eq!(e["param"], "batch_id", "{e}");

    let mut verified = tversion("v2", TS2, T_REPEAL, "2020-01-01", Some("2019-12-01"));
    verified["state"]["lifecycle"] = json!("verified");
    let st = run_batch(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS1), tnode(TS2)]),
            (
                "versions",
                vec![
                    tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01")),
                    verified,
                ],
            ),
        ],
    )
    .await;
    assert_eq!(st["state"], "rejected", "{st}");
    let e = &st["error"];
    assert_eq!(e["code"], "review_required", "{st}");
    assert_eq!(e["param"], "versions[1].state", "{st}");
}
