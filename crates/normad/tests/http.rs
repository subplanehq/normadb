//! End-to-end tests of the `/v1` HTTP API over a real TCP listener.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;

use common::*;
use normad::{AuthConfig, CeilingEntry, OidcConfig, Role, ServerConfig};
use serde_json::{json, Value};

const S1: &str = "/us/ny/lab/s201";
const S2: &str = "/us/ny/lab/s202";
const S3: &str = "/us/ny/lab/s203";
const S4: &str = "/us/ny/lab/s204";
const T1: &str = "Employers shall pay wages weekly to every employee.";
const T2: &str = "Overtime is paid at time and a half.";

#[tokio::test(flavor = "multi_thread")]
async fn health_auth_errors_and_headers() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");

    let r = anon.get("/v1/healthz").await;
    assert_eq!(r.ok(200), json!({"status": "ok"}));
    assert!(r
        .header("x-normadb-request-id")
        .is_some_and(|v| v.len() == 26));
    assert_eq!(r.header("x-normadb-tx"), Some("0"));
    let r = anon.get("/v1/readyz").await.ok(200);
    assert_eq!(r["status"], "ready");
    assert_eq!(
        r["roles"],
        json!(["query", "builder", "committer", "maintainer"])
    );
    let a = anon.get("/v1/healthz").await;
    let b = anon.get("/v1/healthz").await;
    assert_ne!(
        a.header("x-normadb-request-id"),
        b.header("x-normadb-request-id")
    );

    create_legal(&anon, "law", None).await;
    let r = anon.get("/v1/readyz").await.ok(200);
    assert_eq!(r["databases"], json!(["law"]));

    let r = anon.get("/v1/db/law/head").await;
    assert_eq!(r.status, 401);
    let e = r.json();
    assert_eq!(e["error"]["code"], "unauthenticated");
    assert!(e["error"]["message"].is_string());
    assert!(e["error"]["details"].is_array());
    assert!(r.header("x-normadb-request-id").is_some());
    assert_eq!(anon.as_("nope").get("/v1/db/law/head").await.status, 401);
    let r = request(server.addr(), "GET", "/v1/db/law/head", None, None, b"").await;
    assert_eq!(r.code(), "unauthenticated");

    let r = anon.as_("outsider-token").get("/v1/db/law/head").await;
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"));
    let r = anon
        .as_("reader-token")
        .post("/v1/db/law/batches", &json!({"producer": "x"}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"));
    let r = anon.as_("reader-token").get("/v1/db/law/manifests/1").await;
    assert_eq!(r.status, 403);
    let r = anon
        .as_("reader-token")
        .post("/v1/databases", &json!({"name": "x", "pack_toml": LEGAL}))
        .await;
    assert_eq!(r.status, 403);

    let r = alice.get("/v1/db/missing/head").await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let r = alice.get("/v1/nope").await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let r = alice
        .get("/v1/db/law/batches/01ARZ3NDEKTSV4RRFFQ69G5FAV")
        .await;
    assert_eq!(r.status, 404);

    let r = alice.get("/v1/db/law/head").await;
    let head = r.ok(200);
    assert_eq!(r.tx(), head["tx"].as_u64().unwrap());
    assert!(r.tx() >= 1);
    assert_eq!(head["pack"]["id"], "legal");
    assert_eq!(head["segments"], 0);
    assert!(head["settings"]["retention_secs"].is_u64());

    let r = alice
        .post(
            "/v1/db/law/query",
            &json!({"query": {"text": "wages"}, "bogus": 1}),
        )
        .await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    assert!(
        r.tx() >= 1,
        "errors after the database is resolved carry its tx"
    );
    let r = alice
        .post(
            "/v1/db/law/query",
            &json!({"query": {"text": "wages", "x": 1}}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .post(
            "/v1/db/law/batches",
            &json!({"producer": "x", "extra": true}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .post(
            "/v1/db/law/reviews",
            &json!({"reviews": [], "apply": true, "principal": "eve"}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .patch("/v1/db/law/settings", &json!({"nope": 1}))
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = request(
        server.addr(),
        "POST",
        "/v1/db/law/query",
        Some("alice-token"),
        Some("application/json"),
        b"{not json",
    )
    .await;
    assert_eq!(r.code(), "invalid_request");
    let r = request(
        server.addr(),
        "POST",
        "/v1/db/law/query",
        Some("alice-token"),
        Some("text/plain"),
        b"{}",
    )
    .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .post(
            "/v1/databases",
            &json!({"name": "bad/name", "pack_toml": LEGAL}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .post("/v1/databases", &json!({"name": "law", "pack_toml": LEGAL}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (409, "conflict"));
    let r = alice.get("/v1/db/law/changes?from_tx=abc").await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice.get("/v1/db/law/changes?bogus=1").await;
    assert_eq!(r.code(), "invalid_request");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
async fn oidc_hs256_tokens() {
    use jsonwebtoken::{encode, EncodingKey, Header};

    let config = ServerConfig {
        auth: AuthConfig::Oidc(Box::new(OidcConfig::hs256(
            "https://idp.example.org",
            "normad",
            "shared-secret",
        ))),
        ..ServerConfig::default()
    };
    let server = start(config).await;
    let now = chrono::Utc::now().timestamp();
    let sign = |claims: &Value, key: &[u8]| {
        encode(&Header::default(), claims, &EncodingKey::from_secret(key)).unwrap()
    };
    let admin = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "alice",
        "exp": now + 600, "databases": ["*"], "permissions": "read write admin review audit"});
    let c = Client::new(server.addr(), Some(&sign(&admin, b"shared-secret")));
    c.post("/v1/databases", &json!({"name": "law", "pack_toml": LEGAL}))
        .await
        .ok(201);
    let head = c.get("/v1/db/law/head").await.ok(200);
    assert!(head["tx"].as_u64().unwrap() >= 1);

    let other = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "eve",
        "exp": now + 600, "databases": ["other"], "permissions": ["read"]});
    let r = c
        .as_(&sign(&other, b"shared-secret"))
        .get("/v1/db/law/head")
        .await;
    assert_eq!(r.code(), "forbidden");
    let r = c.as_(&sign(&admin, b"wrong")).get("/v1/db/law/head").await;
    assert_eq!((r.status, r.code().as_str()), (401, "unauthenticated"));
    let mut bad_iss = admin.clone();
    bad_iss["iss"] = json!("https://evil");
    assert_eq!(
        c.as_(&sign(&bad_iss, b"shared-secret"))
            .get("/v1/db/law/head")
            .await
            .status,
        401
    );
    let mut expired = admin.clone();
    expired["exp"] = json!(now - 3600);
    assert_eq!(
        c.as_(&sign(&expired, b"shared-secret"))
            .get("/v1/db/law/head")
            .await
            .status,
        401
    );
    assert_eq!(c.as_("not.a.jwt").get("/v1/db/law/head").await.status, 401);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
async fn oidc_key_ceilings_and_required_kid() {
    use jsonwebtoken::{encode, EncodingKey, Header};

    let mut oidc = OidcConfig::hs256("https://idp.example.org", "normad", "admin-secret");
    oidc.hs256_kid = Some("admin".to_owned());
    oidc.grants_claim = Some("grants".to_owned());
    oidc.jwks_json = Some(
        r#"{"keys":[{"kty":"oct","kid":"tenant","alg":"HS256","k":"dGVuYW50LWtleS1zZWNyZXQ"}]}"#
            .to_owned(),
    );
    let automation = vec!["automation".to_owned()];
    oidc.key_ceilings.insert(
        "tenant".to_owned(),
        vec![
            CeilingEntry {
                databases: vec!["law".to_owned()],
                permissions: vec![normadb_types::Permission::Read],
                label_prefixes: Vec::new(),
                principal_classes: automation.clone(),
            },
            CeilingEntry {
                databases: vec!["tenant-acme-*".to_owned()],
                permissions: vec![
                    normadb_types::Permission::Read,
                    normadb_types::Permission::Write,
                ],
                label_prefixes: vec!["group:acme:".to_owned()],
                principal_classes: automation,
            },
        ],
    );
    let config = ServerConfig {
        auth: AuthConfig::Oidc(Box::new(oidc)),
        ..ServerConfig::default()
    };
    let server = start(config).await;
    let now = chrono::Utc::now().timestamp();
    let sign = |claims: &Value, kid: Option<&str>, key: &[u8]| {
        let header = Header {
            kid: kid.map(str::to_owned),
            ..Header::default()
        };
        encode(&header, claims, &EncodingKey::from_secret(key)).unwrap()
    };
    let admin = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "alice",
        "exp": now + 600, "databases": ["*"], "permissions": "read write admin review audit"});
    let c = Client::new(
        server.addr(),
        Some(&sign(&admin, Some("admin"), b"admin-secret")),
    );
    for name in ["law", "tenant-acme-1"] {
        c.post("/v1/databases", &json!({"name": name, "pack_toml": LEGAL}))
            .await
            .ok(201);
    }

    let tenant = json!({"iss": "https://idp.example.org", "aud": "normad", "sub": "acme",
        "principal_class": "automation", "exp": now + 600,
        "grants": [{"pattern": "tenant-acme-*", "permissions": ["read", "write"],
                    "labels": ["group:acme:eng"]},
                   {"pattern": "law", "permissions": ["read"], "labels": ["public"]}]});
    let ok = c.as_(&sign(&tenant, Some("tenant"), b"tenant-key-secret"));
    ok.get("/v1/db/tenant-acme-1/head").await.ok(200);
    ok.get("/v1/db/law/head").await.ok(200);
    let mut tenant_only = tenant.clone();
    tenant_only["grants"] = json!([{"pattern": "tenant-acme-*", "permissions": ["read"]}]);
    let scoped = c.as_(&sign(&tenant_only, Some("tenant"), b"tenant-key-secret"));
    assert_eq!(scoped.get("/v1/db/law/head").await.code(), "forbidden");

    let r = c
        .as_(&sign(&tenant, None, b"tenant-key-secret"))
        .get("/v1/db/tenant-acme-1/head")
        .await;
    assert_eq!((r.status, r.code().as_str()), (401, "unauthenticated"));
    let r = c
        .as_(&sign(&admin, None, b"admin-secret"))
        .get("/v1/db/law/head")
        .await;
    assert_eq!((r.status, r.code().as_str()), (401, "unauthenticated"));

    let r = c
        .as_(&sign(&tenant, Some("unknown"), b"tenant-key-secret"))
        .get("/v1/db/tenant-acme-1/head")
        .await;
    assert_eq!((r.status, r.code().as_str()), (401, "unauthenticated"));

    let mut over = tenant.clone();
    over["grants"] = json!([{"pattern": "*", "permissions": ["read"]}]);
    let mut over_perm = tenant.clone();
    over_perm["grants"] = json!([{"pattern": "tenant-acme-1", "permissions": ["read", "erase"]}]);
    let mut over_label = tenant.clone();
    over_label["labels"] = json!(["group:globex:eng"]);
    let mut over_class = tenant.clone();
    over_class["principal_class"] = json!("human");
    let mut joint = tenant.clone();
    joint["grants"] =
        json!([{"pattern": "law", "permissions": ["read", "write"], "labels": ["public"]}]);
    for claims in [over, over_perm, over_label, over_class, joint] {
        let r = c
            .as_(&sign(&claims, Some("tenant"), b"tenant-key-secret"))
            .get("/v1/db/tenant-acme-1/head")
            .await;
        assert_eq!((r.status, r.code().as_str()), (401, "unauthenticated"));
    }
    server.shutdown().await;
}

/// Opens a batch, uploads `tables` (NDJSON rows), commits it and waits.
async fn commit_batch(c: &Client, tables: &[(&str, Vec<Value>)]) -> Value {
    let id = c
        .post("/v1/db/law/batches", &json!({"producer": "http-test"}))
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (t, rows) in tables {
        c.put_raw(
            &format!("/v1/db/law/batches/{id}/records/{t}"),
            "application/x-ndjson",
            &ndjson(rows),
        )
        .await
        .ok(200);
    }
    let r = c
        .post(&format!("/v1/db/law/batches/{id}/commit"), &json!({}))
        .await;
    assert_eq!(r.status, 202);
    c.wait_batch("law", &id).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_whose_commit_failed_takes_no_rows_and_commits_again() {
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let mut config = static_config(standard_tokens());
        config.data_dir = Some(dir.path().to_path_buf());
        config
    };
    let server = start(config()).await;
    let alice = Client::new(server.addr(), Some("alice-token"));
    create_legal(&alice, "law", None).await;
    let id = alice
        .post("/v1/db/law/batches", &json!({"producer": "http-test"}))
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let nodes = format!("/v1/db/law/batches/{id}/records/nodes");
    let row = |uri: &str| ndjson(&[json!({"uri": uri, "kind": "statute_section", "scope": "x"})]);
    let ct = "application/x-ndjson";
    alice.put_raw(&nodes, ct, &row(S1)).await.ok(200);
    server.shutdown().await;

    let path = dir.path().join(format!("law/staging/{id}/status.json"));
    let mut status: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    status["error"] = json!({"code": "unavailable", "message": "timed out", "details": []});
    std::fs::write(&path, status.to_string()).unwrap();

    let server = start(config()).await;
    let alice = Client::new(server.addr(), Some("alice-token"));
    let batch = format!("/v1/db/law/batches/{id}");
    let seen = alice.get(&batch).await.ok(200);
    assert_eq!(
        (&seen["state"], &seen["error"]["code"]),
        (&json!("open"), &json!("unavailable"))
    );
    let refused = alice.put_raw(&nodes, ct, &row(S2)).await;
    assert_eq!((refused.status, refused.code().as_str()), (409, "conflict"));
    let message = refused.json()["error"]["message"].to_string();
    assert!(
        message.contains("commit it again or discard it"),
        "{message}"
    );

    let queued = alice.post(&format!("{batch}/commit"), &json!({})).await;
    let queued = queued.ok(202);
    assert_eq!(
        (&queued["state"], &queued["error"]),
        (&json!("queued"), &Value::Null)
    );
    let done = alice.wait_batch("law", &id).await;
    assert_eq!(done["state"], "committed", "{done}");
    let nodes = done["assigned"]["nodes"].as_object().unwrap();
    assert_eq!(nodes.keys().collect::<Vec<_>>(), [S1]);
    server.shutdown().await;
}

fn version_row(r: &str, node: &str, text: &str) -> Value {
    json!({"ref": r, "node": node, "variant": "en", "text": text,
           "source": source(&format!("https://example.org{node}")),
           "state": {"valid_from": "2000-01-01", "tier": "machine"}})
}

fn passage_row(r: &str, text: &str) -> Value {
    json!({"version": {"ref": r}, "seq": 0, "byte_start": 0, "byte_len": text.len()})
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn legal_pack_lifecycle_over_http() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    let created = create_legal(&anon, "law", None).await;
    assert_eq!(created["name"], "law");
    assert_eq!(created["tx"], 1);
    assert_eq!(created["pack"]["id"], "legal");
    assert!(created["db_id"].is_string());

    let r = alice
        .post(
            "/v1/db/law/batches",
            &json!({"producer": "statute-extractor", "producer_version": "3.1", "note": "seed"}),
        )
        .await;
    let b1 = r.ok(201)["batch_id"].as_str().unwrap().to_owned();
    assert_eq!(b1.len(), 26);
    let st = alice.get(&format!("/v1/db/law/batches/{b1}")).await.ok(200);
    assert_eq!(st["state"], "open");
    let base = format!("/v1/db/law/batches/{b1}/records");
    let up = alice
        .put_raw(
            &format!("{base}/nodes"),
            "application/vnd.apache.parquet",
            &nodes_parquet(&[
                (S1, "statute_section", "us/ny"),
                (S2, "statute_section", "us/ny"),
            ]),
        )
        .await
        .ok(200);
    assert_eq!(
        up,
        json!({"batch_id": b1, "table": "nodes", "rows_added": 2})
    );
    alice
        .put_raw(
            &format!("{base}/versions"),
            "application/x-ndjson",
            &ndjson(&[version_row("v1", S1, T1), version_row("v2", S2, T2)]),
        )
        .await
        .ok(200);
    alice
        .put_raw(
            &format!("{base}/passages"),
            "application/x-ndjson",
            &ndjson(&[passage_row("v1", T1), passage_row("v2", T2)]),
        )
        .await
        .ok(200);
    alice
        .put_raw(
            &format!("{base}/edges"),
            "application/x-ndjson",
            &ndjson(&[
                json!({"ref": "e1", "kind": "special_rule_of", "src": S2, "dst": S1,
                "source": source("https://example.org/edges"),
                "state": {"valid_from": "2000-01-01", "tier": "machine"}}),
            ]),
        )
        .await
        .ok(200);
    let r = alice
        .put_raw(
            &format!("{base}/nodes"),
            "application/x-ndjson",
            &ndjson(&[json!({"uri": S3, "kind": "statute_section", "colour": "red"})]),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = alice
        .put_raw(&format!("{base}/widgets"), "application/x-ndjson", b"{}\n")
        .await;
    assert_eq!(r.code(), "invalid_request");
    let r = request(
        server.addr(),
        "PUT",
        &format!("{base}/nodes"),
        Some("alice-token"),
        None,
        b"",
    )
    .await;
    assert_eq!(r.code(), "invalid_request");

    let r = alice
        .post(&format!("/v1/db/law/batches/{b1}/commit"), &json!({}))
        .await;
    let queued = r.ok(202);
    assert_eq!(queued["batch_id"], b1.as_str());
    let st = alice.wait_batch("law", &b1).await;
    assert_eq!(st["state"], "committed", "{st}");
    assert!(st["error"].is_null());
    let tx1 = st["tx"].as_u64().unwrap();
    dump("batch-status", &st);
    let v1 = st["assigned"]["versions"]["v1"].as_u64().unwrap();
    let v2 = st["assigned"]["versions"]["v2"].as_u64().unwrap();
    assert!(st["assigned"]["edges"]["e1"].as_u64().is_some());
    assert!(st["assigned"]["nodes"][S1].as_u64().is_some());
    let again = alice
        .post(&format!("/v1/db/law/batches/{b1}/commit"), &json!({}))
        .await;
    let again_body = again.ok(202);
    assert_eq!(again_body["state"], "committed");
    assert_eq!(again_body["tx"], tx1);
    assert_eq!(again.tx(), tx1);
    assert_eq!(
        alice
            .delete(&format!("/v1/db/law/batches/{b1}"))
            .await
            .status,
        409
    );
    let r = alice
        .put_raw(
            &format!("{base}/nodes"),
            "application/x-ndjson",
            &ndjson(&[]),
        )
        .await;
    assert_eq!(r.code(), "conflict");

    let bob = anon.as_("bob-token");
    let carol = anon.as_("carol-token");
    let review = |verdict: &str| {
        json!({"reviews": [{"target": {"type": "version", "id": v1}, "verdict": verdict,
               "tier": "reviewed", "note": "checked against gazette"}], "apply": true})
    };
    let r = bob
        .post("/v1/db/law/reviews", &review("approve"))
        .await
        .ok(200);
    assert_eq!(r["targets"][0]["verified"], false);
    assert_eq!(r["targets"][0]["remaining_approvals"], 1);
    let r = carol.post("/v1/db/law/reviews", &review("approve")).await;
    let out = r.ok(200);
    assert_eq!(out["targets"][0]["verified"], true, "{out}");
    assert_eq!(r.tx(), out["tx"].as_u64().unwrap());
    assert_eq!(
        reader
            .post("/v1/db/law/reviews", &review("approve"))
            .await
            .status,
        403
    );

    let q = json!({"query": {"text": "wages employers"}, "as_of": "2024-03-01"});
    let r = reader.post("/v1/db/law/query", &q).await;
    let pack = r.ok(200);
    assert_eq!(pack["normadb"], "0.1");
    assert_eq!(pack["items"][0]["node"]["uri"], S1);
    assert_eq!(pack["items"][0]["version"]["version_id"], v1);
    assert_eq!(pack["items"][0]["version"]["lifecycle"], "verified");
    assert_eq!(pack["context"]["pack"]["id"], "legal");
    assert_eq!(r.tx(), pack["context"]["tx"].as_u64().unwrap());
    assert!(pack.get("explain").is_none());
    dump("evidence-pack", &pack);
    dump("query-request", &q);
    let canonical = normadb_types::jcs::to_jcs_bytes(&pack).unwrap();
    assert_eq!(
        canonical, r.body,
        "the EvidencePack is RFC 8785 canonical JSON"
    );
    let mut q2 = q.clone();
    q2["explain"] = json!(true);
    let ex = reader.post("/v1/db/law/query", &q2).await.ok(200);
    assert!(
        ex["explain"].get("segments_total").is_none(),
        "storage layout is reported to audit or admin callers only"
    );
    assert!(ex["explain"]["graph_entries_read"].as_u64().is_some());
    let r = alice.post("/v1/db/law/query", &q2).await;
    let ex = r.ok(200);
    assert!(ex["explain"]["segments_total"].as_u64().is_some());
    assert_eq!(normadb_types::jcs::to_jcs_bytes(&ex).unwrap(), r.body);
    dump("evidence-pack-explain", &ex);
    let mut q3 = q.clone();
    q3["labels"] = json!(["group:secret"]);
    let forbidden = reader.post("/v1/db/law/query", &q3).await;
    assert_eq!(forbidden.code(), "forbidden");
    dump("error", &forbidden.json());

    let rp = json!({"request": q, "token": pack["replay"]["token"],
                    "expect_result_sha256": pack["result_sha256"]});
    let raw = reader.post("/v1/db/law/replay", &rp).await;
    let r = raw.ok(200);
    assert_eq!(normadb_types::jcs::to_jcs_bytes(&r).unwrap(), raw.body);
    assert_eq!(r["match"], true);
    dump("evidence-pack-replay", &r);
    assert_eq!(r["result_sha256"], pack["result_sha256"]);
    let mut rp2 = rp.clone();
    rp2["labels"] = json!(["group:secret"]);
    assert_eq!(
        reader.post("/v1/db/law/replay", &rp2).await.code(),
        "forbidden"
    );
    let r = alice.post("/v1/db/law/replay", &rp2).await;
    assert_eq!(r.code(), "forbidden");
    assert!(r.json()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("labels_sha256"));

    let any = json!(["proposed", "verified"]);
    let r = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-03-01", "uris": [S1, "/us/ny/lab/none"], "include_text": true}),
        )
        .await
        .ok(200);
    assert!(r["results"][0].is_object(), "{r}");
    assert!(r["results"][1].is_null());
    let r = reader
        .post(
            "/v1/db/law/text",
            &json!({"as_of": "2024-03-01", "lifecycle": any,
                    "spans": [{"version_id": v1, "byte_start": 0, "byte_len": 9}]}),
        )
        .await
        .ok(200);
    assert_eq!(r["spans"][0]["text"], "Employers");
    let r = reader
        .post(
            "/v1/db/law/traverse",
            &json!({"as_of": "2024-03-01", "lifecycle": any, "node": S1, "direction": "in",
                    "edge_kinds": ["special_rule_of"], "limit": 10}),
        )
        .await
        .ok(200);
    assert_eq!(r["entries"].as_array().unwrap().len(), 1, "{r}");

    let r = reader.get("/v1/db/law/changes?from_tx=0&limit=1000").await;
    let ch = r.ok(200);
    let rows = ch["changes"].as_array().unwrap();
    assert!(rows
        .iter()
        .any(|c| c["op"] == "add" && c["entity"] == "version" && c["id"] == v1));
    assert!(rows.iter().any(|c| c["op"] == "review"));
    assert_eq!(ch["next_from_tx"], ch["head_tx"]);
    assert_eq!(r.tx(), ch["head_tx"].as_u64().unwrap());
    let later = reader
        .get(&format!(
            "/v1/db/law/changes?from_tx={}",
            ch["next_from_tx"]
        ))
        .await
        .ok(200);
    assert!(later["changes"].as_array().unwrap().is_empty());
    let audit_rows = alice.get("/v1/db/law/changes?from_tx=0").await.ok(200);
    assert!(audit_rows["changes"].as_array().unwrap().len() >= rows.len());
    let page = reader
        .get("/v1/db/law/changes?from_tx=0&limit=1")
        .await
        .ok(200);
    assert!(page["next_from_tx"].as_u64().unwrap() <= ch["next_from_tx"].as_u64().unwrap());

    let pin = alice
        .post(
            "/v1/db/law/pins",
            &json!({"pin_id": "audit-2026-q4", "tx": tx1, "reason": "regulatory audit",
                    "expires_at": null}),
        )
        .await
        .ok(201);
    assert_eq!(pin["pin_id"], "audit-2026-q4");
    assert_eq!(pin["created_by"], "alice");
    let pins = alice.get("/v1/db/law/pins").await.ok(200);
    assert_eq!(pins["pins"].as_array().unwrap().len(), 1);
    let r = alice
        .post(
            "/v1/db/law/pins",
            &json!({"pin_id": "audit-2026-q4", "tx": tx1, "reason": "dup"}),
        )
        .await;
    assert_eq!(r.status, 409);
    let r = alice.get(&format!("/v1/db/law/views/{tx1}")).await;
    let view = r.ok(200);
    assert_eq!(r.tx(), tx1);
    assert!(view["tables"]["versions"].is_array(), "{view}");
    assert_eq!(
        reader.get(&format!("/v1/db/law/views/{tx1}")).await.status,
        403
    );
    let r = alice.get(&format!("/v1/db/law/manifests/{tx1}")).await;
    let m = r.ok(200);
    assert_eq!(m["tx"], tx1);
    dump("manifest", &m);
    assert_eq!(alice.get("/v1/db/law/manifests/999999").await.status, 404);

    let b2 = alice
        .post("/v1/db/law/batches", &json!({"producer": "overlay-test"}))
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ob = format!("/v1/db/law/batches/{b2}/records");
    alice
        .put_raw(
            &format!("{ob}/nodes"),
            "application/x-ndjson",
            &ndjson(&[json!({"uri": S3, "kind": "statute_section", "scope": "us/ny"})]),
        )
        .await
        .ok(200);
    let t3 = "Holiday pay accrues monthly for seasonal workers.";
    alice
        .put_raw(
            &format!("{ob}/versions"),
            "application/x-ndjson",
            &ndjson(&[version_row("v3", S3, t3)]),
        )
        .await
        .ok(200);
    alice
        .put_raw(
            &format!("{ob}/passages"),
            "application/x-ndjson",
            &ndjson(&[passage_row("v3", t3)]),
        )
        .await
        .ok(200);
    let built = alice
        .post(&format!("/v1/db/law/batches/{b2}/build"), &json!({}))
        .await
        .ok(200);
    assert_eq!(built["overlay_ready"], true, "{built}");
    assert_eq!(built["state"], "open");
    let oq = json!({"query": {"text": "holiday seasonal"}, "lifecycle": any,
                    "as_of": "2024-03-01", "overlay": b2});
    let op = reader.post("/v1/db/law/query", &oq).await.ok(200);
    assert_eq!(op["context"]["overlay"], b2.as_str());
    assert_eq!(op["replay"]["level"], "overlay");
    dump("evidence-pack-overlay", &op);
    assert_eq!(op["items"][0]["node"]["uri"], S3, "{op}");
    assert_eq!(
        alice
            .delete(&format!("/v1/db/law/batches/{b2}"))
            .await
            .status,
        204
    );
    assert_eq!(
        alice.get(&format!("/v1/db/law/batches/{b2}")).await.status,
        404
    );

    let bad = commit_batch(
        &alice,
        &[(
            "versions",
            vec![version_row("vx", "/us/ny/lab/does-not-exist", "Some text.")],
        )],
    )
    .await;
    assert_eq!(bad["state"], "rejected");
    dump("batch-status-rejected", &bad);
    assert!(bad["error"]["code"].is_string(), "{bad}");
    assert!(bad["error"]["details"].is_array());

    let r = alice
        .patch(
            "/v1/db/law/settings",
            &json!({"hidden_context": "flag",
                                              "compaction": {"fanout": 4}}),
        )
        .await
        .ok(200);
    assert_eq!(r["settings"]["hidden_context"], "flag");
    assert_eq!(r["settings"]["compaction"]["fanout"], 4);
    let head = alice.get("/v1/db/law/head").await.ok(200);
    assert_eq!(head["settings"]["hidden_context"], "flag");
    let new_pack = LEGAL.replacen("version = \"1.0.0\"", "version = \"1.0.1\"", 1);
    let r = alice
        .put_raw("/v1/db/law/pack", "application/toml", new_pack.as_bytes())
        .await
        .ok(200);
    assert_eq!(r["pack"]["version"], "1.0.1");
    let r = alice
        .send_json("PUT", "/v1/db/law/pack", &json!({"pack_toml": LEGAL}))
        .await;
    assert!(r.status == 200 || r.status == 422, "{}", r.status);

    let b3 = commit_batch(
        &alice,
        &[
            (
                "nodes",
                vec![json!({"uri": S4, "kind": "statute_section", "scope": "us/ny"})],
            ),
            (
                "versions",
                vec![version_row("v4", S4, "Rest breaks of thirty minutes.")],
            ),
        ],
    )
    .await;
    assert_eq!(b3["state"], "committed", "{b3}");
    let comp = alice
        .post("/v1/db/law/compact", &json!({"all": true}))
        .await;
    let report = comp.ok(200);
    assert_eq!(report["compacted"], true, "{report}");
    assert_eq!(comp.tx(), report["tx"].as_u64().unwrap());
    let r = alice
        .post("/v1/db/law/compact", &json!({"everything": true}))
        .await;
    assert_eq!(r.code(), "invalid_request");
    let ver = alice.post("/v1/db/law/verify", &json!({})).await.ok(200);
    assert_eq!(ver["passed"], true, "{ver}");
    assert_eq!(ver["checks"].as_array().unwrap().len(), 5);
    let ver = alice
        .post("/v1/db/law/verify", &json!({"checks": ["chain", "files"]}))
        .await
        .ok(200);
    assert_eq!(ver["checks"].as_array().unwrap().len(), 2);
    assert_eq!(
        alice
            .post("/v1/db/law/verify", &json!({"checks": ["nope"]}))
            .await
            .code(),
        "invalid_request"
    );

    let r = alice
        .post(
            "/v1/db/law/rollback",
            &json!({"batch_ids": [b3["batch_id"]], "purge": false, "reason": "extractor bug"}),
        )
        .await
        .ok(200);
    assert!(r["tx"].as_u64().unwrap() > b3["tx"].as_u64().unwrap());
    assert!(r["manifest_sha256"].is_string());
    assert_eq!(
        reader
            .post(
                "/v1/db/law/rollback",
                &json!({"batch_ids": [], "reason": "x"})
            )
            .await
            .status,
        403
    );

    let r = alice
        .post(
            "/v1/db/law/erase",
            &json!({"targets": [{"type": "version", "id": v2}], "reason": "court order",
                    "immediate": false}),
        )
        .await
        .ok(200);
    assert!(r["tx"].as_u64().is_some());
    let r = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-03-01", "uris": [S2], "lifecycle": any}),
        )
        .await
        .ok(200);
    assert!(r["results"][0].is_null(), "{r}");
    assert_eq!(
        anon.as_("writer-token")
            .post("/v1/db/law/erase", &json!({"targets": [], "reason": "x"}))
            .await
            .status,
        403
    );

    assert_eq!(
        alice.delete("/v1/db/law/pins/audit-2026-q4").await.status,
        204
    );
    assert_eq!(
        alice.delete("/v1/db/law/pins/audit-2026-q4").await.status,
        404
    );
    assert!(alice.get("/v1/db/law/pins").await.ok(200)["pins"]
        .as_array()
        .unwrap()
        .is_empty());

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn query_only_and_committer_only_roles() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().join("law").display());
    let full = start(static_config(standard_tokens())).await;
    let fc = Client::new(full.addr(), Some("alice-token"));
    create_legal(&fc, "law", Some(&url)).await;
    let st = commit_batch(
        &fc,
        &[
            (
                "nodes",
                vec![json!({"uri": S1, "kind": "statute_section", "scope": "us/ny"})],
            ),
            ("versions", vec![version_row("v1", S1, T1)]),
            ("passages", vec![passage_row("v1", T1)]),
        ],
    )
    .await;
    assert_eq!(st["state"], "committed", "{st}");

    let mut cfg = static_config(standard_tokens());
    cfg.roles = vec![Role::Query];
    cfg.databases
        .insert("law".to_owned(), normad::DatabaseConfig::new(url.clone()));
    let q = start(cfg).await;
    let qc = Client::new(q.addr(), Some("alice-token"));
    let ready = qc.get("/v1/readyz").await.ok(200);
    assert_eq!(ready["roles"], json!(["query"]));
    let head = qc.get("/v1/db/law/head").await.ok(200);
    assert_eq!(head["tx"], fc.get("/v1/db/law/head").await.ok(200)["tx"]);
    let pack = qc
        .post(
            "/v1/db/law/query",
            &json!({"query": {"text": "wages"}, "lifecycle": ["proposed"], "as_of": "2024-03-01"}),
        )
        .await
        .ok(200);
    assert_eq!(pack["items"][0]["node"]["uri"], S1);
    let writes: Vec<(&str, &str, Value)> = vec![
        ("POST", "/v1/db/law/batches", json!({"producer": "x"})),
        ("POST", "/v1/db/law/reviews", json!({"reviews": []})),
        (
            "POST",
            "/v1/db/law/rollback",
            json!({"batch_ids": [], "reason": "x"}),
        ),
        (
            "POST",
            "/v1/db/law/erase",
            json!({"targets": [], "reason": "x"}),
        ),
        (
            "POST",
            "/v1/db/law/pins",
            json!({"pin_id": "p", "tx": 1, "reason": "x"}),
        ),
        ("PATCH", "/v1/db/law/settings", json!({})),
        ("POST", "/v1/db/law/compact", json!({})),
        ("POST", "/v1/db/law/verify", json!({})),
        ("PUT", "/v1/db/law/pack", json!({"pack_toml": LEGAL})),
        (
            "POST",
            "/v1/databases",
            json!({"name": "new", "pack_toml": LEGAL}),
        ),
    ];
    for (method, path, body) in writes {
        let r = qc.send_json(method, path, &body).await;
        assert_eq!(
            (r.status, r.code().as_str()),
            (421, "not_committer"),
            "{method} {path}"
        );
    }
    assert_eq!(qc.get("/v1/db/law/pins").await.status, 421);
    assert_eq!(
        qc.get(&format!(
            "/v1/db/law/batches/{}",
            st["batch_id"].as_str().unwrap()
        ))
        .await
        .status,
        421
    );
    let r = qc
        .as_("reader-token")
        .post("/v1/db/law/batches", &json!({"producer": "x"}))
        .await;
    assert_eq!(r.status, 403);

    let mut cfg = static_config(standard_tokens());
    cfg.roles = vec![Role::Committer];
    cfg.databases
        .insert("law".to_owned(), normad::DatabaseConfig::new(url));
    full.shutdown().await;
    let w = start(cfg).await;
    let wc = Client::new(w.addr(), Some("alice-token"));
    let r = wc
        .post("/v1/db/law/query", &json!({"query": {"text": "wages"}}))
        .await;
    assert_eq!((r.status, r.code().as_str()), (503, "unavailable"));
    let b = wc
        .post("/v1/db/law/batches", &json!({"producer": "x"}))
        .await
        .ok(201);
    assert!(b["batch_id"].is_string());

    q.shutdown().await;
    w.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn data_dir_databases_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = static_config(standard_tokens());
    cfg.data_dir = Some(dir.path().to_path_buf());
    let s1 = start(cfg.clone()).await;
    let c = Client::new(s1.addr(), Some("alice-token"));
    create_legal(&c, "law", None).await;
    assert!(dir.path().join("law").join("_normadb.json").is_file());
    let st = commit_batch(
        &c,
        &[(
            "nodes",
            vec![json!({"uri": S1, "kind": "statute_section", "scope": "us/ny"})],
        )],
    )
    .await;
    assert_eq!(st["state"], "committed", "{st}");
    let tx = c.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    s1.shutdown().await;

    let s2 = start(cfg).await;
    let c = Client::new(s2.addr(), Some("alice-token"));
    assert_eq!(
        c.get("/v1/readyz").await.ok(200)["databases"],
        json!(["law"])
    );
    let head = c.get("/v1/db/law/head").await.ok(200);
    assert_eq!(head["tx"].as_u64().unwrap(), tx, "start-up commits nothing");
    assert!(!s2.state().database("law").unwrap().committer_started());
    let again = c
        .get(&format!(
            "/v1/db/law/batches/{}",
            st["batch_id"].as_str().unwrap()
        ))
        .await
        .ok(200);
    assert_eq!(again["state"], "committed");
    let st2 = commit_batch(
        &c,
        &[(
            "nodes",
            vec![json!({"uri": S2, "kind": "statute_section", "scope": "us/ny"})],
        )],
    )
    .await;
    assert_eq!(st2["state"], "committed", "{st2}");
    assert!(s2.state().database("law").unwrap().committer_started());
    let head = c.get("/v1/db/law/head").await.ok(200);
    assert_eq!(
        head["tx"].as_u64().unwrap(),
        tx + 3,
        "the first write commits the epoch manifest, id reservation, then the batch"
    );
    s2.shutdown().await;
}

fn remove_files_under(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            removed += remove_files_under(&path);
        } else {
            std::fs::remove_file(&path).unwrap();
            removed += 1;
        }
    }
    removed
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_storage_object_is_unavailable_not_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = static_config(standard_tokens());
    cfg.data_dir = Some(dir.path().to_path_buf());
    let s1 = start(cfg.clone()).await;
    let c = Client::new(s1.addr(), Some("alice-token"));
    create_legal(&c, "law", None).await;
    let st = commit_batch(
        &c,
        &[(
            "nodes",
            vec![json!({"uri": S1, "kind": "statute_section", "scope": "us/ny"})],
        )],
    )
    .await;
    assert_eq!(st["state"], "committed", "{st}");
    let lookup = json!({"as_of": "2024-03-01", "uris": [S1, "/us/ny/lab/none"]});
    let r = c.post("/v1/db/law/lookup", &lookup).await.ok(200);
    assert!(r["results"][1].is_null(), "{r}");
    let head = c.get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    s1.shutdown().await;

    let law = dir.path().join("law");
    let removed = remove_files_under(&law.join("segments")) + remove_files_under(&law.join("wal"));
    assert!(removed > 0, "the head references stored data files");

    let s2 = start(cfg).await;
    let c = Client::new(s2.addr(), Some("alice-token"));
    let r = c.post("/v1/db/law/lookup", &lookup).await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (503, "unavailable"),
        "{}",
        r.json()
    );
    assert_eq!(r.json()["error"]["rule"], "missing_object");
    assert_eq!(r.header("retry-after"), Some("1"));

    let r = c.get("/v1/db/missing/head").await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let beyond = head + 1000;
    let r = c.get(&format!("/v1/db/law/manifests/{beyond}")).await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let r = c.get(&format!("/v1/db/law/views/{beyond}")).await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let mut at = lookup.clone();
    at["tx"] = json!(beyond);
    let r = c.post("/v1/db/law/lookup", &at).await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    s2.shutdown().await;
}

/// Reads `path` with `body` plus an optional `assertion_cutoff`
/// (`Some(None)` sends an explicit `null`).
async fn read_at(c: &Client, path: &str, body: &Value, cutoff: Option<Option<&str>>) -> Value {
    let mut b = body.clone();
    if let Some(x) = cutoff {
        b["assertion_cutoff"] = x.map_or(Value::Null, |d| json!(d));
    }
    let r = c.post(path, &b).await;
    let v = r.ok(200);
    let echoed = match cutoff {
        Some(Some(d)) => json!(d),
        _ => Value::Null,
    };
    assert_eq!(v["context"]["assertion_cutoff"], echoed, "{path}: {v}");
    v
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn motivating_amendment_and_assertion_cutoff_over_http() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let a = seed_amendment(&anon).await;
    const D: &str = "2024-05-01";
    const BOUND: Option<Option<&str>> = Some(Some(D));

    for unbounded in [None, Some(None)] {
        let p = read_at(
            &reader,
            "/v1/db/law/query",
            &tquery("wages", D, None, &[TS1]),
            unbounded,
        )
        .await;
        assert_eq!(item_ids(&p), vec![a.v2]);
        let v = &p["items"][0]["version"];
        assert_eq!(v["asserted_at"], "2024-12-01");
        assert_eq!(v["effective_from"], "2024-01-01");
        assert_eq!(v["effective_to"], Value::Null);
        assert_eq!(p["omitted"]["undated_versions"], 0);
    }
    let p = read_at(
        &reader,
        "/v1/db/law/query",
        &tquery("wages", D, None, &[TS1]),
        BOUND,
    )
    .await;
    assert_eq!(item_ids(&p), vec![a.v1]);
    let v = &p["items"][0]["version"];
    assert_eq!(
        (&v["asserted_at"], &v["valid_from"], &v["valid_to"]),
        (&json!("2019-12-01"), &json!("2020-01-01"), &Value::Null)
    );
    assert_eq!(
        (&v["effective_from"], &v["effective_to"]),
        (&json!("2020-01-01"), &Value::Null)
    );
    assert_eq!(p["omitted"]["undated_versions"], 0);
    let p = read_at(
        &reader,
        "/v1/db/law/query",
        &tquery("wages", "2023-06-01", None, &[TS1]),
        None,
    )
    .await;
    assert_eq!(item_ids(&p), vec![a.v1]);
    assert_eq!(p["items"][0]["version"]["effective_to"], "2024-01-01");
    let p = read_at(
        &reader,
        "/v1/db/law/query",
        &tquery("wages", "2023-06-01", None, &[TS1]),
        BOUND,
    )
    .await;
    assert_eq!(p["items"][0]["version"]["effective_to"], Value::Null);

    let p = read_at(
        &reader,
        "/v1/db/law/query",
        &tquery("overtime", D, None, &[TS2]),
        None,
    )
    .await;
    let t = &p["items"][0]["treatment"][0];
    assert_eq!(t["edge_id"], a.e2);
    assert_eq!(t["kind"], "repeals");
    assert_eq!(
        (&t["asserted_at"], &t["valid_to"], &t["end_asserted_at"]),
        (&json!("2024-01-15"), &Value::Null, &Value::Null)
    );
    let p = read_at(
        &reader,
        "/v1/db/law/query",
        &tquery("overtime", D, None, &[TS2]),
        Some(Some("2024-01-01")),
    )
    .await;
    assert_eq!(item_ids(&p), vec![a.vs2]);
    assert_eq!(p["items"][0]["treatment"], json!([]));

    let lk = json!({"as_of": D, "uris": [TS1], "include_text": true});
    let l = read_at(&reader, "/v1/db/law/lookup", &lk, None).await;
    let vs = &l["results"][0]["versions"];
    assert_eq!(vs.as_array().unwrap().len(), 1);
    assert_eq!(vs[0]["version_id"], a.v2);
    assert_eq!(vs[0]["text"], T_AMEND);
    assert_eq!(vs[0]["effective_from"], "2024-01-01");
    assert!(vs[0].get("void").is_none() && vs[0].get("effective").is_none());
    let l = read_at(&reader, "/v1/db/law/lookup", &lk, BOUND).await;
    let vs = &l["results"][0]["versions"];
    assert_eq!(vs[0]["version_id"], a.v1);
    assert_eq!(vs[0]["text"], T_ORIG);
    assert_eq!(vs[0]["effective_to"], Value::Null);

    let mut lh = lk.clone();
    lh["history"] = json!(true);
    let l = read_at(&reader, "/v1/db/law/lookup", &lh, None).await;
    let vs = l["results"][0]["versions"].as_array().unwrap().clone();
    assert_eq!(
        vs.iter()
            .map(|v| v["version_id"].clone())
            .collect::<Vec<_>>(),
        vec![json!(a.v1), json!(a.v2)]
    );
    assert_eq!(
        vs[0]["effective"],
        json!([{"from": "2020-01-01", "to": "2024-01-01"}])
    );
    assert_eq!(
        vs[1]["effective"],
        json!([{"from": "2024-01-01", "to": null}])
    );
    for v in &vs {
        assert_eq!(v["void"], false);
        assert!(v.get("effective_from").is_none() && v.get("effective_to").is_none());
    }
    let l = read_at(&reader, "/v1/db/law/lookup", &lh, BOUND).await;
    let vs = l["results"][0]["versions"].as_array().unwrap().clone();
    assert_eq!(vs.len(), 1);
    assert_eq!(vs[0]["version_id"], a.v1);
    assert_eq!(
        vs[0]["effective"],
        json!([{"from": "2020-01-01", "to": null}])
    );

    let tb = json!({"as_of": D, "spans": [
        {"version_id": a.v2, "byte_start": 0, "byte_len": 9},
        {"version_id": a.v1, "byte_start": 0, "byte_len": 9}]});
    let t = read_at(&reader, "/v1/db/law/text", &tb, None).await;
    assert_eq!(t["spans"][0]["text"], "Employers");
    assert_eq!(t["spans"][1], Value::Null);
    assert!(t.get("omitted").is_none());
    let t = read_at(&reader, "/v1/db/law/text", &tb, BOUND).await;
    assert_eq!(t["spans"][0], Value::Null);
    assert_eq!(t["spans"][1]["text"], "Employers");

    let tr = json!({"as_of": D, "node": TS1, "direction": "in",
                    "edge_kinds": ["special_rule_of"]});
    let t = read_at(&reader, "/v1/db/law/traverse", &tr, None).await;
    assert_eq!(t["entries"], json!([]));
    assert!(t.get("omitted").is_none());
    let t = read_at(&reader, "/v1/db/law/traverse", &tr, BOUND).await;
    let e = &t["entries"][0];
    assert_eq!(e["edge_id"], a.e1);
    assert_eq!(e["far"]["uri"], TS2);
    assert_eq!(
        (
            &e["state"]["valid_from"],
            &e["state"]["valid_to"],
            &e["state"]["asserted_at"],
            &e["state"]["end_asserted_at"]
        ),
        (
            &json!("2000-01-01"),
            &json!("2024-01-01"),
            &json!("1999-12-01"),
            &json!("2024-12-01")
        )
    );

    let q_absent = tquery("wages", D, None, &[TS1]);
    let q_null = tquery("wages", D, Some(None), &[TS1]);
    let q_bound = tquery("wages", D, BOUND, &[TS1]);
    let p_absent = reader.post("/v1/db/law/query", &q_absent).await.ok(200);
    let p_null = reader.post("/v1/db/law/query", &q_null).await.ok(200);
    let p_bound = reader.post("/v1/db/law/query", &q_bound).await.ok(200);
    assert_eq!(p_absent["request_sha256"], p_null["request_sha256"]);
    assert_eq!(p_absent["result_sha256"], p_null["result_sha256"]);
    assert_ne!(p_absent["request_sha256"], p_bound["request_sha256"]);
    for (req, pack) in [
        (&q_absent, &p_null),
        (&q_null, &p_absent),
        (&q_bound, &p_bound),
    ] {
        let rp = json!({"request": req, "token": pack["replay"]["token"],
                        "expect_result_sha256": pack["result_sha256"]});
        let r = reader.post("/v1/db/law/replay", &rp).await.ok(200);
        assert_eq!(r["match"], true, "{r}");
        assert_eq!(
            r["context"]["assertion_cutoff"],
            pack["context"]["assertion_cutoff"]
        );
        assert_eq!(item_ids(&r), item_ids(pack));
    }

    let replay_body = |c: &Value| {
        let mut q = q_absent.clone();
        q["assertion_cutoff"] = c.clone();
        json!({"request": q, "token": p_absent["replay"]["token"]})
    };
    for bad in [
        json!("2024-13-01"),
        json!("2024-02-30"),
        json!("2024-5-1"),
        json!("yesterday"),
        json!(""),
        json!(20240501),
        json!(true),
        json!({"day": "2024-05-01"}),
        json!("+5881580-07-11"),
        json!("-5877641-06-23"),
        json!("+10000-01-01"),
        json!("-0001-01-01"),
    ] {
        let mut bodies = vec![
            ("query", tquery("wages", D, None, &[])),
            ("lookup", lk.clone()),
            ("lookup", lh.clone()),
            ("text", tb.clone()),
            ("traverse", tr.clone()),
            ("scan", json!({"as_of": D})),
        ];
        for (_, b) in &mut bodies {
            b["assertion_cutoff"] = bad.clone();
        }
        bodies.push(("replay", replay_body(&bad)));
        for (ep, b) in bodies {
            let r = reader.post(&format!("/v1/db/law/{ep}"), &b).await;
            assert_eq!(
                (r.status, r.code().as_str()),
                (400, "invalid_request"),
                "{ep} with assertion_cutoff {bad}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end scenario reads best as one linear script"
)]
async fn void_repeal_and_correction_notes_over_http() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;

    let st = committed(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS4)]),
            (
                "versions",
                vec![tversion(
                    "va",
                    TS4,
                    T_BREAKS,
                    "2020-01-01",
                    Some("2019-12-01"),
                )],
            ),
            ("passages", vec![tpassage("va", T_BREAKS)]),
        ],
    )
    .await;
    let va = st["assigned"]["versions"]["va"].as_u64().unwrap();
    approve_all(&anon, "law", &[("version", va)]).await;

    let mut with_text = tvoid("vx", TS4, "2024-01-01", "2023-12-01");
    with_text["text"] = json!("Repealed.");
    let bad = run_batch(&alice, "law", &[("versions", vec![with_text])]).await;
    assert_eq!(bad["state"], "rejected");
    assert_eq!(bad["error"]["code"], "invariant_violation");
    assert!(bad["error"]["details"]
        .as_array()
        .unwrap()
        .iter()
        .all(|d| d["rule"] == "K15"));

    let st = committed(
        &alice,
        "law",
        &[(
            "versions",
            vec![tvoid("vv", TS4, "2024-01-01", "2023-12-01")],
        )],
    )
    .await;
    let vv = st["assigned"]["versions"]["vv"].as_u64().unwrap();
    approve_all(&anon, "law", &[("version", vv)]).await;

    let q = |as_of: &str, c: Option<Option<&str>>| tquery("rest breaks", as_of, c, &[TS4]);
    let p = reader
        .post("/v1/db/law/query", &q("2024-05-01", None))
        .await
        .ok(200);
    assert_eq!(
        item_ids(&p),
        Vec::<u64>::new(),
        "void versions are never eligible"
    );
    let p = reader
        .post(
            "/v1/db/law/query",
            &q("2024-05-01", Some(Some("2023-06-01"))),
        )
        .await
        .ok(200);
    assert_eq!(item_ids(&p), vec![va], "the repeal was not yet published");
    let p = reader
        .post("/v1/db/law/query", &q("2023-06-01", None))
        .await
        .ok(200);
    assert_eq!(item_ids(&p), vec![va]);
    assert_eq!(p["items"][0]["version"]["effective_to"], "2024-01-01");

    let l = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-05-01", "uris": [TS4]}),
        )
        .await
        .ok(200);
    assert_eq!(l["results"], json!([null]));
    let l = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-05-01", "uris": [TS4], "history": true}),
        )
        .await
        .ok(200);
    let vs = l["results"][0]["versions"].as_array().unwrap().clone();
    assert_eq!(vs.len(), 2);
    assert_eq!(
        (&vs[0]["version_id"], &vs[0]["void"]),
        (&json!(va), &json!(false))
    );
    assert_eq!(
        vs[0]["effective"],
        json!([{"from": "2020-01-01", "to": "2024-01-01"}])
    );
    assert_eq!(
        (&vs[1]["version_id"], &vs[1]["void"]),
        (&json!(vv), &json!(true))
    );
    assert_eq!(vs[1]["asserted_at"], "2023-12-01");
    assert_eq!(
        vs[1]["effective"],
        json!([{"from": "2024-01-01", "to": null}])
    );
    let l = reader
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-05-01", "uris": [TS4], "history": true,
                    "assertion_cutoff": "2023-06-01"}),
        )
        .await
        .ok(200);
    let vs = l["results"][0]["versions"].as_array().unwrap().clone();
    assert_eq!(vs.len(), 1);
    assert_eq!(
        vs[0]["effective"],
        json!([{"from": "2020-01-01", "to": null}])
    );

    let bad = run_batch(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS3)]),
            (
                "versions",
                vec![tversion(
                    "vr",
                    TS3,
                    T_REPEAL,
                    "2024-02-01",
                    Some("2024-01-15"),
                )],
            ),
            ("passages", vec![tpassage("vr", T_REPEAL)]),
            (
                "edges",
                vec![
                    json!({"ref": "e", "kind": "repeals", "src": TS3, "dst": TS4,
                    "evidence": {"version": {"ref": "vr"}, "byte_start": 0, "byte_len": 7},
                    "source": source("https://example.org/edges"),
                    "state": {"valid_from": "2024-02-01", "tier": "machine"}}),
                ],
            ),
        ],
    )
    .await;
    assert_eq!(bad["state"], "rejected");
    assert_eq!(bad["error"]["code"], "invariant_violation");
    assert_eq!(bad["error"]["details"][0]["rule"], "K8");

    let change = |note: Option<&str>| {
        let mut v = json!({"target": {"type": "version", "id": va},
                           "set": {"valid_from": "2019-01-01"}});
        if let Some(n) = note {
            v["correction"] = json!(n);
        }
        v
    };
    for (note, status) in [
        (None, 422),
        (Some("start date mis-keyed from the gazette"), 200),
    ] {
        let id = alice
            .post("/v1/db/law/batches", &json!({"producer": "overlay"}))
            .await
            .ok(201)["batch_id"]
            .as_str()
            .unwrap()
            .to_owned();
        alice
            .put_raw(
                &format!("/v1/db/law/batches/{id}/records/state_changes"),
                "application/x-ndjson",
                &ndjson(&[change(note)]),
            )
            .await
            .ok(200);
        alice
            .post(&format!("/v1/db/law/batches/{id}/build"), &json!({}))
            .await
            .ok(200);
        let r = reader
            .post(
                "/v1/db/law/query",
                &json!({"query": {"text": "rest"}, "as_of": "2019-06-01", "overlay": id}),
            )
            .await;
        assert_eq!(r.status, status, "{}", String::from_utf8_lossy(&r.body));
        if status == 422 {
            assert_eq!(r.code(), "invariant_violation");
            assert_eq!(r.json()["error"]["details"][0]["rule"], "K13");
        } else {
            assert_eq!(item_ids(&r.json()), vec![va]);
        }
        alice
            .delete(&format!("/v1/db/law/batches/{id}"))
            .await
            .ok(204);
    }
    let bad = run_batch(&alice, "law", &[("state_changes", vec![change(None)])]).await;
    assert_eq!(bad["state"], "rejected");
    assert_eq!(bad["error"]["code"], "invariant_violation");
    assert_eq!(bad["error"]["details"][0]["rule"], "K13");
    assert_eq!(
        bad["error"]["details"][0]["target"],
        json!({"type": "version", "id": va})
    );
    let st = committed(
        &alice,
        "law",
        &[(
            "state_changes",
            vec![change(Some("start date mis-keyed from the gazette"))],
        )],
    )
    .await;
    let tx = st["tx"].as_u64().unwrap();
    let p = reader
        .post("/v1/db/law/query", &q("2019-06-01", None))
        .await
        .ok(200);
    assert_eq!(item_ids(&p), vec![va]);
    assert_eq!(p["items"][0]["version"]["valid_from"], "2019-01-01");
    let ch = alice
        .get(&format!("/v1/db/law/changes?from_tx={}", tx - 1))
        .await
        .ok(200);
    assert!(
        ch["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["op"] == "correct" && c["id"] == va),
        "{ch}"
    );

    let pack = LEGAL.replacen("supersession = false", "supersession = true", 1);
    assert_ne!(pack, LEGAL);
    let r = alice
        .put_raw("/v1/db/law/pack", "application/toml", pack.as_bytes())
        .await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (422, "pack_change_forbidden")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writers_take_turns_and_never_see_stale_base() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let writers: Vec<_> = (0..8)
        .map(|i| {
            let c = alice.clone();
            tokio::spawn(async move {
                let uri = format!("/us/ny/lab/c{i}");
                let text = format!("Clause {i} applies on every weekday.");
                commit_batch(
                    &c,
                    &[
                        (
                            "nodes",
                            vec![json!({"uri": uri, "kind": "statute_section", "scope": "us/ny"})],
                        ),
                        ("versions", vec![version_row(&format!("v{i}"), &uri, &text)]),
                    ],
                )
                .await
            })
        })
        .collect();
    let mut txs = BTreeSet::new();
    for w in writers {
        let st = w.await.unwrap();
        assert_eq!(st["state"], "committed", "{st}");
        assert!(st["error"].is_null(), "{st}");
        txs.insert(st["tx"].as_u64().unwrap());
    }
    assert_eq!(txs.len(), 8, "one commit per writer: {txs:?}");

    let head = alice.get("/v1/db/law/head").await.ok(200);
    let ch = reader
        .get("/v1/db/law/changes?from_tx=0&limit=1000")
        .await
        .ok(200);
    assert_eq!(ch["head_tx"], head["tx"], "{ch}");
    let uris: BTreeSet<&str> = ch["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["uri"].as_str())
        .collect();
    for i in 0..8 {
        assert!(uris.contains(format!("/us/ny/lab/c{i}").as_str()), "{ch}");
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_import_mode_allows_initial_rejected_only() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let rejected_row = |r: &str, node: &str, text: &str| {
        json!({
            "ref": r, "node": node, "variant": "en", "text": text,
            "source": source(&format!("https://example.org{node}")),
            "state": {"valid_from": "2000-01-01", "lifecycle": "rejected", "tier": "machine"}
        })
    };
    let normal = run_batch(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS1)]),
            ("versions", vec![rejected_row("v1", TS1, T_ORIG)]),
        ],
    )
    .await;
    assert_eq!(normal["state"], "rejected", "{normal}");
    assert_eq!(normal["error"]["code"], "invariant_violation");
    assert_eq!(normal["error"]["details"][0]["rule"], "K7");

    let r = writer
        .post(
            "/v1/db/law/batches",
            &json!({"producer": "migration", "import": true}),
        )
        .await;
    assert_eq!(r.status, 403, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.code(), "forbidden");

    let rejected_mutate = json!({
        "nodes": [tnode(TS2)],
        "versions": [{
            "ref": "v2", "node": TS2, "variant": "en", "text": T_ORIG,
            "source": source("https://example.org/s202"),
            "state": {"valid_from": "2000-01-01", "lifecycle": "rejected", "tier": "machine"}
        }]
    });
    let r = alice.post("/v1/db/law/mutate", &rejected_mutate).await;
    assert_eq!(r.status, 422, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.code(), "invariant_violation");
    assert_eq!(r.json()["error"]["details"][0]["rule"], "K7");

    let id = alice
        .post(
            "/v1/db/law/batches",
            &json!({"producer": "migration", "import": true}),
        )
        .await
        .ok(201)["batch_id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (table, rows) in [
        ("nodes", vec![tnode(TS1)]),
        ("versions", vec![rejected_row("v1", TS1, T_ORIG)]),
        ("passages", vec![tpassage("v1", T_ORIG)]),
    ] {
        alice
            .put_raw(
                &format!("/v1/db/law/batches/{id}/records/{table}"),
                "application/x-ndjson",
                &ndjson(&rows),
            )
            .await
            .ok(200);
    }
    alice
        .post(&format!("/v1/db/law/batches/{id}/commit"), &json!({}))
        .await
        .ok(202);
    let st = alice.wait_batch("law", &id).await;
    assert_eq!(st["state"], "committed", "{st}");
    assert_eq!(st["error"], Value::Null);
    let v1 = st["assigned"]["versions"]["v1"].as_u64().unwrap();
    let l = alice
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-06-01", "uris": [TS1], "lifecycle": ["rejected"]}),
        )
        .await
        .ok(200);
    assert_eq!(l["results"][0]["versions"][0]["version_id"], v1, "{l}");
    assert_eq!(l["results"][0]["versions"][0]["lifecycle"], "rejected");
    assert_eq!(
        l["results"][0]["versions"][0]["source"]["producer"],
        "http-test"
    );
    let r = alice
        .post(
            "/v1/db/law/mutate",
            &json!({"state_changes": [{
                "target": {"type": "version", "id": v1},
                "set": {"lifecycle": "verified"}
            }]}),
        )
        .await;
    assert_eq!(r.status, 422, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(r.code(), "invariant_violation");
    assert_eq!(r.json()["error"]["details"][0]["rule"], "K7");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn variant_scoped_review_rule_over_http() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let pack = format!(
        "{LEGAL}\n[[review_rule]]\nentity = \"version\"\nkinds = [\"statute_section\"]\nvariants = [\"ar\"]\ntier = \"reviewed\"\nmin_approvals = 1\n"
    );
    alice
        .post("/v1/databases", &json!({"name": "law", "pack_toml": pack}))
        .await
        .ok(201);
    let st = committed(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS1)]),
            (
                "versions",
                vec![
                    json!({
                        "ref": "en", "node": TS1, "variant": "en", "text": T_ORIG,
                        "source": source("https://example.org/ts1-en"),
                        "state": {"valid_from": "2000-01-01", "tier": "machine"}
                    }),
                    json!({
                        "ref": "ar", "node": TS1, "variant": "ar", "text": T_ORIG,
                        "source": source("https://example.org/ts1-ar"),
                        "state": {"valid_from": "2000-01-01", "tier": "machine"}
                    }),
                ],
            ),
        ],
    )
    .await;
    let en = st["assigned"]["versions"]["en"].as_u64().unwrap();
    let ar = st["assigned"]["versions"]["ar"].as_u64().unwrap();
    let r = alice
        .post(
            "/v1/db/law/reviews",
            &json!({
                "reviews": [
                    {"target": {"type": "version", "id": en}, "verdict": "approve", "tier": "reviewed"},
                    {"target": {"type": "version", "id": ar}, "verdict": "approve", "tier": "reviewed"}
                ],
                "apply": true
            }),
        )
        .await
        .ok(200);
    assert_eq!(r["targets"][0]["verified"], false, "{r}");
    assert_eq!(r["targets"][0]["remaining_approvals"], 2, "{r}");
    assert_eq!(r["targets"][1]["verified"], true, "{r}");
    assert_eq!(r["targets"][1]["remaining_approvals"], 0, "{r}");
    server.shutdown().await;
}
