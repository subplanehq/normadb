//! End-to-end tests of the interactive editorial API (spec 08 §6.3–§6.6):
//! synchronous mutations through the write-ahead log, optimistic
//! concurrency, idempotency, the upgraded reviews and erase endpoints and
//! WIP drafts.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::Schemas;
use common::*;
use normadb_types::{Permission, VersionId};
use serde_json::{json, Value};

const ANY: [&str; 2] = ["proposed", "verified"];
const EVERY: [&str; 4] = ["proposed", "verified", "rejected", "retracted"];
const GUIDE: &str = "/us/ny/dol/guidance-7";

fn vector(seed: f32) -> Vec<f32> {
    let raw: Vec<f32> = (0..1024u16)
        .map(|i| (f32::from(i) * 0.37 + seed).sin())
        .collect();
    let norm = raw.iter().map(|x| x * x).sum::<f32>().sqrt();
    raw.iter().map(|x| x / norm).collect()
}

fn version(r: &str, node: &str, text: &str, from: &str, asserted: &str) -> Value {
    json!({"ref": r, "node": node, "variant": "en", "text": text,
           "source": source(&format!("https://example.org{node}")),
           "state": {"valid_from": from, "asserted_at": asserted, "tier": "machine"}})
}

fn guidance_node(uri: &str) -> Value {
    json!({"uri": uri, "kind": "guidance", "scope": "us/ny"})
}

fn tokens() -> Vec<normad::StaticTokenEntry> {
    let mut t = standard_tokens();
    t.push(token(
        "editor-token",
        "editor",
        &["group:editors"],
        &["law"],
        &[Permission::Read, Permission::Write],
    ));
    t.push(token(
        "intruder-token",
        "intruder",
        &[],
        &["law"],
        &[Permission::Read, Permission::Write],
    ));
    t
}

async fn head_tx(c: &Client) -> u64 {
    c.as_("alice-token").get("/v1/db/law/head").await.ok(200)["tx"]
        .as_u64()
        .unwrap()
}

async fn lookup(c: &Client, uri: &str, lifecycle: &[&str]) -> Value {
    c.as_("alice-token")
        .post(
            "/v1/db/law/lookup",
            &json!({"as_of": "2024-06-01", "uris": [uri], "lifecycle": lifecycle}),
        )
        .await
        .ok(200)["results"][0]
        .clone()
}

async fn changes_at(c: &Client, tx: u64) -> Vec<Value> {
    let r = c
        .as_("alice-token")
        .get(&format!("/v1/db/law/changes?from_tx={}&limit=1000", tx - 1))
        .await
        .ok(200);
    r["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["tx"] == tx)
        .cloned()
        .collect()
}

#[track_caller]
fn hash_of(out: &Value, id: u64) -> String {
    let h = out["state_hashes"]["versions"][id.to_string()].as_str();
    assert!(h.is_some(), "no state hash for {id}: {out}");
    let h = h.unwrap().to_owned();
    assert_eq!(h.len(), 64, "{out}");
    h
}

#[track_caller]
fn check_outcome(r: &Resp) -> Value {
    let out = r.ok(200);
    assert_eq!(r.tx(), out["tx"].as_u64().unwrap(), "{out}");
    for k in [
        "manifest_sha256",
        "batch_id",
        "idempotent_replay",
        "assigned",
        "state_hashes",
        "triggered",
    ] {
        assert!(out.get(k).is_some(), "missing {k}: {out}");
    }
    Schemas::load().check_ptr("mutate-request", "/$defs/outcome", &out);
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn synchronous_mutations_are_visible_at_once() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let before = head_tx(&anon).await;

    let v = vector(1.0);
    let body = json!({
        "nodes": [tnode(TS1)],
        "versions": [{
            "ref": "v1", "node": TS1, "variant": "en", "text": T_ORIG,
            "source": source("https://example.org/s201"),
            "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"},
            "passages": [{"vectors": {"default": v}}]
        }]
    });
    Schemas::load().check("mutate-request", &body);
    let r = writer.post("/v1/db/law/mutate", &body).await;
    let out = check_outcome(&r);
    let tx = out["tx"].as_u64().unwrap();
    assert!(tx > before);
    assert_eq!(out["idempotent_replay"], false);
    let v1 = out["assigned"]["versions"]["v1"].as_u64().unwrap();
    let h1 = hash_of(&out, v1);
    assert_eq!(head_tx(&anon).await, tx);

    let q = json!({"query": {"text": "wages employers"}, "as_of": "2024-03-01",
                   "lifecycle": ANY});
    let pack = reader.post("/v1/db/law/query", &q).await.ok(200);
    assert_eq!(item_ids(&pack), vec![v1], "{pack}");
    let qv = json!({"query": {"vectors": {"default": v}}, "as_of": "2024-03-01",
                    "lifecycle": ANY});
    let pack = reader.post("/v1/db/law/query", &qv).await.ok(200);
    assert_eq!(item_ids(&pack)[0], v1, "{pack}");

    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["version_id"], v1, "{l}");
    assert_eq!(l["versions"][0]["state_hash"], h1.as_str(), "{l}");
    let scan = reader
        .post(
            "/v1/db/law/scan",
            &json!({"as_of": "2024-03-01", "lifecycle": ANY, "count": true}),
        )
        .await
        .ok(200);
    assert_eq!(scan["total_count"], 1, "{scan}");
    assert_eq!(scan["rows"][0]["version"]["version_id"], v1, "{scan}");
    let rows = changes_at(&anon, tx).await;
    assert!(
        rows.iter()
            .any(|row| row["op"] == "add" && row["entity"] == "version" && row["id"] == v1),
        "{rows:?}"
    );

    let r = writer
        .post(
            "/v1/db/law/versions",
            &json!({"node": tnode(TS2), "variant": "en", "text": T_OVERTIME,
                    "source": source("https://example.org/s202"),
                    "state": {"valid_from": "2021-01-01", "tier": "machine"},
                    "passages": [{}]}),
        )
        .await;
    let out = check_outcome(&r);
    let v2 = out["version_id"].as_u64().unwrap();
    assert_eq!(out["assigned"]["versions"]["version"], v2);
    let l = lookup(&anon, TS2, &ANY).await;
    assert_eq!(l["versions"][0]["version_id"], v2, "{l}");
    let pack = reader
        .post(
            "/v1/db/law/query",
            &json!({"query": {"text": "overtime"}, "as_of": "2024-03-01", "lifecycle": ANY}),
        )
        .await
        .ok(200);
    assert_eq!(item_ids(&pack), vec![v2], "{pack}");

    let r = writer
        .post(
            "/v1/db/law/versions",
            &json!({"node_uri": TS2, "node": tnode(TS2), "variant": "fr", "text": "x",
                    "source": source("https://example.org/s202"),
                    "state": {"valid_from": "2021-01-01", "tier": "machine"}}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request");

    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"versions": [{
                "node": TS1, "variant": "es", "text": "Los empleadores pagan.",
                "source": source("https://example.org/s201"),
                "state": {"valid_from": "2020-01-01", "lifecycle": "verified", "tier": "machine"}}]}),
        )
        .await;
    assert_eq!(r.code(), "forbidden");
}

#[tokio::test(flavor = "multi_thread")]
async fn state_patches_preconditions_corrections_and_retraction() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let out = check_outcome(
        &writer
            .post(
                "/v1/db/law/mutate",
                &json!({"nodes": [tnode(TS1)],
                        "versions": [version("v1", TS1, T_ORIG, "2020-01-01", "2019-12-01")],
                        "passages": [tpassage("v1", T_ORIG)]}),
            )
            .await,
    );
    let v1 = out["assigned"]["versions"]["v1"].as_u64().unwrap();
    let created_tx = out["tx"].as_u64().unwrap();
    let h0 = hash_of(&out, v1);
    let path = format!("/v1/db/law/versions/{v1}/state");
    let set = json!({"valid_from": "2019-06-01"});

    let r = writer.patch(&path, &json!({"set": set})).await;
    assert_eq!(r.code(), "invariant_violation", "{}", r.json());
    assert_eq!(r.json()["error"]["details"][0]["rule"], "K13");

    let note = "start date mis-keyed from the gazette";
    for stale in [
        json!({"set": set, "correction": note, "expect_tx": created_tx - 1}),
        json!({"set": set, "correction": note, "expect_state_hash": "0".repeat(64)}),
        json!({"set": set, "correction": note, "expected_head_tx": created_tx - 1}),
    ] {
        let r = writer.patch(&path, &stale).await;
        assert_eq!(r.status, 409, "{stale}: {}", r.json());
        assert_eq!(r.code(), "conflict");
    }
    assert_eq!(head_tx(&anon).await, created_tx);

    let body = json!({"set": set, "correction": note, "expect_tx": created_tx,
                      "expect_state_hash": h0, "expected_head_tx": created_tx});
    Schemas::load().check_ptr("mutate-request", "/$defs/state_patch", &body);
    let out = check_outcome(&writer.patch(&path, &body).await);
    let tx = out["tx"].as_u64().unwrap();
    let h1 = hash_of(&out, v1);
    assert_ne!(h0, h1);
    let rows = changes_at(&anon, tx).await;
    assert!(
        rows.iter()
            .any(|row| row["op"] == "correct" && row["id"] == v1),
        "{rows:?}"
    );
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["valid_from"], "2019-06-01", "{l}");
    assert_eq!(l["versions"][0]["state_hash"], h1.as_str(), "{l}");

    let r = writer
        .patch(
            &path,
            &json!({"set": {"flags_set": ["translation"]}, "expect_state_hash": h0}),
        )
        .await;
    assert_eq!(r.status, 409);

    approve_all(&anon, "law", &[("version", v1)]).await;
    let retract = format!("/v1/db/law/versions/{v1}/retract");
    let why = "withdrawn by the publisher";
    let body = json!({"note": why});
    Schemas::load().check_ptr("mutate-request", "/$defs/retract", &body);
    let out = check_outcome(&writer.post(&retract, &body).await);
    let tx = out["tx"].as_u64().unwrap();
    let rows = changes_at(&anon, tx).await;
    assert!(
        rows.iter()
            .any(|row| row["op"] == "state" && row["id"] == v1),
        "{rows:?}"
    );
    assert!(rows.iter().all(|row| row["op"] != "correct"), "{rows:?}");
    let l = lookup(&anon, TS1, &["retracted"]).await;
    assert_eq!(l["versions"][0]["lifecycle"], "retracted", "{l}");
    let db = server.state().database("law").unwrap();
    let state = db.head_state().await.unwrap();
    let row = state
        .snapshot()
        .version_state(VersionId::new(v1).unwrap())
        .unwrap();
    assert_eq!(row.state_note.as_deref(), Some(why));
    assert!(row.correction.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn idempotency_keys_replay_the_original_commit() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let body = json!({"nodes": [tnode(TS1)],
                      "versions": [version("v1", TS1, T_ORIG, "2020-01-01", "2019-12-01")]});
    let key = [("Idempotency-Key", "edit 42/a")];
    let first = check_outcome(
        &writer
            .send_with("POST", "/v1/db/law/mutate", &body, &key)
            .await,
    );
    assert_eq!(first["idempotent_replay"], false);
    let head = head_tx(&anon).await;
    let again = writer
        .send_with("POST", "/v1/db/law/mutate", &body, &key)
        .await;
    let again = check_outcome(&again);
    assert_eq!(again["idempotent_replay"], true, "{again}");
    assert_eq!(again["tx"], first["tx"]);
    assert_eq!(again["batch_id"], first["batch_id"]);
    assert_eq!(head_tx(&anon).await, head);

    let mut with_body = body.clone();
    with_body["idempotency_key"] = json!("edit 42/a");
    let r = writer
        .send_with("POST", "/v1/db/law/mutate", &with_body, &key)
        .await;
    assert_eq!(r.ok(200)["idempotent_replay"], true);
    let r = writer.post("/v1/db/law/mutate", &with_body).await;
    assert_eq!(r.ok(200)["tx"], first["tx"]);
    with_body["idempotency_key"] = json!("edit 42/b");
    let r = writer
        .send_with("POST", "/v1/db/law/mutate", &with_body, &key)
        .await;
    assert_eq!(r.status, 400);
    assert_eq!(r.code(), "invalid_request");

    for bad in ["".to_owned(), "x".repeat(129), "tab\there".to_owned()] {
        let mut b = body.clone();
        b["idempotency_key"] = json!(bad);
        let r = writer.post("/v1/db/law/mutate", &b).await;
        assert_eq!(r.status, 400, "{bad:?}");
    }

    let ulid = "01JEDZTXRZAZKEY0000000000A";
    let mut b = json!({"versions": [version("v2", TS1, T_AMEND, "2024-01-01", "2023-12-01")]});
    b["idempotency_key"] = json!(ulid);
    let out = check_outcome(&writer.post("/v1/db/law/mutate", &b).await);
    assert_eq!(out["batch_id"], ulid);
    let r = anon.as_("editor-token").post("/v1/db/law/mutate", &b).await;
    assert_eq!(r.status, 409, "{}", r.json());
    assert_eq!(r.json()["error"]["details"][0]["rule"], "idempotency_key");

    let changed = json!({"nodes": [tnode(TS1)],
                         "versions": [version("v1", TS1, T_AMEND, "2020-01-01", "2019-12-01")]});
    let before = head_tx(&anon).await;
    let r = writer
        .send_with("POST", "/v1/db/law/mutate", &changed, &key)
        .await;
    assert_eq!(r.status, 409, "{}", r.json());
    assert_eq!(r.code(), "conflict");
    assert_eq!(r.json()["error"]["details"][0]["rule"], "idempotency_key");
    assert_eq!(head_tx(&anon).await, before);

    let other = anon.as_("editor-token");
    let out = check_outcome(
        &other
            .send_with(
                "POST",
                "/v1/db/law/mutate",
                &json!({"versions": [version("v3", TS1, T_BREAKS, "2025-01-01", "2024-12-01")]}),
                &key,
            )
            .await,
    );
    assert_eq!(
        out["idempotent_replay"], false,
        "keys are scoped per principal"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn upgraded_reviews_and_erase() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    let bob = anon.as_("bob-token");
    let carol = anon.as_("carol-token");
    create_legal(&anon, "law", None).await;
    let out = check_outcome(
        &writer
            .post(
                "/v1/db/law/mutate",
                &json!({"nodes": [tnode(TS1), tnode(TS2), tnode(TS3), guidance_node(GUIDE)],
                "versions": [
                    version("a", TS1, T_ORIG, "2020-01-01", "2019-12-01"),
                    version("b", TS2, T_OVERTIME, "2020-01-01", "2019-12-01"),
                    version("c", TS3, T_BREAKS, "2020-01-01", "2019-12-01"),
                    version("g", GUIDE, "Pay weekly where possible.", "2020-01-01", "2019-12-01")
                ]}),
            )
            .await,
    );
    let id = |r: &str| out["assigned"]["versions"][r].as_u64().unwrap();
    let (va, vb, vc, vg) = (id("a"), id("b"), id("c"), id("g"));
    let ha = hash_of(&out, va);

    let approve = |target: u64, extra: Value| {
        let mut item = json!({"target": {"type": "version", "id": target}, "verdict": "approve"});
        if let (Value::Object(i), Value::Object(e)) = (&mut item, extra) {
            i.extend(e);
        }
        json!({"reviews": [item], "apply": true})
    };
    let key = [("Idempotency-Key", "review-a-bob")];
    let first = bob
        .send_with(
            "POST",
            "/v1/db/law/reviews",
            &approve(va, json!({"expect_state_hash": ha})),
            &key,
        )
        .await
        .ok(200);
    assert_eq!(first["idempotent_replay"], false, "{first}");
    assert_eq!(first["targets"][0]["verified"], false, "{first}");
    assert_eq!(first["targets"][0]["remaining_approvals"], 1, "{first}");
    assert_eq!(first["review_ids"].as_array().unwrap().len(), 1, "{first}");
    let replay = bob
        .send_with(
            "POST",
            "/v1/db/law/reviews",
            &approve(va, json!({"expect_state_hash": ha})),
            &key,
        )
        .await
        .ok(200);
    assert_eq!(replay["idempotent_replay"], true, "{replay}");
    assert_eq!(replay["tx"], first["tx"]);

    let r = carol
        .post("/v1/db/law/reviews", &approve(va, json!({"expect_tx": 1})))
        .await;
    assert_eq!(r.status, 409, "{}", r.json());
    let r = carol
        .post(
            "/v1/db/law/reviews",
            &approve(va, json!({"expect_state_hash": "f".repeat(64)})),
        )
        .await;
    assert_eq!(r.status, 409, "{}", r.json());
    let done = carol
        .post(
            "/v1/db/law/reviews",
            &approve(va, json!({"expect_state_hash": ha})),
        )
        .await
        .ok(200);
    assert_eq!(done["targets"][0]["verified"], true, "{done}");
    assert_eq!(done["targets"][0]["remaining_approvals"], 0, "{done}");
    assert_ne!(hash_of(&done, va), ha);
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["lifecycle"], "verified", "{l}");

    let plain = bob
        .post("/v1/db/law/reviews", &approve(vg, json!({})))
        .await
        .ok(200);
    assert_eq!(plain["targets"][0]["verified"], true, "{plain}");
    assert_eq!(plain["idempotent_replay"], false);

    let reject = json!({"reviews": [{"target": {"type": "version", "id": vb},
                                     "verdict": "reject", "note": "wrong section"}],
                        "apply": true});
    let rej = bob.post("/v1/db/law/reviews", &reject).await.ok(200);
    assert_eq!(rej["targets"][0]["verified"], false, "{rej}");
    assert_eq!(rej["targets"][0]["blocked_by_reject"], true, "{rej}");
    assert_eq!(
        rej["rejected"],
        json!([{"type": "version", "id": vb}]),
        "{rej}"
    );
    let l = lookup(&anon, TS2, &EVERY).await;
    assert_eq!(l["versions"][0]["lifecycle"], "rejected", "{l}");

    let erase = json!({"targets": [{"type": "version", "id": vc}], "reason": "court order"});
    let key = [("Idempotency-Key", "erase-c")];
    let r = alice
        .send_with("POST", "/v1/db/law/erase", &erase, &key)
        .await;
    let e1 = r.ok(200);
    assert_eq!(r.tx(), e1["tx"].as_u64().unwrap());
    assert_eq!(e1["idempotent_replay"], false, "{e1}");
    let e2 = alice
        .send_with("POST", "/v1/db/law/erase", &erase, &key)
        .await
        .ok(200);
    assert_eq!(e2["idempotent_replay"], true, "{e2}");
    assert_eq!(e2["tx"], e1["tx"]);
    let l = lookup(&anon, TS3, &EVERY).await;
    assert!(
        l.is_null() || l["versions"].as_array().is_some_and(Vec::is_empty),
        "{l}"
    );

    let node = json!({"targets": [{"type": "node", "id": out["assigned"]["nodes"][TS2]}],
                      "reason": "erasure request", "idempotency_key": "erase-node-s202"});
    let e3 = alice.post("/v1/db/law/erase", &node).await.ok(200);
    assert_eq!(e3["idempotent_replay"], false, "{e3}");
    let l = lookup(&anon, TS2, &EVERY).await;
    assert!(
        l.is_null() || l["versions"].as_array().is_some_and(Vec::is_empty),
        "{l}"
    );

    let plain = alice
        .post(
            "/v1/db/law/erase",
            &json!({"targets": [{"type": "version", "id": vg}], "reason": "duplicate"}),
        )
        .await
        .ok(200);
    assert_eq!(plain["idempotent_replay"], false, "{plain}");
    assert!(plain["batch_id"].is_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn every_erase_route_erases_the_mentions_inside_an_erased_version() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let alice = anon.as_("alice-token");
    create_legal(&anon, "law", None).await;
    let texts = ["Pay wage one.", "Pay wage two.", "Pay wage three."];
    let uris = [TS1, TS2, TS3];
    let mention = |r: &str| {
        json!({"ref": format!("m{r}"), "version": {"ref": r}, "byte_start": 4, "byte_len": 4,
               "surface": "wage", "expected_kind": "defined_term",
               "source": source("https://example.org/m"),
               "resolution": {"node": "/terms/wage", "confidence": 8000,
                              "lifecycle": "proposed"}})
    };
    let refs = ["a", "b", "c"];
    let mut nodes: Vec<Value> = uris.iter().map(|u| tnode(u)).collect();
    nodes.push(json!({"uri": "/terms/wage", "kind": "defined_term", "scope": "us/ny"}));
    let versions: Vec<Value> = refs
        .iter()
        .zip(uris.iter().zip(texts))
        .map(|(r, (u, t))| version(r, u, t, "2020-01-01", "2019-12-01"))
        .collect();
    let mentions: Vec<Value> = refs.iter().map(|r| mention(r)).collect();
    let out = check_outcome(
        &writer
            .post(
                "/v1/db/law/mutate",
                &json!({"nodes": nodes, "versions": versions, "mentions": mentions}),
            )
            .await,
    );
    let ids = refs.map(|r| out["assigned"]["versions"][r].as_u64().unwrap());
    let readable = || async {
        let page = json!({"target": "mentions", "as_of": "2024-06-01", "tx": out["tx"],
                          "lifecycle": ["proposed"]});
        let r = alice.post("/v1/db/law/scan", &page).await.ok(200);
        let rows = r["mentions"].as_array().unwrap();
        rows.iter()
            .filter(|m| m["mention"]["surface"] == "wage")
            .count()
    };
    assert_eq!(readable().await, 3);

    let target = |id: u64| json!([{"type": "version", "id": id}]);
    let plain = json!({"targets": target(ids[0]), "reason": "court order"});
    let r = alice.post("/v1/db/law/erase", &plain).await;
    let e = r.ok(200);
    assert_eq!(r.tx(), e["tx"].as_u64().unwrap());
    assert_eq!(e["idempotent_replay"], false, "{e}");
    assert!(e["batch_id"].is_string() && e["manifest_sha256"].is_string());
    assert_eq!(e.as_object().unwrap().len(), 4, "{e}");
    assert_eq!(readable().await, 2, "without a key");

    let keyed = json!({"targets": target(ids[1]), "reason": "court order",
                       "idempotency_key": "erase-b"});
    alice.post("/v1/db/law/erase", &keyed).await.ok(200);
    assert_eq!(readable().await, 1, "with a key");

    let batch = json!({"erasures": [{"target": {"type": "version", "id": ids[2]},
                                     "reason": "court order"}]});
    alice.post("/v1/db/law/mutate", &batch).await.ok(200);
    assert_eq!(readable().await, 0, "in a batch");

    let r = alice.post("/v1/db/law/erase", &plain).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
    let unknown = json!({"targets": target(9_999), "reason": "court order"});
    let r = alice.post("/v1/db/law/erase", &unknown).await;
    assert_eq!((r.status, r.code().as_str()), (404, "not_found"));
    let none = json!({"targets": [], "reason": "court order"});
    let r = alice.post("/v1/db/law/erase", &none).await;
    assert_eq!((r.status, r.code().as_str()), (400, "invalid_request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn draft_lifecycle_from_autosave_to_verified() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let intruder = anon.as_("intruder-token");
    let editor = anon.as_("editor-token");
    let alice = anon.as_("alice-token");
    create_legal(&anon, "law", None).await;
    let start_tx = head_tx(&anon).await;

    let payload = |text: &str| {
        json!({"nodes": [tnode(TS1)],
               "versions": [{"ref": "v1", "node": TS1, "variant": "en", "text": text,
                             "source": source("https://example.org/s201"),
                             "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01",
                                       "tier": "machine"},
                             "passages": [{}]}]})
    };
    let create = json!({"payload": payload("Employers shall")});
    let sc = Schemas::load();
    sc.check_ptr("draft", "/$defs/create", &create);
    let d = writer.post("/v1/db/law/drafts", &create).await.ok(201);
    sc.check_ptr("draft", "/$defs/summary", &d);
    assert_eq!(d["draft_rev"], 1);
    assert_eq!(d["owner_principal"], "writer");
    let id = d["draft_id"].as_str().unwrap().to_owned();
    let path = format!("/v1/db/law/drafts/{id}");

    for rev in 1..=10u64 {
        let text = if rev == 10 {
            "Employers shall pay wages monthly.".to_owned()
        } else {
            format!("Employers shall (draft {rev})")
        };
        let save = json!({"expect_rev": rev, "payload": payload(&text)});
        sc.check_ptr("draft", "/$defs/save", &save);
        let s = writer.send_json("PUT", &path, &save).await.ok(200);
        assert_eq!(s["draft_rev"], rev + 1, "{s}");
    }
    assert_eq!(head_tx(&anon).await, start_tx, "autosaves never commit");
    let r = writer
        .send_json(
            "PUT",
            &path,
            &json!({"expect_rev": 3, "payload": payload("stale")}),
        )
        .await;
    assert_eq!(r.status, 409);
    assert_eq!(r.code(), "conflict");

    let got = writer.get(&path).await.ok(200);
    sc.check("draft", &got);
    assert_eq!(got["draft_rev"], 11);
    assert_eq!(
        got["payload"]["versions"][0]["text"],
        "Employers shall pay wages monthly."
    );
    assert_eq!(alice.get(&path).await.ok(200)["draft_id"], id.as_str());
    let hidden = intruder.get(&path).await;
    assert_eq!(hidden.status, 404);
    assert_eq!(hidden.code(), "not_found");
    for r in [
        intruder
            .send_json(
                "PUT",
                &path,
                &json!({"expect_rev": 11, "payload": payload("x")}),
            )
            .await,
        intruder.delete(&path).await,
        intruder.post(&format!("{path}/preview"), &json!({})).await,
        intruder.post(&format!("{path}/submit"), &json!({})).await,
    ] {
        assert_eq!(r.status, 404);
    }
    let listed = intruder.get("/v1/db/law/drafts").await.ok(200);
    assert_eq!(listed["drafts"], json!([]));
    let listed = writer.get("/v1/db/law/drafts").await.ok(200);
    assert_eq!(listed["drafts"].as_array().unwrap().len(), 1, "{listed}");

    let shared = writer
        .post(
            "/v1/db/law/drafts",
            &json!({"acl": {"allow": ["group:editors"]}, "payload": payload("Shared text.")}),
        )
        .await
        .ok(201);
    let shared_path = format!("/v1/db/law/drafts/{}", shared["draft_id"].as_str().unwrap());
    editor.get(&shared_path).await.ok(200);
    assert_eq!(intruder.get(&shared_path).await.status, 404);
    writer.delete(&shared_path).await.ok(200);

    let named = |draft_id: &str| json!({"draft_id": draft_id, "payload": payload("Probe.")});
    let taken = intruder.post("/v1/db/law/drafts", &named(&id)).await;
    let free = intruder
        .post("/v1/db/law/drafts", &named("no-such-draft"))
        .await;
    assert_eq!(taken.status, free.status);
    assert_eq!(taken.code(), free.code());
    assert_eq!(taken.code(), "invalid_request");
    let listed = writer.get("/v1/db/law/drafts").await.ok(200);
    assert_eq!(listed["drafts"].as_array().unwrap().len(), 1, "{listed}");

    let p = writer
        .post(&format!("{path}/preview"), &json!({}))
        .await
        .ok(200);
    assert_eq!(p["valid"], true, "{p}");
    assert_eq!(p["violations"], json!([]), "{p}");
    let pq = writer
        .post(
            &format!("{path}/preview"),
            &json!({"query": {"query": {"text": "wages monthly"}, "as_of": "2024-03-01",
                              "lifecycle": ANY}}),
        )
        .await
        .ok(200);
    assert_eq!(pq["items"].as_array().unwrap().len(), 1, "{pq}");
    assert_eq!(pq["items"][0]["node"]["uri"], TS1, "{pq}");
    let after = head_tx(&anon).await;
    for tx in start_tx + 1..=after {
        let m = alice
            .get(&format!("/v1/db/law/manifests/{tx}"))
            .await
            .ok(200);
        assert_eq!(m["kind"], "reserve", "previews write no content: {m}");
        assert!(changes_at(&anon, tx).await.is_empty());
    }
    let none = anon
        .as_("reader-token")
        .post(
            "/v1/db/law/query",
            &json!({"query": {"text": "wages monthly"}, "as_of": "2024-03-01", "lifecycle": ANY}),
        )
        .await
        .ok(200);
    assert!(item_ids(&none).is_empty(), "{none}");

    let r = writer.post(&format!("{path}/submit"), &json!({})).await;
    let out = check_outcome(&r);
    assert_eq!(out["draft_deleted"], true, "{out}");
    let v1 = out["assigned"]["versions"]["v1"].as_u64().unwrap();
    assert_eq!(writer.get(&path).await.status, 404);
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["version_id"], v1, "{l}");
    assert_eq!(l["versions"][0]["lifecycle"], "proposed", "{l}");
    approve_all(&anon, "law", &[("version", v1)]).await;
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["lifecycle"], "verified", "{l}");
    let gone = writer.get("/v1/db/law/drafts").await.ok(200);
    assert_eq!(gone["drafts"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn interactive_limits_point_to_batches() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let start_tx = head_tx(&anon).await;

    let nodes: Vec<Value> = (0..1001)
        .map(|i| tnode(&format!("/us/ny/lab/bulk{i}")))
        .collect();
    let r = writer
        .post("/v1/db/law/mutate", &json!({"nodes": nodes}))
        .await;
    assert_eq!(r.status, 400);
    assert_eq!(r.code(), "invalid_request");
    assert!(
        r.json()["error"]["message"]
            .as_str()
            .unwrap()
            .contains("/batches"),
        "{}",
        r.json()
    );

    let big = "w".repeat(4 * 1024 * 1024 + 1);
    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"versions": [version("v", TS1, &big, "2020-01-01", "2019-12-01")]}),
        )
        .await;
    assert_eq!(r.status, 400, "{}", r.json());
    assert!(r.json()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("/batches"));

    let r = writer
        .post(
            "/v1/db/law/drafts",
            &json!({"payload": {"nodes": (0..1001).map(|i| tnode(&format!("/b{i}"))).collect::<Vec<_>>()}}),
        )
        .await;
    assert_eq!(r.status, 400);

    let r = writer.post("/v1/db/law/mutate", &json!({})).await;
    assert_eq!(r.code(), "invalid_request");
    let r = writer
        .post("/v1/db/law/mutate", &json!({"nodes": [], "colour": "red"}))
        .await;
    assert_eq!(r.code(), "invalid_request");
    assert_eq!(head_tx(&anon).await, start_tx);
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_commits_are_measured_and_flushed_before_a_pack_change() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let out = check_outcome(
        &writer
            .post(
                "/v1/db/law/mutate",
                &json!({"nodes": [tnode(TS1)],
                        "versions": [version("v1", TS1, T_ORIG, "2020-01-01", "2019-12-01")],
                        "passages": [tpassage("v1", T_ORIG)]}),
            )
            .await,
    );
    let v1 = out["assigned"]["versions"]["v1"].as_u64().unwrap();
    let tx = out["tx"].as_u64().unwrap();
    let db = server.state().database("law").unwrap();
    assert!(db.wal_dirty());
    let metrics = String::from_utf8(anon.get("/metrics").await.body).unwrap();
    assert!(
        metrics.contains("normad_wal_commit_duration_seconds_count{db=\"law\"} 1"),
        "{metrics}"
    );
    assert!(metrics.contains("# TYPE normad_wal_group_size histogram"));
    assert!(
        metrics.contains("normad_wal_entries{db=\"law\"} 1"),
        "{metrics}"
    );

    let new_pack = LEGAL.replacen("version = \"1.0.0\"", "version = \"1.0.1\"", 1);
    let r = alice
        .put_raw("/v1/db/law/pack", "application/toml", new_pack.as_bytes())
        .await
        .ok(200);
    assert_eq!(r["pack"]["version"], "1.0.1");
    assert!(!db.wal_dirty());
    let metrics = String::from_utf8(anon.get("/metrics").await.body).unwrap();
    assert!(
        metrics.contains("normad_wal_flushes_total{db=\"law\",reason=\"forced\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("normad_wal_entries{db=\"law\"} 0"),
        "{metrics}"
    );
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["version_id"], v1, "{l}");
    let rows = changes_at(&anon, tx).await;
    assert!(
        rows.iter().any(|row| row["op"] == "add" && row["id"] == v1),
        "{rows:?}"
    );
}

fn base64_le(v: &[f32]) -> String {
    use base64::Engine as _;
    let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[tokio::test(flavor = "multi_thread")]
async fn mutations_drafts_and_syncs_accept_base64_vectors() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let reader = anon.as_("reader-token");
    let alice = anon.as_("alice-token");
    create_legal(&anon, "law", None).await;
    let sc = Schemas::load();

    let v = vector(2.0);
    let encoded = base64_le(&v);
    let as_array = serde_json::to_string(&v).unwrap();
    assert!(
        encoded.len() * 3 < as_array.len() * 2,
        "{} vs {}",
        encoded.len(),
        as_array.len()
    );
    let body = |r: &str, node: &str, vec: Value| {
        json!({"nodes": [tnode(node)],
        "versions": [merged_passages(
            version(r, node, T_ORIG, "2020-01-01", "2019-12-01"),
            json!([{"vectors": {"default": vec}}]),
        )]})
    };

    let ok = body("v1", TS1, json!(encoded));
    sc.check("mutate-request", &ok);
    let out = check_outcome(&writer.post("/v1/db/law/mutate", &ok).await);
    let v1 = out["assigned"]["versions"]["v1"].as_u64().unwrap();
    let qv = json!({"query": {"vectors": {"default": v}}, "as_of": "2024-03-01",
                    "lifecycle": ANY});
    let pack = reader.post("/v1/db/law/query", &qv).await.ok(200);
    assert_eq!(item_ids(&pack)[0], v1, "{pack}");

    let short = &v[..1023];
    let overflow: Vec<Value> = (0..1024).map(|_| json!(1e39)).collect();
    let pairs = [
        (json!(short), json!(base64_le(short))),
        (json!(overflow), json!(base64_le(&[f32::INFINITY; 1024]))),
    ];
    for (array, b64) in pairs {
        let a = writer
            .post("/v1/db/law/mutate", &body("v2", TS2, array))
            .await;
        let b = writer
            .post("/v1/db/law/mutate", &body("v2", TS2, b64))
            .await;
        assert_eq!(a.status, b.status);
        assert_ne!(a.status, 200);
        assert_eq!(a.code(), b.code());
        assert_eq!(a.json()["error"]["details"], b.json()["error"]["details"]);
    }
    for bad in ["not base64!", "AAA", "AAAAAA-_"] {
        let r = writer
            .post("/v1/db/law/mutate", &body("v2", TS2, json!(bad)))
            .await;
        assert_eq!(r.status, 400, "{bad}");
        assert_eq!(r.code(), "invalid_request", "{bad}");
    }

    let create = json!({"payload": body("v2", TS2, json!(base64_le(&vector(3.0))))});
    sc.check_ptr("draft", "/$defs/create", &create);
    let d = writer.post("/v1/db/law/drafts", &create).await.ok(201);
    let path = format!("/v1/db/law/drafts/{}", d["draft_id"].as_str().unwrap());
    let out = check_outcome(&writer.post(&format!("{path}/submit"), &json!({})).await);
    let v2 = out["assigned"]["versions"]["v2"].as_u64().unwrap();
    let qv = json!({"query": {"vectors": {"default": vector(3.0)}}, "as_of": "2024-03-01",
                    "lifecycle": ANY});
    let pack = reader.post("/v1/db/law/query", &qv).await.ok(200);
    assert_eq!(item_ids(&pack)[0], v2, "{pack}");

    let text = "Guidance on monthly wages.";
    let sync = json!({"items": [{
        "uri": GUIDE, "kind": "guidance", "scope": "us/ny", "variant": "en", "text": text,
        "source": source("https://example.org/guidance-7"),
        "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"},
        "passages": [{"seq": 0, "byte_start": 0, "byte_len": text.len(),
                      "vectors": {"default": base64_le(&vector(4.0))}}]
    }]});
    sc.check("sync-request", &sync);
    for path in ["/v1/db/law/sync/bulk", "/v1/db/law/sync"] {
        let out = alice.post(path, &sync).await.ok(200);
        assert!(out["violations"].as_array().unwrap().is_empty(), "{out}");
    }
    let qv = json!({"query": {"vectors": {"default": vector(4.0)}}, "as_of": "2024-03-01",
                    "lifecycle": ANY});
    let pack = reader.post("/v1/db/law/query", &qv).await.ok(200);
    assert!(!item_ids(&pack).is_empty(), "{pack}");
}

fn merged_passages(mut version: Value, passages: Value) -> Value {
    version["passages"] = passages;
    version
}

async fn queue(c: &Client, target: &str, limit: u64) -> (Vec<u64>, Vec<Value>) {
    let sc = Schemas::load();
    let key = if target == "edges" {
        "edge_id"
    } else {
        "mention_id"
    };
    let item = if target == "edges" { "edge" } else { "mention" };
    let mut body = json!({"target": target, "mode": "in_force", "as_of": "2024-06-01",
                          "lifecycle": ["proposed"], "page": {"limit": limit}, "count": true});
    if target == "edges" {
        body["mode"] = json!("timeline");
    }
    let mut ids = Vec::new();
    let mut pages = Vec::new();
    loop {
        sc.check_ptr("query-request", "/$defs/scan_request", &body);
        let r = c.post("/v1/db/law/scan", &body).await.ok(200);
        sc.check_ptr("evidence-pack", "/$defs/scan_response", &r);
        assert_eq!(r["target"], target, "{r}");
        assert_eq!(r["rows"], json!([]), "{r}");
        for row in r[target].as_array().unwrap() {
            ids.push(row[item][key].as_u64().unwrap());
        }
        pages.push(r.clone());
        match r["next_cursor"].as_str() {
            None => break,
            Some(cur) => body["page"]["cursor"] = json!(cur),
        }
        assert!(pages.len() < 100, "{body}");
    }
    for p in &pages {
        assert_eq!(p["total_count"], ids.len(), "{p}");
    }
    (ids, pages)
}

#[tokio::test(flavor = "multi_thread")]
async fn review_queue_scans_proposed_edges_and_mentions() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let reader = anon.as_("reader-token");
    let bob = anon.as_("bob-token");
    create_legal(&anon, "law", None).await;
    let gtext = "Pay the wage weekly where possible.";
    let at = gtext.find("wage").unwrap();
    let edge = |r: &str, kind: &str, src: &str, dst: &str, extra: Value| {
        let mut e = json!({"ref": r, "kind": kind, "src": src, "dst": dst,
                           "source": source("https://example.org/edges"),
                           "state": {"valid_from": "2020-01-01", "tier": "machine"}});
        if let (Value::Object(a), Value::Object(b)) = (&mut e, extra) {
            a.extend(b);
        }
        e
    };
    let body = json!({
        "nodes": [tnode(TS1), tnode(TS2), tnode(TS3), guidance_node(GUIDE),
                  {"uri": "/terms/wage", "kind": "defined_term", "scope": "us/ny"}],
        "versions": [
            version("a", TS1, T_ORIG, "2020-01-01", "2019-12-01"),
            version("b", TS2, T_OVERTIME, "2020-01-01", "2019-12-01"),
            version("c", TS3, T_BREAKS, "2020-01-01", "2019-12-01"),
            version("g", GUIDE, gtext, "2020-01-01", "2019-12-01")
        ],
        "edges": [
            edge("e1", "special_rule_of", TS1, TS2, json!({})),
            edge("e2", "amends", TS2, TS3,
                 json!({"evidence": {"version": {"ref": "b"}, "byte_start": 0, "byte_len": 4}})),
            edge("e3", "special_rule_of", TS3, TS1,
                 json!({"state": {"valid_from": "2020-01-01", "tier": "machine",
                                  "acl": {"allow": ["group:editors"]}}})),
            edge("e4", "uses_term", GUIDE, "unused", json!({"dst": null, "dst_mention": {"ref": "m"}}))
        ],
        "mentions": [{"ref": "m", "version": {"ref": "g"}, "byte_start": at, "byte_len": 4,
                      "surface": "wage", "expected_kind": "defined_term",
                      "source": source("https://example.org/m"),
                      "resolution": {"node": "/terms/wage", "confidence": 8000,
                                     "lifecycle": "proposed"}}]
    });
    Schemas::load().check("mutate-request", &body);
    let out = check_outcome(&writer.post("/v1/db/law/mutate", &body).await);
    let eid = |r: &str| out["assigned"]["edges"][r].as_u64().unwrap();
    let m = out["assigned"]["mentions"]["m"].as_u64().unwrap();
    let mut want = vec![eid("e1"), eid("e2"), eid("e4")];
    want.sort_unstable();

    let (ids, pages) = queue(&reader, "edges", 1).await;
    assert_eq!(ids, want);
    assert_eq!(pages.len(), 3);
    let (all, _) = queue(&reader, "edges", 100).await;
    assert_eq!(all, want);
    let editor = anon.as_("editor-token");
    let (with_hidden, _) = queue(&editor, "edges", 2).await;
    assert_eq!(with_hidden.len(), 4, "the editor sees the restricted edge");
    let (mentions, mpages) = queue(&reader, "mentions", 10).await;
    assert_eq!(mentions, vec![m]);
    let row = &mpages[0]["mentions"][0];
    assert_eq!(row["node"]["uri"], "/terms/wage", "{row}");
    assert_eq!(row["mention"]["surface"], "wage", "{row}");

    let approve = |ty: &str, id: u64| {
        json!({"reviews": [{"target": {"type": ty, "id": id}, "verdict": "approve"}],
               "apply": true})
    };
    let done = bob
        .post("/v1/db/law/reviews", &approve("edge", eid("e1")))
        .await
        .ok(200);
    assert_eq!(done["targets"][0]["verified"], true, "{done}");
    let done = bob
        .post("/v1/db/law/reviews", &approve("mention", m))
        .await
        .ok(200);
    assert_eq!(done["targets"][0]["verified"], true, "{done}");
    let (ids, _) = queue(&reader, "edges", 1).await;
    let mut rest = vec![eid("e2"), eid("e4")];
    rest.sort_unstable();
    assert_eq!(ids, rest);
    let (mentions, _) = queue(&reader, "mentions", 10).await;
    assert!(mentions.is_empty());
    let verified = reader
        .post(
            "/v1/db/law/scan",
            &json!({"target": "edges", "as_of": "2024-06-01", "count": true}),
        )
        .await
        .ok(200);
    assert_eq!(verified["total_count"], 1, "{verified}");
    assert_eq!(verified["edges"][0]["edge"]["edge_id"], eid("e1"));

    let bad = reader
        .post(
            "/v1/db/law/scan",
            &json!({"target": "mentions", "mode": "timeline"}),
        )
        .await;
    assert_eq!(bad.status, 400);
    assert_eq!(bad.code(), "invalid_request");
}

#[track_caller]
fn assert_progress(out: &Value, verified: bool, remaining: u64) {
    let targets = out["targets"].as_array().unwrap();
    assert!(!targets.is_empty(), "{out}");
    for t in targets {
        assert_eq!(t["verified"], verified, "{out}");
        assert_eq!(t["remaining_approvals"], remaining, "{out}");
    }
}

fn amendment_by(producer: &str) -> Value {
    let origin = json!({"uri": "https://example.org/s201", "producer": producer});
    let state = json!({"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"});
    json!({"nodes": [tnode(TS1), tnode(TS2)],
           "versions": [{"ref": "v1", "node": TS1, "variant": "en", "text": T_AMEND,
                         "source": origin, "state": state, "passages": [{}]}],
           "edges": [{"ref": "e1", "kind": "amends", "src": TS1, "dst": TS2,
                      "evidence": {"version": {"ref": "v1"}, "byte_start": 0, "byte_len": 9},
                      "source": origin, "state": state}]})
}

fn version_and_edge(out: &Value) -> [(&'static str, u64); 2] {
    let id = |kind: &str, r: &str| out["assigned"][kind][r].as_u64().unwrap();
    [
        ("version", id("versions", "v1")),
        ("edge", id("edges", "e1")),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_submitted_draft_is_verified_by_two_distinct_reviewers() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    let bob = anon.as_("bob-token");
    create_legal(&anon, "law", None).await;

    let d = writer
        .post(
            "/v1/db/law/drafts",
            &json!({"payload": amendment_by("http-test")}),
        )
        .await
        .ok(201);
    let submit = format!(
        "/v1/db/law/drafts/{}/submit",
        d["draft_id"].as_str().unwrap()
    );
    let body = approvals(&version_and_edge(&check_outcome(
        &writer.post(&submit, &json!({})).await,
    )));

    let r = bob.post("/v1/db/law/reviews", &body).await.ok(200);
    assert_progress(&r, false, 1);
    let again = bob.post("/v1/db/law/reviews", &body).await.ok(409)["error"].clone();
    assert_eq!(again["code"], "conflict", "{again}");
    assert_eq!(again["rule"], "duplicate_review", "{again}");
    assert_eq!(again["param"], "reviews[0]", "{again}");
    assert!(again["hint"].is_string(), "{again}");
    let r = anon
        .as_("carol-token")
        .post("/v1/db/law/reviews", &body)
        .await
        .ok(200);
    assert_progress(&r, true, 0);
    let l = lookup(&anon, TS1, &ANY).await;
    assert_eq!(l["versions"][0]["lifecycle"], "verified", "{l}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_author_committing_under_another_producer_cannot_approve_its_own_items() {
    let mut t = tokens();
    t.push(token(
        "author-token",
        "author",
        &[],
        &["law"],
        &[Permission::Read, Permission::Write, Permission::Review],
    ));
    t.push(token(
        "bot-token",
        "ingest-bot",
        &[],
        &["law"],
        &[Permission::Read, Permission::Review],
    ));
    let server = start(static_config(t)).await;
    let anon = Client::new(server.addr(), None);
    let author = anon.as_("author-token");
    create_legal(&anon, "law", None).await;

    let mut payload = amendment_by("ingest-bot");
    payload["producer"] = json!("ingest-bot");
    let both = version_and_edge(&check_outcome(
        &author.post("/v1/db/law/mutate", &payload).await,
    ));
    let body = approvals(&both);

    let r = author.post("/v1/db/law/reviews", &body).await.ok(200);
    assert_progress(&r, false, 2);
    let r = anon
        .as_("bob-token")
        .post("/v1/db/law/reviews", &body)
        .await
        .ok(200);
    assert_progress(&r, false, 1);

    let start_tx = head_tx(&anon).await;
    let target = json!({"type": "version", "id": both[0].1});
    let r = author
        .post(
            "/v1/db/law/mutate",
            &json!({"reviews": [{"target": target, "verdict": "approve"}],
                    "state_changes": [{"target": target, "set": {"lifecycle": "verified"}}]}),
        )
        .await;
    assert_eq!(r.status, 422, "{}", r.json());
    assert_eq!(r.code(), "review_required", "{}", r.json());
    assert_eq!(
        r.json()["error"]["details"][0]["rule"],
        "K7",
        "{}",
        r.json()
    );
    assert_eq!(head_tx(&anon).await, start_tx);

    let r = anon
        .as_("bot-token")
        .post("/v1/db/law/reviews", &body)
        .await
        .ok(200);
    assert_progress(&r, true, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_fails_loudly_when_change_log_and_wal_entry_are_both_gone() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("law");
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", Some(&format!("file://{}", root.display()))).await;
    let body = json!({"nodes": [tnode(TS1)],
                      "versions": [version("v1", TS1, T_ORIG, "2020-01-01", "2019-12-01")]});
    let out = check_outcome(&writer.post("/v1/db/law/mutate", &body).await);
    let tx = out["tx"].as_u64().unwrap();
    std::fs::remove_file(root.join("changes").join(format!("{tx:020}.parquet"))).unwrap();
    for entry in std::fs::read_dir(root.join("wal")).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }
    let r = anon
        .as_("reader-token")
        .get(&format!("/v1/db/law/changes?from_tx={}&limit=1000", tx - 1))
        .await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (500, "corrupt"),
        "{}",
        r.json()
    );
}
