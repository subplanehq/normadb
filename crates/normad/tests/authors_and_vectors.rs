//! Format 3 over HTTP: reviews are checked against the committing
//! principal rather than the producer (spec 05 §8), and `/mutate` and
//! `/batches` add vectors to passages of committed versions (spec 08 §6.2).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::schema::Schemas;
use common::*;
use normadb_types::Permission;
use serde_json::{json, Value};

fn vector(seed: f32) -> Vec<f32> {
    let raw: Vec<f32> = (0..1024u16)
        .map(|i| (f32::from(i) * 0.37 + seed).sin())
        .collect();
    let norm = raw.iter().map(|x| x * x).sum::<f32>().sqrt();
    raw.iter().map(|x| x / norm).collect()
}

fn tokens() -> Vec<normad::StaticTokenEntry> {
    let mut t = standard_tokens();
    t.push(token(
        "producer-token",
        "http-test",
        &[],
        &["law"],
        &[Permission::Read, Permission::Review],
    ));
    t
}

async fn sections(c: &Client, uris: &[(&str, &str)]) -> Vec<u64> {
    let nodes: Vec<Value> = uris.iter().map(|(u, _)| tnode(u)).collect();
    let versions: Vec<Value> = uris
        .iter()
        .enumerate()
        .map(|(i, (u, text))| tversion(&format!("v{i}"), u, text, "2020-01-01", None))
        .collect();
    let passages: Vec<Value> = uris
        .iter()
        .enumerate()
        .map(|(i, (_, text))| tpassage(&format!("v{i}"), text))
        .collect();
    let st = committed(
        c,
        "law",
        &[
            ("nodes", nodes),
            ("versions", versions),
            ("passages", passages),
        ],
    )
    .await;
    (0..uris.len())
        .map(|i| {
            st["assigned"]["versions"][format!("v{i}")]
                .as_u64()
                .unwrap()
        })
        .collect()
}

fn base64_le(v: &[f32]) -> String {
    use base64::Engine as _;
    let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn added(version: u64, seed: f32) -> Value {
    json!({"version": version, "seq": 0, "space": "default", "vector": vector(seed)})
}

#[tokio::test(flavor = "multi_thread")]
async fn vectors_are_added_to_committed_passages() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    create_legal(&anon, "law", None).await;
    let ids = sections(&alice, &[(TS1, T_ORIG), (TS2, T_OVERTIME)]).await;

    let body = json!({"vectors": [added(ids[0], 1.0)]});
    Schemas::load().check("mutate-request", &body);
    let out = writer.post("/v1/db/law/mutate", &body).await.ok(200);
    assert!(out["tx"].as_u64().unwrap() > 0, "{out}");

    let mut row = added(ids[1], 2.0);
    row["vector"] = json!(base64_le(&vector(2.0)));
    Schemas::load().check_ptr("batch-input", "/$defs/vectors", &row);
    committed(&alice, "law", &[("vectors", vec![row])]).await;

    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"vectors": [added(ids[0], 3.0)]}),
        )
        .await;
    assert_eq!(r.code(), "invariant_violation", "{}", r.json());
    assert!(
        r.json().to_string().contains("never replaced"),
        "{}",
        r.json()
    );
    let st = run_batch(&alice, "law", &[("vectors", vec![added(ids[1], 4.0)])]).await;
    assert_eq!(st["state"], "rejected", "{st}");

    let r = writer
        .post(
            "/v1/db/law/mutate",
            &json!({"vectors": [added(ids[0] + 1000, 1.0)]}),
        )
        .await;
    assert_eq!(r.code(), "invalid_request", "{}", r.json());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_committing_principal_cannot_review_its_own_version() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    create_legal(&anon, "law", None).await;
    let ids = sections(&alice, &[(TS1, T_ORIG), (TS2, T_OVERTIME)]).await;
    let review = |id: u64| {
        json!({"reviews": [{"target": {"type": "version", "id": id}, "verdict": "approve",
               "note": "checked"}], "apply": true})
    };

    let r = alice
        .post("/v1/db/law/reviews", &review(ids[0]))
        .await
        .ok(200);
    assert_eq!(r["targets"][0]["remaining_approvals"], 2, "{r}");
    let r = anon
        .as_("bob-token")
        .post("/v1/db/law/reviews", &review(ids[0]))
        .await
        .ok(200);
    assert_eq!(r["targets"][0]["verified"], false, "{r}");
    assert_eq!(r["targets"][0]["remaining_approvals"], 1, "{r}");

    anon.as_("producer-token")
        .post("/v1/db/law/reviews", &review(ids[1]))
        .await
        .ok(200);
    let r = anon
        .as_("bob-token")
        .post("/v1/db/law/reviews", &review(ids[1]))
        .await
        .ok(200);
    assert_eq!(
        r["targets"][0]["verified"], true,
        "the producer differs from the committing principal: {r}"
    );
}

fn pack_with_space(name: &str, dim: u32) -> String {
    format!(
        "{LEGAL}\n[[vector_space]]\nname = \"{name}\"\ndim = {dim}\nmetric = \"cosine\"\nclip = \"auto\"\n"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn vectors_added_on_a_new_space_are_searchable_before_compaction() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let writer = anon.as_("writer-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let ids = sections(&alice, &[(TS1, T_ORIG), (TS2, T_OVERTIME)]).await;
    let pack = pack_with_space("alt", 1024);
    let r = alice
        .put_raw("/v1/db/law/pack", "application/toml", pack.as_bytes())
        .await;
    r.ok(200);
    let query = |v: Vec<f32>| {
        json!({"query": {"vectors": {"alt": v}}, "as_of": "2024-03-01",
               "lifecycle": ["proposed", "verified"]})
    };
    let empty = reader
        .post("/v1/db/law/query", &query(vector(1.0)))
        .await
        .ok(200);
    assert!(item_ids(&empty).is_empty(), "{empty}");

    let body = json!({"vectors": [{
        "version": ids[0], "seq": 0, "space": "alt", "vector": vector(1.0)
    }]});
    Schemas::load().check("mutate-request", &body);
    let out = writer.post("/v1/db/law/mutate", &body).await.ok(200);
    assert!(out["tx"].as_u64().unwrap() > 0, "{out}");
    let before = reader
        .post("/v1/db/law/query", &query(vector(1.0)))
        .await
        .ok(200);
    assert_eq!(item_ids(&before).first(), Some(&ids[0]), "{before}");

    let mut row = json!({
        "version": ids[1], "seq": 0, "space": "alt", "vector": vector(2.0)
    });
    row["vector"] = json!(base64_le(&vector(2.0)));
    Schemas::load().check_ptr("batch-input", "/$defs/vectors", &row);
    committed(&alice, "law", &[("vectors", vec![row])]).await;
    let both = reader
        .post("/v1/db/law/query", &query(vector(1.0)))
        .await
        .ok(200);
    let found = item_ids(&both);
    assert!(found.contains(&ids[0]) && found.contains(&ids[1]), "{both}");
    let r = alice
        .post("/v1/db/law/compact", &json!({"all": true}))
        .await
        .ok(200);
    assert_eq!(r["compacted"], true, "{r}");
    let after = reader
        .post("/v1/db/law/query", &query(vector(1.0)))
        .await
        .ok(200);
    assert_eq!(item_ids(&after), found, "{after}");
    assert_eq!(before["items"][0], both["items"][0], "{both}");
}
