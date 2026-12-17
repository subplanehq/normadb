//! Regression test for submit-to-review visibility under concurrent writers.

mod common;

use common::*;
use serde_json::{json, Value};

fn version_body(uri: &str, text: &str) -> Value {
    json!({
        "nodes": [tnode(uri)],
        "versions": [{
            "ref": "v1",
            "node": uri,
            "variant": "en",
            "text": text,
            "source": source(&format!("https://example.org{uri}")),
            "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"},
            "passages": [{}]
        }]
    })
}

fn approve(id: u64, expect_tx: Option<u64>) -> Value {
    let mut item = json!({
        "target": {"type": "version", "id": id},
        "verdict": "approve",
        "note": "checked against the gazette"
    });
    if let Some(tx) = expect_tx {
        item["expect_tx"] = json!(tx);
    }
    json!({"reviews": [item], "apply": true})
}

async fn review(client: &Client, id: u64, key: Option<&str>, expect_tx: Option<u64>) -> Resp {
    let body = approve(id, expect_tx);
    match key {
        Some(key) => {
            client
                .send_with(
                    "POST",
                    "/v1/db/law/reviews",
                    &body,
                    &[("Idempotency-Key", key)],
                )
                .await
        }
        None => client.post("/v1/db/law/reviews", &body).await,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn submit_review_lookup_is_immediately_consistent() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");
    let bob = anon.as_("bob-token");
    let carol = anon.as_("carol-token");
    let reader = anon.as_("reader-token");
    let mut tasks = Vec::new();
    for w in 0..16usize {
        let writer = writer.clone();
        let bob = bob.clone();
        let carol = carol.clone();
        let reader = reader.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..10usize {
                let uri = format!("/us/ny/lab/review-race-{w}-{i}");
                let text = format!("Reviewfact{w}i{i} about wages.");
                let out = writer
                    .post("/v1/db/law/mutate", &version_body(&uri, &text))
                    .await
                    .ok(200);
                let tx = out["tx"].as_u64().unwrap();
                let vid = out["assigned"]["versions"]["v1"].as_u64().unwrap();
                let grouped = (w + i) % 2 == 1;
                let key_bob = format!("rv-{w}-{i}-bob");
                let key_carol = format!("rv-{w}-{i}-carol");
                let first = if grouped {
                    review(&bob, vid, Some(&key_bob), Some(tx)).await
                } else {
                    review(&bob, vid, None, None).await
                };
                assert_ne!(first.status, 404, "bob 404: {}", first.json());
                let first_out = first.ok(200);
                assert_eq!(first_out["idempotent_replay"], false, "{first_out}");
                assert_eq!(
                    first_out["targets"][0]["verified"], false,
                    "first approval verified {vid}: {first_out}"
                );
                let second = if grouped {
                    review(&carol, vid, Some(&key_carol), Some(tx)).await
                } else {
                    review(&carol, vid, None, None).await
                };
                assert_ne!(second.status, 404, "carol 404: {}", second.json());
                let second_out = second.ok(200);
                assert_eq!(
                    second_out["targets"][0]["verified"], true,
                    "tx {tx} version {vid} not verified: {second_out}"
                );
                let lookup = reader
                    .post(
                        "/v1/db/law/lookup",
                        &json!({"as_of": "2024-06-01", "uris": [uri],
                                "include_text": true,
                                "lifecycle": ["verified"]}),
                    )
                    .await
                    .ok(200);
                let versions = lookup["results"][0]["versions"].as_array();
                let found = versions
                    .and_then(|vs| vs.iter().find(|v| v["version_id"].as_u64() == Some(vid)));
                let version = found.unwrap_or_else(|| {
                    panic!("tx {tx} verified version {vid} not visible: {lookup}")
                });
                assert_eq!(version["lifecycle"], "verified", "{lookup}");
                assert_eq!(version["text"], text, "{lookup}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    server.shutdown().await;
}
