//! Regression test for read-after-mutate visibility under concurrent writers.

mod common;

use common::*;
use serde_json::{json, Value};
use std::sync::Arc;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn acknowledged_mutations_are_visible_to_concurrent_reads() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let writer = anon.as_("writer-token");
    let readers: Arc<Vec<Client>> = Arc::new(vec![
        anon.as_("reader-token"),
        anon.as_("writer-token"),
        anon.as_("bob-token"),
        anon.as_("carol-token"),
    ]);
    let mut tasks = Vec::new();
    for w in 0..16usize {
        let writer = writer.clone();
        let readers = Arc::clone(&readers);
        tasks.push(tokio::spawn(async move {
            for i in 0..20usize {
                let uri = format!("/us/ny/lab/race-{w}-{i}");
                let text = format!("Racefact{w}i{i} about wages.");
                let out = writer
                    .post("/v1/db/law/mutate", &version_body(&uri, &text))
                    .await
                    .ok(200);
                let vid = out["assigned"]["versions"]["v1"].as_u64().unwrap();
                let state_hash = out["state_hashes"]["versions"][vid.to_string()].clone();
                let reader = &readers[(w + i) % readers.len()];
                let lookup = reader
                    .post(
                        "/v1/db/law/lookup",
                        &json!({"as_of": "2024-06-01", "uris": [uri],
                                "include_text": true,
                                "lifecycle": ["proposed", "verified"]}),
                    )
                    .await
                    .ok(200);
                let versions = lookup["results"][0]["versions"].as_array();
                let found = versions
                    .and_then(|vs| vs.iter().find(|v| v["version_id"].as_u64() == Some(vid)));
                let version = found.unwrap_or_else(|| {
                    panic!(
                        "acknowledged tx {} version {vid} not visible: {lookup}",
                        out["tx"]
                    )
                });
                assert_eq!(version["text"], text, "{lookup}");
                assert_eq!(version["state_hash"], state_hash, "{lookup}");
                let token = format!("racefact{w}i{i}");
                let pack = reader
                    .post(
                        "/v1/db/law/query",
                        &json!({"query": {"text": token}, "as_of": "2024-06-01",
                                "lifecycle": ["proposed", "verified"]}),
                    )
                    .await
                    .ok(200);
                assert!(
                    pack["items"].as_array().is_some_and(|items| items
                        .iter()
                        .any(|it| it["version"]["version_id"].as_u64() == Some(vid))),
                    "acknowledged tx {} version {vid} missing from query: {pack}",
                    out["tx"]
                );
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    server.shutdown().await;
}
