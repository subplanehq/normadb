//! End-to-end tests of the error contract: the `rule`, `param` and `hint`
//! members of the error body, `Retry-After` on retryable refusals, and the
//! head a client pins its first write to.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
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
