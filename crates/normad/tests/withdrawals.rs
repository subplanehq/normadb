//! End-to-end tests of who may set `rejected` or `retracted` over HTTP:
//! the creator of a version withdraws or retracts it with `write`, while
//! rejecting or retracting a version another principal created is a review
//! that needs `review` and records a `reject` review, on every write path
//! that can set a lifecycle.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_types::Permission;
use serde_json::{json, Value};

const RULE: &str = "reject_needs_review";
const EVERY: [&str; 4] = ["proposed", "verified", "rejected", "retracted"];

fn tokens() -> Vec<normad::StaticTokenEntry> {
    let mut t = standard_tokens();
    t.push(token(
        "wanda-token",
        "wanda",
        &[],
        &["law"],
        &[Permission::Read, Permission::Write],
    ));
    t.push(token(
        "rex-token",
        "rex",
        &[],
        &["law"],
        &[Permission::Read, Permission::Write, Permission::Review],
    ));
    t
}

/// Creates a proposed guidance version at `uri` as `c` and returns its ID.
async fn propose(c: &Client, uri: &str) -> u64 {
    let body = json!({
        "node": {"uri": uri, "kind": "guidance", "scope": "us/ny"},
        "variant": "en",
        "text": "Employers shall post the notice.",
        "source": source(&format!("https://example.org{uri}")),
        "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"}
    });
    c.post("/v1/db/law/versions", &body).await.ok(200)["version_id"]
        .as_u64()
        .unwrap()
}

/// The version at `uri` with its reviews and creator.
async fn version(c: &Client, uri: &str) -> Value {
    let body = json!({
        "as_of": "2024-06-01", "uris": [uri], "lifecycle": EVERY,
        "include_reviews": true, "include_created_by": true
    });
    c.as_("alice-token")
        .post("/v1/db/law/lookup", &body)
        .await
        .ok(200)["results"][0]["versions"][0]
        .clone()
}

fn rejected() -> Value {
    json!({"set": {"lifecycle": "rejected"}})
}

fn refused(r: &Resp, param: Option<&str>) {
    let e = r.json();
    assert_eq!((r.status, r.code().as_str()), (403, "forbidden"), "{e}");
    assert_eq!(e["error"]["rule"], RULE, "{e}");
    assert!(e["error"]["hint"].is_string(), "{e}");
    if let Some(p) = param {
        assert_eq!(e["error"]["param"], p, "{e}");
    }
}

/// `v`'s lifecycle is `rejected` and its reviews are exactly one `reject`
/// by `who` at `tx`, or none for a withdrawal.
fn assert_rejected(v: &Value, by: Option<(&str, u64)>) {
    assert_eq!(v["lifecycle"], "rejected", "{v}");
    let reviews = v["reviews"].as_array().unwrap();
    match by {
        None => assert!(reviews.is_empty(), "a withdrawal records no review: {v}"),
        Some((who, tx)) => {
            assert_eq!(reviews.len(), 1, "{v}");
            assert_eq!(reviews[0]["verdict"], "reject", "{v}");
            assert_eq!(reviews[0]["principal"], who, "{v}");
            assert_eq!(reviews[0]["tx"], tx, "{v}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn state_patches_and_mutations_withdraw_or_reject() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let wanda = anon.as_("wanda-token");
    let writer = anon.as_("writer-token");
    let rex = anon.as_("rex-token");

    let a = propose(&wanda, "/g/a").await;
    let patch = format!("/v1/db/law/versions/{a}/state");
    refused(
        &writer.patch(&patch, &rejected()).await,
        Some("set.lifecycle"),
    );
    assert_eq!(version(&anon, "/g/a").await["lifecycle"], "proposed");
    wanda.patch(&patch, &rejected()).await.ok(200);
    let v = version(&anon, "/g/a").await;
    assert_eq!(v["created_by"], "wanda", "{v}");
    assert_rejected(&v, None);

    let b = propose(&wanda, "/g/b").await;
    let change = json!({"state_changes": [{"target": {"type": "version", "id": b},
                                           "set": {"lifecycle": "rejected"}}]});
    refused(
        &writer.post("/v1/db/law/mutate", &change).await,
        Some("state_changes[0].set.lifecycle"),
    );
    let tx = rex.post("/v1/db/law/mutate", &change).await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    assert_rejected(&version(&anon, "/g/b").await, Some(("rex", tx)));

    let c = propose(&wanda, "/g/c").await;
    let patch = format!("/v1/db/law/versions/{c}/state");
    let tx = rex.patch(&patch, &rejected()).await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    assert_rejected(&version(&anon, "/g/c").await, Some(("rex", tx)));

    let d = propose(&wanda, "/g/d").await;
    let reject = json!({"reviews": [{"target": {"type": "version", "id": d},
                                     "verdict": "reject", "note": "wrong section"}],
                        "apply": true});
    let tx = anon
        .as_("bob-token")
        .post("/v1/db/law/reviews", &reject)
        .await
        .ok(200)["tx"]
        .as_u64()
        .unwrap();
    assert_rejected(&version(&anon, "/g/d").await, Some(("bob", tx)));
}

#[tokio::test(flavor = "multi_thread")]
async fn drafts_batches_and_syncs_follow_the_same_rule() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let wanda = anon.as_("wanda-token");
    let writer = anon.as_("writer-token");
    let rex = anon.as_("rex-token");
    let change = |id: u64| json!({"target": {"type": "version", "id": id}, "set": {"lifecycle": "rejected"}});

    let a = propose(&wanda, "/g/a").await;
    let draft = json!({"payload": {"state_changes": [change(a)]}});
    let d = writer.post("/v1/db/law/drafts", &draft).await.ok(201);
    let submit = format!(
        "/v1/db/law/drafts/{}/submit",
        d["draft_id"].as_str().unwrap()
    );
    refused(&writer.post(&submit, &json!({})).await, None);
    let d = wanda.post("/v1/db/law/drafts", &draft).await.ok(201);
    let submit = format!(
        "/v1/db/law/drafts/{}/submit",
        d["draft_id"].as_str().unwrap()
    );
    wanda.post(&submit, &json!({})).await.ok(200);
    assert_rejected(&version(&anon, "/g/a").await, None);

    let b = propose(&wanda, "/g/b").await;
    let st = run_batch(&writer, "law", &[("state_changes", vec![change(b)])]).await;
    assert_eq!(st["state"], "rejected", "{st}");
    assert_eq!(st["error"]["code"], "forbidden", "{st}");
    assert_eq!(st["error"]["rule"], RULE, "{st}");
    let st = committed(&rex, "law", &[("state_changes", vec![change(b)])]).await;
    let tx = st["tx"].as_u64().unwrap();
    assert_rejected(&version(&anon, "/g/b").await, Some(("rex", tx)));

    let c = propose(&wanda, "/g/c").await;
    let reconcile = json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/g/c"},
        "missing_policy": {"action": "retract"},
        "items": []
    });
    refused(
        &writer.post("/v1/db/law/sync", &reconcile).await,
        Some("missing_policy"),
    );
    refused(
        &writer.post("/v1/db/law/sync/bulk", &reconcile).await,
        Some("missing_policy"),
    );
    let out = wanda.post("/v1/db/law/sync", &reconcile).await.ok(200);
    assert_eq!(out["counts"]["versions_retracted"], 1, "{out}");
    assert_rejected(&version(&anon, "/g/c").await, None);
    assert_eq!(c, version(&anon, "/g/c").await["version_id"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_creator_retracts_with_write() {
    let server = start(static_config(tokens())).await;
    let anon = Client::new(server.addr(), None);
    create_legal(&anon, "law", None).await;
    let wanda = anon.as_("wanda-token");
    let writer = anon.as_("writer-token");
    let rex = anon.as_("rex-token");
    let rejects = |v: &Value| -> Vec<(Value, Value)> {
        v["reviews"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["verdict"] == "reject")
            .map(|r| (r["principal"].clone(), r["tx"].clone()))
            .collect()
    };

    let a = propose(&wanda, "/g/a").await;
    let b = propose(&wanda, "/g/b").await;
    approve_all(&anon, "law", &[("version", a), ("version", b)]).await;
    let retract = |id: u64| format!("/v1/db/law/versions/{id}/retract");
    let note = json!({"note": "superseded"});

    refused(
        &writer.post(&retract(a), &note).await,
        Some("set.lifecycle"),
    );
    assert_eq!(version(&anon, "/g/a").await["lifecycle"], "verified");
    let tx = rex.post(&retract(a), &note).await.ok(200)["tx"]
        .as_u64()
        .unwrap();
    let v = version(&anon, "/g/a").await;
    assert_eq!(v["lifecycle"], "retracted", "{v}");
    assert_eq!(rejects(&v), vec![(json!("rex"), json!(tx))], "{v}");

    wanda.post(&retract(b), &note).await.ok(200);
    let v = version(&anon, "/g/b").await;
    assert_eq!(v["lifecycle"], "retracted", "{v}");
    assert!(
        rejects(&v).is_empty(),
        "retracting one's own item records no review: {v}"
    );
}
