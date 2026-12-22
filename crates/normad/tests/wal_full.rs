//! End-to-end tests of the operations that need the write-ahead log flushed
//! first: each flushes it and commits, with the preconditions and keys of
//! its request, instead of answering the client with `wal_backpressure`.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_types::{DbSettings, WalSettings};
use serde_json::{json, Value};

struct Full {
    server: normad::RunningServer,
    alice: Client,
    version: u64,
    batch: String,
    head: u64,
}

impl Full {
    /// A database whose log holds one entry, a proposed version, and may
    /// hold no more.
    async fn start() -> Self {
        let server = start(static_config(standard_tokens())).await;
        let anon = Client::new(server.addr(), None);
        create_legal(&anon, "law", None).await;
        let alice = anon.as_("alice-token");
        let seed = json!({
            "nodes": [tnode(TS1)],
            "versions": [tversion("v1", TS1, T_ORIG, "2020-01-01", Some("2019-12-01"))],
        });
        let out = alice.post("/v1/db/law/mutate", &seed).await.ok(200);
        let handle = server.state().database("law").unwrap();
        let settings = DbSettings {
            wal: WalSettings {
                flush_max_entries: 1,
                hard_max_entries: 1,
                ..WalSettings::default()
            },
            ..DbSettings::default()
        };
        let committer = handle.committer().await.unwrap();
        let (m, _) = committer.commit_settings(settings).await.unwrap();
        handle.observe_tx(m.tx);
        let full = Self {
            server,
            alice,
            version: out["assigned"]["versions"]["v1"].as_u64().unwrap(),
            batch: out["batch_id"].as_str().unwrap().to_owned(),
            head: m.tx.get(),
        };
        assert_eq!(full.log_entries().await, 1);
        full
    }

    async fn log_entries(&self) -> usize {
        let handle = self.server.state().database("law").unwrap();
        handle.store.read_head(None).await.unwrap().0.wal.len()
    }
}

fn sync_body(head: u64) -> Value {
    json!({
        "expected_head_tx": head,
        "idempotency_key": "bulk-1",
        "items": [{
            "uri": TS2,
            "kind": "statute_section",
            "scope": "us/ny",
            "variant": "en",
            "source": source("https://example.org/ts2"),
            "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"},
            "passages": [{"seq": 0, "byte_start": 0, "byte_len": T_REPEAL.len()}],
            "text": T_REPEAL,
        }],
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_sync_flushes_a_full_log_and_commits_once() {
    let full = Full::start().await;
    let body = sync_body(full.head);
    let out = full.alice.post("/v1/db/law/sync/bulk", &body).await.ok(200);
    assert_eq!(out["idempotent_replay"], false, "{out}");
    assert!(out["tx"].as_u64().unwrap() > full.head, "{out}");
    let again = full.alice.post("/v1/db/law/sync/bulk", &body).await.ok(200);
    assert_eq!(again["idempotent_replay"], true, "{again}");
    assert_eq!(again["tx"], out["tx"], "{again}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_sync_on_a_moved_head_still_conflicts_when_the_log_is_full() {
    let full = Full::start().await;
    let body = sync_body(1);
    let r = full.alice.post("/v1/db/law/sync/bulk", &body).await;
    assert_eq!(r.status, 409, "{}", r.json());
    assert_eq!(r.json()["error"]["rule"], "expected_head_tx");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_staged_batch_flushes_a_full_log_and_commits() {
    let full = Full::start().await;
    let versions = vec![tversion("v2", TS2, T_REPEAL, "2020-01-01", None)];
    let tables = [("nodes", vec![tnode(TS2)]), ("versions", versions)];
    let status = run_batch(&full.alice, "law", &tables).await;
    assert_eq!(status["state"], "committed", "{status}");
}

#[tokio::test(flavor = "multi_thread")]
async fn plain_reviews_flush_a_full_log_and_commit() {
    let full = Full::start().await;
    let body = approvals(&[("version", full.version)]);
    let out = full.alice.post("/v1/db/law/reviews", &body).await.ok(200);
    assert_eq!(out["review_ids"].as_array().unwrap().len(), 1, "{out}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_flushes_the_log_its_batch_is_in() {
    let full = Full::start().await;
    let body = json!({"batch_ids": [full.batch], "reason": "test"});
    let out = full.alice.post("/v1/db/law/rollback", &body).await.ok(200);
    assert!(out["tx"].as_u64().unwrap() > full.head, "{out}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pack_change_flushes_the_log() {
    let full = Full::start().await;
    let pack = LEGAL.replacen("version = \"1", "version = \"9", 1);
    assert_ne!(pack, LEGAL);
    let body = json!({"pack_toml": pack});
    let r = full
        .alice
        .send_json("PUT", "/v1/db/law/pack", &body)
        .await
        .ok(200);
    assert!(r["tx"].as_u64().unwrap() > full.head, "{r}");
    assert_eq!(full.log_entries().await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_draft_preview_flushes_the_log_its_changes_touch() {
    let full = Full::start().await;
    let change = json!({"target": {"type": "version", "id": full.version},
                        "set": {"valid_to": "2030-01-01"},
                        "correction": "Amended by the 2025 session law"});
    let payload = json!({"expected_head_tx": full.head, "state_changes": [change]});
    let body = json!({"payload": payload});
    let draft = full.alice.post("/v1/db/law/drafts", &body).await.ok(201);
    let path = format!(
        "/v1/db/law/drafts/{}/preview",
        draft["draft_id"].as_str().unwrap()
    );
    let out = full.alice.post(&path, &json!({})).await.ok(200);
    assert_eq!(out["valid"], true, "{out}");
    assert_eq!(full.log_entries().await, 0);
}
