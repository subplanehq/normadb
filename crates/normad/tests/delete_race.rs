//! Deleting a database with its data while a writer still holds its
//! committer: the deletion fences the writer without waiting for it, the
//! writer's commit is refused, no object survives, and the name can be
//! created again from scratch. Writes resend after a refusal that carries
//! `Retry-After`, since the test write bound is far below a loaded disk's.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::Path;
use std::time::Duration;

use common::{standard_tokens, start, static_config, Client, LEGAL};
use normad::{DbRootConfig, ServerConfig};
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, ObjectStoreClient};
use normadb_types::{BatchId, ErrorCode, Identity, Permission, Tx};
use normadb_write::build::{BatchMetadata, StagedBatch};
use normadb_write::commit::{create_database, Committer, GroupOp};
use serde_json::{json, Value};

fn root_config(root: &Path) -> ServerConfig {
    let mut config = static_config(standard_tokens());
    let mut db_root = DbRootConfig::new(format!("file://{}", root.display()));
    db_root.allow_delete = true;
    config.fence_timing_override = Some(common::quick_fence());
    config.db_root = Some(db_root);
    config
}

fn files_under(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|e| e.unwrap().path())
        .map(|p| if p.is_dir() { files_under(&p) } else { 1 })
        .sum()
}

fn node(uri: &str) -> Value {
    json!({"nodes": [{"uri": uri, "kind": "statute_section", "scope": "us/ny"}]})
}

fn late_write() -> GroupOp {
    let mut batch = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "late"));
    batch
        .nodes
        .push(serde_json::from_value(node("/us/ny/lab/late")["nodes"][0].clone()).unwrap());
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["t-race"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    GroupOp::new(batch, who)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deletion_fences_a_writer_holding_the_committer_without_waiting_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let old = c
        .post(
            "/v1/databases",
            &json!({"name": "t-race", "pack_toml": LEGAL}),
        )
        .await
        .ok(201);
    c.post_keyed("/v1/db/t-race/mutate", &node("/us/ny/lab/n1"), "n1")
        .await
        .ok(200);
    let handle = server.state().database("t-race").unwrap();
    let writer = handle.committer().await.unwrap();
    drop(handle);

    let deleter = c.clone();
    let delete = tokio::spawn(async move {
        deleter
            .send_json(
                "DELETE",
                "/v1/databases/t-race",
                &json!({"confirm_database": "t-race", "delete_data": true}),
            )
            .await
    });
    let deleted = tokio::time::timeout(Duration::from_secs(20), delete)
        .await
        .unwrap()
        .unwrap();
    deleted.ok(200);
    assert!(
        writer.is_fenced(),
        "the deletion retired the held committer"
    );
    let late = writer.commit_wal_batch(late_write()).await;
    assert_eq!(
        late.as_ref().map_err(normadb_types::NormaError::code).err(),
        Some(ErrorCode::NotFound),
        "a write after the deletion is refused: {late:?}"
    );
    drop(writer);
    assert_eq!(files_under(&root.join("t-race")), 0, "no object survives");

    let fresh = c
        .post(
            "/v1/databases",
            &json!({"name": "t-race", "pack_toml": LEGAL}),
        )
        .await
        .ok(201);
    assert_ne!(fresh["db_id"], old["db_id"]);
    c.post_keyed("/v1/db/t-race/mutate", &node("/us/ny/lab/n2"), "n2")
        .await
        .ok(200);
    let head = c.get("/v1/db/t-race/head").await.ok(200);
    assert_eq!(head["db_id"], fresh["db_id"], "{head}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn creating_over_a_leftover_log_without_a_marker_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = std::sync::Arc::new(DatabaseStore::new(
        ObjectStoreClient::local_fs(root.join("t-left")).unwrap(),
    ));
    create_database(&store, &DomainPack::parse(LEGAL).unwrap(), None, "seeder")
        .await
        .unwrap();
    drop(
        Committer::start(std::sync::Arc::clone(&store), "seeder")
            .await
            .unwrap(),
    );
    store.client().delete(layout::MARKER).await.unwrap();
    store
        .client()
        .delete(&layout::manifest_path(Tx::MIN))
        .await
        .unwrap();

    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let r = c
        .post(
            "/v1/databases",
            &json!({"name": "t-left", "pack_toml": LEGAL}),
        )
        .await;
    assert_eq!(
        r.status,
        409,
        "a leftover log is never adopted: {}",
        r.json()
    );
    assert!(!root.join("t-left").join(layout::MARKER).exists());
    server.shutdown().await;
}
