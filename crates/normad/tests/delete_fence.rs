//! Deleting a database with its data behind the write fence: nothing any
//! node holds can write once the deletion returned, whether it is another
//! node or an evicted handle's committer, even into a database created
//! again at the same location; a holder that never lets go does not stall
//! the deletion, and a deletion resumed after an interruption waits the
//! fence again. Writes that must land resend after a refusal that carries
//! `Retry-After`, since the test write bound is far below a loaded disk's.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{quick_fence, standard_tokens, start, static_config, Client, LEGAL};
use normad::{DbRootConfig, ServerConfig};
use normadb_store::{is_write_refused, layout, DatabaseStore, ObjectStoreClient};
use normadb_types::{BatchId, Identity, Permission};
use normadb_write::build::{BatchMetadata, StagedBatch};
use normadb_write::commit::GroupOp;
use serde_json::{json, Value};

const DEADLINE: Duration = Duration::from_secs(20);

fn root_config(root: &Path) -> ServerConfig {
    let mut config = static_config(standard_tokens());
    let mut db_root = DbRootConfig::new(format!("file://{}", root.display()));
    db_root.allow_delete = true;
    config.db_root = Some(db_root);
    config.fence_timing_override = Some(quick_fence());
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

fn late_write(db: &str) -> GroupOp {
    let mut batch = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "late"));
    batch
        .nodes
        .push(serde_json::from_value(node("/us/ny/lab/late")["nodes"][0].clone()).unwrap());
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        [db],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    GroupOp::new(batch, who)
}

async fn delete(c: &Client, db: &str) -> Value {
    let path = format!("/v1/databases/{db}");
    let body = json!({"confirm_database": db, "delete_data": true});
    tokio::time::timeout(DEADLINE, c.send_json("DELETE", &path, &body))
        .await
        .expect("the deletion completes")
        .ok(200)
}

async fn create(c: &Client, db: &str) -> Value {
    c.post("/v1/databases", &json!({"name": db, "pack_toml": LEGAL}))
        .await
        .ok(201)
}

#[tokio::test(flavor = "multi_thread")]
async fn another_node_cannot_write_after_a_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let a = start(root_config(root)).await;
    let b = start(root_config(root)).await;
    let ca = Client::new(a.addr(), Some("alice-token"));
    let cb = Client::new(b.addr(), Some("alice-token"));
    create(&ca, "t-two").await;
    cb.post_keyed("/v1/db/t-two/mutate", &node("/us/ny/lab/b1"), "b1")
        .await
        .ok(200);

    delete(&ca, "t-two").await;
    assert_eq!(files_under(&root.join("t-two")), 0);

    let late = cb.post("/v1/db/t-two/mutate", &node("/us/ny/lab/b2")).await;
    assert_eq!(late.status, 404, "{}", late.json());
    assert_eq!(cb.get("/v1/db/t-two/head").await.status, 404);
    assert_eq!(
        files_under(&root.join("t-two")),
        0,
        "nothing the other node held reappears"
    );
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_created_again_refuses_the_old_one_s_writer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let a = start(root_config(root)).await;
    let b = start(root_config(root)).await;
    let ca = Client::new(a.addr(), Some("alice-token"));
    let cb = Client::new(b.addr(), Some("alice-token"));
    let old = create(&ca, "t-again").await;
    cb.post_keyed("/v1/db/t-again/mutate", &node("/us/ny/lab/b1"), "b1")
        .await
        .ok(200);

    delete(&ca, "t-again").await;
    let fresh = create(&ca, "t-again").await;
    assert_ne!(fresh["db_id"], old["db_id"]);
    let head = ca.get("/v1/db/t-again/head").await.ok(200);

    let late = cb
        .post("/v1/db/t-again/mutate", &node("/us/ny/lab/b2"))
        .await;
    assert_eq!(late.status, 404, "{}", late.json());
    assert_eq!(
        ca.get("/v1/db/t-again/head").await.ok(200),
        head,
        "the new database is untouched"
    );
    let reopened = cb.get("/v1/db/t-again/head").await.ok(200);
    assert_eq!(reopened["db_id"], fresh["db_id"]);
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_evicted_handle_s_committer_cannot_write_after_a_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut config = root_config(root);
    config.max_open_databases = Some(1);
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    create(&c, "t-orphan").await;
    c.post_keyed("/v1/db/t-orphan/mutate", &node("/us/ny/lab/n1"), "n1")
        .await
        .ok(200);
    let handle = server.state().database("t-orphan").unwrap();
    let orphan = handle.committer().await.unwrap();
    drop(handle);
    create(&c, "t-other").await;
    assert!(
        !server.state().is_open("t-orphan"),
        "the handle is evicted while its committer lives on"
    );

    delete(&c, "t-orphan").await;
    assert_eq!(files_under(&root.join("t-orphan")), 0, "no object survives");
    let fresh = create(&c, "t-orphan").await;
    let files = files_under(&root.join("t-orphan"));
    let late = orphan.commit_wal_batch(late_write("t-orphan")).await;
    assert!(
        late.as_ref().is_err_and(is_write_refused),
        "the orphaned committer is refused by the permit: {late:?}"
    );
    drop(orphan);
    assert_eq!(
        files_under(&root.join("t-orphan")),
        files,
        "nothing the orphan held lands in the database created at its location"
    );
    let head = c.get("/v1/db/t-orphan/head").await.ok(200);
    assert_eq!(head["db_id"], fresh["db_id"]);
    assert_eq!(head["tx"], fresh["tx"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deletion_completes_while_a_holder_never_lets_go() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut config = root_config(root);
    config.request_timeout_secs = 0;
    let server = start(config).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    create(&c, "t-hang").await;
    c.post_keyed("/v1/db/t-hang/mutate", &node("/us/ny/lab/n1"), "n1")
        .await
        .ok(200);
    let held = server.state().database("t-hang").unwrap();

    delete(&c, "t-hang").await;
    assert_eq!(files_under(&root.join("t-hang")), 0);
    create(&c, "t-other").await;
    drop(held);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_deletion_waits_the_fence_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let store = DatabaseStore::new(ObjectStoreClient::local_fs(root.join("t-resume")).unwrap());
    normadb_write::commit::create_database(
        &store,
        &normadb_pack::DomainPack::parse(LEGAL).unwrap(),
        None,
        "seeder",
    )
    .await
    .unwrap();
    store
        .client()
        .put_if_absent(
            layout::DELETING,
            bytes::Bytes::from_static(br#"{"format":1,"started_at":1,"principal":"cut"}"#),
        )
        .await
        .unwrap();

    let server = start(root_config(root)).await;
    let c = Client::new(server.addr(), Some("alice-token"));
    let started = Instant::now();
    let resumed = delete(&c, "t-resume").await;
    assert_eq!(resumed["resumed"], true);
    assert!(
        started.elapsed() >= quick_fence().horizon(),
        "a resumed deletion waits the whole horizon, not just what was left of it"
    );
    assert_eq!(files_under(&root.join("t-resume")), 0);
    server.shutdown().await;
}
