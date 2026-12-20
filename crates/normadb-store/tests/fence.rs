//! The delete fence: a node's writes need a write permit, renewed by
//! reading `_deleting.json` then `_normadb.json`, and every write is
//! abandoned after its write bound.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{commit_chain, db_id};
use normadb_store::*;
use normadb_types::{DbId, ErrorCode, TimestampUs};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::ObjectStore;

const LOCATION: &str = "memory:///shared/db";

fn timing() -> FenceTiming {
    FenceTiming {
        permit: Duration::from_millis(120),
        write_bound: Duration::from_millis(400),
        slack: Duration::from_millis(20),
    }
}

/// Two clients of one backing store, as two nodes see it.
fn shared() -> (ObjectStoreClient, ObjectStoreClient) {
    let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let a = ObjectStoreClient::new(Arc::clone(&backing), Path::from("db"));
    let b = ObjectStoreClient::new(backing, Path::from("db"));
    (a, b)
}

async fn create(client: &ObjectStoreClient, id: DbId) {
    DatabaseStore::new(client.clone())
        .init_marker(id, TimestampUs(common::T0))
        .await
        .unwrap();
}

async fn erase(client: &ObjectStoreClient) {
    for meta in client.list_prefix("").await.unwrap() {
        if meta.path != layout::MARKER && meta.path != layout::DELETING {
            client.delete(&meta.path).await.unwrap();
        }
    }
    client.delete(layout::MARKER).await.unwrap();
    client.delete(layout::DELETING).await.unwrap();
}

async fn tombstone(client: &ObjectStoreClient) -> Instant {
    assert!(client
        .put_if_absent(layout::DELETING, Bytes::from_static(b"{}"))
        .await
        .unwrap());
    Instant::now()
}

fn refused(r: Result<impl std::fmt::Debug, normadb_types::NormaError>) -> ErrorCode {
    let e = r.unwrap_err();
    assert!(is_write_refused(&e), "{e}");
    e.code()
}

#[tokio::test]
async fn a_second_node_cannot_write_after_a_deletion() {
    let (deleter, other) = shared();
    create(&deleter, db_id()).await;
    let node_b = WritePermits::new(timing());
    let b = node_b.fence(LOCATION, other);
    b.put_overwrite("leases/b.json", Bytes::from_static(b"1"))
        .await
        .unwrap();

    let marked = tombstone(&deleter).await;
    tokio::time::sleep_until((marked + timing().horizon()).into()).await;
    assert_eq!(
        refused(
            b.put_overwrite("leases/b.json", Bytes::from_static(b"2"))
                .await
        ),
        ErrorCode::NotFound,
        "a permit renewed after the tombstone is refused"
    );
    erase(&deleter).await;

    assert_eq!(
        refused(b.put_if_absent("manifests/x.json", Bytes::new()).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        refused(
            node_b
                .fence(LOCATION, b.unfenced())
                .delete("leases/b.json")
                .await
        ),
        ErrorCode::NotFound,
        "a fresh permit finds no database once the tombstone is gone"
    );
    assert!(deleter.list_prefix("").await.unwrap().is_empty());
}

#[tokio::test]
async fn renewal_refuses_a_database_created_again_with_a_new_id() {
    let (creator, other) = shared();
    create(&creator, db_id()).await;
    let node_b = WritePermits::new(timing());
    let b = node_b.fence(LOCATION, other);
    b.put_overwrite("leases/b.json", Bytes::from_static(b"1"))
        .await
        .unwrap();

    erase(&creator).await;
    create(&creator, DbId::generate()).await;
    tokio::time::sleep(timing().permit).await;

    assert_eq!(
        refused(
            b.put_overwrite("leases/b.json", Bytes::from_static(b"2"))
                .await
        ),
        ErrorCode::NotFound
    );
    assert!(b.write_permit().unwrap().is_revoked());
    assert!(creator.get_opt("leases/b.json").await.unwrap().is_none());
    let fresh = node_b.fence(LOCATION, b.unfenced());
    fresh
        .put_overwrite("leases/b.json", Bytes::from_static(b"3"))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_revoked_permit_refuses_every_client_that_shares_it() {
    let (client, _) = shared();
    create(&client, db_id()).await;
    let node = WritePermits::new(timing());
    let first = node.fence(LOCATION, client.clone());
    let orphan = node.fence(LOCATION, client.clone());
    assert!(Arc::ptr_eq(
        first.write_permit().unwrap(),
        orphan.write_permit().unwrap()
    ));
    first.write_permit().unwrap().revoke();
    assert_eq!(
        refused(orphan.put_if_absent("a.json", Bytes::new()).await),
        ErrorCode::NotFound
    );
    let reopened = node.fence(LOCATION, client.clone());
    reopened
        .put_if_absent("a.json", Bytes::new())
        .await
        .unwrap();
    assert_eq!(refused(orphan.delete("a.json").await), ErrorCode::NotFound);
}

#[tokio::test]
async fn a_permit_is_renewed_in_the_background_while_writes_continue() {
    let (client, _) = shared();
    create(&client, db_id()).await;
    let node = WritePermits::new(timing());
    let writer = node.fence(LOCATION, client);
    let until = Instant::now() + timing().permit * 4;
    let mut writes = 0u32;
    while Instant::now() < until {
        writer
            .put_overwrite("leases/w.json", Bytes::from_static(b"1"))
            .await
            .unwrap();
        writes += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(writes > 4);
}

#[derive(Debug)]
struct SlowPublish {
    late: PathBuf,
    pause: Duration,
}

impl LocalWriteProbe for SlowPublish {
    fn observe(&self, step: &LocalWriteStep<'_>) {
        if let LocalWriteStep::FileWritten(staged) = step {
            if staged.starts_with(&self.late) {
                std::thread::sleep(self.pause);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_write_that_outlives_its_bound_is_never_published() {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let probe = Arc::new(SlowPublish {
        late: root.join("late"),
        pause: timing().write_bound + Duration::from_millis(100),
    });
    let client = ObjectStoreClient::local_fs_with_probe(&root, probe).unwrap();
    create(&client, db_id()).await;
    let node = WritePermits::new(timing());
    let fenced = node.fence("file:///db", client.clone());
    let e = fenced
        .put_if_absent("late/x.json", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e}");
    assert!(!is_write_refused(&e), "{e}");
    assert!(client.get_opt("late/x.json").await.unwrap().is_none());
    fenced
        .put_if_absent("on-time.json", Bytes::from_static(b"x"))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_head_this_store_published_is_gone_once_the_log_is_deleted() {
    let store = DatabaseStore::new(ObjectStoreClient::in_memory("db").unwrap());
    commit_chain(&store, 2).await;
    for meta in store.client().list_prefix("").await.unwrap() {
        store.client().delete(&meta.path).await.unwrap();
    }
    let e = store.find_head_tx(None).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotFound, "{e}");
}

#[tokio::test]
async fn a_store_never_writes_into_a_database_created_after_it_opened() {
    let (creator, other) = shared();
    create(&creator, db_id()).await;
    commit_chain(&DatabaseStore::new(creator.clone()), 1).await;
    let node_b = WritePermits::new(timing());
    let opened = DatabaseStore::new(node_b.fence(LOCATION, other.clone()));
    assert_eq!(opened.read_head(None).await.unwrap().0.db_id, db_id());

    erase(&creator).await;
    create(&creator, DbId::generate()).await;

    assert_eq!(
        refused(
            opened
                .client()
                .put_overwrite("leases/b.json", Bytes::from_static(b"1"))
                .await
        ),
        ErrorCode::NotFound,
        "a store opened on the first database is refused by a permit proven for the second"
    );
    assert!(creator.get_opt("leases/b.json").await.unwrap().is_none());
    node_b
        .fence(LOCATION, other)
        .put_overwrite("leases/b.json", Bytes::from_static(b"2"))
        .await
        .unwrap();
}
