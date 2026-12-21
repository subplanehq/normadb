use std::time::Duration;

use normadb_pack::DomainPack;
use normadb_store::{DatabaseStore, FenceTiming, ObjectStoreClient, WritePermits};
use normadb_types::Permission;
use normadb_write::build::staging::{save_batch_meta, save_upload_part};
use normadb_write::build::{BatchMetadata, InputTable};

use super::*;

const KT: &str = include_str!("../../../normadb-write/tests/common/kt.pack.toml");

async fn database() -> Arc<DbHandle> {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let pack = DomainPack::parse(KT).unwrap();
    let store = DatabaseStore::new(client.clone());
    normadb_write::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let permits = WritePermits::new(FenceTiming::protocol());
    let fenced = DatabaseStore::new(permits.fence("db", client));
    Arc::new(DbHandle::new("db", None, Arc::new(fenced), "w"))
}

async fn committed(db: &Arc<DbHandle>, uri: &str) -> BatchId {
    let who = Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap();
    let id = BatchId::generate();
    save_batch_meta(&db.store, &BatchMetadata::new(id.clone(), "test"))
        .await
        .unwrap();
    save_status(db, &BatchStatus::open(&id)).await.unwrap();
    let row = format!(r#"{{"uri": "{uri}", "kind": "section", "scope": "x"}}"#);
    let ndjson = "application/x-ndjson";
    save_upload_part(&db.store, &id, InputTable::Nodes, 0, ndjson, row.as_bytes())
        .await
        .unwrap();
    start_commit(db, &id, &who).await.unwrap();
    for _ in 0..1000 {
        if db.running.lock().is_empty() {
            return id;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("batch {id} did not finish");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_final_status_is_kept_in_the_store_and_not_in_memory() {
    let db = database().await;
    for n in 0..3 {
        let uri = format!("/s/{n}");
        let id = committed(&db, &uri).await;
        assert!(db.batches.lock().is_empty(), "{uri} is still in memory");
        let status = load_status(&db, &id).await.unwrap();
        assert_eq!(status.state, BatchState::Committed);
        assert!(status.assigned.nodes.contains_key(&uri), "{status:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_final_status_the_store_refused_stays_in_memory() {
    let db = database().await;
    let id = BatchId::generate();
    let mut status = BatchStatus::open(&id);
    status.state = BatchState::Committed;
    db.store.client().write_permit().unwrap().revoke();
    assert!(save_status(&db, &status).await.is_err());
    assert_eq!(load_status(&db, &id).await.unwrap(), status);
}
