use std::time::Duration;

use normadb_pack::DomainPack;
use normadb_query::LookupRequest;
use normadb_store::{DatabaseStore, FenceTiming, ObjectStoreClient, RequestKind, WritePermits};
use normadb_types::Permission;
use normadb_write::build::staging::{save_batch_meta, save_upload_part};
use normadb_write::build::{BatchMetadata, InputTable};
use normadb_write::commit::GroupOp;
use serde_json::{json, Value};

use super::*;

const KT: &str = include_str!("../../../normadb-write/tests/common/kt.pack.toml");

async fn database() -> Arc<DbHandle> {
    database_on(ObjectStoreClient::in_memory("db").unwrap()).await
}

async fn database_on(client: ObjectStoreClient) -> Arc<DbHandle> {
    let pack = DomainPack::parse(KT).unwrap();
    let store = DatabaseStore::new(client.clone());
    normadb_write::commit::create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let permits = WritePermits::new(FenceTiming::protocol());
    let fenced = DatabaseStore::new(permits.fence("db", client));
    Arc::new(DbHandle::new("db", None, Arc::new(fenced), "w"))
}

fn alice() -> Identity {
    Identity::new(
        "alice",
        "human",
        Vec::<String>::new(),
        ["db"],
        [Permission::Read, Permission::Write],
    )
    .unwrap()
}

async fn staged(db: &DbHandle, table: InputTable, row: &Value) -> BatchId {
    let id = BatchId::generate();
    save_batch_meta(&db.store, &BatchMetadata::new(id.clone(), "test"))
        .await
        .unwrap();
    save_status(db, &BatchStatus::open(&id)).await.unwrap();
    let ndjson = "application/x-ndjson";
    let row = row.to_string();
    save_upload_part(&db.store, &id, table, 0, ndjson, row.as_bytes())
        .await
        .unwrap();
    id
}

async fn committed(db: &Arc<DbHandle>, uri: &str) -> BatchId {
    let row = json!({"uri": uri, "kind": "section", "scope": "x"});
    let id = staged(db, InputTable::Nodes, &row).await;
    start_commit(db, &id, &alice()).await.unwrap();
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

#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_built_while_a_commit_lands_can_be_read() {
    let (client, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
    let db = database_on(client).await;
    committed(&db, "/s/1").await;
    let version = |text: &str| {
        json!({"ref": text, "node": "/s/1", "variant": "en", "text": text,
               "source": {"uri": "https://example.org", "producer": "test",
                          "producer_version": "1.0"},
               "state": {"valid_from": "2020-01-01", "tier": "machine"}})
    };
    let overlay = staged(&db, InputTable::Versions, &version("overlay")).await;
    let other = staged(&db, InputTable::Versions, &version("other")).await;
    let other = load_staged_batch(&db.store, &other).await.unwrap();

    let (reached, mut staging_listed) = tokio::sync::mpsc::unbounded_channel();
    let armed = parking_lot::Mutex::new(None);
    let staging = layout::staging_dir(&overlay);
    let listings = Arc::clone(&counts);
    counts.set_faults(Some(Arc::new(move |kind, path: &str| {
        if path.contains(&staging) {
            if kind == RequestKind::Get {
                *armed.lock() = Some(listings.hold_next_list());
            } else if kind == RequestKind::List {
                let _ = reached.send(armed.lock().take());
            }
        }
        None
    })));
    let building = tokio::spawn({
        let (db, overlay) = (Arc::clone(&db), overlay.clone());
        async move { build_overlay(&db, &overlay, &alice()).await }
    });
    let hold = tokio::time::timeout(Duration::from_secs(10), staging_listed.recv())
        .await
        .expect("the build lists its staged rows after the flush")
        .unwrap()
        .unwrap();
    counts.set_faults(None);
    let committer = db.committer().await.unwrap();
    committer
        .commit_wal_batch(GroupOp::new(other, alice()))
        .await
        .unwrap();
    assert!(hold.release());
    let status = building.await.unwrap().unwrap();
    assert!(status.overlay_ready);

    let read: LookupRequest = serde_json::from_value(json!({
        "uris": ["/s/1"], "overlay": overlay, "history": true,
        "lifecycle": ["proposed", "verified"]
    }))
    .unwrap();
    let seen = db.engine.lookup(&alice(), &read).await.unwrap();
    assert_eq!(seen.results[0].as_ref().unwrap().versions.len(), 2);
}
