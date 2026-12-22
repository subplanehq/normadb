use std::time::Duration;

use normadb_pack::DomainPack;
use normadb_query::LookupRequest;
use normadb_store::{
    DatabaseStore, Fault, FenceTiming, ObjectStoreClient, RequestKind, WritePermits,
};
use normadb_types::{ErrorDetail, Permission};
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

fn manifests(kind: RequestKind, path: &str, fault: Fault) -> Option<Fault> {
    (kind == RequestKind::Put && path.contains("manifests/")).then_some(fault)
}

async fn settled(db: &DbHandle, id: &BatchId) -> BatchStatus {
    for _ in 0..1000 {
        let status = load_status(db, id).await.unwrap();
        if !status.state.in_flight() {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("batch {id} did not settle");
}

async fn commit(db: &Arc<DbHandle>, id: &BatchId) -> BatchStatus {
    let started = start_commit(db, id, &alice()).await.unwrap();
    assert_eq!((started.state, &started.error), (BatchState::Queued, &None));
    settled(db, id).await
}

fn assert_failed_for_now(status: &BatchStatus) {
    assert_eq!(status.state, BatchState::Open, "{status:?}");
    let code = status.error.as_ref().map(|e| e.code);
    assert_eq!(code, Some(ErrorCode::Unavailable));
}

fn version_row(uri: &str) -> Value {
    json!({"ref": "v", "node": uri, "variant": "en", "text": "text",
           "source": {"uri": "https://example.org", "producer": "test",
                      "producer_version": "1.0"},
           "state": {"valid_from": "2020-01-01", "tier": "machine"}})
}

async fn versions_of(db: &DbHandle, uri: &str) -> usize {
    let read: LookupRequest = serde_json::from_value(json!({
        "uris": [uri], "history": true, "lifecycle": ["proposed", "verified"]
    }))
    .unwrap();
    let seen = db.engine.lookup(&alice(), &read).await.unwrap();
    seen.results[0].as_ref().unwrap().versions.len()
}

async fn log_an_entry(db: &Arc<DbHandle>) {
    let row = json!({"uri": "/s/logged", "kind": "section", "scope": "x"});
    let id = staged(db, InputTable::Nodes, &row).await;
    let batch = load_staged_batch(&db.store, &id).await.unwrap();
    let committer = db.committer().await.unwrap();
    let op = GroupOp::new(batch, alice());
    committer.commit_wal_batch(op).await.unwrap();
}

async fn reserve_ids_of(db: &DbHandle, id: &BatchId) {
    let batch = load_staged_batch(&db.store, id).await.unwrap();
    let committer = db.committer().await.unwrap();
    committer.reserve_ids(estimate_ids(&batch)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_fails_for_now_reopens_its_batch() {
    let (client, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
    let db = database_on(client).await;
    committed(&db, "/s/1").await;
    let id = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
    counts.set_faults(Some(Arc::new(|k, p: &str| manifests(k, p, Fault::Fail))));
    for _ in 0..2 {
        assert_failed_for_now(&commit(&db, &id).await);
        assert!(db.running.lock().is_empty());
    }
    counts.set_faults(None);
    let status = commit(&db, &id).await;
    assert_eq!(
        (status.state, &status.error),
        (BatchState::Committed, &None)
    );
    assert_eq!(versions_of(&db, "/s/1").await, 1);
}

#[test]
fn only_a_conflict_with_a_moving_head_leaves_the_batch_open() {
    let id = BatchId::generate();
    for (rule, state) in [
        ("stale_base", BatchState::Open),
        ("touch_set", BatchState::Open),
        ("pack_changed", BatchState::Open),
        ("expect_tx", BatchState::Rejected),
    ] {
        let mut status = BatchStatus::open(&id);
        let detail = ErrorDetail::rule(rule, "refused");
        status.fail(NormaError::with_details(
            ErrorCode::Conflict,
            "refused",
            vec![detail],
        ));
        assert_eq!(status.state, state, "{rule}");
        assert!(status.error.is_some());
        assert!(status.check_accepts_rows().is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_violation_still_rejects_its_batch() {
    let db = database().await;
    let row = json!({"uri": "/s/1", "kind": "no-such-kind", "scope": "x"});
    let id = staged(&db, InputTable::Nodes, &row).await;
    let status = commit(&db, &id).await;
    assert_eq!(status.state, BatchState::Rejected);
    assert_eq!(start_commit(&db, &id, &alice()).await.unwrap(), status);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_whose_committer_was_fenced_commits_under_the_next_one() {
    let db = database().await;
    committed(&db, "/s/1").await;
    let id = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
    Committer::start(Arc::clone(&db.store), "other")
        .await
        .unwrap();
    let status = commit(&db, &id).await;
    assert_eq!(status.state, BatchState::Open, "{status:?}");
    let code = status.error.map(|e| e.code);
    assert_eq!(code, Some(ErrorCode::NotCommitter));
    assert_eq!(commit(&db, &id).await.state, BatchState::Committed);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_landed_without_an_answer_is_returned_once() {
    for logged in [false, true] {
        let (client, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
        let db = database_on(client).await;
        committed(&db, "/s/1").await;
        if logged {
            log_an_entry(&db).await;
        }
        let id = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
        reserve_ids_of(&db, &id).await;
        let lose = |k, p: &str| manifests(k, p, Fault::LoseResponse);
        counts.set_faults(Some(Arc::new(lose)));
        assert_failed_for_now(&commit(&db, &id).await);
        counts.set_faults(None);
        let (head, _) = db.store.read_head(None).await.unwrap();
        assert!(head.batches.contains(&id), "the commit landed");

        let status = commit(&db, &id).await;
        assert_eq!(status.state, BatchState::Committed, "{status:?}");
        assert_eq!(status.tx, Some(head.tx.get()));
        assert!(status.assigned.versions.contains_key("v"), "{status:?}");
        assert_eq!(versions_of(&db, "/s/1").await, 1);
        let (after, _) = db.store.read_head(None).await.unwrap();
        assert_eq!(after.tx, head.tx, "logged: {logged}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_manifest_that_lands_during_the_next_commit_is_found() {
    for logged in [false, true] {
        let raw = ObjectStoreClient::in_memory("db").unwrap();
        let (client, counts) = raw.counted();
        let db = database_on(client).await;
        committed(&db, "/s/1").await;
        if logged {
            log_an_entry(&db).await;
        }
        let id = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
        reserve_ids_of(&db, &id).await;
        let (base, _) = db.store.read_head(None).await.unwrap();
        let late = layout::manifest_path(base.tx.checked_next().unwrap());

        let lose = |k, p: &str| manifests(k, p, Fault::LoseResponse);
        counts.set_faults(Some(Arc::new(lose)));
        assert_failed_for_now(&commit(&db, &id).await);
        let manifest = raw.get(&late).await.unwrap();
        raw.delete(&late).await.unwrap();

        let (key, body) = (late.clone(), manifest.clone());
        let store = raw.clone();
        counts.set_faults(Some(Arc::new(move |kind, path: &str| {
            if kind == RequestKind::Put && path.ends_with(&key) {
                let landing = store.put_if_absent(&key, body.clone());
                let runtime = tokio::runtime::Handle::current();
                tokio::task::block_in_place(|| runtime.block_on(landing)).unwrap();
            }
            None
        })));
        let status = commit(&db, &id).await;
        counts.set_faults(None);
        assert_eq!(raw.get(&late).await.unwrap(), manifest, "it landed late");
        assert_eq!(status.state, BatchState::Committed, "{logged}: {status:?}");
        let landed = base.tx.checked_next().unwrap().get();
        assert_eq!(status.tx, Some(landed), "logged: {logged}");
        assert_eq!(versions_of(&db, "/s/1").await, 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_batch_builds_and_is_discarded_like_an_open_one() {
    let (client, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
    let db = database_on(client).await;
    committed(&db, "/s/1").await;
    let id = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
    counts.set_faults(Some(Arc::new(|k, p: &str| manifests(k, p, Fault::Fail))));
    assert_failed_for_now(&commit(&db, &id).await);
    counts.set_faults(None);

    let built = build_overlay(&db, &id, &alice()).await.unwrap();
    assert!(built.overlay_ready);
    assert_failed_for_now(&built);
    let read: LookupRequest = serde_json::from_value(json!({
        "uris": ["/s/1"], "overlay": id, "history": true, "lifecycle": ["proposed"]
    }))
    .unwrap();
    let seen = db.engine.lookup(&alice(), &read).await.unwrap();
    assert_eq!(seen.results[0].as_ref().unwrap().versions.len(), 1);

    discard(&db, &id).await.unwrap();
    let gone = load_status(&db, &id).await.unwrap_err();
    assert_eq!(gone.error.code(), ErrorCode::NotFound);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_server_commits_failed_and_interrupted_batches() {
    let raw = ObjectStoreClient::in_memory("db").unwrap();
    let (client, counts) = raw.counted();
    let db = database_on(client).await;
    committed(&db, "/s/1").await;
    committed(&db, "/s/2").await;
    let failed = staged(&db, InputTable::Versions, &version_row("/s/1")).await;
    let interrupted = staged(&db, InputTable::Versions, &version_row("/s/2")).await;
    counts.set_faults(Some(Arc::new(|k, p: &str| manifests(k, p, Fault::Fail))));
    assert_failed_for_now(&commit(&db, &failed).await);
    counts.set_faults(None);
    let mut status = BatchStatus::open(&interrupted);
    status.state = BatchState::Building;
    save_status(&db, &status).await.unwrap();
    drop(db);

    let permits = WritePermits::new(FenceTiming::protocol());
    let fenced = DatabaseStore::new(permits.fence("db", raw));
    let db = Arc::new(DbHandle::new("db", None, Arc::new(fenced), "w2"));
    assert_failed_for_now(&load_status(&db, &failed).await.unwrap());
    for (id, uri) in [(&failed, "/s/1"), (&interrupted, "/s/2")] {
        assert_eq!(commit(&db, id).await.state, BatchState::Committed);
        assert_eq!(versions_of(&db, uri).await, 1);
    }
}
