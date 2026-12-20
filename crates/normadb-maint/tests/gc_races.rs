//! Garbage collection racing pin creation, and collection on a node whose
//! clock runs ahead of the object store's.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use common::*;
use futures::stream::{BoxStream, StreamExt};
use normadb_maint::{
    compact_all, create_pin, execute_compaction, gc_plan, gc_run, gc_sweep, get_pin, store_now,
    CLOCK_LEASE,
};
use normadb_pack::DomainPack;
use normadb_store::{
    is_missing_object, DatabaseStore, ObjectStoreClient, ReaderLease, LEASE_TTL_SECS,
};
use normadb_types::{DbSettings, ErrorCode, TimestampUs, Tx};
use normadb_write::commit::{create_database, Committer};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use serde_json::json;
use tokio::sync::Notify;

const SEC: i64 = 1_000_000;

/// Holds the first segment-file delete until released.
#[derive(Debug, Default)]
struct Gate {
    armed: AtomicBool,
    reached: Notify,
    release: Notify,
}

impl Gate {
    async fn pass(&self, location: &Path) {
        if location.as_ref().contains("/segments/") && self.armed.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }
}

/// An in-memory store whose clock runs `behind` the processes' clocks and
/// whose first segment-file delete can be held at a [`Gate`].
#[derive(Debug)]
struct Racy {
    inner: InMemory,
    behind: chrono::TimeDelta,
    gate: Arc<Gate>,
}

impl Racy {
    fn new(behind_secs: i64) -> Self {
        Self {
            inner: InMemory::new(),
            behind: chrono::TimeDelta::seconds(behind_secs),
            gate: Arc::new(Gate::default()),
        }
    }

    fn shift(&self, mut meta: ObjectMeta) -> ObjectMeta {
        meta.last_modified -= self.behind;
        meta
    }
}

impl fmt::Display for Racy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Racy({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Racy {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut got = self.inner.get_opts(location, options).await?;
        got.meta = self.shift(got.meta);
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let gate = Arc::clone(&self.gate);
        let held = locations
            .then(move |location| {
                let gate = Arc::clone(&gate);
                async move {
                    if let Ok(path) = &location {
                        gate.pass(path).await;
                    }
                    location
                }
            })
            .boxed();
        self.inner.delete_stream(held)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let behind = self.behind;
        self.inner
            .list(prefix)
            .map(move |m| {
                m.map(|mut m| {
                    m.last_modified -= behind;
                    m
                })
            })
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let behind = self.behind;
        self.inner
            .list_with_offset(prefix, offset)
            .map(move |m| {
                m.map(|mut m| {
                    m.last_modified -= behind;
                    m
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut listed = self.inner.list_with_delimiter(prefix).await?;
        listed.objects = listed.objects.into_iter().map(|m| self.shift(m)).collect();
        Ok(listed)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A database on `racy` with no retention and no grace, so that only
/// leases and pins keep an old commit's files and a plan is due as soon as
/// it is written.
async fn racy_db(racy: &Arc<Racy>) -> Db {
    let client = ObjectStoreClient::new(Arc::clone(racy) as Arc<dyn ObjectStore>, Path::from("db"));
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(LEGAL).unwrap();
    let settings = DbSettings {
        retention_secs: 0,
        grace_secs: 0,
        ..DbSettings::default()
    };
    create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let engine = normadb_query::QueryEngine::new(Arc::clone(&store)).with_today(today());
    Db {
        store,
        c,
        pack,
        engine,
    }
}

/// Three delta segments, then a full compaction: returns the commit before
/// the compaction and its (now obsolete) segment files.
async fn obsolete_commit(db: &Db) -> (Tx, BTreeSet<String>) {
    for i in 0..3 {
        let uri = format!("/s/{i}");
        db.ok(&B::new().node(&uri, "statute_section", json!({})).vp(
            &format!("v{i}"),
            &uri,
            &format!("Rule {i} on wages."),
            json!({}),
        ))
        .await;
    }
    let old = db.head().await;
    execute_compaction(&db.c, &compact_all(&old).unwrap())
        .await
        .unwrap();
    let live: BTreeSet<String> = db
        .head()
        .await
        .segments
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect();
    let obsolete: BTreeSet<String> = old
        .segments
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .filter(|f| !live.contains(f))
        .collect();
    assert!(!obsolete.is_empty());
    (old.tx, obsolete)
}

async fn exists(db: &Db, path: &str) -> bool {
    match db.store.client().head(path).await {
        Ok(_) => true,
        Err(e) if is_missing_object(&e) => false,
        Err(e) => panic!("{e:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_created_while_a_sweep_deletes_its_files_is_refused() {
    let racy = Arc::new(Racy::new(0));
    let db = racy_db(&racy).await;
    let (old_tx, obsolete) = obsolete_commit(&db).await;

    racy.gate.armed.store(true, Ordering::SeqCst);
    let sweeping = {
        let store = Arc::clone(&db.store);
        tokio::spawn(async move { gc_run(&store).await })
    };
    racy.gate.reached.notified().await;
    for f in &obsolete {
        assert!(exists(&db, f).await, "the sweep has not deleted {f} yet");
    }
    let pinned = create_pin(&db.store, "late", old_tx, "alice", "audit", None).await;
    racy.gate.release.notify_one();
    let swept = sweeping.await.unwrap().unwrap();

    for f in &obsolete {
        assert!(swept.deleted.contains(f), "{f} was planned and is due");
    }
    match pinned {
        Ok(pin) => panic!("pin {pin:?} acknowledged while its files were being deleted"),
        Err(e) => assert_eq!(e.code(), ErrorCode::ReplayUnavailable, "{e:?}"),
    }
    assert_eq!(
        get_pin(&db.store, "late").await.unwrap_err().code(),
        ErrorCode::NotFound,
        "a refused pin is deleted again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_created_before_a_sweep_starts_keeps_its_files() {
    let racy = Arc::new(Racy::new(0));
    let db = racy_db(&racy).await;
    let (old_tx, obsolete) = obsolete_commit(&db).await;

    create_pin(&db.store, "early", old_tx, "alice", "audit", None)
        .await
        .unwrap();
    let swept = gc_run(&db.store).await.unwrap();
    for f in &obsolete {
        assert!(!swept.deleted.contains(f));
        assert!(exists(&db, f).await, "{f} is pinned");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gc_on_a_node_ahead_of_the_store_keeps_leases_and_leased_files() {
    let ahead_secs = 2 * LEASE_TTL_SECS;
    let racy = Arc::new(Racy::new(ahead_secs));
    let db = racy_db(&racy).await;
    let (old_tx, obsolete) = obsolete_commit(&db).await;
    let lease = db
        .store
        .write_lease(&ReaderLease {
            reader_id: "q-1".into(),
            tx_min: old_tx,
            written_at: TimestampUs::now(),
        })
        .await
        .unwrap();
    let node_now = TimestampUs::now();
    assert!(
        node_now.0 - lease.last_modified.0 > LEASE_TTL_SECS * SEC,
        "by the node's clock the lease has expired"
    );

    let swept = gc_run(&db.store).await.unwrap();
    let store_now_after = store_now(&db.store).await.unwrap();
    assert!(
        store_now_after.0 - lease.last_modified.0 < LEASE_TTL_SECS * SEC,
        "by the store's clock the lease is live"
    );
    for f in &obsolete {
        assert!(!swept.deleted.contains(f));
        assert!(exists(&db, f).await, "{f} is leased by q-1");
    }
    assert!(!swept.deleted.contains(&"leases/q-1.json".to_owned()));
    assert!(db.store.read_lease("q-1").await.unwrap().is_some());
    assert!(db.store.read_lease(CLOCK_LEASE).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_is_due_by_the_grace_of_its_own_head() {
    let db = db(LEGAL).await;
    let (_, obsolete) = obsolete_commit(&db).await;
    let head = db.head().await;
    let grace = i64::try_from(head.settings.grace_secs).unwrap();
    let retention = i64::try_from(head.settings.retention_secs).unwrap();
    let far = TimestampUs(TimestampUs::now().0 + (retention + 60) * SEC);
    let plan = gc_plan(&db.store, far).await.unwrap();
    assert!(obsolete.iter().all(|f| plan.plan.files.contains(f)));

    db.c.commit_settings(DbSettings {
        grace_secs: 0,
        ..head.settings.clone()
    })
    .await
    .unwrap();
    let early = gc_sweep(&db.store, TimestampUs(far.0 + SEC), false)
        .await
        .unwrap();
    assert_eq!(early.plans_pending, vec![head.tx]);
    for f in &obsolete {
        assert!(!early.deleted.contains(f));
        assert!(exists(&db, f).await, "{f}: its plan is not due yet");
    }
    let due = gc_sweep(&db.store, TimestampUs(far.0 + grace * SEC), false)
        .await
        .unwrap();
    assert_eq!(due.plans_completed, vec![head.tx]);
    for f in &obsolete {
        assert!(due.deleted.contains(f), "{f}");
    }
}
