//! WAL flush cost and byte-for-byte equivalence from delta-only builds.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use futures::stream::BoxStream;
use normadb_maint::{
    execute_wal_flush, select_wal_flush_plan, verify, VerifyCheck, WalFlushTrigger,
};
use normadb_pack::DomainPack;
use normadb_query::QueryEngine;
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::TimestampUs;
use normadb_write::build::segment::{load_segment_data, LoadScope};
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::{create_database, estimate_ids, Committer, GroupOp};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use parking_lot::Mutex;
use serde_json::json;
use tokio::sync::oneshot;

async fn flush_all(db: &Db) {
    let head = db.head().await;
    let Some(plan) = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now())
    else {
        return;
    };
    execute_wal_flush(&db.c, &plan).await.unwrap();
}

fn section(i: usize) -> B {
    let uri = format!("/s/reg/{i}");
    B::new()
        .node(&uri, "statute_section", json!({"issuer": "agency"}))
        .vp(
            "v",
            &uri,
            &format!("Rule {i} on wages and hours."),
            json!({}),
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_reads_only_the_delta_it_flushes_and_rebuilds_byte_identically() {
    let db = db(LEGAL).await;
    for i in 0..12 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
        flush_all(&db).await;
    }
    let b = section(12);
    db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
        .await
        .unwrap();
    let head = db.head().await;
    assert_eq!(head.segments.len(), 12);
    db.store.cache().clear_ring();
    let before = db.store.cache().metrics().misses;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    execute_wal_flush(&db.c, &plan).await.unwrap();
    let reads = db.store.cache().metrics().misses - before;
    assert!(
        reads <= 8,
        "flushing one entry read {reads} cold files with {} live segments",
        head.segments.len()
    );
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_and_a_concurrent_commit_both_survive_and_keep_their_order() {
    let db = db(LEGAL).await;
    for i in 0..3 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
    }
    let head = db.head().await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    let b = section(3);
    let (flushed, committed) = tokio::join!(
        execute_wal_flush(&db.c, &plan),
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
    );
    flushed.unwrap();
    committed.unwrap();
    let after = db.head().await;
    assert_eq!(after.wal.len(), 1, "only the concurrent entry stays");
    assert_eq!(after.segments.len(), 1);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_flushes_commit_one_output_and_conflict_the_other() {
    let db = db(LEGAL).await;
    for i in 0..3 {
        let b = section(i);
        db.c.commit_wal_batch(GroupOp::new(b.0, alice()))
            .await
            .unwrap();
    }
    let head = db.head().await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    let (a, b) = tokio::join!(
        execute_wal_flush(&db.c, &plan),
        execute_wal_flush(&db.c, &plan)
    );
    let conflicts = usize::from(
        a.as_ref()
            .is_err_and(|e| e.code() == normadb_types::ErrorCode::Conflict),
    ) + usize::from(
        b.as_ref()
            .is_err_and(|e| e.code() == normadb_types::ErrorCode::Conflict),
    );
    assert_eq!(conflicts, 1, "a={a:?} b={b:?}");
    let after = db.head().await;
    assert!(after.wal.is_empty());
    assert_eq!(after.segments.len(), 1);
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_of_an_erased_node_keeps_the_rebuilt_sidecars_identical() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/p/node", "statute_section", json!({"holder": "Ada"}))
            .vp("v", "/p/node", "Rule about wages.", json!({}))
            .node("/p/other", "statute_section", json!({}))
            .vp("w", "/p/other", "Another rule.", json!({})))
        .await;
    db.c.commit_wal_batch(GroupOp::new(
        B::new().vp("x", "/p/node", "Amended rule.", json!({})).0,
        alice(),
    ))
    .await
    .unwrap();
    let node = o.assigned.nodes["/p/node"];
    db.c.commit_wal_batch(GroupOp::new(
        B::new().erase("node", u64::from(node.get()), false).0,
        alice(),
    ))
    .await
    .unwrap();
    flush_all(&db).await;
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}

async fn flushed_sidecar_bytes(db: &Db) -> Vec<u8> {
    let head = db.head().await;
    let seg = head.segments.iter().max_by_key(|s| s.id).unwrap();
    let mut out = Vec::new();
    for f in &seg.index {
        out.extend_from_slice(&db.store.client().get(&f.path).await.unwrap());
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_scrubs_a_context_node_erased_in_a_later_segment() {
    for kind in ["node_attrs", "node"] {
        let db = db(LEGAL).await;
        let o = db
            .ok(&B::new()
                .node(
                    "/p/secret-node",
                    "statute_section",
                    json!({"issuer": "Ada Lovelace-Byron"}),
                )
                .vp("v", "/p/secret-node", "Rule about wages.", json!({})))
            .await;
        let node = o.assigned.nodes["/p/secret-node"];
        db.ok(&B::new().erase(kind, u64::from(node.get()), false))
            .await;
        assert_eq!(db.head().await.segments.len(), 2);
        let uri = if kind == "node" {
            normadb_types::erased_node_uri(node)
        } else {
            "/p/secret-node".to_owned()
        };
        db.c.commit_wal_batch(GroupOp::new(
            B::new().vp("x", &uri, "Amended rule.", json!({})).0,
            alice(),
        ))
        .await
        .unwrap();
        flush_all(&db).await;
        let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
        assert!(report.passed, "{kind}: {report:#?}");
        let bytes = flushed_sidecar_bytes(&db).await;
        let leaked = |needle: &[u8]| bytes.windows(needle.len()).any(|w| w == needle);
        assert!(
            !leaked(b"Ada Lovelace-Byron"),
            "{kind}: erased attrs leaked"
        );
        if kind == "node" {
            assert!(!leaked(b"/p/secret-node"), "{kind}: erased uri leaked");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_scrubs_a_context_node_erased_by_a_segment_between_its_entries() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(
                "/p/secret-node",
                "statute_section",
                json!({"issuer": "Ada Lovelace-Byron"}),
            )
            .vp("v", "/p/secret-node", "Rule about wages.", json!({})))
        .await;
    let node = o.assigned.nodes["/p/secret-node"];
    db.c.commit_wal_batch(GroupOp::new(section(0).0, alice()))
        .await
        .unwrap();
    let erase = B::new().erase("node_attrs", u64::from(node.get()), false);
    let reservation = db.c.reserve_ids(estimate_ids(&erase.0)).await.unwrap();
    let head = db.head().await;
    let snap = db.c.snapshot().await.unwrap();
    let req = SegmentBuilder::new()
        .build_batch_with_snapshot(
            &db.store,
            &erase.0,
            head.tx,
            head.tx.checked_next().unwrap(),
            reservation,
            &alice(),
            &snap,
        )
        .await
        .unwrap();
    drop(snap);
    db.c.commit_request(req).await.unwrap();
    let head = db.head().await;
    assert_eq!((head.segments.len(), head.wal.len()), (2, 1));
    db.c.commit_wal_batch(GroupOp::new(
        B::new()
            .vp("x", "/p/secret-node", "Amended rule.", json!({}))
            .0,
        alice(),
    ))
    .await
    .unwrap();
    flush_all(&db).await;
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
    let bytes = flushed_sidecar_bytes(&db).await;
    assert!(!bytes
        .windows(b"Ada Lovelace-Byron".len())
        .any(|w| w == b"Ada Lovelace-Byron"));
}

type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// An in-memory store that, once armed, holds the next segment write until
/// released.
#[derive(Clone, Debug)]
struct PausingStore {
    inner: Arc<InMemory>,
    armed: Arc<Mutex<Option<Pause>>>,
}

impl std::fmt::Display for PausingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PausingStore({})", self.inner)
    }
}

impl PausingStore {
    async fn hold(&self, location: &Path) {
        if !location.as_ref().contains("segments/") {
            return;
        }
        let armed = self.armed.lock().take();
        if let Some((reached, release)) = armed {
            reached.send(()).unwrap();
            release.await.unwrap();
        }
    }
}

#[async_trait]
impl ObjectStore for PausingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.hold(location).await;
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.hold(location).await;
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_committed_while_a_flush_builds_never_reaches_its_segment() {
    let paused = PausingStore {
        inner: Arc::new(InMemory::new()),
        armed: Arc::default(),
    };
    let store = Arc::new(DatabaseStore::new(ObjectStoreClient::new(
        Arc::new(paused.clone()),
        Path::from("db"),
    )));
    let pack = DomainPack::parse(LEGAL).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let db = Db {
        c: Committer::start(Arc::clone(&store), "writer-1")
            .await
            .unwrap(),
        engine: QueryEngine::new(Arc::clone(&store)).with_today(today()),
        store,
        pack,
    };
    let secret = "Ada Lovelace-Byron sealed wage rule.";
    let written =
        db.c.commit_wal_batch(GroupOp::new(
            B::new()
                .node("/p/sealed", "statute_section", json!({}))
                .vp("v", "/p/sealed", secret, json!({}))
                .0,
            alice(),
        ))
        .await
        .unwrap();
    let version = written.assigned.versions["v"];
    let head = db.head().await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    let (reached, building) = oneshot::channel();
    let (release, held) = oneshot::channel();
    *paused.armed.lock() = Some((reached, held));
    let erase = async {
        building.await.unwrap();
        db.c.commit_wal_batch(GroupOp::new(
            B::new().erase("version", version.get(), false).0,
            alice(),
        ))
        .await
        .unwrap();
        release.send(()).unwrap();
    };
    let (flushed, ()) = tokio::join!(execute_wal_flush(&db.c, &plan), erase);
    let added = flushed.unwrap().added.unwrap();
    let head = db.head().await;
    let seg = head.segments.iter().find(|s| s.id == added).unwrap();
    let data = load_segment_data(&db.store, seg, LoadScope::All)
        .await
        .unwrap();
    assert!(
        data.text_blocks
            .iter()
            .all(|b| !b.text.contains("Lovelace")),
        "erased text reached the flushed segment: {:?}",
        data.text_blocks
    );
    assert!(data.passages.is_empty(), "{:?}", data.passages);
    let live: Vec<String> = head
        .segments
        .iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect();
    let keys: Vec<ObjectMeta> =
        futures::StreamExt::collect::<Vec<_>>(paused.inner.list(Some(&Path::from("db/segments"))))
            .await
            .into_iter()
            .collect::<object_store::Result<_>>()
            .unwrap();
    for k in keys {
        let rel = k.location.as_ref().trim_start_matches("db/");
        assert!(
            live.iter().any(|p| p == rel) || !rel.contains("canonical/"),
            "an uncommitted flush output stayed: {rel}"
        );
    }
    let report = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
