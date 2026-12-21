//! The manifest log: atomic commits, head discovery, the hash chain,
//! fencing, timestamp resolution, packs and the small records
//! (spec 03 §1–§3, §12; spec 07 §3–§4).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use futures::stream::{self, BoxStream, StreamExt};
use normadb_pack::DomainPack;
use normadb_store::*;
use normadb_types::{BatchId, CommitKind, DbId, ErrorCode, Sha256, TimestampUs, Tx};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use tokio::sync::Notify;

async fn race_for_tx2(make_store: impl Fn() -> DatabaseStore) {
    let first = make_store();
    let hashes = commit_chain(&first, 1).await;
    let mut tasks = Vec::new();
    for i in 0..24 {
        let store = make_store();
        let h1 = hashes[0];
        tasks.push(tokio::spawn(async move {
            let mut m = manifest(2, Some(h1));
            m.writer.id = format!("racer-{i}");
            (i, store.commit_manifest(&m).await.unwrap())
        }));
    }
    let mut winners = Vec::new();
    for t in tasks {
        let (i, r) = t.await.unwrap();
        if let Some(h) = r {
            winners.push((i, h));
        }
    }
    assert_eq!(winners.len(), 1, "winners: {winners:?}");
    let (i, h) = winners[0];
    let (m, stored_h) = make_store().read_manifest(tx(2)).await.unwrap();
    assert_eq!(stored_h, h);
    assert_eq!(m.writer.id, format!("racer-{i}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn racing_commits_in_memory() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    race_for_tx2(|| DatabaseStore::new(client.clone())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn racing_commits_on_local_fs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    race_for_tx2(|| DatabaseStore::new(ObjectStoreClient::local_fs(&path).unwrap())).await;
}

const FENCING_ROUNDS_ENV: &str = "NORMADB_FENCING_ROUNDS";
const DEFAULT_FENCING_ROUNDS: u64 = 40;

fn fencing_rounds() -> u64 {
    std::env::var(FENCING_ROUNDS_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|n| *n >= 2)
        .unwrap_or(DEFAULT_FENCING_ROUNDS)
}

async fn commit_until(store: DatabaseStore, writer: &'static str, last: u64) -> Vec<(u64, Sha256)> {
    let mut won = Vec::new();
    loop {
        let head = store.find_head_tx(None).await.unwrap().unwrap();
        if head.get() >= last {
            return won;
        }
        let (_, prev) = store.read_manifest(head).await.unwrap();
        let mut m = manifest(head.get() + 1, Some(prev));
        m.writer.id = writer.to_owned();
        if let Some(h) = store.commit_manifest(&m).await.unwrap() {
            won.push((m.tx.get(), h));
        }
        tokio::task::yield_now().await;
    }
}

async fn dual_committers_one_writer_per_tx(make_store: impl Fn() -> DatabaseStore) {
    let last = fencing_rounds();
    commit_chain(&make_store(), 1).await;
    let a = tokio::spawn(commit_until(make_store(), "committer-a", last));
    let b = tokio::spawn(commit_until(make_store(), "committer-b", last));
    let (won_a, won_b) = (a.await.unwrap(), b.await.unwrap());

    let mut owners: BTreeMap<u64, (&str, Sha256)> = BTreeMap::new();
    for (writer, won) in [("committer-a", won_a), ("committer-b", won_b)] {
        for (t, h) in won {
            assert!(
                owners.insert(t, (writer, h)).is_none(),
                "tx {t} was committed by two writers"
            );
        }
    }
    assert_eq!(
        owners.keys().copied().collect::<Vec<_>>(),
        (2..=last).collect::<Vec<_>>()
    );
    let reader = make_store();
    reader.verify_chain(tx(1), tx(last)).await.unwrap();
    for (t, (writer, h)) in &owners {
        let (m, stored) = reader.read_manifest(tx(*t)).await.unwrap();
        assert_eq!(stored, *h);
        assert_eq!(m.writer.id, *writer);
    }

    let (_, prev) = reader.read_manifest(tx(last)).await.unwrap();
    let mut promoted = manifest(last + 1, Some(prev));
    promoted.writer = WriterInfo {
        epoch: 2,
        id: "committer-b".into(),
    };
    let promoted_hash = make_store()
        .commit_manifest(&promoted)
        .await
        .unwrap()
        .unwrap();
    let mut stale = manifest(last + 2, Some(promoted_hash));
    stale.writer.id = "committer-a".into();
    assert_eq!(
        make_store()
            .commit_manifest(&stale)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::NotCommitter
    );
    assert_eq!(reader.find_head_tx(None).await.unwrap(), Some(tx(last + 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_committers_in_memory() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    dual_committers_one_writer_per_tx(|| DatabaseStore::new(client.clone())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_committers_on_local_fs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_owned();
    dual_committers_one_writer_per_tx(|| {
        DatabaseStore::new(ObjectStoreClient::local_fs(&path).unwrap())
    })
    .await;
}

#[tokio::test]
async fn marker_is_written_once() {
    let store = mem_store();
    assert!(is_missing_object(&store.read_marker().await.unwrap_err()));
    let m = store.init_marker(db_id(), TimestampUs(T0)).await.unwrap();
    assert_eq!(m.format, 1);
    let again = store
        .init_marker(db_id(), TimestampUs(T0 + 5))
        .await
        .unwrap();
    assert_eq!(again.created_at, TimestampUs(T0));
    let e = store
        .init_marker(DbId::generate(), TimestampUs(T0))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict);
    assert_eq!(store.read_marker().await.unwrap(), m);
    let raw = store.client().get("_normadb.json").await.unwrap();
    assert_eq!(
        std::str::from_utf8(&raw).unwrap(),
        format!(r#"{{"created_at":{T0},"db_id":"{}","format":1}}"#, db_id())
    );
}

#[derive(Clone, Debug)]
struct LaggingList {
    inner: InMemory,
    armed: Arc<AtomicBool>,
    blind: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl LaggingList {
    fn new() -> Self {
        Self {
            inner: InMemory::new(),
            armed: Arc::new(AtomicBool::new(false)),
            blind: Arc::new(AtomicBool::new(false)),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn blind(&self, on: bool) {
        self.blind.store(on, Ordering::SeqCst);
    }

    fn listing(
        &self,
        listed: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.blind.load(Ordering::SeqCst) {
            stream::empty().boxed()
        } else {
            listed
        }
    }
}

impl std::fmt::Display for LaggingList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("lagging-list")
    }
}

#[async_trait]
impl ObjectStore for LaggingList {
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
        self.listing(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let inner_stream = self.listing(self.inner.list_with_offset(prefix, offset));
        if !self.armed.swap(false, Ordering::SeqCst) {
            return inner_stream;
        }
        let entered = Arc::clone(&self.entered);
        let release = Arc::clone(&self.release);
        stream::once(async move {
            entered.notify_one();
            release.notified().await;
            inner_stream
        })
        .flatten()
        .boxed()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_read_does_not_fall_behind_an_acknowledged_commit() {
    let lagging = Arc::new(LaggingList::new());
    let client = ObjectStoreClient::new(
        Arc::clone(&lagging) as Arc<dyn ObjectStore>,
        Path::from("db"),
    );
    let store = DatabaseStore::new(client);
    let hashes = commit_chain(&store, 1).await;
    lagging.arm();
    let entered = lagging.entered.notified();
    let reader = {
        let store = store.clone();
        tokio::spawn(async move { store.read_head(None).await.unwrap() })
    };
    entered.await;
    let second = manifest(2, Some(hashes[0]));
    let committed = store.commit_manifest(&second).await.unwrap().unwrap();
    lagging.release.notify_one();
    let (head, hash) = reader.await.unwrap();
    assert_eq!(head.tx, tx(2));
    assert_eq!(hash, committed);
}

fn lagging_store(lagging: &Arc<LaggingList>) -> DatabaseStore {
    DatabaseStore::new(ObjectStoreClient::new(
        Arc::clone(lagging) as Arc<dyn ObjectStore>,
        Path::from("db"),
    ))
}

#[tokio::test]
async fn a_listing_that_misses_a_just_written_manifest_never_loses_the_known_head() {
    let lagging = Arc::new(LaggingList::new());
    let writer = lagging_store(&lagging);
    let reader = lagging_store(&lagging);
    let hashes = commit_chain(&writer, 2).await;
    let now = std::time::Instant::now;
    assert_eq!(
        reader.latest_head(now()).await.unwrap().unwrap().0.tx,
        tx(2)
    );

    let third = writer
        .commit_manifest(&manifest(3, Some(hashes[1])))
        .await
        .unwrap()
        .unwrap();
    lagging.blind(true);
    let (head, sha) = writer.latest_head(now()).await.unwrap().unwrap();
    assert_eq!((head.tx, sha), (tx(3), third));
    assert_eq!(writer.find_head_tx(None).await.unwrap(), Some(tx(3)));
    assert_eq!(writer.read_head(None).await.unwrap().0.tx, tx(3));
    assert_eq!(
        writer.read_head(Some((tx(3), third))).await.unwrap().1,
        third
    );
    assert_eq!(
        reader.latest_head(now()).await.unwrap().unwrap().0.tx,
        tx(2)
    );
    assert_eq!(reader.find_head_tx(None).await.unwrap(), Some(tx(2)));

    lagging.blind(false);
    assert_eq!(
        reader.latest_head(now()).await.unwrap().unwrap().0.tx,
        tx(3)
    );

    for meta in writer.client().list_prefix("").await.unwrap() {
        writer.client().delete(&meta.path).await.unwrap();
    }
    lagging.blind(true);
    for store in [&writer, &reader] {
        let e = store.latest_head(now()).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::NotFound, "{e}");
    }
}

#[cfg(feature = "request-counts")]
#[tokio::test]
async fn a_head_confirmed_since_the_request_began_is_served_without_listing() {
    let (client, counts) = ObjectStoreClient::in_memory("db").unwrap().counted();
    let store = DatabaseStore::new(client);
    let hashes = commit_chain(&store, 2).await;
    let before = std::time::Instant::now();
    counts.take();
    assert_eq!(
        store.latest_head(before).await.unwrap().unwrap().0.tx,
        tx(2)
    );
    let listed = counts.take();
    assert_eq!(
        (listed.list, listed.get, listed.head),
        (1, 0, 0),
        "{listed:?}"
    );
    assert_eq!(
        store.latest_head(before).await.unwrap().unwrap().0.tx,
        tx(2)
    );
    assert_eq!(counts.take().requests(), 0);

    let committed = std::time::Instant::now();
    store
        .commit_manifest(&manifest(3, Some(hashes[1])))
        .await
        .unwrap()
        .unwrap();
    counts.take();
    assert_eq!(
        store.latest_head(committed).await.unwrap().unwrap().0.tx,
        tx(3)
    );
    assert_eq!(counts.take().requests(), 0);

    let (head, _) = store.read_head(None).await.unwrap();
    assert_eq!(head.tx, tx(3));
    let probed = counts.take();
    assert_eq!(
        (probed.list, probed.get, probed.head),
        (1, 0, 1),
        "{probed:?}"
    );
}

#[tokio::test]
async fn head_discovery_with_stale_or_missing_hint() {
    let store = mem_store();
    assert_eq!(store.find_head_tx(None).await.unwrap(), None);
    assert_eq!(
        store.read_head(None).await.unwrap_err().code(),
        ErrorCode::NotFound
    );
    let hashes = commit_chain(&store, 5).await;
    assert_eq!(store.read_head_hint().await.unwrap(), Some(tx(5)));
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));

    store
        .client()
        .put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":2}"))
        .await
        .unwrap();
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));
    assert_eq!(store.find_head_tx(Some(tx(4))).await.unwrap(), Some(tx(5)));

    store.client().delete("_head.json").await.unwrap();
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));

    store
        .client()
        .put_overwrite("_head.json", Bytes::from_static(b"not json"))
        .await
        .unwrap();
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));

    store
        .client()
        .put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":99}"))
        .await
        .unwrap();
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));

    store
        .client()
        .put_if_absent("manifests/00000000000000000009.json.tmp", Bytes::new())
        .await
        .unwrap();
    assert_eq!(store.find_head_tx(None).await.unwrap(), Some(tx(5)));

    let (head, h) = store.read_head(None).await.unwrap();
    assert_eq!(head.tx, tx(5));
    assert_eq!(h, hashes[4]);
    let (head, _) = store.read_head(Some((tx(2), hashes[1]))).await.unwrap();
    assert_eq!(head.tx, tx(5));
    let (head, _) = store.read_head(Some((tx(5), hashes[4]))).await.unwrap();
    assert_eq!(head.tx, tx(5));
    let e = store
        .read_head(Some((tx(2), Sha256::digest(b"wrong"))))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = store
        .read_head(Some((tx(5), Sha256::digest(b"wrong"))))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = store
        .read_head(Some((tx(7), Sha256::digest(b"x"))))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
}

#[tokio::test]
async fn hash_chain_verification() {
    let store = mem_store();
    let hashes = commit_chain(&store, 6).await;
    let chain = store.verify_chain(tx(1), tx(6)).await.unwrap();
    assert_eq!(chain.iter().map(|(_, h)| *h).collect::<Vec<_>>(), hashes);
    assert_eq!(chain.last().unwrap().0, tx(6));

    let raw = store
        .client()
        .get("manifests/00000000000000000003.json")
        .await
        .unwrap();
    assert_eq!(Sha256::digest(&raw), hashes[2]);
    assert_eq!(raw[0], b'{');
    assert!(!raw.contains(&b'\n'));
}

/// Tamper with stored manifests behind the store's back (fresh stores, so
/// no manifest cache) and check that every reader path refuses them.
#[tokio::test]
async fn tampered_chains_are_refused() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let hashes = commit_chain(&DatabaseStore::new(client.clone()), 4).await;
    let key = |n: u64| format!("manifests/{n:020}.json");
    let fresh = || DatabaseStore::new(client.clone());

    let (mut m3, _) = fresh().read_manifest(tx(3)).await.unwrap();
    m3.summary.state_changes = 999;
    client.delete(&key(3)).await.unwrap();
    client
        .put_if_absent(&key(3), Bytes::from(m3.to_canonical_bytes().unwrap()))
        .await
        .unwrap();
    let e = fresh().verify_chain(tx(1), tx(4)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert!(e.message().contains("prev_sha256"), "{e}");
    let e = fresh().read_head(None).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    let e = fresh()
        .read_head(Some((tx(2), hashes[1])))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    fresh().verify_chain(tx(1), tx(3)).await.unwrap();

    let client = ObjectStoreClient::in_memory("db").unwrap();
    let fresh = || DatabaseStore::new(client.clone());
    let store = fresh();
    let mut hashes = Vec::new();
    for t in 1..=4 {
        let mut m = manifest(t, hashes.last().copied());
        m.writer.epoch = if t >= 3 { 2 } else { 1 };
        hashes.push(store.commit_manifest(&m).await.unwrap().unwrap());
    }
    let mut stale = manifest(5, Some(hashes[3]));
    stale.writer.epoch = 1;
    assert_eq!(
        store.commit_manifest(&stale).await.unwrap_err().code(),
        ErrorCode::NotCommitter
    );
    client
        .put_if_absent(&key(5), Bytes::from(stale.to_canonical_bytes().unwrap()))
        .await
        .unwrap();
    let e = fresh().read_head(None).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert!(e.message().contains("writer.epoch"), "{e}");
    let e = fresh()
        .read_head(Some((tx(4), hashes[3])))
        .await
        .unwrap_err();
    assert!(e.message().contains("writer.epoch"), "{e}");
    let e = fresh().verify_chain(tx(1), tx(5)).await.unwrap_err();
    assert!(e.message().contains("writer.epoch"), "{e}");

    client.delete(&key(5)).await.unwrap();
    let mut early = manifest(5, Some(hashes[3]));
    early.writer.epoch = 2;
    early.committed_at = TimestampUs(T0);
    assert_eq!(
        fresh().commit_manifest(&early).await.unwrap_err().code(),
        ErrorCode::InvalidRequest
    );
    client
        .put_if_absent(&key(5), Bytes::from(early.to_canonical_bytes().unwrap()))
        .await
        .unwrap();
    let e = fresh().verify_chain(tx(1), tx(5)).await.unwrap_err();
    assert!(e.message().contains("committed_at"), "{e}");

    client.delete(&key(5)).await.unwrap();
    let mut broken = manifest(5, Some(Sha256::digest(b"elsewhere")));
    broken.writer.epoch = 2;
    client
        .put_if_absent(&key(5), Bytes::from(broken.to_canonical_bytes().unwrap()))
        .await
        .unwrap();
    let e = fresh().verify_chain(tx(4), tx(5)).await.unwrap_err();
    assert!(e.message().contains("prev_sha256"), "{e}");

    client.delete(&key(5)).await.unwrap();
    let mut wrong = manifest(6, Some(hashes[3]));
    wrong.writer.epoch = 2;
    client
        .put_if_absent(&key(5), Bytes::from(wrong.to_canonical_bytes().unwrap()))
        .await
        .unwrap();
    let e = fresh().read_manifest(tx(5)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);

    client.delete(&key(5)).await.unwrap();
    client.delete(&key(3)).await.unwrap();
    let e = fresh().verify_chain(tx(1), tx(4)).await.unwrap_err();
    assert!(e.message().contains("gap"), "{e}");

    client
        .put_if_absent(&key(3), Bytes::from_static(b"{not json"))
        .await
        .unwrap();
    assert_eq!(
        fresh().read_manifest(tx(3)).await.unwrap_err().code(),
        ErrorCode::Corrupt
    );
}

#[tokio::test]
async fn commit_requires_a_valid_predecessor() {
    let store = mem_store();
    let e = store
        .commit_manifest(&manifest(2, Some(Sha256::digest(b"x"))))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict);
    let hashes = commit_chain(&store, 1).await;
    let e = store
        .commit_manifest(&manifest(2, Some(Sha256::digest(b"x"))))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    assert!(store
        .client()
        .get_opt("manifests/00000000000000000002.json")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store.commit_manifest(&manifest(1, None)).await.unwrap(),
        Some(hashes[0]),
        "a retried create that finds its own bytes is the commit"
    );
    let mut other = manifest(1, None);
    other.writer.id = "another-writer".into();
    assert_eq!(store.commit_manifest(&other).await.unwrap(), None);
    let mut m2 = manifest(2, Some(hashes[0]));
    m2.writer.epoch = 2;
    m2.kind = CommitKind::Epoch;
    assert!(store.commit_manifest(&m2).await.unwrap().is_some());
    assert_eq!(
        store.commit_manifest(&m2).await.unwrap(),
        None,
        "an epoch manifest counts only for the start that created it"
    );
}

#[tokio::test]
async fn timestamp_resolution() {
    let store = mem_store();
    assert_eq!(
        store
            .resolve_tx_at_timestamp(TimestampUs(T0))
            .await
            .unwrap(),
        None
    );
    let mut hashes: Vec<Sha256> = Vec::new();
    for t in 1..=37u64 {
        let mut m = manifest(t, hashes.last().copied());
        if (20..=22).contains(&t) {
            m.committed_at = TimestampUs(T0 + 20_000_000);
        }
        hashes.push(store.commit_manifest(&m).await.unwrap().unwrap());
    }
    let at = |s: i64| TimestampUs(T0 + s);
    let r = |ts| {
        let store = store.clone();
        async move { store.resolve_tx_at_timestamp(ts).await.unwrap() }
    };
    assert_eq!(r(at(0)).await, None);
    assert_eq!(r(at(999_999)).await, None);
    assert_eq!(r(at(1_000_000)).await, Some(tx(1)));
    assert_eq!(r(at(1_500_000)).await, Some(tx(1)));
    assert_eq!(r(at(17_000_000)).await, Some(tx(17)));
    assert_eq!(r(at(20_000_000)).await, Some(tx(22)));
    assert_eq!(r(at(22_999_999)).await, Some(tx(22)));
    assert_eq!(r(at(23_000_000)).await, Some(tx(23)));
    assert_eq!(r(at(37_000_000)).await, Some(tx(37)));
    assert_eq!(r(TimestampUs(i64::MAX)).await, Some(tx(37)));
}

fn legal_pack() -> DomainPack {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../packs/legal.pack.toml");
    DomainPack::parse(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[tokio::test]
async fn pack_write_read_and_verify() {
    let client = ObjectStoreClient::in_memory("db").unwrap();
    let store = DatabaseStore::new(client.clone());
    let pack = legal_pack();
    let path = store.write_pack_if_absent(&pack).await.unwrap();
    assert_eq!(path, format!("packs/{}.toml", pack.hash().to_hex()));
    assert_eq!(path, pack.storage_path());
    assert_eq!(store.write_pack_if_absent(&pack).await.unwrap(), path);
    assert_eq!(
        &client.get(&path).await.unwrap()[..],
        pack.toml().as_bytes()
    );

    let pack_ref = PackRef {
        id: pack.id().to_owned(),
        version: pack.version().to_owned(),
        sha256: pack.hash(),
        path: path.clone(),
    };
    let fresh = || DatabaseStore::new(client.clone());
    let back = fresh().read_pack(&pack_ref).await.unwrap();
    assert_eq!(back.hash(), pack.hash());
    assert_eq!(back.toml(), pack.toml());

    let edited = pack
        .toml()
        .replace("version = \"1.0.0\"", "version = \"1.0.1\"");
    client.delete(&path).await.unwrap();
    client
        .put_if_absent(&path, Bytes::from(edited.into_bytes()))
        .await
        .unwrap();
    let e = fresh().read_pack(&pack_ref).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt);
    assert_eq!(
        fresh()
            .write_pack_if_absent(&pack)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Corrupt
    );

    let commented = format!("# a comment\n{}", pack.toml());
    client.delete(&path).await.unwrap();
    client
        .put_if_absent(&path, Bytes::from(commented.into_bytes()))
        .await
        .unwrap();
    fresh().read_pack(&pack_ref).await.unwrap();

    let mut bad = pack_ref.clone();
    bad.path = "packs/legal.toml".into();
    assert_eq!(
        fresh().read_pack(&bad).await.unwrap_err().code(),
        ErrorCode::Corrupt
    );
    let mut bad = pack_ref.clone();
    bad.id = "clinical".into();
    assert_eq!(
        fresh().read_pack(&bad).await.unwrap_err().code(),
        ErrorCode::Corrupt
    );
    client.delete(&path).await.unwrap();
    assert!(is_missing_object(
        &fresh().read_pack(&pack_ref).await.unwrap_err()
    ));
}

#[tokio::test]
async fn views_round_trip_and_verify() {
    let store = mem_store();
    let hashes = commit_chain(&store, 1).await;
    let mut m2 = manifest(2, Some(hashes[0]));
    m2.next.segment_id = 2;
    let seg = normadb_types::SegmentId::new(1).unwrap();
    m2.segments.push(SegmentEntry {
        id: seg,
        level: 0,
        tx_min: tx(2),
        tx_max: tx(2),
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![CanonicalFileRef {
            table: "versions".into(),
            format: "parquet".into(),
            path: normadb_store::layout::canonical_path(seg, "versions").unwrap(),
            rows: 10,
            size: 5,
            sha256: Sha256::digest(b"12345"),
        }],
        index: vec![],
        patch: None,
        digests: None,
    });
    let h2 = m2.sha256().unwrap();
    let view = ViewDocument::from_manifest(&m2, h2);
    store.write_view(&view).await.unwrap();
    store.write_view(&view).await.unwrap();
    assert_eq!(store.commit_manifest(&m2).await.unwrap(), Some(h2));
    assert_eq!(store.read_view(tx(2)).await.unwrap(), view);
    assert_eq!(store.read_view_verified(tx(2)).await.unwrap(), view);
    assert_eq!(view.tables["versions"][0].rows, 10);
    let mut other = view.clone();
    other.tables.clear();
    assert_eq!(
        store.write_view(&other).await.unwrap_err().code(),
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn leases_pins_gc_and_staging() {
    let store = mem_store();
    commit_chain(&store, 3).await;

    let lease = ReaderLease {
        reader_id: "q-7f3a".into(),
        tx_min: tx(2),
        written_at: TimestampUs(T0),
    };
    let meta = store.write_lease(&lease).await.unwrap();
    let mut renewed = lease.clone();
    renewed.tx_min = tx(3);
    let meta2 = store.write_lease(&renewed).await.unwrap();
    assert!(meta2.last_modified >= meta.last_modified);
    let leases = store.list_leases().await.unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].lease, renewed);
    let store_now = meta2.last_modified;
    assert!(!leases[0].is_expired(store_now));
    assert!(leases[0].is_expired(TimestampUs(store_now.0 + 301_000_000)));
    assert_eq!(
        store.read_lease("q-7f3a").await.unwrap().unwrap().lease,
        renewed
    );
    store.delete_lease("q-7f3a").await.unwrap();
    assert!(store.read_lease("q-7f3a").await.unwrap().is_none());
    assert!(store
        .write_lease(&ReaderLease {
            reader_id: "../x".into(),
            ..lease
        })
        .await
        .is_err());

    let pin = CommitPin {
        pin_id: "audit-2026-q4".into(),
        tx: tx(2),
        created_by: "alice@example.org".into(),
        reason: "regulatory audit".into(),
        created_at: TimestampUs(T0),
        expires_at: None,
    };
    assert!(store.create_pin(&pin).await.unwrap());
    assert!(!store.create_pin(&pin).await.unwrap());
    let future = CommitPin {
        pin_id: "future".into(),
        tx: tx(9),
        ..pin.clone()
    };
    assert_eq!(
        store.create_pin(&future).await.unwrap_err().code(),
        ErrorCode::InvalidRequest
    );
    assert_eq!(store.list_pins().await.unwrap(), vec![pin.clone()]);
    assert_eq!(store.read_pin("audit-2026-q4").await.unwrap(), Some(pin));
    store.delete_pin("audit-2026-q4").await.unwrap();
    assert!(store.list_pins().await.unwrap().is_empty());

    let plan = GcPlan {
        tx: tx(3),
        planned_at: TimestampUs(T0),
        files: vec!["segments/0000000000000001/canonical/nodes.parquet".into()],
    };
    assert!(store.write_gc_plan(&plan).await.unwrap());
    assert!(!store.write_gc_plan(&plan).await.unwrap());
    assert_eq!(store.read_gc_plan(tx(3)).await.unwrap(), Some(plan));
    let plans = store.list_gc_plans().await.unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].0, tx(3));
    store.delete_gc_plan(tx(3)).await.unwrap();
    assert_eq!(store.read_gc_plan(tx(3)).await.unwrap(), None);

    let b1 = BatchId::generate();
    let b2 = BatchId::generate();
    assert!(store
        .put_staging_file(&b1, "records.ndjson", Bytes::from_static(b"{}"))
        .await
        .unwrap());
    assert!(store
        .put_staging_file(&b1, "vectors/body.bin", Bytes::from_static(b"v"))
        .await
        .unwrap());
    assert!(!store
        .put_staging_file(&b1, "records.ndjson", Bytes::from_static(b"x"))
        .await
        .unwrap());
    assert!(store
        .put_staging_file(&b2, "records.ndjson", Bytes::from_static(b"{}"))
        .await
        .unwrap());
    assert_eq!(
        &store.get_staging_file(&b1, "records.ndjson").await.unwrap()[..],
        b"{}"
    );
    assert_eq!(store.list_staging(&b1).await.unwrap().len(), 2);
    let mut expect = vec![b1.clone(), b2.clone()];
    expect.sort();
    assert_eq!(store.list_staging_batches().await.unwrap(), expect);
    assert_eq!(store.delete_staging(&b1).await.unwrap(), 2);
    assert_eq!(store.list_staging_batches().await.unwrap(), vec![b2]);
}

#[tokio::test]
async fn prepared_manifest_commits_identical_bytes_and_hash() {
    let store = mem_store();
    let h1 = store
        .commit_manifest(&manifest(1, None))
        .await
        .unwrap()
        .unwrap();
    let m2 = manifest(2, Some(h1));
    let prepared = PreparedManifest::new(m2.clone()).unwrap();
    assert_eq!(prepared.sha256(), m2.sha256().unwrap());
    assert_eq!(
        prepared.bytes().as_ref(),
        m2.to_canonical_bytes().unwrap().as_slice()
    );
    assert_eq!(
        store.commit_prepared_manifest(&prepared).await.unwrap(),
        Some(prepared.sha256())
    );
    let (head, sha) = store.read_head(None).await.unwrap();
    assert_eq!(head.tx, tx(2));
    assert_eq!(sha, prepared.sha256());
    assert_eq!(*head, m2);
}

#[tokio::test]
async fn head_hint_write_keeps_a_later_stored_hint() {
    let store = mem_store();
    store
        .client()
        .put_overwrite("_head.json", Bytes::from_static(b"{\"tx\":9}"))
        .await
        .unwrap();
    store.write_head_hint(tx(5)).await.unwrap();
    assert_eq!(store.read_head_hint().await.unwrap(), Some(tx(9)));
}
#[tokio::test]
async fn immutable_files_are_create_if_absent() {
    let store = mem_store();
    let f = store
        .put_immutable(
            "changes/00000000000000000002.parquet",
            Bytes::from_static(b"abc"),
        )
        .await
        .unwrap();
    assert_eq!(f.size, 3);
    assert_eq!(f.sha256, Sha256::digest(b"abc"));
    store
        .put_immutable(
            "changes/00000000000000000002.parquet",
            Bytes::from_static(b"abc"),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .put_immutable(
                "changes/00000000000000000002.parquet",
                Bytes::from_static(b"abd")
            )
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Conflict
    );
    assert_eq!(
        store.read_file(&f).await.unwrap(),
        Bytes::from_static(b"abc")
    );
    let _ = Tx::MIN;
}
