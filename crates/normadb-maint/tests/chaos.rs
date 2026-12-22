//! Chaos, crash-recovery and dual-committer race tests (Wave H2A).
//!
//! A deterministic [`FaultInjectingStore`] wraps any `object_store` backend
//! and fires programmable faults:
//!
//! * **fail before**: the operation never reaches the inner store and the
//!   caller gets `object_store::Error::Generic` (a request that never left);
//! * **lost response**: a `Put` / `PutIfAbsent` runs on the inner store and
//!   succeeds, then the caller gets `object_store::Error::Generic` (the
//!   network dropped right after S3 persisted the object);
//! * **retried after loss**: a `PutIfAbsent` runs on the inner store and
//!   succeeds, then the caller gets `AlreadyExists` (the client retried the
//!   lost request and the store answered that the key is taken).
//!
//! Every scenario ends with all five `verify` checks (chain, files,
//! rebuild, invariants, oracle) passing:
//!
//! 1. a lost `put_if_absent` response on an ingest manifest: neither a lost
//!    nor a duplicated commit, on an idempotent retry and on a fresh
//!    committer; a retried create that finds its own manifest is the commit;
//! 2. two committers racing over the same database (in memory with faults,
//!    and over HTTP S3: the in-process `MockS3Server`, or a live endpoint
//!    from `NORMADB_S3_ENDPOINT`), also through WAL group commit, where the
//!    two writers keep fencing each other for `NORMADB_FENCING_ROUNDS`
//!    groups and only the newest epoch's holder ever commits;
//! 3. a crash mid segment upload leaves orphan files that GC reclaims;
//! 4. a crash on the compaction manifest leaves the head untouched; a
//!    clean re-run and GC recover;
//! 5. a crash mid GC sweep leaves live data untouched; a re-run finishes;
//! 6. reader leases hold GC off older commits until released or expired;
//! 7. a failed manifest create after a WAL upload leaves an invisible orphan
//!    that a retry skips and GC sweeps;
//! 8. a lost response to a WAL manifest replays the original outcome and
//!    recovers `changes/` from `wal/<id>.parquet`; a retried create that
//!    finds its own manifest commits once;
//! 9. a crash mid WAL flush (segment upload, lost flush manifest) recovers
//!    idempotently and resurrects nothing;
//! 10. a single flipped bit in `wal/<id>.parquet` or its `.patch.nrmx` fails
//!     closed, and the patch is rebuilt from the canonical rows.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use futures::stream::{self, BoxStream, StreamExt};
use normadb_canonical::{batches_to_rows, CanonicalFormat, ChangeRow, ParquetFormat};
use normadb_maint::{
    check_exact_replay, compact_all, compute_liveness, execute_compaction, execute_wal_flush,
    gc_plan, gc_sweep, plan_wal_flush, select_wal_flush_plan, verify, GcPlanReport, GcSweepReport,
    LeaseManager, VerifyCheck, VerifyReport, WalFlushTrigger,
};
use normadb_pack::DomainPack;
use normadb_query::{LookupRequest, QueryEngine};
use normadb_store::s3_mock::{MockS3Server, MOCK_ACCESS_KEY, MOCK_REGION, MOCK_SECRET_KEY};
use normadb_store::{
    is_missing_object, layout, BackoffConfig, DatabaseStore, FileRef, Manifest, ObjectStoreClient,
    ReaderLease, RetryConfig, SegmentEntry,
};
use normadb_types::{DbSettings, ErrorCode, Result, Sha256, TimestampUs, Tx};
use normadb_write::build::segment::load_wal_data;
use normadb_write::build::{DatabaseSnapshot, SegmentBuilder, SupersessionPolicy};
use normadb_write::commit::{
    create_database, estimate_ids, rebuild_wal_delta_patch, CommitOutcome, Committer,
    GroupCommitOutcome, GroupOp, StageOptions, IDEMPOTENCY_MISMATCH_RULE,
};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use parking_lot::Mutex;
use serde_json::{json, Value};

const SEC: i64 = 1_000_000;

/// An object-store operation, as the fault rules see it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Op {
    /// Unconditional write.
    Put,
    /// Create-if-absent (`PutMode::Create`).
    PutIfAbsent,
    /// `get`, `head` and range reads.
    Get,
    /// Delete (one per path of `delete_stream`).
    Delete,
    /// Listings.
    List,
}

/// What a firing rule does.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Mode {
    /// Fail without touching the inner store.
    FailBefore,
    /// Run the write on the inner store, then fail to the caller.
    LostResponse,
    /// Run the write on the inner store, then answer `AlreadyExists`.
    RetriedAfterLoss,
}

/// A programmable fault: among operations of a kind in `ops` whose path
/// contains `path_contains` (and whose payload contains `payload_contains`,
/// when set), let the first `skip` through and fire on the next `times`.
#[derive(Clone, Debug)]
struct Rule {
    label: &'static str,
    ops: Vec<Op>,
    path_contains: String,
    payload_contains: Option<String>,
    skip: usize,
    times: usize,
    mode: Mode,
}

impl Rule {
    fn new(label: &'static str, mode: Mode, ops: &[Op], path_contains: &str) -> Self {
        Self {
            label,
            ops: ops.to_vec(),
            path_contains: path_contains.to_owned(),
            payload_contains: None,
            skip: 0,
            times: 1,
            mode,
        }
    }

    fn fail_before(label: &'static str, ops: &[Op], path_contains: &str) -> Self {
        Self::new(label, Mode::FailBefore, ops, path_contains)
    }

    fn lost_response(label: &'static str, ops: &[Op], path_contains: &str) -> Self {
        Self::new(label, Mode::LostResponse, ops, path_contains)
    }

    fn retried_after_loss(label: &'static str, ops: &[Op], path_contains: &str) -> Self {
        Self::new(label, Mode::RetriedAfterLoss, ops, path_contains)
    }

    fn payload(mut self, needle: &str) -> Self {
        self.payload_contains = Some(needle.to_owned());
        self
    }

    fn skip(mut self, n: usize) -> Self {
        self.skip = n;
        self
    }

    fn times(mut self, n: usize) -> Self {
        self.times = n;
        self
    }
}

/// A fault that fired.
#[derive(Clone, Debug)]
struct Fired {
    label: &'static str,
    op: Op,
    path: String,
    mode: Mode,
    /// For a lost response: whether the inner write succeeded.
    inner_ok: Option<bool>,
}

#[derive(Debug, Default)]
struct FaultState {
    rules: Vec<Rule>,
    fired: Vec<Fired>,
}

/// An `ObjectStore` wrapper that injects deterministic faults; see the
/// module docs. Cheap to clone; clones share rules and history.
#[derive(Clone, Debug)]
struct FaultInjectingStore {
    inner: Arc<dyn ObjectStore>,
    state: Arc<Mutex<FaultState>>,
    ops: Arc<AtomicU64>,
}

impl fmt::Display for FaultInjectingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultInjectingStore({})", self.inner)
    }
}

fn injected(op: Op, path: &str, label: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultInjectingStore",
        source: format!("injected fault {label:?} on {op:?} {path}").into(),
    }
}

fn payload_bytes(p: &PutPayload) -> Vec<u8> {
    p.iter().flat_map(|b| b.iter().copied()).collect()
}

impl FaultInjectingStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            state: Arc::default(),
            ops: Arc::default(),
        }
    }

    fn add(&self, rule: Rule) {
        self.state.lock().rules.push(rule);
    }

    fn clear(&self) {
        self.state.lock().rules.clear();
    }

    fn fired(&self) -> Vec<Fired> {
        self.state.lock().fired.clone()
    }

    fn fired_with(&self, label: &str) -> Vec<Fired> {
        self.fired()
            .into_iter()
            .filter(|f| f.label == label)
            .collect()
    }

    /// The rule that fires on this operation, if any (consumes it).
    fn check(&self, op: Op, path: &str, payload: Option<&[u8]>) -> Option<(Mode, &'static str)> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        let mut st = self.state.lock();
        for r in &mut st.rules {
            if r.times == 0 || !r.ops.contains(&op) || !path.contains(&r.path_contains) {
                continue;
            }
            if let Some(needle) = &r.payload_contains {
                let Some(p) = payload else { continue };
                if !p.windows(needle.len()).any(|w| w == needle.as_bytes()) {
                    continue;
                }
            }
            if r.skip > 0 {
                r.skip -= 1;
                continue;
            }
            r.times -= 1;
            let (mode, label) = (r.mode, r.label);
            if mode == Mode::FailBefore {
                st.fired.push(Fired {
                    label,
                    op,
                    path: path.to_owned(),
                    mode,
                    inner_ok: None,
                });
            }
            return Some((mode, label));
        }
        drop(st);
        None
    }

    fn record_lost(&self, label: &'static str, op: Op, path: &str, inner_ok: bool) {
        self.record(label, op, path, Mode::LostResponse, inner_ok);
    }

    fn record(&self, label: &'static str, op: Op, path: &str, mode: Mode, inner_ok: bool) {
        self.state.lock().fired.push(Fired {
            label,
            op,
            path: path.to_owned(),
            mode,
            inner_ok: Some(inner_ok),
        });
    }
}

#[async_trait]
impl ObjectStore for FaultInjectingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let op = if matches!(opts.mode, PutMode::Create) {
            Op::PutIfAbsent
        } else {
            Op::Put
        };
        let bytes = payload_bytes(&payload);
        match self.check(op, location.as_ref(), Some(&bytes)) {
            None => self.inner.put_opts(location, payload, opts).await,
            Some((Mode::FailBefore, label)) => Err(injected(op, location.as_ref(), label)),
            Some((Mode::LostResponse, label)) => {
                let r = self.inner.put_opts(location, payload, opts).await;
                self.record_lost(label, op, location.as_ref(), r.is_ok());
                Err(injected(op, location.as_ref(), label))
            }
            Some((Mode::RetriedAfterLoss, label)) => {
                let r = self.inner.put_opts(location, payload, opts).await;
                let mode = Mode::RetriedAfterLoss;
                self.record(label, op, location.as_ref(), mode, r.is_ok());
                r?;
                Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: format!("injected fault {label:?}: the retried create found the key")
                        .into(),
                })
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if let Some((_, label)) = self.check(Op::Put, location.as_ref(), None) {
            return Err(injected(Op::Put, location.as_ref(), label));
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if let Some((_, label)) = self.check(Op::Get, location.as_ref(), None) {
            return Err(injected(Op::Get, location.as_ref(), label));
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        if let Some((_, label)) = self.check(Op::Get, location.as_ref(), None) {
            return Err(injected(Op::Get, location.as_ref(), label));
        }
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let me = self.clone();
        locations
            .then(move |loc| {
                let me = me.clone();
                async move {
                    let loc = loc?;
                    let fault = me.check(Op::Delete, loc.as_ref(), None);
                    if let Some((Mode::FailBefore, label)) = fault {
                        return Err(injected(Op::Delete, loc.as_ref(), label));
                    }
                    let one = stream::once(futures::future::ready(Ok(loc.clone()))).boxed();
                    let r = me
                        .inner
                        .delete_stream(one)
                        .next()
                        .await
                        .unwrap_or(Ok(loc.clone()));
                    if let Some((Mode::LostResponse, label)) = fault {
                        me.record_lost(label, Op::Delete, loc.as_ref(), r.is_ok());
                        return Err(injected(Op::Delete, loc.as_ref(), label));
                    }
                    r
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let p = prefix.map(|p| p.as_ref().to_owned()).unwrap_or_default();
        if let Some((_, label)) = self.check(Op::List, &p, None) {
            let e = injected(Op::List, &p, label);
            return stream::once(futures::future::ready(Err(e))).boxed();
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let p = prefix.map(|p| p.as_ref().to_owned()).unwrap_or_default();
        if let Some((_, label)) = self.check(Op::List, &p, None) {
            let e = injected(Op::List, &p, label);
            return stream::once(futures::future::ready(Err(e))).boxed();
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let p = prefix.map(|p| p.as_ref().to_owned()).unwrap_or_default();
        if let Some((_, label)) = self.check(Op::List, &p, None) {
            return Err(injected(Op::List, &p, label));
        }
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

/// Zero retention and zero grace: GC may collect anything the head (and
/// any lease or pin) does not reference, at once.
fn zero_gc_settings() -> DbSettings {
    DbSettings {
        retention_secs: 0,
        grace_secs: 0,
        ..DbSettings::default()
    }
}

/// A database over `client` with [`zero_gc_settings`].
async fn db_over(client: ObjectStoreClient, pack_toml: &str) -> Db {
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(pack_toml).unwrap();
    create_database(&store, &pack, Some(zero_gc_settings()), "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    Db {
        store,
        c,
        pack,
        engine,
    }
}

/// An in-memory database behind a [`FaultInjectingStore`].
async fn fault_db(pack_toml: &str) -> (Db, FaultInjectingStore) {
    let faults = FaultInjectingStore::new(Arc::new(InMemory::new()));
    let client = ObjectStoreClient::new(Arc::new(faults.clone()), Path::from("db"));
    (db_over(client, pack_toml).await, faults)
}

/// A store over the same objects with empty caches (a fresh process).
fn fresh_store(db: &Db) -> Arc<DatabaseStore> {
    Arc::new(DatabaseStore::new(db.store.client().clone()))
}

/// Runs all five checks and asserts each passed and examined something.
async fn assert_verified(store: &Arc<DatabaseStore>) -> VerifyReport {
    let r = verify(store, &VerifyCheck::ALL).await.unwrap();
    assert_eq!(r.checks.len(), 5);
    for c in &r.checks {
        assert!(c.passed, "{:?} failed: {:#?}", c.check, c.issues);
        assert!(c.checked > 0, "{:?} checked nothing", c.check);
    }
    assert!(r.passed);
    r
}

/// Both phases of GC at "now" (grace 0 makes the plan due at once).
async fn run_gc(store: &DatabaseStore) -> Result<(GcPlanReport, GcSweepReport)> {
    run_gc_at(store, TimestampUs::now()).await
}

async fn run_gc_at(
    store: &DatabaseStore,
    now: TimestampUs,
) -> Result<(GcPlanReport, GcSweepReport)> {
    let plan = gc_plan(store, now).await?;
    let sweep = gc_sweep(store, now, false).await?;
    Ok((plan, sweep))
}

async fn exists(store: &DatabaseStore, path: &str) -> bool {
    match store.client().head(path).await {
        Ok(_) => true,
        Err(e) if is_missing_object(&e) => false,
        Err(e) => panic!("head {path}: {e:?}"),
    }
}

fn files_of(segs: &[SegmentEntry]) -> BTreeSet<String> {
    segs.iter()
        .flat_map(|s| s.files().map(|f| f.path))
        .collect()
}

/// The files of `files` under `segments/` (no patches).
fn under_segments(files: &BTreeSet<String>) -> BTreeSet<String> {
    files
        .iter()
        .filter(|f| f.starts_with("segments/"))
        .cloned()
        .collect()
}

/// Every object under `segments/`.
async fn segment_objects(store: &DatabaseStore) -> BTreeSet<String> {
    store
        .client()
        .list_prefix(layout::SEGMENTS)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect()
}

/// The `tx` of every manifest in the log.
async fn manifest_txs(store: &DatabaseStore) -> Vec<u64> {
    store
        .client()
        .list_prefix(layout::MANIFESTS)
        .await
        .unwrap()
        .iter()
        .filter_map(|m| layout::parse_manifest_tx(&m.path))
        .map(Tx::get)
        .collect()
}

/// Asserts the manifest chain is `1..=head` with no gap.
async fn assert_contiguous(store: &DatabaseStore) -> u64 {
    let txs = manifest_txs(store).await;
    let head = *txs.last().unwrap();
    assert_eq!(txs, (1..=head).collect::<Vec<_>>(), "manifest log has gaps");
    head
}

/// For every batch ID in the log, the commits that name it.
async fn batch_commits(store: &DatabaseStore) -> BTreeMap<String, Vec<u64>> {
    let mut out: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for t in manifest_txs(store).await {
        let (m, _) = store.read_manifest_arc(Tx::new(t).unwrap()).await.unwrap();
        for b in &m.batches {
            out.entry(b.as_str().to_owned()).or_default().push(t);
        }
    }
    out
}

/// Asserts every batch of `batches` is committed exactly once.
async fn assert_exactly_once(store: &DatabaseStore, batches: &[&B]) {
    let commits = batch_commits(store).await;
    for b in batches {
        let txs = commits.get(b.id().as_str());
        assert_eq!(
            txs.map(Vec::len),
            Some(1),
            "batch {} committed at {txs:?}",
            b.id().as_str()
        );
    }
}

/// A batch creating one statute section with one version and passage.
fn node_batch(tag: &str, i: usize) -> B {
    let uri = format!("/{tag}/{i}");
    let text = format!("Rule {tag} {i} on wages and hours.");
    B::new()
        .node(&uri, "statute_section", json!({}))
        .vp(&format!("v{i}"), &uri, &text, json!({}))
}

fn uri_of(tag: &str, i: usize) -> String {
    format!("/{tag}/{i}")
}

/// Looks `uris` up at `tx` (head when `None`) and asserts each resolves to
/// exactly one eligible version; returns `(uri, version id)` pairs.
async fn assert_reads(engine: &QueryEngine, uris: &[String], tx: Option<Tx>) -> Vec<(String, u64)> {
    let lk: LookupRequest = serde_json::from_value(json!({
        "uris": uris, "tx": tx.map(Tx::get), "lifecycle": any_life()
    }))
    .unwrap();
    let r = engine.lookup(&reader(&[]), &lk).await.unwrap();
    if let Some(t) = tx {
        assert_eq!(r.context.tx, t);
    }
    assert_eq!(r.results.len(), uris.len());
    uris.iter()
        .zip(&r.results)
        .map(|(u, res)| {
            let res = res
                .as_ref()
                .unwrap_or_else(|| panic!("{u} is not readable"));
            assert_eq!(&res.node.uri, u);
            assert_eq!(res.versions.len(), 1, "{u}: {:?}", res.versions);
            (u.clone(), res.versions[0].version_id().get())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_manifest_response_neither_loses_nor_duplicates_a_commit() {
    let (db, faults) = fault_db(LEGAL).await;
    let b0 = node_batch("lost", 0);
    db.ok(&b0).await;

    let b1 = node_batch("lost", 1);
    let reservation = db.c.reserve_ids(estimate_ids(&b1.0)).await.unwrap();
    let head = db.head().await;
    let n = head.tx.checked_next().unwrap();
    let snap = db.c.snapshot().await.unwrap();
    let req = SegmentBuilder::new()
        .build_batch_with_snapshot(&db.store, &b1.0, head.tx, n, reservation, &alice(), &snap)
        .await
        .unwrap();
    drop(snap);
    faults.add(Rule::lost_response(
        "manifest-n",
        &[Op::PutIfAbsent],
        &layout::manifest_path(n),
    ));
    let e = db.c.commit_request(req.clone()).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    let fired = faults.fired_with("manifest-n");
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].inner_ok, Some(true), "the write reached the store");
    assert_eq!(
        (fired[0].op, fired[0].mode),
        (Op::PutIfAbsent, Mode::LostResponse)
    );
    assert!(exists(&db.store, &layout::manifest_path(n)).await);

    let o = db.c.commit_request(req.clone()).await.unwrap();
    assert_eq!(o.tx, n);
    assert_eq!(o.batch_id, b1.id());
    let again = db.c.stage_build_and_commit(&b1.0, &alice()).await.unwrap();
    assert_eq!(again.tx, n);
    assert_eq!(again.manifest_sha256, o.manifest_sha256);
    assert_eq!(db.head().await.tx, n);

    let b2 = node_batch("lost", 2);
    let o2 = db.ok(&b2).await;
    assert_eq!(o2.tx, n.checked_next().unwrap());

    let b6 = node_batch("lost", 6);
    faults.add(
        Rule::retried_after_loss("retried-ingest", &[Op::PutIfAbsent], "manifests/")
            .payload("\"kind\":\"ingest\""),
    );
    let pinned = StageOptions::default().with_expected_head_tx(o2.tx);
    let o6 =
        db.c.stage_build_and_commit_with(&b6.0, &alice(), pinned)
            .await
            .unwrap();
    assert_eq!(faults.fired_with("retried-ingest").len(), 1);
    assert_eq!(
        db.head().await.tx,
        o6.tx,
        "the create that found its own manifest is the commit"
    );

    let b3 = node_batch("lost", 3);
    faults.add(
        Rule::lost_response("ingest-manifest", &[Op::PutIfAbsent], "manifests/")
            .payload("\"kind\":\"ingest\""),
    );
    let e = db.commit(&b3).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    let fired = faults.fired_with("ingest-manifest");
    assert_eq!(fired.len(), 1);
    let m = layout::parse_manifest_tx(fired[0].path.trim_start_matches("db/")).unwrap();
    assert_eq!(db.head().await.tx, m, "the lost commit is the head");

    let store2 = fresh_store(&db);
    let c2 = Committer::start(Arc::clone(&store2), "writer-2")
        .await
        .unwrap();
    let o3 = c2.stage_build_and_commit(&b3.0, &alice()).await.unwrap();
    assert_eq!(o3.tx, m, "the fresh committer sees the batch committed");
    assert_eq!(o3.assigned.versions.len(), 1);
    let b4 = node_batch("lost", 4);
    let o4 = c2.stage_build_and_commit(&b4.0, &alice()).await.unwrap();
    assert!(o4.tx.get() >= m.get() + 2);
    for t in m.get() + 1..o4.tx.get() {
        let (mm, _) = store2.read_manifest_arc(Tx::new(t).unwrap()).await.unwrap();
        assert!(mm.batches.is_empty(), "tx {t}: {:?}", mm.kind);
    }
    let e = db.commit(&node_batch("lost", 5)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotCommitter);

    assert_eq!(assert_contiguous(&store2).await, o4.tx.get());
    assert_exactly_once(&store2, &[&b0, &b1, &b2, &b3, &b4, &b6]).await;
    let engine = QueryEngine::new(Arc::clone(&store2)).with_today(today());
    let uris: Vec<String> = (0..5).map(|i| uri_of("lost", i)).collect();
    let reads = assert_reads(&engine, &uris, None).await;
    assert_eq!(reads[3].1, o3.assigned.versions["v3"].get());
    assert_verified(&store2).await;
}

const HOLDER_POLL: Duration = Duration::from_millis(10);
const HOLDER_POLLS: u32 = 300;

async fn await_holder_commit(store: &DatabaseStore) {
    let Some(seen) = store.find_head_tx(None).await.unwrap() else {
        return;
    };
    let mut checked = seen.get();
    for _ in 0..HOLDER_POLLS {
        tokio::time::sleep(HOLDER_POLL).await;
        let head = store.find_head_tx(None).await.unwrap().map_or(0, Tx::get);
        for t in checked + 1..=head {
            let (m, _) = store.read_manifest_arc(Tx::new(t).unwrap()).await.unwrap();
            if !m.batches.is_empty() {
                return;
            }
        }
        checked = checked.max(head);
    }
}

/// One writer process: commits `batches` in order, taking the committer
/// role back (`Committer::start`) once the writer that fenced it has
/// committed, and retrying
/// conflicts and transient store failures. Returns each batch's outcome.
async fn racer(
    store: Arc<DatabaseStore>,
    name: &'static str,
    slot: u64,
    batches: Vec<B>,
    barrier: Arc<tokio::sync::Barrier>,
) -> Vec<(String, CommitOutcome)> {
    barrier.wait().await;
    let mut committer: Option<Committer> = None;
    let mut out = Vec::new();
    for b in batches {
        let mut attempts = 0;
        loop {
            attempts += 1;
            assert!(attempts < 500, "{name}: batch never committed");
            let c = match committer.take() {
                Some(c) if !c.is_fenced() => c,
                _ => match Committer::start(Arc::clone(&store), name).await {
                    Ok(c) => c,
                    Err(e) if matches!(e.code(), ErrorCode::Conflict | ErrorCode::Unavailable) => {
                        tokio::time::sleep(Duration::from_millis(2 + slot)).await;
                        continue;
                    }
                    Err(e) => panic!("{name}: start failed: {e:?}"),
                },
            };
            match c.stage_build_and_commit(&b.0, &alice()).await {
                Ok(o) => {
                    out.push((b.id().as_str().to_owned(), o));
                    committer = Some(c);
                    break;
                }
                Err(e) if e.code() == ErrorCode::NotCommitter => {
                    await_holder_commit(&store).await;
                }
                Err(e) if matches!(e.code(), ErrorCode::Conflict | ErrorCode::Unavailable) => {
                    committer = Some(c);
                    tokio::time::sleep(Duration::from_millis(1 + slot)).await;
                }
                Err(e) => panic!("{name}: commit failed: {e:?}"),
            }
        }
    }
    out
}

/// Races two writers over `db`'s objects, each committing every batch of a
/// shared set (in opposite orders), then checks exactly-once, the chain,
/// reads, compaction, GC and `verify`, all through `db`'s store.
async fn race_and_check(db: &Db, tag: &str, racers: [Arc<DatabaseStore>; 2]) {
    const N: usize = 10;
    let batches: Vec<B> = (0..N).map(|i| node_batch(tag, i)).collect();
    let fwd = batches.clone();
    let rev: Vec<B> = batches.iter().rev().cloned().collect();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let [s1, s2] = racers;
    let spawn = |store, name, slot, batches, barrier| {
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(racer(store, name, slot, batches, barrier))
        })
    };
    let a = spawn(s1, "racer-a", 0, fwd, Arc::clone(&barrier));
    let b = spawn(s2, "racer-b", 1, rev, barrier);
    let (ra, rb) = tokio::task::spawn_blocking(move || (a.join().unwrap(), b.join().unwrap()))
        .await
        .unwrap();
    assert_eq!(ra.len(), N);
    assert_eq!(rb.len(), N);

    let by_a: BTreeMap<&String, &CommitOutcome> = ra.iter().map(|(k, o)| (k, o)).collect();
    for (k, ob) in &rb {
        let oa = by_a[k];
        assert_eq!(oa.tx, ob.tx, "batch {k}");
        assert_eq!(oa.manifest_sha256, ob.manifest_sha256, "batch {k}");
    }

    let store = fresh_store(db);
    let head = assert_contiguous(&store).await;
    let mut epochs: BTreeMap<String, usize> = BTreeMap::new();
    let mut authored: BTreeMap<String, usize> = BTreeMap::new();
    for t in 1..=head {
        let (m, _) = store.read_manifest_arc(Tx::new(t).unwrap()).await.unwrap();
        if m.kind == normadb_types::CommitKind::Epoch {
            *epochs.entry(m.writer.id.clone()).or_default() += 1;
        }
        if !m.batches.is_empty() {
            *authored.entry(m.writer.id.clone()).or_default() += 1;
        }
    }
    tracing::info!(tag, head, ?epochs, ?authored, "race finished");
    assert!(epochs.contains_key("racer-a") && epochs.contains_key("racer-b"));
    let refs: Vec<&B> = batches.iter().collect();
    assert_exactly_once(&store, &refs).await;
    let commits = batch_commits(&store).await;
    let distinct: BTreeSet<u64> = batches
        .iter()
        .map(|b| commits[b.id().as_str()][0])
        .collect();
    assert_eq!(distinct.len(), N, "one commit per batch");

    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    let uris: Vec<String> = (0..N).map(|i| uri_of(tag, i)).collect();
    let before = assert_reads(&engine, &uris, None).await;
    for (u, v) in &before {
        let i: usize = u.rsplit('/').next().unwrap().parse().unwrap();
        let o = by_a[&batches[i].id().as_str().to_owned()];
        assert_eq!(*v, o.assigned.versions[&format!("v{i}")].get(), "{u}");
    }
    assert_verified(&store).await;

    let c = Committer::start(Arc::clone(&store), "maint").await.unwrap();
    let pre = store.read_head(None).await.unwrap().0;
    assert_eq!(pre.tx.get(), head + 1);
    let out = execute_compaction(&c, &compact_all(&pre).unwrap())
        .await
        .unwrap();
    assert!(out.added.is_some());
    let post = store.read_head(None).await.unwrap().0;
    assert_eq!(post.segments.len(), 1);
    let obsolete: BTreeSet<String> = files_of(&pre.segments)
        .difference(&files_of(&post.segments))
        .cloned()
        .collect();
    assert!(!obsolete.is_empty());
    let (plan, sweep) = run_gc(&store).await.unwrap();
    for f in &obsolete {
        assert!(plan.plan.files.contains(f), "{f} not planned");
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&store, f).await);
    }
    for f in files_of(&post.segments) {
        assert!(exists(&store, &f).await, "live {f} deleted");
    }
    let engine = QueryEngine::new(fresh_store(db)).with_today(today());
    assert_eq!(assert_reads(&engine, &uris, None).await, before);
    assert_verified(&store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_committers_race_in_memory_with_faults() {
    let (db, faults) = fault_db(LEGAL).await;
    faults.add(
        Rule::lost_response("lost-ingest", &[Op::PutIfAbsent], "manifests/")
            .payload("\"kind\":\"ingest\"")
            .skip(2)
            .times(2),
    );
    faults.add(
        Rule::fail_before("flaky-manifest", &[Op::PutIfAbsent], "manifests/")
            .skip(5)
            .times(2),
    );
    faults.add(
        Rule::fail_before("flaky-segment", &[Op::PutIfAbsent], "segments/")
            .skip(40)
            .times(1),
    );
    let racers = [fresh_store(&db), fresh_store(&db)];
    Box::pin(race_and_check(&db, "race-mem", racers)).await;
    assert!(
        faults.fired().len() >= 3,
        "faults fired: {:?}",
        faults.fired()
    );
}

struct S3Target {
    s3: AmazonS3Builder,
    prefix: String,
    _mock: Option<MockS3Server>,
}

impl S3Target {
    fn client(&self) -> ObjectStoreClient {
        let s3 = Arc::new(self.s3.clone().build().unwrap());
        let prefix = Path::parse(&self.prefix).unwrap();
        ObjectStoreClient::new_with_multipart(Arc::<AmazonS3>::clone(&s3), s3, prefix)
    }

    fn racer_store(&self) -> Arc<DatabaseStore> {
        Arc::new(DatabaseStore::new(self.client()))
    }
}

#[expect(clippy::disallowed_methods, reason = "test harness wall clock")]
fn unique_prefix(test: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "normadb-chaos/{test}/{nanos:x}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

/// A live S3 endpoint from `NORMADB_S3_ENDPOINT` (+ bucket and AWS
/// credentials), else the in-process mock.
async fn s3_target(test: &str) -> S3Target {
    let retry = RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(100),
            base: 2.0,
        },
        max_retries: 4,
        retry_timeout: Duration::from_secs(20),
    };
    let live = std::env::var("NORMADB_S3_ENDPOINT")
        .ok()
        .filter(|e| !e.is_empty());
    let (s3, mock) = match live {
        Some(endpoint) => {
            let get = |k: &str| {
                std::env::var(k).unwrap_or_else(|_| panic!("NORMADB_S3_ENDPOINT needs {k}"))
            };
            let region = std::env::var("AWS_REGION").unwrap_or_else(|_| MOCK_REGION.to_owned());
            let s3 = AmazonS3Builder::new()
                .with_allow_http(endpoint.starts_with("http://"))
                .with_endpoint(endpoint)
                .with_bucket_name(get("NORMADB_S3_BUCKET"))
                .with_access_key_id(get("AWS_ACCESS_KEY_ID"))
                .with_secret_access_key(get("AWS_SECRET_ACCESS_KEY"))
                .with_region(region);
            (s3, None)
        }
        None => {
            let m = MockS3Server::start("normadb-chaos").await.unwrap();
            let s3 = AmazonS3Builder::new()
                .with_allow_http(true)
                .with_endpoint(m.endpoint())
                .with_bucket_name("normadb-chaos")
                .with_access_key_id(MOCK_ACCESS_KEY)
                .with_secret_access_key(MOCK_SECRET_KEY)
                .with_region(MOCK_REGION);
            (s3, Some(m))
        }
    };
    S3Target {
        s3: s3.with_retry(retry),
        prefix: unique_prefix(test),
        _mock: mock,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_committers_race_over_http_s3() {
    let t = s3_target("race").await;
    let db = db_over(t.client(), LEGAL).await;
    let racers = [t.racer_store(), t.racer_store()];
    Box::pin(race_and_check(&db, "race-s3", racers)).await;
}

const FENCING_ROUNDS_ENV: &str = "NORMADB_FENCING_ROUNDS";
const DEFAULT_WAL_FENCING_ROUNDS: usize = 12;
const WAL_GROUP_SIZE: usize = 2;

fn wal_fencing_rounds() -> usize {
    std::env::var(FENCING_ROUNDS_ENV)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n >= 2)
        .unwrap_or(DEFAULT_WAL_FENCING_ROUNDS)
}

async fn wal_group_racer(
    store: Arc<DatabaseStore>,
    name: &'static str,
    slot: u64,
    groups: Vec<Vec<GroupOp>>,
    barrier: Arc<tokio::sync::Barrier>,
) -> (Vec<GroupCommitOutcome>, u64) {
    barrier.wait().await;
    let mut committer: Option<Committer> = None;
    let mut out = Vec::new();
    let mut fenced = 0u64;
    for ops in groups {
        let mut attempts = 0;
        loop {
            attempts += 1;
            assert!(attempts < 500, "{name}: group never committed");
            let c = match committer.take() {
                Some(c) if !c.is_fenced() => c,
                _ => match Committer::start(Arc::clone(&store), name).await {
                    Ok(c) => c,
                    Err(e) if matches!(e.code(), ErrorCode::Conflict | ErrorCode::Unavailable) => {
                        tokio::time::sleep(Duration::from_millis(2 + slot)).await;
                        continue;
                    }
                    Err(e) => panic!("{name}: start failed: {e:?}"),
                },
            };
            let results = c.commit_wal_group(&ops).await;
            let Some(e) = results.iter().find_map(|r| r.as_ref().err()) else {
                out.extend(results.into_iter().map(Result::unwrap));
                committer = Some(c);
                break;
            };
            match e.code() {
                ErrorCode::NotCommitter => {
                    assert!(c.is_fenced(), "{name}: not_committer without fencing");
                    fenced += 1;
                    await_holder_commit(&store).await;
                }
                ErrorCode::Conflict | ErrorCode::Unavailable => {
                    committer = Some(c);
                    tokio::time::sleep(Duration::from_millis(1 + slot)).await;
                }
                _ => panic!("{name}: group commit failed: {e:?}"),
            }
        }
    }
    (out, fenced)
}

fn wal_groups(batches: &[B], order: impl Iterator<Item = usize>) -> Vec<Vec<GroupOp>> {
    let groups: Vec<Vec<GroupOp>> = batches
        .chunks(WAL_GROUP_SIZE)
        .map(|g| g.iter().map(wal_op).collect())
        .collect();
    order.map(|i| groups[i].clone()).collect()
}

async fn assert_only_the_epoch_holder_commits(
    store: &DatabaseStore,
    head: u64,
) -> BTreeSet<String> {
    let mut holder: Option<(u64, String)> = None;
    let mut holders = BTreeSet::new();
    for t in 1..=head {
        let (m, _) = store.read_manifest_arc(Tx::new(t).unwrap()).await.unwrap();
        if m.kind == normadb_types::CommitKind::Epoch {
            if let Some((epoch, _)) = &holder {
                assert!(m.writer.epoch > *epoch, "tx {t}: epoch did not increase");
            }
            holders.insert(m.writer.id.clone());
            holder = Some((m.writer.epoch, m.writer.id.clone()));
        } else if let Some((epoch, id)) = &holder {
            assert_eq!(
                (m.writer.epoch, &m.writer.id),
                (*epoch, id),
                "tx {t} was committed by a fenced writer"
            );
        }
    }
    holders
}

async fn wal_group_race_and_check(db: &Db, tag: &str, racers: [Arc<DatabaseStore>; 2]) {
    let rounds = wal_fencing_rounds();
    let hard_max = db.head().await.settings.wal.hard_max_entries;
    assert!(
        rounds < usize::try_from(hard_max).unwrap(),
        "{FENCING_ROUNDS_ENV}={rounds} must stay below the WAL hard limit {hard_max}"
    );
    let batches: Vec<B> = (0..rounds * WAL_GROUP_SIZE)
        .map(|i| node_batch(tag, i))
        .collect();
    let fwd = wal_groups(&batches, 0..rounds);
    let rev = wal_groups(&batches, (0..rounds).rev());
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let [s1, s2] = racers;
    let spawn = |store, name, slot, groups, barrier| {
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(wal_group_racer(store, name, slot, groups, barrier))
        })
    };
    let a = spawn(s1, "wal-racer-a", 0, fwd, Arc::clone(&barrier));
    let b = spawn(s2, "wal-racer-b", 1, rev, barrier);
    let ((ra, fenced_a), (rb, fenced_b)) =
        tokio::task::spawn_blocking(move || (a.join().unwrap(), b.join().unwrap()))
            .await
            .unwrap();
    assert_eq!(ra.len(), batches.len());
    assert_eq!(rb.len(), batches.len());
    assert!(fenced_a + fenced_b >= 1, "no committer was ever fenced");

    let by_a: BTreeMap<&str, &GroupCommitOutcome> =
        ra.iter().map(|o| (o.batch_id.as_str(), o)).collect();
    for ob in &rb {
        let oa = by_a[ob.batch_id.as_str()];
        assert_eq!(oa.tx, ob.tx, "batch {}", ob.batch_id);
        assert_eq!(
            oa.manifest_sha256, ob.manifest_sha256,
            "batch {}",
            ob.batch_id
        );
        assert_eq!(oa.wal_id, ob.wal_id, "batch {}", ob.batch_id);
    }

    let store = fresh_store(db);
    let head = assert_contiguous(&store).await;
    let holders = assert_only_the_epoch_holder_commits(&store, head).await;
    tracing::info!(
        tag,
        head,
        fenced_a,
        fenced_b,
        ?holders,
        "wal group race finished"
    );
    assert!(holders.contains("wal-racer-a") && holders.contains("wal-racer-b"));
    let refs: Vec<&B> = batches.iter().collect();
    assert_exactly_once(&store, &refs).await;
    let commits = batch_commits(&store).await;
    let distinct: BTreeSet<u64> = batches
        .iter()
        .map(|b| commits[b.id().as_str()][0])
        .collect();
    assert_eq!(distinct.len(), rounds, "one commit per group");
    let (pre, _) = store.read_head(None).await.unwrap();
    assert_eq!(pre.wal.len(), rounds);

    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    let uris: Vec<String> = (0..batches.len()).map(|i| uri_of(tag, i)).collect();
    let before = assert_reads(&engine, &uris, None).await;
    for (u, v) in &before {
        let i: usize = u.rsplit('/').next().unwrap().parse().unwrap();
        let o = by_a[batches[i].id().as_str()];
        assert_eq!(*v, o.assigned.versions[&format!("v{i}")].get(), "{u}");
    }
    assert_verified(&store).await;

    let c = Committer::start(Arc::clone(&store), "maint").await.unwrap();
    let pre = store.read_head(None).await.unwrap().0;
    let plan = select_wal_flush_plan(&pre, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    assert_eq!(plan.entries.len(), rounds);
    Box::pin(execute_wal_flush(&c, &plan)).await.unwrap();
    let post = store.read_head(None).await.unwrap().0;
    assert!(post.wal.is_empty());
    let engine = QueryEngine::new(fresh_store(db)).with_today(today());
    assert_eq!(assert_reads(&engine, &uris, None).await, before);
    assert_verified(&store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_committers_fence_each_other_during_wal_group_commit_over_http_s3() {
    let t = s3_target("wal-race").await;
    let db = db_over(t.client(), LEGAL).await;
    let racers = [t.racer_store(), t.racer_store()];
    Box::pin(wal_group_race_and_check(&db, "wal-race-s3", racers)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_mid_segment_upload_leaves_orphans_that_gc_reclaims() {
    let (db, faults) = fault_db(LEGAL).await;
    let b0 = node_batch("seg", 0);
    let b1 = node_batch("seg", 1);
    db.ok(&b0).await;
    db.ok(&b1).await;
    let before = segment_objects(&db.store).await;

    faults.add(Rule::fail_before("seg-upload", &[Op::Put, Op::PutIfAbsent], "segments/").skip(2));
    let b2 = node_batch("seg", 2);
    let e = db.commit(&b2).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    assert_eq!(faults.fired_with("seg-upload").len(), 1);
    let head = db.head().await;
    let orphans: BTreeSet<String> = segment_objects(&db.store)
        .await
        .difference(&before)
        .cloned()
        .collect();
    assert!(
        orphans.len() >= 2,
        "expected at least 2 orphan files before the 3rd upload failed: {orphans:?}"
    );
    assert!(orphans.is_disjoint(&files_of(&head.segments)));

    faults.clear();
    let b3 = node_batch("seg", 3);
    db.ok(&b2).await;
    db.ok(&b3).await;
    let head = db.head().await;
    let live = files_of(&head.segments);
    assert!(orphans.is_disjoint(&live));

    let (plan, sweep) = run_gc(&db.store).await.unwrap();
    for f in &orphans {
        assert!(plan.plan.files.contains(f), "{f} not planned");
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&db.store, f).await);
    }
    for f in &live {
        assert!(exists(&db.store, f).await, "live {f} deleted");
    }
    assert_eq!(segment_objects(&db.store).await, under_segments(&live));
    assert_exactly_once(&db.store, &[&b0, &b1, &b2, &b3]).await;
    let uris: Vec<String> = (0..4).map(|i| uri_of("seg", i)).collect();
    assert_reads(&fresh_engine(&db), &uris, None).await;
    assert_verified(&db.store).await;
}

/// A verified version state `[from, to)` asserted on `asserted`.
fn vst(from: &str, to: Option<&str>, asserted: &str) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine",
                       "asserted_at": asserted});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    json!({ "state": s })
}

/// An approved section version with one passage.
fn sec(b: B, r: &str, node: &str, text: &str, state: Value) -> B {
    b.vp(r, node, text, state).approve("version", r)
}

/// Lookups of `uris` at several valid-time days and assertion cutoffs.
async fn tt_fingerprint(engine: &QueryEngine, uris: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for as_of in ["2001-06-01", "2004-06-01", "2006-06-01", "2015-06-01"] {
        for cutoff in [Value::Null, json!("2003-01-01"), json!("2010-01-01")] {
            let lk: LookupRequest = serde_json::from_value(json!({
                "uris": uris, "as_of": as_of, "assertion_cutoff": cutoff,
                "lifecycle": any_life()
            }))
            .unwrap();
            let r = engine.lookup(&reader(&[]), &lk).await.unwrap();
            let per: Vec<(String, Vec<u64>)> = r
                .results
                .iter()
                .flatten()
                .map(|x| {
                    (
                        x.node.uri.clone(),
                        x.versions.iter().map(|v| v.version_id().get()).collect(),
                    )
                })
                .collect();
            out.push(format!("{as_of} {cutoff}: {per:?}"));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_mid_compaction_keeps_the_head_and_recovers() {
    let (db, faults) = fault_db(TT).await;
    let mut b = B::new();
    for i in 0..6 {
        let n = format!("/n/{i}");
        b = sec(
            b.node(&n, "section", json!({})),
            &format!("o{i}"),
            &n,
            &format!("Original rule {i}."),
            vst("2000-01-01", None, "1999-06-01"),
        );
    }
    let o1 = db.ok(&b).await;
    db.ok(&sec(
        B::new(),
        "a0",
        "/n/0",
        "Amended rule 0.",
        vst("2004-01-01", None, "2005-01-01"),
    ))
    .await;
    db.ok(&B::new().correct(
        "version",
        vid(&o1, "o2").get(),
        json!({"valid_to": "2008-01-01"}),
        "repealed in 2008",
    ))
    .await;
    db.ok(&sec(
        B::new(),
        "a1",
        "/n/1",
        "Amended rule 1.",
        vst("2003-01-01", None, "2002-06-01"),
    ))
    .await;
    db.ok(&B::new().change("version", vid(&o1, "o3").get(), json!({"tier": "reviewed"})))
        .await;
    let uris: Vec<String> = (0..6).map(|i| format!("/n/{i}")).collect();
    let before = db.head().await;
    assert!(before.segments.len() >= 4);
    assert!(
        before.segments.iter().any(|s| s.patch.is_some()),
        "older segments carry state patches"
    );
    let fp = tt_fingerprint(&fresh_engine(&db), &uris).await;
    let segs_before = segment_objects(&db.store).await;
    assert_verified(&db.store).await;

    faults.add(
        Rule::fail_before("compaction-manifest", &[Op::PutIfAbsent], "manifests/")
            .payload("\"kind\":\"compaction\""),
    );
    let e = execute_compaction(&db.c, &compact_all(&before).unwrap())
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    assert_eq!(faults.fired_with("compaction-manifest").len(), 1);
    let after = db.head().await;
    assert_eq!(after.tx, before.tx, "the head did not move");
    assert_eq!(after.segments, before.segments);
    let aborted: BTreeSet<String> = segment_objects(&db.store)
        .await
        .difference(&segs_before)
        .cloned()
        .collect();
    assert!(!aborted.is_empty(), "the merged output was written");
    assert_eq!(tt_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&db.store).await;

    faults.clear();
    let out = execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    let post = db.head().await;
    assert_eq!(post.tx, out.tx);
    assert_eq!(post.segments.len(), 1);
    let live = files_of(&post.segments);
    assert!(aborted.is_disjoint(&live));
    let (_, sweep) = run_gc(&db.store).await.unwrap();
    for f in &aborted {
        assert!(sweep.deleted.contains(f), "aborted {f} not deleted");
    }
    assert_eq!(segment_objects(&db.store).await, under_segments(&live));
    assert_eq!(tt_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&db.store).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_mid_gc_leaves_live_data_and_a_rerun_finishes() {
    let (db, faults) = fault_db(LEGAL).await;
    let uris = rich_dataset(&db).await;
    let fp = read_fingerprint(&fresh_engine(&db), &uris).await;
    execute_compaction(&db.c, &compact_all(&db.head().await).unwrap())
        .await
        .unwrap();
    let head = db.head().await;
    let live = files_of(&head.segments);
    let obsolete: BTreeSet<String> = segment_objects(&db.store)
        .await
        .difference(&live)
        .cloned()
        .collect();
    assert!(obsolete.len() >= 4, "{obsolete:?}");

    let now = TimestampUs::now();
    let plan = gc_plan(&db.store, now).await.unwrap();
    for f in &obsolete {
        assert!(plan.plan.files.contains(f), "{f} not planned");
    }
    let half = obsolete.len() / 2;
    faults.add(Rule::fail_before("gc-delete", &[Op::Delete], "segments/").skip(half));
    let e = gc_sweep(&db.store, now, false).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    let fired = faults.fired_with("gc-delete");
    assert_eq!(fired.len(), 1);
    assert_eq!((fired[0].op, fired[0].mode), (Op::Delete, Mode::FailBefore));
    assert!(obsolete.contains(fired[0].path.trim_start_matches("db/")));
    let mut remaining = 0;
    for f in &obsolete {
        remaining += usize::from(exists(&db.store, f).await);
    }
    assert_eq!(remaining, obsolete.len() - half);
    for f in &live {
        assert!(exists(&db.store, f).await, "live {f} deleted");
    }
    assert_eq!(
        db.store.list_gc_plans().await.unwrap().len(),
        1,
        "the plan survives the crash"
    );
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&db.store).await;

    faults.clear();
    let r = gc_sweep(&db.store, TimestampUs::now(), false)
        .await
        .unwrap();
    assert!(r.already_missing >= u64::try_from(half).unwrap());
    assert_eq!(r.plans_completed, vec![plan.plan.tx]);
    for f in &obsolete {
        assert!(!exists(&db.store, f).await, "{f} left behind");
    }
    assert_eq!(segment_objects(&db.store).await, under_segments(&live));
    assert!(db.store.list_gc_plans().await.unwrap().is_empty());
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&db.store).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reader_leases_hold_gc_until_released_or_expired() {
    let (db, _faults) = fault_db(LEGAL).await;
    for i in 0..3 {
        db.ok(&node_batch("lease", i)).await;
    }
    let old = db.head().await;
    let uris: Vec<String> = (0..3).map(|i| uri_of("lease", i)).collect();
    let at_old = assert_reads(&fresh_engine(&db), &uris, Some(old.tx)).await;

    let lm = LeaseManager::new(Arc::clone(&db.store), "reader-1", old.tx).unwrap();
    let guard = lm.acquire_tx(old.tx).unwrap();
    let store_t = lm.renew().await.unwrap();
    db.store
        .write_lease(&ReaderLease {
            reader_id: "reader-2".into(),
            tx_min: old.tx,
            written_at: TimestampUs::now(),
        })
        .await
        .unwrap();

    execute_compaction(&db.c, &compact_all(&old).unwrap())
        .await
        .unwrap();
    db.ok(&node_batch("lease", 3)).await;
    let head = db.head().await;
    let obsolete: BTreeSet<String> = files_of(&old.segments)
        .difference(&files_of(&head.segments))
        .cloned()
        .collect();
    assert!(!obsolete.is_empty());

    let lv = compute_liveness(&db.store, store_t).await.unwrap();
    assert_eq!(lv.floor, Some(old.tx));
    let (plan, _) = run_gc_at(&db.store, store_t).await.unwrap();
    for f in &obsolete {
        assert!(!plan.plan.files.contains(f), "leased {f} planned");
        assert!(exists(&db.store, f).await, "leased {f} deleted");
    }
    assert_eq!(
        assert_reads(&fresh_engine(&db), &uris, Some(old.tx)).await,
        at_old
    );
    check_exact_replay(&db.store, old.tx).await.unwrap();

    drop(guard);
    lm.release().await.unwrap();
    let (plan, _) = run_gc(&db.store).await.unwrap();
    for f in &obsolete {
        assert!(!plan.plan.files.contains(f), "{f} planned under reader 2");
        assert!(exists(&db.store, f).await);
    }

    let late = TimestampUs(TimestampUs::now().0 + 301 * SEC);
    let (plan, sweep) = run_gc_at(&db.store, late).await.unwrap();
    for f in &obsolete {
        assert!(plan.plan.files.contains(f), "{f} not planned");
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&db.store, f).await);
    }
    assert!(sweep.deleted.contains(&"leases/reader-2.json".to_owned()));
    assert!(db.store.read_lease("reader-2").await.unwrap().is_none());
    let e = check_exact_replay(&db.store, old.tx).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::ReplayUnavailable);
    let mut all = uris.clone();
    all.push(uri_of("lease", 3));
    assert_reads(&fresh_engine(&db), &all, None).await;
    assert_verified(&db.store).await;
}

fn wal_op(b: &B) -> GroupOp {
    GroupOp::new(b.0.clone(), alice())
}

/// Every object under `wal/`.
async fn wal_objects(store: &DatabaseStore) -> BTreeSet<String> {
    store
        .client()
        .list_prefix(layout::WAL)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.path)
        .collect()
}

/// The files of the write-ahead log entries `m` names.
fn wal_files_of(m: &Manifest) -> BTreeSet<String> {
    m.wal
        .iter()
        .flat_map(|w| w.files().map(|f| f.path))
        .collect()
}

/// Looks `uri` up at the head with `lifecycle` and reports whether it
/// resolves to an eligible version.
async fn lookup_hit(engine: &QueryEngine, uri: &str, lifecycle: Value) -> Result<bool> {
    let lk: LookupRequest =
        serde_json::from_value(json!({"uris": [uri], "lifecycle": lifecycle})).unwrap();
    let r = engine.lookup(&reader(&[]), &lk).await?;
    Ok(r.results
        .first()
        .and_then(Option::as_ref)
        .is_some_and(|x| !x.versions.is_empty()))
}

/// The decoded change log of `tx`, if it was written.
async fn change_rows(store: &DatabaseStore, tx: Tx) -> Option<Vec<ChangeRow>> {
    let bytes = store
        .client()
        .get_opt(&layout::change_path(tx))
        .await
        .unwrap()?;
    let batches = ParquetFormat::new().scan(&bytes, None, None).unwrap();
    Some(batches_to_rows(&batches).unwrap())
}

/// Overwrites `path` with its bytes with bit `bit` of byte `at` flipped.
async fn flip_bit(store: &DatabaseStore, path: &str, at: usize, bit: u8) -> Bytes {
    let original = store.client().get(path).await.unwrap();
    let mut flipped = original.to_vec();
    flipped[at] ^= 1 << bit;
    store
        .client()
        .put_overwrite(path, Bytes::from(flipped))
        .await
        .unwrap();
    store.cache().clear_ring();
    original
}

/// Runs `check` and returns the targets of its issues.
async fn failing_targets(store: &Arc<DatabaseStore>, check: VerifyCheck) -> Vec<String> {
    let r = verify(store, &[check]).await.unwrap();
    assert!(!r.passed, "{check:?} passed");
    r.checks[0]
        .issues
        .iter()
        .filter_map(|i| i.target.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_wal_manifest_create_leaves_an_invisible_orphan_that_gc_sweeps() {
    let (db, faults) = fault_db(LEGAL).await;
    let b0 = node_batch("orphan", 0);
    let b1 = node_batch("orphan", 1);
    let b2 = node_batch("orphan", 2);
    db.c.commit_wal_batch(wal_op(&b0)).await.unwrap();
    let start = db.head().await;
    let mut known = wal_objects(&db.store).await;
    assert_eq!(known, wal_files_of(&start));

    let mut orphans = BTreeSet::new();
    for (b, label) in [(&b1, "same-committer"), (&b2, "crashed-committer")] {
        faults.add(Rule::fail_before(label, &[Op::PutIfAbsent], "manifests/"));
        let before = db.head().await;
        let e = db.c.commit_wal_batch(wal_op(b)).await.unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
        let fired = faults.fired_with(label);
        assert_eq!(fired.len(), 1);
        assert_eq!(
            (fired[0].op, fired[0].mode),
            (Op::PutIfAbsent, Mode::FailBefore)
        );
        let after = db.head().await;
        assert_eq!((after.tx, &after.wal), (before.tx, &before.wal));
        let now = wal_objects(&db.store).await;
        let new: BTreeSet<String> = now.difference(&known).cloned().collect();
        assert_eq!(new.len(), 1, "one uploaded WAL entry: {new:?}");
        let orphan = new.iter().next().unwrap().clone();
        assert!(matches!(
            layout::parse_wal_path(&orphan),
            Some(layout::WalFile::Data(_))
        ));
        let uri = uri_of("orphan", if label == "same-committer" { 1 } else { 2 });
        assert!(!lookup_hit(&fresh_engine(&db), &uri, any_life())
            .await
            .unwrap());
        orphans.insert(orphan);
        known = now;
    }
    faults.clear();

    let ids: Vec<_> = orphans
        .iter()
        .filter_map(|p| layout::parse_wal_path(p))
        .map(layout::WalFile::wal_id)
        .collect();
    let o1 = db.c.commit_wal_batch(wal_op(&b1)).await;
    let o1 = o1.unwrap();
    assert!(!o1.idempotent_replay);
    assert!(
        o1.wal_id.unwrap() > ids[0],
        "the retry skips the orphan key"
    );

    let store2 = fresh_store(&db);
    let c2 = Committer::start(Arc::clone(&store2), "writer-2")
        .await
        .unwrap();
    let o2 = c2.commit_wal_batch(wal_op(&b2)).await.unwrap();
    assert!(!o2.idempotent_replay);
    assert!(
        o2.wal_id.unwrap() > ids[1],
        "a fresh committer skips the orphan key"
    );
    let e =
        db.c.commit_wal_batch(wal_op(&node_batch("orphan", 3)))
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::NotCommitter, "{e:?}");

    let head = store2.read_head(None).await.unwrap().0;
    let live = wal_files_of(&head);
    assert!(orphans.is_disjoint(&live));
    let (plan, sweep) = run_gc(&store2).await.unwrap();
    for f in &orphans {
        assert!(plan.plan.files.contains(f), "{f} not planned");
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&store2, f).await);
    }
    for f in &live {
        assert!(exists(&store2, f).await, "live {f} deleted");
    }
    assert_eq!(wal_objects(&store2).await, live);
    assert_exactly_once(&store2, &[&b0, &b1, &b2]).await;
    let uris: Vec<String> = (0..3).map(|i| uri_of("orphan", i)).collect();
    let engine = QueryEngine::new(Arc::clone(&store2)).with_today(today());
    assert_reads(&engine, &uris, None).await;
    assert_verified(&store2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_wal_manifest_response_replays_the_outcome_and_recovers_the_change_log() {
    let (db, faults) = fault_db(LEGAL).await;
    let twin = db_over(ObjectStoreClient::in_memory("db").unwrap(), LEGAL).await;
    let b0 = node_batch("replay", 0);
    let b1 = node_batch("replay", 1).vp(
        "w",
        &uri_of("replay", 0),
        "Rule replay 0, revised.",
        json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
    );
    let key = Sha256::digest(b"idempotency-key replay-1");
    let op1 = wal_op(&b1).with_request_digest(key);
    for d in [&db, &twin] {
        d.c.commit_wal_batch(wal_op(&b0)).await.unwrap();
    }
    let original = twin.c.commit_wal_batch(op1.clone()).await.unwrap();
    let n = original.tx;
    let twin_changes = change_rows(&twin.store, n).await.unwrap();
    assert!(!twin_changes.is_empty());

    faults.add(Rule::lost_response(
        "wal-manifest",
        &[Op::PutIfAbsent],
        &layout::manifest_path(n),
    ));
    let e = db.c.commit_wal_batch(op1.clone()).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    let fired = faults.fired_with("wal-manifest");
    assert_eq!(fired.len(), 1);
    assert_eq!(
        fired[0].inner_ok,
        Some(true),
        "the manifest reached the store"
    );
    let head = db.head().await;
    assert_eq!(head.tx, n, "the lost commit is the head");
    let entry = head.wal.last().unwrap().clone();
    assert_eq!(entry.tx, n);
    assert_eq!(Some(entry.id), original.wal_id);
    assert!(
        change_rows(&db.store, n).await.is_none(),
        "the change log was never written"
    );
    let (_, sha) = db.store.read_manifest_arc(n).await.unwrap();

    let r = db.c.commit_wal_batch(op1.clone()).await.unwrap();
    assert!(r.idempotent_replay);
    assert_eq!(
        (r.tx, r.wal_id, r.kind, &r.assigned, &r.batch_id),
        (
            original.tx,
            original.wal_id,
            original.kind,
            &original.assigned,
            &original.batch_id
        )
    );
    assert_eq!(r.manifest_sha256, sha);
    assert_eq!(r.state_hashes.len(), original.state_hashes.len());
    assert_eq!(
        change_rows(&db.store, n).await.unwrap(),
        twin_changes,
        "changes/ recovered from the WAL entry, row for row"
    );
    let e =
        db.c.commit_wal_batch(wal_op(&b1).with_request_digest(Sha256::digest(b"another body")))
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict, "{e:?}");
    assert!(e
        .details()
        .iter()
        .any(|d| d.rule.as_deref() == Some(IDEMPOTENCY_MISMATCH_RULE)));
    assert_eq!(db.head().await.tx, n, "no new commit");

    let b3 = node_batch("replay", 3);
    let n3 = n.checked_next().unwrap();
    faults.add(Rule::retried_after_loss(
        "retried-create",
        &[Op::PutIfAbsent],
        &layout::manifest_path(n3),
    ));
    let o3 = db.c.commit_wal_batch(wal_op(&b3)).await.unwrap();
    let fired = faults.fired_with("retried-create");
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].inner_ok, Some(true));
    assert!(!o3.idempotent_replay);
    assert_eq!(
        o3.tx, n3,
        "the create that found its own manifest is the commit"
    );
    assert_eq!(db.head().await.tx, n3, "committed once");
    assert!(change_rows(&db.store, n3).await.is_some());

    let store2 = fresh_store(&db);
    let c2 = Committer::start(Arc::clone(&store2), "writer-2")
        .await
        .unwrap();
    let again = c2.commit_wal_batch(op1).await.unwrap();
    assert!(again.idempotent_replay);
    assert_eq!(again, r);
    let b2 = node_batch("replay", 2);
    let o2 = c2.commit_wal_batch(wal_op(&b2)).await.unwrap();
    assert!(o2.tx > n3);
    assert_contiguous(&store2).await;
    assert_exactly_once(&store2, &[&b0, &b1, &b2, &b3]).await;
    let uris: Vec<String> = (1..4).map(|i| uri_of("replay", i)).collect();
    let engine = QueryEngine::new(Arc::clone(&store2)).with_today(today());
    assert_reads(&engine, &uris, None).await;
    assert!(lookup_hit(&engine, &uri_of("replay", 0), any_life())
        .await
        .unwrap());
    assert_verified(&store2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crash_mid_wal_flush_recovers_idempotently_without_resurrection() {
    let (db, faults) = fault_db(LEGAL).await;
    let mut outs = Vec::new();
    for i in 0..4 {
        outs.push(
            db.c.commit_wal_batch(wal_op(&node_batch("flush", i)))
                .await
                .unwrap(),
        );
    }
    let v0 = outs[0].assigned.versions["v0"].get();
    db.c.commit_wal_batch(wal_op(&B::new().change(
        "version",
        v0,
        json!({"lifecycle": "rejected"}),
    )))
    .await
    .unwrap();
    let uris: Vec<String> = (0..4).map(|i| uri_of("flush", i)).collect();
    let rejected = &uris[0];
    let proposed = json!(["proposed"]);
    assert!(!lookup_hit(&fresh_engine(&db), rejected, proposed.clone())
        .await
        .unwrap());
    let fp = read_fingerprint(&fresh_engine(&db), &uris).await;
    let head = db.head().await;
    assert_eq!(head.wal.len(), 5);
    let flushed_files = wal_files_of(&head);
    let segs_before = segment_objects(&db.store).await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    assert_eq!(plan.entries.len(), 5);

    faults.add(Rule::fail_before("flush-upload", &[Op::Put, Op::PutIfAbsent], "segments/").skip(1));
    let e = Box::pin(execute_wal_flush(&db.c, &plan)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    assert_eq!(faults.fired_with("flush-upload").len(), 1);
    let after = db.head().await;
    assert_eq!(after.wal, head.wal, "the log is untouched");
    assert_eq!(after.segments, head.segments);
    let aborted: BTreeSet<String> = segment_objects(&db.store)
        .await
        .difference(&segs_before)
        .cloned()
        .collect();
    assert!(!aborted.is_empty(), "part of the output was written");
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&db.store).await;

    faults.clear();
    faults.add(
        Rule::lost_response("flush-manifest", &[Op::PutIfAbsent], "manifests/")
            .payload("\"kind\":\"compaction\""),
    );
    let e = Box::pin(execute_wal_flush(&db.c, &plan)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    let fired = faults.fired_with("flush-manifest");
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].inner_ok, Some(true), "the flush reached the store");
    let flushed = db.head().await;
    assert!(flushed.wal.is_empty(), "the flush is the head");
    assert_eq!(flushed.segments.len(), head.segments.len() + 1);
    faults.clear();

    let e = Box::pin(execute_wal_flush(&db.c, &plan)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Conflict, "{e:?}");
    let now = db.head().await;
    assert!(now.wal.is_empty());
    assert_eq!(now.segments, flushed.segments, "a re-run flushes nothing");
    assert!(plan_wal_flush(&db.store, TimestampUs::now())
        .await
        .unwrap()
        .is_none());
    assert!(select_wal_flush_plan(&now, WalFlushTrigger::Force, TimestampUs::now()).is_none());
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_reads(&fresh_engine(&db), &uris[1..], None).await;

    let (gc, sweep) = run_gc(&db.store).await.unwrap();
    for f in flushed_files.iter().chain(&aborted) {
        assert!(gc.plan.files.contains(f), "{f} not planned");
        assert!(sweep.deleted.contains(f), "{f} not deleted");
        assert!(!exists(&db.store, f).await);
    }
    let live = files_of(&now.segments);
    for f in &live {
        assert!(exists(&db.store, f).await, "live {f} deleted");
    }
    assert!(wal_objects(&db.store).await.is_empty());
    assert_eq!(segment_objects(&db.store).await, under_segments(&live));

    let store2 = fresh_store(&db);
    let engine = QueryEngine::new(Arc::clone(&store2)).with_today(today());
    assert_eq!(read_fingerprint(&engine, &uris).await, fp);
    assert!(!lookup_hit(&engine, rejected, proposed).await.unwrap());
    let c2 = Committer::start(Arc::clone(&store2), "writer-2")
        .await
        .unwrap();
    let o = c2
        .commit_wal_batch(wal_op(&node_batch("flush", 9)))
        .await
        .unwrap();
    assert!(plan.entries.iter().all(|id| Some(*id) != o.wal_id));
    let head2 = store2.read_head(None).await.unwrap().0;
    assert_eq!(head2.wal.len(), 1, "no flushed entry comes back");
    assert_eq!(head2.segments, now.segments);
    assert_verified(&store2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn single_bit_flips_in_wal_files_fail_closed_and_the_patch_is_rebuilt() {
    let (db, _faults) = fault_db(LEGAL).await;
    db.c.commit_wal_batch(wal_op(&node_batch("flip", 0)))
        .await
        .unwrap();
    let revised = B::new()
        .vp(
            "w",
            &uri_of("flip", 0),
            "Rule flip 0, revised.",
            json!({"state": {"valid_from": "2010-01-01", "tier": "machine"}}),
        )
        .node(&uri_of("flip", 1), "statute_section", json!({}))
        .vp("v1", &uri_of("flip", 1), "Rule flip 1.", json!({}));
    db.c.commit_wal_batch(wal_op(&revised)).await.unwrap();
    let head = db.head().await;
    let entry = head.wal.last().unwrap().clone();
    let patch = entry
        .delta_patch
        .clone()
        .expect("superseding a logged version needs a delta patch");
    let uris = vec![uri_of("flip", 0), uri_of("flip", 1)];
    let fp = read_fingerprint(&fresh_engine(&db), &uris).await;
    assert_verified(&db.store).await;

    let data_path = entry.data.path.clone();
    let size = usize::try_from(entry.data.size).unwrap();
    let original = flip_bit(&db.store, &data_path, size / 2, 3).await;
    let store = fresh_store(&db);
    let e = load_wal_data(&store, &entry).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let e = lookup_hit(&fresh_engine(&db), &uris[1], any_life())
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let e =
        DatabaseSnapshot::load_with_policy(&store, &head, SupersessionPolicy::from_pack(&db.pack))
            .await
            .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let c2 = Committer::start(Arc::clone(&store), "writer-2").await;
    let e = match c2 {
        Ok(c) => c
            .commit_wal_batch(wal_op(&node_batch("flip", 2)))
            .await
            .unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    assert_eq!(
        batch_commits(&store).await.len(),
        2,
        "nothing commits on corrupt data"
    );
    assert!(failing_targets(&store, VerifyCheck::Files)
        .await
        .contains(&data_path));
    store
        .client()
        .put_overwrite(&data_path, original)
        .await
        .unwrap();
    let store = fresh_store(&db);

    let patch_size = usize::try_from(patch.size).unwrap();
    let stored = flip_bit(&store, &patch.path, patch_size / 2, 5).await;
    let e = store
        .read_file(&FileRef::new(patch.path.clone(), patch.size, patch.sha256))
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let e = lookup_hit(&fresh_engine(&db), &uris[0], any_life())
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    assert!(failing_targets(&store, VerifyCheck::Files)
        .await
        .contains(&patch.path));
    let rebuild = verify(&store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert!(!rebuild.passed);
    let issue = &rebuild.checks[0].issues;
    assert_eq!(issue.len(), 1, "{issue:#?}");
    assert_eq!(issue[0].rule, "wal_patch");
    assert_eq!(issue[0].target.as_deref(), Some(patch.path.as_str()));
    assert!(
        issue[0]
            .message
            .ends_with(&format!("a rebuild yields {}", patch.sha256)),
        "the canonical rows rebuild the recorded patch: {issue:#?}"
    );

    let (at, _) = store.read_manifest_arc(entry.tx).await.unwrap();
    let post =
        DatabaseSnapshot::load_with_policy(&store, &at, SupersessionPolicy::from_pack(&db.pack))
            .await
            .unwrap();
    let rows = load_wal_data(&store, &entry).await.unwrap();
    let rebuilt = rebuild_wal_delta_patch(
        &db.pack,
        head.layout_epoch,
        &post,
        entry.id,
        &rows,
        entry.tx,
    )
    .unwrap()
    .unwrap();
    assert_eq!(Sha256::digest(&rebuilt), patch.sha256);
    assert_eq!(rebuilt, stored.to_vec(), "rebuilt byte for byte");
    store
        .client()
        .put_overwrite(&patch.path, Bytes::from(rebuilt))
        .await
        .unwrap();
    let store = fresh_store(&db);
    assert_eq!(read_fingerprint(&fresh_engine(&db), &uris).await, fp);
    assert_verified(&store).await;
}
