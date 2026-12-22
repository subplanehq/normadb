//! Shared fixtures for the query tests: an in-memory database built with
//! the real committer, a batch builder and identities.
#![allow(
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![allow(
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    reason = "shared test fixtures, not a public API; not every binary trips each lint"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::sync::Arc;

use normadb_pack::DomainPack;
use normadb_query::{QueryEngine, QueryRequest, QueryResponse};
use normadb_store::{CacheConfig, DatabaseStore, Manifest, ObjectStoreClient, TwoTierCache};
use normadb_types::{BatchId, Day, EdgeId, Identity, Permission, Result, SegmentId, Tx, VersionId};
use normadb_write::build::staging::save_built;
use normadb_write::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, write_segment_to_store,
    BatchMetadata, CommitRequest, DatabaseSnapshot, LoadScope, SegmentBuilder, SegmentData,
    SidecarBuildContext, StagedBatch,
};
use normadb_write::commit::{create_database, estimate_ids, CommitOutcome, Committer};
use serde_json::{json, Value};

pub const LEGAL: &str = include_str!("../../../../packs/legal.pack.toml");
pub const CLINICAL: &str = include_str!("../../../../packs/clinical.pack.toml");
/// The tritemporal test pack (no review rules).
pub const TT: &str = include_str!("../tt.pack.toml");

pub const PRODUCER: &str = "test-extractor";

pub fn ident(name: &str, labels: &[&str], perms: &[Permission]) -> Identity {
    Identity::new(
        name,
        "human",
        labels.iter().map(|s| (*s).to_owned()),
        ["db"],
        perms.iter().copied(),
    )
    .unwrap()
}

/// The writer.
pub fn alice() -> Identity {
    ident(
        "alice",
        &[],
        &[
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Erase,
            Permission::Admin,
        ],
    )
}

/// A reader with `labels`.
pub fn reader(labels: &[&str]) -> Identity {
    ident("reader", labels, &[Permission::Read])
}

/// An auditor (read + audit) with no labels of its own.
pub fn auditor() -> Identity {
    ident("auditor", &[], &[Permission::Read, Permission::Audit])
}

pub fn source(uri: &str) -> Value {
    json!({"uri": uri, "producer": PRODUCER, "producer_version": "1.0"})
}

pub fn span(r: &str, start: usize, len: usize) -> Value {
    json!({"version": {"ref": r}, "byte_start": start, "byte_len": len})
}

/// A batch under construction.
#[derive(Clone, Debug)]
pub struct B(pub StagedBatch);

impl Default for B {
    fn default() -> Self {
        Self::new()
    }
}

fn merge(into: &mut Value, extra: Value) {
    if let (Value::Object(a), Value::Object(b)) = (into, extra) {
        for (k, v) in b {
            a.insert(k, v);
        }
    }
}

impl B {
    pub fn new() -> Self {
        Self(StagedBatch::new(BatchMetadata::new(
            BatchId::generate(),
            PRODUCER,
        )))
    }

    pub fn id(&self) -> BatchId {
        self.0.meta.batch_id.clone()
    }

    pub fn node(mut self, uri: &str, kind: &str, attrs: Value) -> Self {
        self.0.nodes.push(
            serde_json::from_value(
                json!({"uri": uri, "kind": kind, "scope": "us/ny", "attrs": attrs}),
            )
            .unwrap(),
        );
        self
    }

    pub fn node_raw(mut self, v: Value) -> Self {
        self.0.nodes.push(serde_json::from_value(v).unwrap());
        self
    }

    /// A version without passages; `extra` is merged into the default.
    pub fn version(mut self, r: &str, node: &str, text: &str, extra: Value) -> Self {
        let mut v = json!({
            "ref": r, "node": node, "variant": "en", "text": text,
            "source": source(&format!("https://example.org{node}")),
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        });
        merge(&mut v, extra);
        self.0.versions.push(serde_json::from_value(v).unwrap());
        self
    }

    /// A version with one passage (seq 0) covering its whole text.
    pub fn vp(self, r: &str, node: &str, text: &str, extra: Value) -> Self {
        let len = text.len();
        self.version(r, node, text, extra)
            .passage(r, 0, 0, len, None)
    }

    pub fn passage(
        mut self,
        r: &str,
        seq: u32,
        start: usize,
        len: usize,
        vectors: Option<Value>,
    ) -> Self {
        let mut v =
            json!({"version": {"ref": r}, "seq": seq, "byte_start": start, "byte_len": len});
        if let Some(vx) = vectors {
            v["vectors"] = vx;
        }
        self.0.passages.push(serde_json::from_value(v).unwrap());
        self
    }

    /// An edge; `extra` is merged into the default.
    pub fn edge(mut self, r: &str, kind: &str, src: &str, dst: &str, extra: Value) -> Self {
        let mut v = json!({
            "ref": r, "kind": kind, "src": src, "dst": dst,
            "source": source("https://example.org/edges"),
            "state": {"valid_from": "2000-01-01", "tier": "machine"}
        });
        merge(&mut v, extra);
        self.0.edges.push(serde_json::from_value(v).unwrap());
        self
    }

    /// A state change of an existing item.
    pub fn change(mut self, ty: &str, id: u64, set: Value) -> Self {
        self.0.state_changes.push(
            serde_json::from_value(json!({"target": {"type": ty, "id": id}, "set": set})).unwrap(),
        );
        self
    }

    /// An approving review of an item of this batch.
    pub fn approve(mut self, ty: &str, r: &str) -> Self {
        self.0.reviews.push(
            serde_json::from_value(json!({"target": {"type": ty, "ref": r}, "verdict": "approve"}))
                .unwrap(),
        );
        self
    }

    /// An approving review of an existing item.
    pub fn approve_id(mut self, ty: &str, id: u64) -> Self {
        self.0.reviews.push(
            serde_json::from_value(json!({"target": {"type": ty, "id": id}, "verdict": "approve"}))
                .unwrap(),
        );
        self
    }

    pub fn redirect(mut self, node: &str, to: Option<&str>) -> Self {
        self.0
            .redirects
            .push(serde_json::from_value(json!({"node": node, "to": to})).unwrap());
        self
    }

    pub fn erase(mut self, ty: &str, id: u64, immediate: bool) -> Self {
        self.0.erasures.push(
            serde_json::from_value(json!({
                "target": {"type": ty, "id": id}, "reason": "test", "immediate": immediate
            }))
            .unwrap(),
        );
        self
    }
}

/// A test database with its committer and a query engine.
pub struct Db {
    pub store: Arc<DatabaseStore>,
    pub c: Committer,
    pub pack: DomainPack,
    pub engine: QueryEngine,
    /// The reference engine for overlay reads: serves them from a full
    /// post-batch snapshot (`Mode::Reconstructed`). One per database, with
    /// a single adopted commit, so comparing modes keeps memory bounded.
    pub reconstructed: QueryEngine,
    /// The `Mode::Index` engine again, over a cache that treats every file
    /// as large (small-file limit 0), so overlay reads of store segments go
    /// through lazy range reads; one adopted commit.
    pub ranged: QueryEngine,
}

pub fn new_store() -> Arc<DatabaseStore> {
    Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ))
}

/// The date the engine uses when a request has no `as_of`.
pub fn today() -> Day {
    Day::parse_iso("2024-06-01").unwrap()
}

pub async fn db(pack_toml: &str) -> Db {
    let store = new_store();
    let pack = DomainPack::parse(pack_toml).unwrap();
    create_database(&store, &pack, None, "creator")
        .await
        .unwrap();
    let c = Committer::start(Arc::clone(&store), "writer-1")
        .await
        .unwrap();
    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    let reconstructed = QueryEngine::new(Arc::clone(&store))
        .with_today(today())
        .with_max_cached_commits(1)
        .with_reconstructed_overlays();
    let ranged_store = Arc::new(DatabaseStore::with_cache(
        store.client().clone(),
        Arc::new(TwoTierCache::new(CacheConfig {
            small_file_limit: 0,
            ..CacheConfig::default()
        })),
    ));
    let ranged = QueryEngine::new(ranged_store)
        .with_today(today())
        .with_max_cached_commits(1);
    Db {
        store,
        c,
        pack,
        engine,
        reconstructed,
        ranged,
    }
}

/// The head state, loaded from the store.
pub async fn loaded_head(store: &DatabaseStore) -> DatabaseSnapshot {
    let (head, _) = store.read_head(None).await.unwrap();
    DatabaseSnapshot::load(store, &head).await.unwrap()
}

impl Db {
    pub async fn commit(&self, b: &B) -> Result<CommitOutcome> {
        self.c.stage_build_and_commit(&b.0, &alice()).await
    }

    pub async fn ok(&self, b: &B) -> CommitOutcome {
        match self.commit(b).await {
            Ok(o) => o,
            Err(e) => panic!("commit failed: {e:?}"),
        }
    }

    pub async fn head(&self) -> Manifest {
        (*self.store.read_head(None).await.unwrap().0).clone()
    }

    /// Builds `b` on the head without committing it and stores it as an
    /// overlay.
    pub async fn build_overlay(&self, b: &B, who: &Identity) -> BatchId {
        let reservation = self.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
        let snapshot = loaded_head(&self.store).await;
        let (req, _) = SegmentBuilder::new()
            .build_batch(&self.store, &b.0, reservation, who, &snapshot)
            .await
            .unwrap();
        save_built(&self.store, &req).await.unwrap();
        b.id()
    }

    pub async fn tampered(&self, b: &B, f: impl FnOnce(&mut SegmentData)) -> CommitRequest {
        let mut want = estimate_ids(&b.0);
        want.segment_id = 2;
        let reservation = self.c.reserve_ids(want).await.unwrap();
        let head = self.head().await;
        let target = head.tx.checked_next().unwrap();
        let (mut req, _) = SegmentBuilder::new()
            .build_batch(
                &self.store,
                &b.0,
                reservation,
                &alice(),
                &loaded_head(&self.store).await,
            )
            .await
            .unwrap();
        let mut data = load_segment_data(&self.store, &req.segment, LoadScope::All)
            .await
            .unwrap();
        f(&mut data);
        let mut others = Vec::new();
        for s in &head.segments {
            others.push((
                s.id,
                load_segment_data(&self.store, s, LoadScope::Metadata)
                    .await
                    .unwrap(),
            ));
        }
        let pre =
            DatabaseSnapshot::from_segments(Some(head.tx), others.iter().map(|(i, d)| (*i, d)));
        let id = SegmentId::new(reservation.segment_id.start + 1).unwrap();
        let ctx = SidecarBuildContext::derive(&data, &pre).unwrap();
        sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
        let sidecars = build_all_sidecars(&data, &ctx, &self.pack, head.layout_epoch, id).unwrap();
        req.segment = write_segment_to_store(
            &self.store,
            head.db_id,
            0,
            target,
            target,
            id,
            head.layout_epoch,
            &data,
            &sidecars,
            &self.pack,
        )
        .await
        .unwrap();
        req.lexical_stats_delta = sidecars.lexical_stats;
        req
    }

    /// Runs a query given as JSON, as `who`.
    pub async fn query_as(&self, who: &Identity, req: Value) -> Result<QueryResponse> {
        let r: QueryRequest = serde_json::from_value(req).expect("request parses");
        self.engine.query(who, &r).await
    }

    /// Runs an overlay query as `who` in `Mode::Index` (the engine's path)
    /// and again on an engine serving overlays from a full post-batch
    /// snapshot (`Mode::Reconstructed`, the pre-index path), and checks
    /// that both responses serialize to the same bytes. Returns the
    /// indexed response. The reference engine is shared by every call and
    /// keeps one commit, so this holds at most one extra head state.
    pub async fn overlay_modes_agree(&self, who: &Identity, req: Value) -> Result<QueryResponse> {
        let r: QueryRequest = serde_json::from_value(req.clone()).expect("request parses");
        let indexed = self.engine.query(who, &r).await;
        let other = self.reconstructed.query(who, &r).await;
        let ranged = self.ranged.query(who, &r).await;
        match (&indexed, &ranged) {
            (Ok(a), Ok(b)) => assert_eq!(
                serde_json::to_vec(a).unwrap(),
                serde_json::to_vec(b).unwrap(),
                "range-read overlay differs for {req}"
            ),
            (Err(a), Err(b)) => {
                assert_eq!((a.code(), a.details()), (b.code(), b.details()), "{req}");
            }
            _ => panic!("range-read overlay differs for {req}: {indexed:?} vs {ranged:?}"),
        }
        match (&indexed, &other) {
            (Ok(a), Ok(b)) => {
                let (ja, jb) = (comparable(a), comparable(b));
                if ja != jb {
                    let va: Value = serde_json::from_slice(&ja).unwrap();
                    let vb: Value = serde_json::from_slice(&jb).unwrap();
                    let mut diffs = Vec::new();
                    json_diff("", &va, &vb, &mut diffs);
                    panic!("overlay modes differ for {req}:\n{}", diffs.join("\n"));
                }
            }
            (Err(a), Err(b)) => {
                assert_eq!((a.code(), a.details()), (b.code(), b.details()), "{req}");
            }
            _ => panic!("overlay modes differ for {req}: {indexed:?} vs {other:?}"),
        }
        indexed
    }

    /// Runs a query as a reader with no extra labels.
    pub async fn query(&self, req: Value) -> QueryResponse {
        match self.query_as(&reader(&[]), req).await {
            Ok(r) => r,
            Err(e) => panic!("query failed: {e:?}"),
        }
    }
}

pub fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

pub fn vid(o: &CommitOutcome, r: &str) -> VersionId {
    o.assigned.versions[r]
}

pub fn eid(o: &CommitOutcome, r: &str) -> EdgeId {
    o.assigned.edges[r]
}

/// A unit vector along axis `seed`.
pub fn unit(seed: usize, dim: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dim];
    v[seed % dim] = 1.0;
    v
}

/// A unit vector mostly along `a`, a little along `b`.
pub fn mix(a: usize, b: usize, w: f32, dim: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dim];
    v[a % dim] = 1.0;
    v[b % dim] += w;
    let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    v.iter_mut().for_each(|x| *x /= n);
    v
}

/// The URIs of a pack's items, in rank order.
pub fn uris(r: &QueryResponse) -> Vec<String> {
    r.pack.items.iter().map(|i| i.node.uri.clone()).collect()
}

/// The lifecycle filter that admits unreviewed test data.
pub fn any_life() -> Value {
    json!(["proposed", "verified"])
}

/// The serialized response with the explain count of pruned segments
/// (which measures the execution path, not the result) cleared.
fn comparable(r: &QueryResponse) -> Vec<u8> {
    let mut r = r.clone();
    if let Some(e) = r.explain.as_mut() {
        e.segments_pruned = None;
    }
    serde_json::to_vec(&r).unwrap()
}

/// The paths at which two JSON values differ (at most 20), with both sides.
pub fn json_diff(path: &str, a: &Value, b: &Value, out: &mut Vec<String>) {
    if out.len() >= 20 || a == b {
        return;
    }
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                let null = Value::Null;
                let p = format!("{path}/{k}");
                json_diff(
                    &p,
                    x.get(k).unwrap_or(&null),
                    y.get(k).unwrap_or(&null),
                    out,
                );
            }
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (i, (u, v)) in x.iter().zip(y).enumerate() {
                json_diff(&format!("{path}/{i}"), u, v, out);
            }
        }
        _ => out.push(format!("{path}: index {a} vs reconstructed {b}")),
    }
}
