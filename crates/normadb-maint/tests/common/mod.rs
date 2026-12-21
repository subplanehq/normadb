//! Shared fixtures for the maintenance tests: an in-memory database built with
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

pub mod pausing;

use std::sync::Arc;

use normadb_pack::DomainPack;
use normadb_query::{QueryEngine, QueryRequest, QueryResponse};
use normadb_store::{DatabaseStore, Manifest, ObjectStoreClient};
use normadb_types::{BatchId, Day, EdgeId, Identity, Permission, Result, Tx, VersionId};
use normadb_write::build::{BatchMetadata, StagedBatch};
use normadb_write::commit::{create_database, CommitOutcome, Committer};
use serde_json::{json, Value};

pub const LEGAL: &str = include_str!("../../../../packs/legal.pack.toml");
pub const CLINICAL: &str = include_str!("../../../../packs/clinical.pack.toml");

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
    db_on(new_store(), pack_toml).await
}

/// A test database created in `store`.
pub async fn db_on(store: Arc<DatabaseStore>, pack_toml: &str) -> Db {
    let pack = DomainPack::parse(pack_toml).unwrap();
    create_database(&store, &pack, None, "creator")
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

    /// Runs a query given as JSON, as `who`.
    pub async fn query_as(&self, who: &Identity, req: Value) -> Result<QueryResponse> {
        let r: QueryRequest = serde_json::from_value(req).expect("request parses");
        self.engine.query(who, &r).await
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

impl B {
    pub fn mention(mut self, v: Value) -> Self {
        self.0.mentions.push(serde_json::from_value(v).unwrap());
        self
    }
}

/// A store sharing `db`'s objects but with empty caches (a fresh process).
pub fn fresh_engine(db: &Db) -> QueryEngine {
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    QueryEngine::new(store).with_today(today())
}

/// Everything a read can observe that compaction must not change: for
/// each read context, the eligible versions per looked-up URI, the set of
/// query results with their treatment and closure, and the exact-mode
/// vector ranking.
pub async fn read_fingerprint(engine: &QueryEngine, uris: &[String]) -> Vec<String> {
    use std::collections::BTreeSet;
    let mut out = Vec::new();
    let label_sets: [&[&str]; 3] = [&[], &["court:sealed"], &["court:sealed", "court:juv"]];
    let lifecycles = [json!(["proposed"]), json!(["verified"]), any_life()];
    for as_of in ["1995-06-01", "2005-06-01", "2015-06-01", "2024-01-01"] {
        for labels in label_sets {
            let who = reader(labels);
            for life in &lifecycles {
                let lk: normadb_query::LookupRequest = serde_json::from_value(
                    json!({"uris": uris, "as_of": as_of, "lifecycle": life}),
                )
                .unwrap();
                let r = engine.lookup(&who, &lk).await.unwrap();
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
                out.push(format!("lookup {as_of} {labels:?} {life}: {per:?}"));

                let q: normadb_query::QueryRequest = serde_json::from_value(json!({
                    "query": {"text": "rule clause wages hours overtime"}, "as_of": as_of, "lifecycle": life,
                    "retrieval": {"top_k": 100, "candidates": 2000, "collapse_variants": false},
                    "budget": {"max_bytes": 1_000_000}
                }))
                .unwrap();
                let r = engine.query(&who, &q).await.unwrap();
                let items: BTreeSet<String> = r
                    .pack
                    .items
                    .iter()
                    .map(|i| {
                        let mut tr: Vec<u64> =
                            i.treatment.iter().map(|t| t.edge_id.get()).collect();
                        tr.sort_unstable();
                        let mut cl: Vec<String> = i
                            .closure
                            .iter()
                            .map(|c| format!("{}:{:?}:{:?}", c.rule, c.reference, c.via))
                            .collect();
                        cl.sort();
                        format!(
                            "{} {} {:?} {:?} {:?}",
                            i.node.uri, i.version.version_id, i.node.redirected_from, tr, cl
                        )
                    })
                    .collect();
                out.push(format!("query {as_of} {labels:?} {life}: {items:?}"));
            }
        }
        for axis in [0usize, 1, 2, 5] {
            let q: normadb_query::QueryRequest = serde_json::from_value(json!({
                "query": {"vectors": {"default": unit(axis, 1024)}}, "as_of": as_of,
                "lifecycle": any_life(), "closure": null,
                "retrieval": {"top_k": 5, "vector_mode": "exact", "collapse_variants": false}
            }))
            .unwrap();
            let r = engine.query(&reader(&["court:sealed"]), &q).await.unwrap();
            let ranked: Vec<u64> = r
                .pack
                .items
                .iter()
                .map(|i| i.version.version_id.get())
                .collect();
            out.push(format!("vector {as_of} axis {axis}: {ranked:?}"));
        }
    }
    out
}

/// A dataset with amendments, state patches, tombstoned edges, a redirect,
/// mentions, negative treatment, vectors and one erasure, built over
/// several commits so that it spans several delta segments.
pub async fn rich_dataset(db: &Db) -> Vec<String> {
    let dim = 1024;
    let text = |i: usize| format!("Section {i} rule clause on wages and hours.");
    let mut b = B::new();
    for i in 0..6 {
        let uri = format!("/s/{i}");
        let t = text(i);
        let acl = if i % 3 == 2 {
            json!({"allow": ["court:sealed"]})
        } else {
            json!({"allow": ["public"]})
        };
        b = b
            .node(&uri, "statute_section", json!({}))
            .version(
                &format!("v{i}"),
                &uri,
                &t,
                json!({"state": {"valid_from": format!("{}-01-01", 1990 + i), "tier": "machine", "acl": acl}}),
            )
            .passage(&format!("v{i}"), 0, 0, t.len(), Some(json!({"default": unit(i, dim)})));
    }
    b = b
        .edge("c01", "cites", "/s/0", "/s/1", json!({}))
        .edge("c12", "cites", "/s/1", "/s/2", json!({}))
        .edge("sr34", "special_rule_of", "/s/3", "/s/4", json!({}))
        .edge(
            "rep50",
            "repeals",
            "/s/5",
            "/s/0",
            json!({"evidence": span("v5", 0, 9), "state": {"valid_from": "2010-01-01", "asserted_at": "2009-12-01", "tier": "machine"}}),
        )
        .mention(json!({
            "ref": "m1", "version": {"ref": "v1"}, "byte_start": 0, "byte_len": 9,
            "surface": "Section 1", "source": source("https://example.org/m"),
            "resolution": {"node": "/s/2", "confidence": 9000}
        }));
    let o1 = db.ok(&b).await;

    let t = "Section 0 rule clause, as amended.";
    let o2 = db
        .ok(&B::new()
            .version(
                "v0b",
                "/s/0",
                t,
                json!({"state": {"valid_from": "2008-01-01", "tier": "machine"}}),
            )
            .passage(
                "v0b",
                0,
                0,
                t.len(),
                Some(json!({"default": mix(0, 3, 0.4, dim)})),
            )
            .change(
                "version",
                vid(&o1, "v0").get(),
                json!({"valid_to": "2008-01-01"}),
            )
            .edge("c0b2", "cites", "/s/0", "/s/2", json!({})))
        .await;
    db.ok(&B::new()
        .change("version", vid(&o1, "v1").get(), json!({"tier": "reviewed"}))
        .change(
            "version",
            vid(&o1, "v3").get(),
            json!({"acl": {"allow": ["court:juv"]}}),
        )
        .change(
            "edge",
            eid(&o1, "c12").get(),
            json!({"valid_to": "2012-01-01"}),
        )
        .change(
            "edge",
            eid(&o1, "sr34").get(),
            json!({"lifecycle": "rejected"}),
        ))
    .await;
    let t = "Section 6 rule clause on overtime.";
    db.ok(&B::new()
        .redirect("/s/4", Some("/s/3"))
        .node("/s/6", "statute_section", json!({}))
        .version(
            "v6",
            "/s/6",
            t,
            json!({"state": {"valid_from": "2001-01-01", "tier": "machine"}}),
        )
        .passage("v6", 0, 0, t.len(), Some(json!({"default": unit(6, dim)}))))
        .await;
    db.ok(&B::new().change(
        "version",
        vid(&o2, "v0b").get(),
        json!({"flags_set": ["transitional"]}),
    ))
    .await;
    db.ok(&B::new().change(
        "version",
        vid(&o2, "v0b").get(),
        json!({"flags_clear": ["transitional"]}),
    ))
    .await;
    db.c.commit_erase(
        &[(normadb_types::TargetType::Version, vid(&o1, "v1").get())],
        "court order",
        false,
        &alice(),
    )
    .await
    .unwrap();
    (0..7).map(|i| format!("/s/{i}")).collect()
}

/// The small tritemporal test pack: `section` (supersession), `case`
/// (no supersession), no review rules.
pub const TT: &str = include_str!("../tt.pack.toml");

impl B {
    /// An approving review of an item of this batch.
    pub fn approve(mut self, ty: &str, r: &str) -> Self {
        self.0.reviews.push(
            serde_json::from_value(json!({"target": {"type": ty, "ref": r}, "verdict": "approve"}))
                .unwrap(),
        );
        self
    }

    /// A state change with a K13 `correction` note.
    pub fn correct(mut self, ty: &str, id: u64, set: Value, note: &str) -> Self {
        self.0.state_changes.push(
            serde_json::from_value(json!({
                "target": {"type": ty, "id": id}, "set": set, "correction": note
            }))
            .unwrap(),
        );
        self
    }
}

/// The head snapshot of `db` under its pack's supersession policy.
pub async fn policy_snapshot(db: &Db) -> normadb_write::build::DatabaseSnapshot {
    let head = db.head().await;
    normadb_write::build::DatabaseSnapshot::load_with_policy(
        &db.store,
        &head,
        normadb_write::build::SupersessionPolicy::from_pack(&db.pack),
    )
    .await
    .unwrap()
}
