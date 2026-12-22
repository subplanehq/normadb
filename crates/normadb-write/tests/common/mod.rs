//! Shared fixtures for the committer tests: an in-memory database, a small
//! batch builder, identities and assertion helpers.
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
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::sync::Arc;

use normadb_canonical::{batches_to_rows, ChangeRow, ParquetFormat};
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, Manifest, ObjectStoreClient};
use normadb_types::{
    BatchId, ErrorCode, Identity, NormaError, Permission, Result, SegmentId, TargetType, Tx,
};
use normadb_write::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, write_segment_to_store,
    BatchMetadata, CommitRequest, DatabaseSnapshot, LoadScope, SegmentBuilder, SegmentData,
    SidecarBuildContext, StagedBatch, SupersessionPolicy,
};
use normadb_write::commit::{
    create_database, estimate_ids, CommitOutcome, Committer, ReviewSubmission, ReviewsOutcome,
    ReviewsRequest,
};
use serde_json::{json, Value};

pub const KT: &str = include_str!("kt.pack.toml");
pub const LEGAL: &str = include_str!("../../../../packs/legal.pack.toml");
pub const CLINICAL: &str = include_str!("../../../../packs/clinical.pack.toml");

pub const PRODUCER: &str = "test-extractor";

fn ident(name: &str, class: &str, perms: &[Permission]) -> Identity {
    Identity::new(
        name,
        class,
        Vec::<String>::new(),
        ["db"],
        perms.iter().copied(),
    )
    .unwrap()
}

/// The writer: a human with every permission but `admin`.
pub fn alice() -> Identity {
    ident(
        "alice",
        "human",
        &[
            Permission::Read,
            Permission::Write,
            Permission::Review,
            Permission::Erase,
        ],
    )
}

pub fn reviewer(name: &str) -> Identity {
    ident(name, "human", &[Permission::Read, Permission::Review])
}

pub fn bob() -> Identity {
    reviewer("bob")
}

pub fn carol() -> Identity {
    reviewer("carol")
}

pub fn dave() -> Identity {
    reviewer("dave")
}

/// A model-class reviewer.
pub fn robo() -> Identity {
    ident("robo", "model", &[Permission::Read, Permission::Review])
}

/// The producer itself, reviewing.
pub fn producer_reviewer() -> Identity {
    ident(PRODUCER, "human", &[Permission::Read, Permission::Review])
}

pub fn source(uri: &str) -> Value {
    json!({"uri": uri, "producer": PRODUCER, "producer_version": "1.0"})
}

/// A batch under construction.
#[derive(Clone, Debug)]
pub struct B(pub StagedBatch);

impl Default for B {
    fn default() -> Self {
        Self::new()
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
        let scope = "x";
        self.0.nodes.push(
            serde_json::from_value(
                json!({"uri": uri, "kind": kind, "scope": scope, "attrs": attrs}),
            )
            .unwrap(),
        );
        self
    }

    /// A version; `extra` is merged into the default object (use it for
    /// `state`, `evidence`, `attrs`, `variant`, `title`).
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

    /// An edge; `extra` is merged into `{ref, kind, src, dst, source, state}`.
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

    pub fn mention(mut self, v: Value) -> Self {
        self.0.mentions.push(serde_json::from_value(v).unwrap());
        self
    }

    pub fn passage(mut self, v: Value) -> Self {
        self.0.passages.push(serde_json::from_value(v).unwrap());
        self
    }

    /// A vector for passage `seq` of the committed version `version`.
    pub fn vector(mut self, version: u64, seq: u32, vector: Vec<f32>) -> Self {
        self.0.vectors.push(
            serde_json::from_value(
                json!({"version": version, "seq": seq, "space": "default", "vector": vector}),
            )
            .unwrap(),
        );
        self
    }

    /// An approving review of a local item (`type` is `version`, `edge`
    /// or `mention`).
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

    pub fn review(mut self, v: Value) -> Self {
        self.0.reviews.push(serde_json::from_value(v).unwrap());
        self
    }

    /// A state change of an existing item.
    pub fn change(mut self, ty: &str, id: u64, set: Value) -> Self {
        self.0.state_changes.push(
            serde_json::from_value(json!({"target": {"type": ty, "id": id}, "set": set})).unwrap(),
        );
        self
    }

    pub fn change_raw(mut self, v: Value) -> Self {
        self.0
            .state_changes
            .push(serde_json::from_value(v).unwrap());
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

fn merge(into: &mut Value, extra: Value) {
    if let (Value::Object(a), Value::Object(b)) = (into, extra) {
        for (k, v) in b {
            a.insert(k, v);
        }
    }
}

/// A test database with its committer.
pub struct Db {
    pub store: Arc<DatabaseStore>,
    pub c: Committer,
    pub pack: DomainPack,
}

pub fn new_store() -> Arc<DatabaseStore> {
    Arc::new(DatabaseStore::new(
        ObjectStoreClient::in_memory("db").unwrap(),
    ))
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
    Db { store, c, pack }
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

    /// The full state at the head.
    pub async fn snap(&self) -> DatabaseSnapshot {
        let head = self.head().await;
        let mut datas = Vec::new();
        for s in &head.segments {
            datas.push((
                s.id,
                load_segment_data(&self.store, s, LoadScope::Metadata)
                    .await
                    .unwrap(),
            ));
        }
        DatabaseSnapshot::from_segments_with_policy(
            Some(head.tx),
            datas.iter().map(|(i, d)| (*i, d)),
            SupersessionPolicy::from_pack(&self.pack),
        )
    }

    /// [`DatabaseSnapshot::load`] of `head`, under the pack's supersession
    /// policy.
    pub async fn loaded(&self, head: &Manifest) -> DatabaseSnapshot {
        DatabaseSnapshot::load_with_policy(
            &self.store,
            head,
            SupersessionPolicy::from_pack(&self.pack),
        )
        .await
        .unwrap()
    }

    pub async fn reviews(
        &self,
        who: &Identity,
        items: &[(TargetType, u64, &str, Option<&str>)],
        apply: bool,
    ) -> Result<ReviewsOutcome> {
        let reviews = items
            .iter()
            .map(|(t, id, verdict, tier)| ReviewSubmission {
                target_type: *t,
                target_id: *id,
                verdict: (*verdict).to_owned(),
                tier: tier.map(str::to_owned),
                note: None,
            })
            .collect();
        self.c
            .submit_reviews(ReviewsRequest { reviews, apply }, who)
            .await
    }

    /// Builds `b` on the head like the committer would, then lets `f`
    /// tamper with the segment's rows and rewrites it under a fresh
    /// reserved segment ID. Simulates a buggy or malicious builder.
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

    /// The change log of `tx`.
    pub async fn changes(&self, tx: Tx) -> Vec<ChangeRow> {
        let bytes = self
            .store
            .client()
            .get(&layout::change_path(tx))
            .await
            .unwrap();
        let batches = ParquetFormat::new().scan(&bytes, None, None).unwrap();
        batches_to_rows(&batches).unwrap()
    }

    pub async fn has_changes(&self, tx: Tx) -> bool {
        self.store
            .client()
            .get_opt(&layout::change_path(tx))
            .await
            .unwrap()
            .is_some()
    }
}

/// Asserts that `r` failed with `code` and a detail with `rule`.
#[track_caller]
pub fn assert_rule<T: std::fmt::Debug>(r: Result<T>, code: ErrorCode, rule: &str) -> NormaError {
    match r {
        Ok(v) => panic!("expected {code:?}/{rule}, got Ok({v:?})"),
        Err(e) => {
            assert_eq!(e.code(), code, "unexpected error: {e:?}");
            assert!(
                e.details().iter().any(|d| d.rule.as_deref() == Some(rule)),
                "no detail with rule {rule}: {e:?}"
            );
            e
        }
    }
}

pub fn tx(n: u64) -> Tx {
    Tx::new(n).unwrap()
}

pub fn unit(seed: usize, dim: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dim];
    v[seed % dim] = 1.0;
    v
}
