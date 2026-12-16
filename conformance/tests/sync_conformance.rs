//! Declarative syncs (D47) committed through the write-ahead log answer
//! lookups, scans and undated counts exactly as the direct-canonical
//! [`CanonicalOracle`] does: upserts, supersession, retract-and-replace,
//! close-and-replace, scoped reconciliation with retraction and void
//! versions, before and after the log is flushed into level-0 segments.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_conformance::golden::{golden_today, reader, writer};
use normadb_conformance::oracle::{
    CanonicalOracle, OracleContext, OracleScan, OracleScanRow, PUBLIC,
};
use normadb_maint::{execute_wal_flush, select_wal_flush_plan, WalFlushTrigger};
use normadb_pack::DomainPack;
use normadb_query::{LookupRequest, LookupVersion, QueryEngine, QueryRequest, ScanRequest};
use normadb_store::{DatabaseStore, ObjectStoreClient};
use normadb_types::{Day, Identity, Lifecycle, NodeId, Tx, VersionId};
use normadb_write::commit::{
    create_database, execute_sync_wal, Committer, GroupCommitter, SyncOutcome, SyncRequest,
};
use serde_json::{json, Value};

const PACK: &str = include_str!("../vectors/oracle.pack.toml");
const AS_OF: [&str; 5] = [
    "1999-01-01",
    "2002-06-01",
    "2007-01-01",
    "2016-01-01",
    "2030-01-01",
];
const CUTOFFS: [Option<&str>; 3] = [None, Some("2003-01-01"), Some("2050-01-01")];

type Row = (i32, u32, u64, bool);
type Lookup = Option<(NodeId, BTreeSet<VersionId>)>;

fn day(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn iso(d: Day) -> String {
    d.to_iso_string().unwrap()
}

fn row(r: &OracleScanRow) -> Row {
    (r.valid_from.0, r.node.get(), r.version.get(), r.superseded)
}

fn contexts(tx: Tx) -> Vec<OracleContext> {
    let lifecycles = [
        vec![Lifecycle::Verified],
        vec![Lifecycle::Proposed, Lifecycle::Verified],
        Lifecycle::ALL.to_vec(),
    ];
    let mut out = Vec::new();
    for as_of in AS_OF.into_iter().map(day).chain([golden_today()]) {
        for cutoff in CUTOFFS {
            for lifecycle in &lifecycles {
                out.push(OracleContext {
                    tx,
                    as_of,
                    cutoff: cutoff.map(day),
                    labels: BTreeSet::from([PUBLIC.to_owned()]),
                    lifecycle: lifecycle.clone(),
                    min_tier_rank: 0,
                });
            }
        }
    }
    out
}

fn src(uri: &str) -> Value {
    json!({"uri": format!("https://example.org{uri}"), "producer": "sync-conformance"})
}

fn verified(valid_from: &str, asserted_at: Option<&str>) -> Value {
    json!({
        "valid_from": valid_from,
        "asserted_at": asserted_at,
        "tier": "machine",
        "lifecycle": "verified"
    })
}

fn item(uri: &str, kind: &str, text: &str, state: Value) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("uri".to_owned(), Value::from(uri));
    map.insert("kind".to_owned(), Value::from(kind));
    map.insert("text".to_owned(), Value::from(text));
    map.insert("source".to_owned(), src(uri));
    map.insert("state".to_owned(), state);
    Value::Object(map)
}

fn refs(from: &str, to: &str) -> Value {
    json!({
        "kind": "refs",
        "src_uri": from,
        "dst_uri": to,
        "source": src("/edges"),
        "state": verified("2000-01-01", Some("2001-01-01"))
    })
}

struct Env {
    store: Arc<DatabaseStore>,
    c: Arc<Committer>,
    g: GroupCommitter,
    pack: DomainPack,
    engine: QueryEngine,
    who: Identity,
}

impl Env {
    async fn new() -> Self {
        let store = Arc::new(DatabaseStore::new(
            ObjectStoreClient::in_memory("sync").unwrap(),
        ));
        let pack = DomainPack::parse(PACK).unwrap();
        create_database(&store, &pack, None, "creator")
            .await
            .unwrap();
        let c = Arc::new(
            Committer::start(Arc::clone(&store), "writer-1")
                .await
                .unwrap(),
        );
        let g = GroupCommitter::new(Arc::clone(&c));
        let engine = QueryEngine::new(Arc::clone(&store)).with_today(golden_today());
        Self {
            store,
            c,
            g,
            pack,
            engine,
            who: reader(&[]).unwrap(),
        }
    }

    async fn sync(&self, v: Value) -> SyncOutcome {
        let req: SyncRequest = serde_json::from_value(v).unwrap();
        Box::pin(execute_sync_wal(&self.g, &self.c, &req, &writer()))
            .await
            .unwrap()
    }

    async fn lookup(&self, c: &OracleContext, uris: &[String]) -> Vec<Lookup> {
        let req = LookupRequest {
            tx: Some(c.tx),
            as_of: Some(iso(c.as_of)),
            assertion_cutoff: c.cutoff,
            lifecycle: Some(c.lifecycle.clone()),
            labels: Some(Vec::new()),
            uris: uris.to_vec(),
            ..LookupRequest::default()
        };
        let resp = Box::pin(self.engine.lookup(&self.who, &req)).await.unwrap();
        resp.results
            .iter()
            .map(|g| {
                g.as_ref().map(|g| {
                    (
                        g.node.node_id,
                        g.versions.iter().map(LookupVersion::version_id).collect(),
                    )
                })
            })
            .collect()
    }

    async fn scan(&self, c: &OracleContext, timeline: bool) -> Vec<Row> {
        let mode = if timeline { "timeline" } else { "in_force" };
        let req: ScanRequest = serde_json::from_value(json!({
            "tx": c.tx,
            "as_of": iso(c.as_of),
            "assertion_cutoff": c.cutoff.map(iso),
            "lifecycle": c.lifecycle,
            "labels": [],
            "mode": mode,
            "include_superseded": timeline,
            "page": {"limit": 1000},
            "count": true
        }))
        .unwrap();
        let resp = Box::pin(self.engine.scan(&self.who, &req)).await.unwrap();
        assert!(resp.next_cursor.is_none());
        resp.rows
            .iter()
            .map(|r| {
                (
                    r.version.valid_from.0,
                    r.version.node_id.get(),
                    r.version.version_id.get(),
                    r.version.superseded,
                )
            })
            .collect()
    }

    async fn undated(&self, c: &OracleContext) -> u64 {
        let q: QueryRequest = serde_json::from_value(json!({
            "tx": c.tx,
            "as_of": iso(c.as_of),
            "assertion_cutoff": c.cutoff.map(iso),
            "lifecycle": c.lifecycle,
            "labels": [],
            "query": {"text": "doc"},
            "closure": null,
            "retrieval": {"top_k": 3}
        }))
        .unwrap();
        let resp = Box::pin(self.engine.query(&self.who, &q)).await.unwrap();
        resp.pack.omitted.undated_versions
    }

    async fn agree(&self, step: &str) -> BTreeMap<String, String> {
        let (head, _) = self.store.read_head(None).await.unwrap();
        let o = CanonicalOracle::load(&self.store, &head).await.unwrap();
        let uris: Vec<String> = o
            .node_ids()
            .filter_map(|n| o.node(n))
            .map(|r| r.uri.clone())
            .collect();
        let mut out = BTreeMap::new();
        for c in contexts(head.tx) {
            let key = format!(
                "as_of {} cutoff {:?} lifecycle {:?}",
                iso(c.as_of),
                c.cutoff.map(iso),
                c.lifecycle
            );
            let got = Box::pin(self.lookup(&c, &uris)).await;
            for (uri, g) in uris.iter().zip(&got) {
                let want = o.lookup(&self.pack, &c, o.node_by_uri(uri).unwrap());
                assert_eq!(g, &want, "{step}: lookup {uri} at {key}");
                out.insert(format!("{key} lookup {uri}"), format!("{want:?}"));
            }
            for timeline in [false, true] {
                let spec = OracleScan {
                    timeline,
                    include_superseded: timeline,
                    ..OracleScan::default()
                };
                let want: Vec<Row> = o.scan(&self.pack, &c, &spec).iter().map(row).collect();
                let got = Box::pin(self.scan(&c, timeline)).await;
                assert_eq!(got, want, "{step}: scan timeline {timeline} at {key}");
                out.insert(format!("{key} scan {timeline}"), format!("{want:?}"));
            }
            let want = o.undated_versions(&self.pack, &c);
            let got = Box::pin(self.undated(&c)).await;
            assert_eq!(got, want, "{step}: undated versions at {key}");
            out.insert(format!("{key} undated"), want.to_string());
        }
        out
    }
}

#[tokio::test]
async fn synced_histories_agree_with_the_canonical_oracle_before_and_after_a_flush() {
    let env = Env::new().await;

    let out = env
        .sync(json!({
            "items": [
                item("/d/1", "doc", "Doc one.", verified("2000-01-01", Some("2001-01-01"))),
                item("/d/2", "doc", "Doc two.", verified("2000-01-01", Some("2001-02-01"))),
                item("/d/3", "doc", "Doc three.", verified("2000-01-01", Some("2001-03-01"))),
                item("/d/4", "doc", "Doc four, undated.", verified("2000-01-01", None)),
                item("/v/1", "doc", "Void one.", verified("2000-01-01", Some("2001-04-01"))),
                item("/v/2", "doc", "Void two.", verified("2000-01-01", Some("2001-05-01"))),
                item("/m/1", "memo", "Memo one.", json!({"valid_from": "2000-01-01", "tier": "machine"})),
                item("/m/2", "memo", "Memo two.", verified("2000-01-01", None))
            ],
            "edges": [refs("/m/1", "/d/1"), refs("/d/2", "/d/1")]
        }))
        .await;
    assert_eq!(out.counts.versions_added, 8);
    assert_eq!(out.counts.edges_added, 2);
    Box::pin(env.agree("upsert")).await;

    let out = env
        .sync(json!({
            "items": [
                item("/d/1", "doc", "Doc one, amended.", verified("2005-01-01", Some("2005-02-01"))),
                item("/d/2", "doc", "Doc two, amended.", verified("2010-01-01", Some("2010-01-01")))
            ]
        }))
        .await;
    assert_eq!(out.counts.versions_superseded, 2);
    Box::pin(env.agree("supersede")).await;

    let out = env
        .sync(json!({
            "update_strategy": "retract_and_replace",
            "items": [item("/d/3", "doc", "Doc three, corrected.", verified("2000-01-01", Some("2001-03-01")))]
        }))
        .await;
    assert_eq!(out.counts.versions_retracted, 1);
    Box::pin(env.agree("retract_and_replace")).await;

    let out = env
        .sync(json!({
            "update_strategy": "close_and_replace",
            "items": [item("/m/2", "memo", "Memo two, replaced.", verified("2012-01-01", None))]
        }))
        .await;
    assert_eq!(out.counts.versions_superseded, 1);
    Box::pin(env.agree("close_and_replace")).await;

    let out = env
        .sync(json!({
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/d/"},
            "missing_policy": {"action": "retract"},
            "items": [
                item("/d/1", "doc", "Doc one, amended.", verified("2005-01-01", Some("2005-02-01"))),
                item("/d/3", "doc", "Doc three, corrected.", verified("2000-01-01", Some("2001-03-01")))
            ]
        }))
        .await;
    assert_eq!(out.counts.versions_unchanged, 2);
    assert_eq!(out.counts.versions_retracted, 3);
    Box::pin(env.agree("scoped_reconcile")).await;

    let void = json!({
        "mode": "scoped_reconcile",
        "scope_filter": {"uri_prefix": "/v/"},
        "missing_policy": {"action": "void", "valid_from": "2015-01-01", "asserted_at": "2015-01-01"},
        "items": [item("/v/1", "doc", "Void one.", verified("2000-01-01", Some("2001-04-01")))]
    });
    let out = env.sync(void.clone()).await;
    assert_eq!(out.counts.versions_voided, 1);
    Box::pin(env.agree("void")).await;
    let again = env.sync(void).await;
    assert!(again.batch_id.is_none());
    assert_eq!(again.tx, out.tx);

    let (head, _) = env.store.read_head(None).await.unwrap();
    assert!(
        !head.wal.is_empty(),
        "the syncs live in the write-ahead log"
    );
    let before = Box::pin(env.agree("before the flush")).await;
    let plan = select_wal_flush_plan(&head, WalFlushTrigger::Force, head.committed_at).unwrap();
    Box::pin(execute_wal_flush(&env.c, &plan)).await.unwrap();
    let (flushed, _) = env.store.read_head(None).await.unwrap();
    assert!(flushed.wal.len() < head.wal.len());
    let after = Box::pin(env.agree("after the flush")).await;
    assert_eq!(before, after);
}
