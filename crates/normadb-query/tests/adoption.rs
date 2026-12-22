//! Commit adoption (incremental reuse, lazy heavy sidecars, the bounded
//! commit cache), overlays evaluated with every commit check (spec 03 §13)
//! and the mention lifecycle gate of indexed graph reads (spec 01 §9.1).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use common::*;
use normadb_query::{LookupRequest, QueryEngine, ReplayLevel, TraverseRequest};
use normadb_store::{DatabaseStore, FileKey, FileRef};
use normadb_types::{BatchId, ErrorCode, Identity, Permission, TargetType, Tx};
use normadb_write::build::staging::save_built;
use normadb_write::build::{SegmentBuilder, SnapshotView};
use normadb_write::commit::{estimate_ids, ReviewSubmission, ReviewsRequest};
use serde_json::{json, Value};

/// An approving review of a local item, or of an existing one by ID.
fn approve(mut b: B, ty: &str, r: &str) -> B {
    b.0.reviews.push(
        serde_json::from_value(json!({"target": {"type": ty, "ref": r}, "verdict": "approve"}))
            .unwrap(),
    );
    b
}

fn approve_id(mut b: B, ty: &str, id: u64) -> B {
    b.0.reviews.push(
        serde_json::from_value(json!({"target": {"type": ty, "id": id}, "verdict": "approve"}))
            .unwrap(),
    );
    b
}

fn human(name: &str) -> Identity {
    ident(name, &[], &[Permission::Read, Permission::Review])
}

/// Every object in the store, by key, with its size.
async fn objects(store: &DatabaseStore) -> BTreeMap<String, u64> {
    store
        .client()
        .list_prefix("")
        .await
        .unwrap()
        .into_iter()
        .map(|m| (m.path, m.size))
        .collect()
}

/// Builds a batch on the head without committing it.
async fn build_overlay(db: &Db, b: &B, who: &Identity) -> BatchId {
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let r = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, who)
        .await
        .unwrap();
    save_built(&db.store, &r).await.unwrap();
    b.id()
}

fn lookup(uri: &str) -> LookupRequest {
    serde_json::from_value(json!({"uris": [uri], "lifecycle": any_life()})).unwrap()
}

/// The light files (pinned at adoption) of every segment of a manifest.
fn light_files(m: &normadb_store::Manifest) -> BTreeSet<FileKey> {
    let mut out = BTreeSet::new();
    for s in &m.segments {
        for f in &s.index {
            if ["rows", "temporal", "bitmaps", "hints", "uri"].contains(&f.name.as_str()) {
                out.insert(FileKey::of(&FileRef::new(f.path.clone(), f.size, f.sha256)));
            }
        }
        if let Some(p) = &s.patch {
            out.insert(FileKey::of(&FileRef::new(p.path.clone(), p.size, p.sha256)));
        }
        if let Some(d) = &s.digests {
            out.insert(FileKey::of(d));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn adoption_reuses_segments_and_the_commit_cache_is_bounded() {
    let db = db(LEGAL).await;
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(Arc::clone(&store))
        .with_today(today())
        .with_max_cached_commits(2);
    let mut prev: Option<Arc<normadb_query::LoadedCommit>> = None;
    let mut first_vid = None;
    let mut first_tx = None;
    for i in 0..5 {
        let uri = format!("/us/ny/adopt/{i}");
        let o = db
            .ok(&B::new().node(&uri, "statute_section", json!({})).vp(
                "v",
                &uri,
                &format!("Adopted text number {i}."),
                json!({}),
            ))
            .await;
        if i == 0 {
            first_vid = Some(vid(&o, "v"));
            first_tx = Some(o.tx);
        }
        if i == 2 {
            db.ok(&B::new().change(
                "version",
                first_vid.unwrap().get(),
                json!({"valid_to": "2030-01-01"}),
            ))
            .await;
        }
        let r = engine.lookup(&reader(&[]), &lookup(&uri)).await.unwrap();
        assert!(r.results[0].is_some());
        let head = db.head().await;
        let cur = engine.cached_commit(head.tx).expect("head adopted");
        assert!(engine.cached_commits() <= 2, "the cache stays bounded");
        for s in &cur.segments {
            assert_eq!(s.heavy_sidecars_loaded(), 0);
        }
        if let Some(p) = &prev {
            for s in &cur.segments {
                match p.segments.iter().find(|q| q.entry.id == s.entry.id) {
                    Some(q) if q.entry == s.entry => assert!(Arc::ptr_eq(q, s)),
                    Some(q) => {
                        assert!(!Arc::ptr_eq(q, s));
                        assert_ne!(q.entry.patch, s.entry.patch);
                    }
                    None => {}
                }
            }
            assert!(Arc::ptr_eq(&p.pack, &cur.pack), "the pack is reused");
            assert!(Arc::ptr_eq(&p.analyzers, &cur.analyzers));
        }
        let mut want = BTreeSet::new();
        for tx in 1..=head.tx.get() {
            if let Some(c) = engine.cached_commit(Tx::new(tx).unwrap()) {
                want.extend(light_files(&c.manifest));
            }
        }
        assert_eq!(store.cache().metrics().pinned_files, want.len() as u64);
        for k in &want {
            assert!(store.cache().get_pinned(k).is_some(), "{k:?} pinned");
        }
        prev = Some(cur);
    }
    let r = engine
        .lookup(
            &reader(&[]),
            &serde_json::from_value(json!({"uris": ["/us/ny/adopt/0"], "lifecycle": any_life(), "tx": first_tx.unwrap().get()}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(r.results[0].is_some());
    assert_eq!(engine.cached_commits(), 2);
    engine.clear_cache();
    assert_eq!(engine.cached_commits(), 0);
    assert_eq!(store.cache().metrics().pinned_files, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn heavy_sidecars_load_on_first_use_only() {
    let db = db(LEGAL).await;
    for i in 0..3 {
        let uri = format!("/us/ny/lazy/{i}");
        db.ok(&B::new().node(&uri, "statute_section", json!({})).vp(
            "v",
            &uri,
            "Minimum wage for hospitality workers.",
            json!({}),
        ))
        .await;
    }
    let tx = db.head().await.tx;
    db.engine
        .lookup(&reader(&[]), &lookup("/us/ny/lazy/0"))
        .await
        .unwrap();
    let c = db.engine.cached_commit(tx).unwrap();
    assert!(c.segments.iter().all(|s| s.heavy_sidecars_loaded() == 0));
    let r = db
        .query(json!({"query": {"text": "minimum wage"}, "lifecycle": any_life(), "closure": null}))
        .await;
    assert_eq!(r.pack.items.len(), 3);
    let fields = db.pack.definition().lexical_field.len();
    for s in &c.segments {
        for f in &db.pack.definition().lexical_field {
            assert!(s.lexical_loaded(&f.name).is_some());
        }
        for v in &db.pack.definition().vector_space {
            assert!(s.vector_loaded(&v.name).is_none());
        }
    }
    let tr: TraverseRequest = serde_json::from_value(
        json!({"node": "/us/ny/lazy/0", "direction": "out", "lifecycle": any_life()}),
    )
    .unwrap();
    db.engine.traverse(&reader(&[]), &tr).await.unwrap();
    for s in &c.segments {
        assert!(s
            .graph_loaded(normadb_pack::model::Direction::Out)
            .is_some());
        assert!(s.heavy_sidecars_loaded() > fields);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_overlay_base_is_shared_until_cleared_or_idle() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node("/us/ny/s/1", "statute_section", json!({}))
        .vp("s", "/us/ny/s/1", "Minimum wage.", json!({})))
        .await;
    let (head, sha) = db.store.read_head(None).await.unwrap();
    let head = Arc::new(head);
    assert!(!db.engine.has_overlay_base());
    let base = db.engine.head_overlay_base(&head, sha).await.unwrap();
    assert_eq!(base.tx(), head.tx);
    assert!(base.snapshot().resolve_uri("/us/ny/s/1").is_some());
    let again = db.engine.head_overlay_base(&head, sha).await.unwrap();
    assert!(Arc::ptr_eq(&base, &again), "kept for the same head");
    assert!(!db
        .engine
        .evict_idle_overlay_base(std::time::Duration::from_secs(3600)));
    assert!(db.engine.has_overlay_base());
    assert!(db.engine.evict_idle_overlay_base(std::time::Duration::ZERO));
    assert!(!db.engine.has_overlay_base());
    let reloaded = db.engine.head_overlay_base(&head, sha).await.unwrap();
    assert!(!Arc::ptr_eq(&base, &reloaded), "loaded again");
    assert!(db.engine.clear_overlay_base());
    assert!(!db.engine.clear_overlay_base());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_that_breaks_an_invariant_is_rejected() {
    let db = db(LEGAL).await;
    db.ok(&B::new()
        .node("/us/ny/s/1", "statute_section", json!({}))
        .vp("s", "/us/ny/s/1", "Minimum wage.", json!({})))
        .await;
    let batch = build_overlay(
        &db,
        &B::new()
            .node("/j/1", "judgment", json!({"decision_date": "1990-01-01"}))
            .node("/j/1/h", "holding", json!({}))
            .vp("h", "/j/1/h", "A minimum wage claim.", json!({})),
        &alice(),
    )
    .await;
    let before = objects(&db.store).await;
    let e = db
        .query_as(
            &reader(&[]),
            json!({"query": {"text": "minimum wage"}, "lifecycle": any_life(), "overlay": batch.to_string()}),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvariantViolation, "{e:?}");
    assert!(
        e.details().iter().any(|d| d.rule.as_deref() == Some("K12")),
        "{e:?}"
    );
    assert_eq!(objects(&db.store).await, before, "nothing is written");
}

fn span(r: &str, start: usize, len: usize) -> Value {
    json!({"version": {"ref": r}, "byte_start": start, "byte_len": len})
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_surfaces_trigger_flags_without_writing() {
    let db = db(LEGAL).await;
    let verified =
        json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}});
    let base = B::new()
            .node("/us/x/1", "statute_section", json!({}))
            .node("/us/x/2", "statute_section", json!({}))
            .node("/j/1", "judgment", json!({"decision_date": "1990-01-01"}))
            .node("/j/1/h", "holding", json!({}))
            .vp("s1", "/us/x/1", "Section 1. Original text.", json!({}))
            .vp("s2", "/us/x/2", "Section 2 repeals section 1.", json!({}))
            .vp("j1", "/j/1", "Judgment one text.", json!({}))
            .vp("h1", "/j/1/h", "Holding one about tenancy.",
                json!({"evidence": [span("j1", 0, 8)], "state": verified["state"]}))
            .edge("d1", "decided_in", "/j/1/h", "/j/1",
                  json!({"evidence": span("h1", 0, 7), "state": verified["state"]}))
            .edge("i1", "interprets", "/j/1/h", "/us/x/1",
                  json!({"evidence": span("h1", 0, 7), "state": {"valid_from": "1990-01-01", "tier": "machine"}}))
            .edge("r", "repeals", "/us/x/2", "/us/x/1",
                  json!({"evidence": span("s2", 0, 9), "state": {"valid_from": "2001-01-01", "asserted_at": "2001-01-01", "tier": "machine"}}));
    let o = db
        .ok(&approve(approve(base, "version", "h1"), "edge", "d1"))
        .await;
    let repeal = eid(&o, "r").get();
    for who in [human("bob"), human("carol")] {
        db.c.submit_reviews(
            ReviewsRequest {
                reviews: vec![ReviewSubmission {
                    target_type: TargetType::Edge,
                    target_id: repeal,
                    verdict: "approve".into(),
                    tier: None,
                    note: None,
                }],
                apply: false,
            },
            &who,
        )
        .await
        .unwrap();
    }
    let q = json!({"query": {"text": "holding tenancy"}, "lifecycle": any_life(),
                   "filter": {"nodes": ["/j/1/h"]}, "closure": null});
    let plain = db.query(q.clone()).await;
    assert_eq!(uris(&plain), vec!["/j/1/h"]);
    assert!(!plain.pack.items[0].verification_required);

    let batch = build_overlay(
        &db,
        &B::new().change("edge", repeal, json!({"lifecycle": "verified"})),
        &alice(),
    )
    .await;
    let head_before = db.head().await;
    let before = objects(&db.store).await;
    let mut qo = q.clone();
    qo["overlay"] = json!(batch.to_string());
    let r = db.overlay_modes_agree(&reader(&[]), qo).await.unwrap();
    assert_eq!(r.pack.replay.level, ReplayLevel::Overlay);
    let it = &r.pack.items[0];
    assert_eq!(it.node.uri, "/j/1/h");
    assert!(it.verification_required, "{it:?}");
    assert!(it.reasons.contains(&"reverify_needed".to_owned()));
    assert!(it.version.flags.contains(&"reverify_needed".to_owned()));
    assert_eq!(objects(&db.store).await, before, "nothing is written");
    assert_eq!(db.head().await, head_before);
    let again = db.query(q).await;
    assert_eq!(again.pack, plain.pack);
}

async fn far_ends(db: &Db, life: Value) -> Vec<String> {
    let tr: TraverseRequest = serde_json::from_value(
        json!({"node": "/us/ny/g/1", "direction": "out", "lifecycle": life}),
    )
    .unwrap();
    let r = db.engine.traverse(&reader(&[]), &tr).await.unwrap();
    assert!(r.node.is_some(), "the guidance node is visible");
    r.entries.iter().map(|e| e.far.uri.clone()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn indexed_traversal_respects_the_mention_lifecycle() {
    let db = db(LEGAL).await;
    let text = "Guidance on the term wage.";
    let at = text.find("wage").unwrap();
    let verified =
        json!({"state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}});
    let mut b = B::new()
        .node("/us/ny/g/1", "guidance", json!({}))
        .node("/terms/wage", "defined_term", json!({}))
        .vp("g", "/us/ny/g/1", text, verified.clone())
        .edge(
            "u",
            "uses_term",
            "/us/ny/g/1",
            "unused",
            json!({"dst": null, "dst_mention": {"ref": "m"},
                   "state": {"valid_from": "2000-01-01", "lifecycle": "verified", "tier": "machine"}}),
        );
    b.0.mentions.push(
        serde_json::from_value(json!({
            "ref": "m", "version": {"ref": "g"}, "byte_start": at, "byte_len": 4,
            "surface": "wage", "source": source("https://example.org/g"),
            "resolution": {"node": "/terms/wage", "confidence": 9000, "lifecycle": "proposed"}
        }))
        .unwrap(),
    );
    let b = approve(approve(b, "version", "g"), "edge", "u");
    let o = db.ok(&b).await;
    let m = o.assigned.mentions["m"].get();
    assert!(far_ends(&db, json!(["verified"])).await.is_empty());
    assert_eq!(
        far_ends(&db, json!(["proposed", "verified"])).await,
        vec!["/terms/wage"]
    );
    let c = db.engine.cached_commit(db.head().await.tx).unwrap();
    let idx = c.mention_index().await.unwrap().expect("mention index");
    let gate = idx.gate(idx.edge_mention(eid(&o, "u")).unwrap()).unwrap();
    assert_eq!(gate.lifecycle, normadb_types::Lifecycle::Proposed);

    let mut b = B::new();
    b.0.resolutions.push(
        serde_json::from_value(
            json!({"mention": m, "node": "/terms/wage", "lifecycle": "verified"}),
        )
        .unwrap(),
    );
    db.ok(&approve_id(b, "mention", m)).await;
    assert_eq!(
        far_ends(&db, json!(["verified"])).await,
        vec!["/terms/wage"]
    );
    let tr: TraverseRequest =
        serde_json::from_value(json!({"node": "/us/ny/g/1", "direction": "out"})).unwrap();
    let r = db.engine.traverse(&reader(&[]), &tr).await.unwrap();
    assert_eq!(r.entries.len(), 1);
    let plain = common::db(LEGAL).await;
    plain
        .ok(&B::new()
            .node("/us/ny/p/1", "statute_section", json!({}))
            .vp("p", "/us/ny/p/1", "Plain.", json!({})))
        .await;
    plain
        .engine
        .lookup(&reader(&[]), &lookup("/us/ny/p/1"))
        .await
        .unwrap();
    let pc = plain.engine.cached_commit(plain.head().await.tx).unwrap();
    assert!(pc.mention_index().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_commit_reads_the_mention_state_of_its_new_segments_only() {
    let db = db(LEGAL).await;
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    let text = "Guidance on the term wage.";
    db.ok(&B::new().node("/terms/wage", "defined_term", json!({})))
        .await;
    let mut reads = Vec::new();
    for i in 0..4 {
        let uri = format!("/us/ny/g/{i}");
        let mut b = B::new()
            .node(&uri, "guidance", json!({}))
            .vp("g", &uri, text, json!({}))
            .edge(
                "u",
                "uses_term",
                &uri,
                "unused",
                json!({"dst": null, "dst_mention": {"ref": "m"}}),
            );
        b.0.mentions.push(
            serde_json::from_value(json!({
                "ref": "m", "version": {"ref": "g"}, "byte_start": 21, "byte_len": 4,
                "surface": "wage", "source": source("https://example.org/g"),
                "resolution": {"node": "/terms/wage", "confidence": 9000, "lifecycle": "proposed"}
            }))
            .unwrap(),
        );
        db.ok(&b).await;
        engine.lookup(&reader(&[]), &lookup(&uri)).await.unwrap();
        let c = engine.cached_commit(db.head().await.tx).unwrap();
        let count = || {
            let m = store.cache().metrics();
            m.hits + m.misses
        };
        let before = count();
        assert!(c.mention_index().await.unwrap().is_some());
        reads.push(count() - before);
    }
    assert!(reads.iter().skip(1).all(|r| *r == reads[1]), "{reads:?}");
}

/// Every read endpoint's future is `Send` (servers run them on a
/// multi-threaded runtime), overlays included.
#[test]
fn read_futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    #[expect(dead_code, reason = "compile-time `Send` probe; never called")]
    fn probe(
        e: &QueryEngine,
        id: &Identity,
        q: &normadb_query::QueryRequest,
        l: &LookupRequest,
        t: &TraverseRequest,
        x: &normadb_query::TextRequest,
        r: &normadb_query::ReplayRequest,
    ) {
        assert_send(&e.query(id, q));
        assert_send(&e.lookup(id, l));
        assert_send(&e.traverse(id, t));
        assert_send(&e.text(id, x));
        assert_send(&e.replay(id, r));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overlay_adds_vectors_to_existing_passages_without_committing() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node("/us/ny/ov/1", "statute_section", json!({}))
            .vp("a", "/us/ny/ov/1", "Minimum wage rule.", json!({})))
        .await;
    let a = vid(&o, "a").get();
    let mut b = B::new();
    b.0.vectors.push(
        serde_json::from_value(json!({
            "version": a, "seq": 0, "space": "default", "vector": unit(1, 1024)
        }))
        .unwrap(),
    );
    let batch = build_overlay(&db, &b, &alice()).await;
    let base = json!({
        "query": {"vectors": {"default": unit(1, 1024)}},
        "lifecycle": any_life(), "closure": null,
        "retrieval": {"top_k": 5, "vector_mode": "exact", "collapse_variants": false}
    });
    let plain = db.query(base.clone()).await;
    assert!(plain.pack.items.is_empty(), "{:?}", plain.pack.items);
    let mut q = base.clone();
    q["overlay"] = json!(batch.to_string());
    let r = db
        .overlay_modes_agree(&reader(&[]), q.clone())
        .await
        .unwrap();
    assert_eq!(r.pack.items[0].version.version_id.get(), a);
    let still = db.query(q).await;
    assert_eq!(still.pack.items.len(), 1);
    assert!(db.query(base).await.pack.items.is_empty());
}
