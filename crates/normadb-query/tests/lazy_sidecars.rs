//! Lazy heavy sidecars: the header, section table and small sections of
//! `vector.*`, `lexical.*` and `graph.*` are resident, while vector
//! `codes`, lexical `post` and graph `ents` are range-read per query
//! through the verified cache. Results equal the whole-file reads, a cold
//! first touch verifies each block against the segment's persisted block
//! digests, warm reads are served from the cache, and a damaged range is
//! `corrupt`, never served.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use common::*;
use normadb_query::{QueryEngine, QueryRequest, QueryResponse};
use normadb_sidecar::NrmxLayout;
use normadb_store::{CacheConfig, DatabaseStore, FileKey, FileRef, Manifest, TwoTierCache};
use normadb_types::{ErrorCode, Result};
use serde_json::{json, Value};

const DIM: usize = 1024;
const S1: &str = "/us/ny/lazy/s1";
const S2: &str = "/us/ny/lazy/s2";
const S3: &str = "/us/ny/lazy/s3";
const J1: &str = "/us/ny/lazy/j1";

/// Three sections with vectors and a judgment that invalidates the first:
/// a hybrid query reads vector codes and posting lists, and its
/// negative-treatment check reads graph entries.
fn data() -> B {
    B::new()
        .node(S1, "statute_section", json!({}))
        .node(S2, "statute_section", json!({}))
        .node(S3, "statute_section", json!({}))
        .node(J1, "judgment", json!({"decision_date": "2020-03-01"}))
        .version("s1", S1, "Tipped workers minimum wage rule.", json!({}))
        .passage("s1", 0, 0, 33, Some(json!({"default": unit(1, DIM)})))
        .version(
            "s2",
            S2,
            "Tipped workers minimum wage, second rule.",
            json!({}),
        )
        .passage(
            "s2",
            0,
            0,
            41,
            Some(json!({"default": mix(2, 1, 0.5, DIM)})),
        )
        .version("s3", S3, "Holiday pay for seasonal workers.", json!({}))
        .passage("s3", 0, 0, 33, Some(json!({"default": unit(3, DIM)})))
        .vp(
            "j1",
            J1,
            "The court holds section 1 unconstitutional.",
            json!({"state": {"valid_from": "2020-03-01", "tier": "machine"}}),
        )
        .edge(
            "inv",
            "invalidates",
            J1,
            S1,
            json!({"evidence": span("j1", 0, 43), "severity": 255,
                   "state": {"valid_from": "2020-03-01", "asserted_at": "2020-03-01",
                             "tier": "machine"}}),
        )
}

fn hybrid(exact: bool) -> QueryRequest {
    let mode = if exact { "exact" } else { "auto" };
    serde_json::from_value(json!({
        "query": {"text": "tipped workers minimum wage", "vectors": {"default": unit(1, DIM)}},
        "lifecycle": any_life(), "as_of": "2024-01-01", "explain": true,
        "retrieval": {"vector_mode": mode}
    }))
    .unwrap()
}

/// An engine over the database's objects with its own cache.
fn engine_with(db: &Db, config: CacheConfig) -> (Arc<DatabaseStore>, QueryEngine) {
    let cache = Arc::new(TwoTierCache::new(config));
    let store = Arc::new(DatabaseStore::with_cache(db.store.client().clone(), cache));
    let engine = QueryEngine::new(Arc::clone(&store)).with_today(today());
    (store, engine)
}

/// Every file named by `config`'s small-file limit 0 is read as a large
/// file: each read fetches the blocks it covers, verified against the
/// segment's persisted block digests.
fn large_file_path() -> CacheConfig {
    CacheConfig {
        small_file_limit: 0,
        ..CacheConfig::default()
    }
}

/// The heavy sidecar `name` of the single segment of `m`.
fn heavy_file(m: &Manifest, name: &str) -> FileRef {
    let f = m.segments[0].index.iter().find(|f| f.name == name).unwrap();
    FileRef::new(f.path.clone(), f.size, f.sha256)
}

async fn run(engine: &QueryEngine, req: &QueryRequest) -> Result<QueryResponse> {
    engine.query(&reader(&[]), req).await
}

fn json_of(r: &QueryResponse) -> Value {
    serde_json::to_value(r).unwrap()
}

/// Flips one byte inside section `section` of the stored object `f`.
async fn damage(db: &Db, f: &FileRef, section: &str) {
    assert!(
        damage_if_present(db, f, section).await,
        "{section} is empty"
    );
}

/// Flips the first byte of section `section` of the stored object `f`, if
/// the section is not empty; returns whether it did.
async fn damage_if_present(db: &Db, f: &FileRef, section: &str) -> bool {
    let mut bytes = db.store.client().get(&f.path).await.unwrap().to_vec();
    let layout = NrmxLayout::parse(&bytes).unwrap();
    let r = layout.section_range(section).unwrap();
    if r.end == r.start {
        return false;
    }
    let at = usize::try_from(r.start).unwrap();
    bytes[at] ^= 0x01;
    db.store
        .client()
        .put_overwrite(&f.path, bytes.into())
        .await
        .unwrap();
    true
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_first_touch_then_warm_reads_through_the_cache() {
    let db = db(LEGAL).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let want_auto = json_of(&db.query_as(&reader(&[]), json!({
        "query": {"text": "tipped workers minimum wage", "vectors": {"default": unit(1, DIM)}},
        "lifecycle": any_life(), "as_of": "2024-01-01", "explain": true,
        "retrieval": {"vector_mode": "auto"}
    })).await.unwrap());
    let want_exact = json_of(&run(&db.engine, &hybrid(true)).await.unwrap());
    assert_eq!(want_auto["pack"]["items"][0]["node"]["uri"], S2);
    assert_eq!(
        want_exact["pack"]["items"][1]["treatment"][0]["kind"],
        "invalidates"
    );

    let (store, engine) = engine_with(&db, large_file_path());
    let vector = heavy_file(&head, "vector.default");
    let graph_in = heavy_file(&head, "graph.in");
    let cache = store.cache();
    assert!(cache.block_digests(&FileKey::of(&vector)).is_none());

    assert_eq!(
        json_of(&run(&engine, &hybrid(false)).await.unwrap()),
        want_auto
    );
    assert!(cache.block_digests(&FileKey::of(&vector)).is_some());
    assert!(cache.block_digests(&FileKey::of(&graph_in)).is_some());
    let cold = cache.metrics();
    assert!(cold.ring_blocks > 0);

    assert_eq!(
        json_of(&run(&engine, &hybrid(false)).await.unwrap()),
        want_auto
    );
    assert_eq!(
        json_of(&run(&engine, &hybrid(true)).await.unwrap()),
        want_exact
    );
    let warm = cache.metrics();
    assert_eq!(warm.misses, cold.misses, "warm reads are all cache hits");
    assert!(warm.hits > cold.hits);

    let commit = engine.cached_commit(head.tx).unwrap();
    let seg = &commit.segments[0];
    assert!(seg.heavy_sidecars_loaded() >= 3);
    let whole: u64 = head.segments[0]
        .index
        .iter()
        .filter(|f| {
            f.name == "graph.in" || f.name.starts_with("vector.") || f.name.starts_with("lexical.")
        })
        .filter(|f| {
            (f.name == "graph.in"
                && seg
                    .graph_loaded(normadb_pack::model::Direction::In)
                    .is_some())
                || f.name
                    .strip_prefix("vector.")
                    .is_some_and(|s| seg.vector_loaded(s).is_some())
                || f.name
                    .strip_prefix("lexical.")
                    .is_some_and(|s| seg.lexical_loaded(s).is_some())
        })
        .map(|f| f.size)
        .sum();
    assert!(
        seg.heavy_resident_bytes() < whole,
        "resident {} vs whole files {whole}",
        seg.heavy_resident_bytes()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_ranges_are_corrupt() {
    let db = db(LEGAL).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let vector = heavy_file(&head, "vector.default");
    let graph_in = heavy_file(&head, "graph.in");

    let no_ring = CacheConfig {
        small_file_limit: 0,
        ring_blocks: 0,
        ring_dir: None,
        ram_blocks: 0,
        resident_bytes: 0,
    };
    let (store, engine) = engine_with(&db, no_ring.clone());
    run(&engine, &hybrid(true)).await.unwrap();
    assert!(store.cache().block_digests(&FileKey::of(&vector)).is_some());

    damage(&db, &vector, "codes").await;
    let e = run(&engine, &hybrid(true)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let text: QueryRequest = serde_json::from_value(json!({
        "query": {"text": "holiday pay"}, "lifecycle": any_life(), "as_of": "2024-01-01"
    }))
    .unwrap();
    run(&engine, &text).await.unwrap();

    let (_, cold) = engine_with(&db, no_ring.clone());
    let e = run(&cold, &hybrid(true)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");

    let (_, engine) = engine_with(&db, no_ring.clone());
    let text_and_treatment: QueryRequest = serde_json::from_value(json!({
        "query": {"text": "tipped workers minimum wage"}, "lifecycle": any_life(),
        "as_of": "2024-01-01"
    }))
    .unwrap();
    let before = json_of(&run(&engine, &text_and_treatment).await.unwrap());
    let treated = before["pack"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|i| i["treatment"][0]["kind"] == "invalidates");
    assert!(treated, "the treatment check read graph.in");
    damage(&db, &graph_in, "ents").await;
    let e = run(&engine, &text_and_treatment).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let (_, cold) = engine_with(&db, no_ring);
    let e = run(&cold, &text_and_treatment).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_postings_and_resident_sections_are_corrupt() {
    let db = db(LEGAL).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let lexical: Vec<FileRef> = head.segments[0]
        .index
        .iter()
        .filter(|f| f.name.starts_with("lexical."))
        .map(|f| FileRef::new(f.path.clone(), f.size, f.sha256))
        .collect();
    assert!(!lexical.is_empty());
    let no_ring = CacheConfig {
        small_file_limit: 0,
        ring_blocks: 0,
        ring_dir: None,
        ram_blocks: 0,
        resident_bytes: 0,
    };
    let text: QueryRequest = serde_json::from_value(json!({
        "query": {"text": "tipped workers minimum wage"}, "lifecycle": any_life(),
        "as_of": "2024-01-01"
    }))
    .unwrap();

    let (store, engine) = engine_with(&db, no_ring.clone());
    run(&engine, &text).await.unwrap();
    let mut damaged = 0;
    for f in &lexical {
        assert!(store.cache().block_digests(&FileKey::of(f)).is_some());
        damaged += usize::from(damage_if_present(&db, f, "post").await);
    }
    assert!(damaged > 0, "no lexical field has postings");
    let e = run(&engine, &text).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let vector: QueryRequest = serde_json::from_value(json!({
        "query": {"vectors": {"default": unit(1, DIM)}}, "lifecycle": any_life(),
        "as_of": "2024-01-01"
    }))
    .unwrap();
    run(&engine, &vector).await.unwrap();

    let fresh = common::db(LEGAL).await;
    fresh.ok(&data()).await;
    let head = fresh.head().await;
    let fields: Vec<String> = head.segments[0]
        .index
        .iter()
        .filter_map(|f| f.name.strip_prefix("lexical.").map(str::to_owned))
        .collect();
    let mut damaged = 0;
    for field in &fields {
        let f = heavy_file(&head, &format!("lexical.{field}"));
        damaged += usize::from(damage_if_present(&fresh, &f, "tidx").await);
    }
    assert!(damaged > 0, "no lexical field has a term index");
    let (_, cold) = engine_with(&fresh, no_ring);
    let e = run(&cold, &text).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    if let Some(commit) = cold.cached_commit(head.tx) {
        for field in &fields {
            assert!(commit.segments[0].lexical_loaded(field).is_none());
        }
    }
}

fn filtered(nodes: &[&str]) -> QueryRequest {
    serde_json::from_value(json!({
        "query": {"text": "tipped workers minimum wage", "vectors": {"default": unit(1, DIM)}},
        "filter": {"nodes": nodes},
        "lifecycle": any_life(), "as_of": "2024-01-01", "explain": true
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn paged_rows_uris_and_doc_lengths_answer_like_resident_ones() {
    let db = db(LEGAL).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let (resident_store, resident) = engine_with(&db, CacheConfig::default());
    let (paged_store, paged) = engine_with(&db, large_file_path());
    let requests = [
        hybrid(true),
        hybrid(false),
        filtered(&[S1, S2]),
        filtered(&[J1]),
        filtered(&["/us/ny/lazy/absent", S3]),
    ];
    for req in &requests {
        assert_eq!(
            json_of(&run(&paged, req).await.unwrap()),
            json_of(&run(&resident, req).await.unwrap())
        );
    }
    let treated = json_of(&run(&paged, &hybrid(true)).await.unwrap());
    assert_eq!(
        treated["pack"]["items"][1]["treatment"][0]["kind"],
        "invalidates"
    );

    let commit = paged.cached_commit(head.tx).unwrap();
    let seg = &commit.segments[0];
    assert!(seg.rows.is_paged());
    assert!(seg.uri.is_paged());
    let fields: Vec<&str> = head.segments[0]
        .index
        .iter()
        .filter_map(|f| f.name.strip_prefix("lexical."))
        .collect();
    assert!(fields
        .iter()
        .all(|f| seg.lexical_loaded(f).is_some_and(|l| l.is_dlen_paged())));
    let held = commit.segments[0].paged_light_resident_bytes();
    let resident_commit = resident.cached_commit(head.tx).unwrap();
    let resident_seg = &resident_commit.segments[0];
    assert!(!resident_seg.rows.is_paged() && !resident_seg.uri.is_paged());
    assert!(
        held < resident_seg.paged_light_resident_bytes(),
        "paged {held} vs resident {}",
        resident_seg.paged_light_resident_bytes()
    );
    assert_eq!(
        resident_store.cache().metrics().pinned_files,
        paged_store.cache().metrics().pinned_files + 2,
        "a paged rows or uri file is not pinned"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn damaged_paged_light_pages_are_corrupt() {
    let db = db(LEGAL).await;
    db.ok(&data()).await;
    let head = db.head().await;
    let no_ring = CacheConfig {
        small_file_limit: 0,
        ring_blocks: 0,
        ring_dir: None,
        ram_blocks: 0,
        resident_bytes: 0,
    };
    let lookup = filtered(&[S1]);
    let (_, engine) = engine_with(&db, no_ring.clone());
    run(&engine, &hybrid(true)).await.unwrap();
    run(&engine, &lookup).await.unwrap();

    damage(&db, &heavy_file(&head, "uri"), "ustr").await;
    let e = run(&engine, &lookup).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
    let (_, cold) = engine_with(&db, no_ring.clone());
    let e = run(&cold, &hybrid(true)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");

    let fresh = common::db(LEGAL).await;
    fresh.ok(&data()).await;
    let head = fresh.head().await;
    let (_, engine) = engine_with(&fresh, no_ring.clone());
    run(&engine, &hybrid(true)).await.unwrap();
    damage(&fresh, &heavy_file(&head, "rows"), "eid").await;
    let e = run(&engine, &hybrid(true)).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");

    let fresh = common::db(LEGAL).await;
    fresh.ok(&data()).await;
    let head = fresh.head().await;
    let (_, engine) = engine_with(&fresh, no_ring);
    let text: QueryRequest = serde_json::from_value(json!({
        "query": {"text": "tipped workers minimum wage"}, "lifecycle": any_life(),
        "as_of": "2024-01-01"
    }))
    .unwrap();
    run(&engine, &text).await.unwrap();
    let mut damaged = 0;
    for f in head.segments[0]
        .index
        .iter()
        .filter(|f| f.name.starts_with("lexical."))
    {
        let f = FileRef::new(f.path.clone(), f.size, f.sha256);
        damaged += usize::from(damage_if_present(&fresh, &f, "dlen").await);
    }
    assert!(damaged > 0);
    let e = run(&engine, &text).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e:?}");
}
