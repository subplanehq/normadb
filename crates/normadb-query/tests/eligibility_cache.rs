//! The engine's stage 1 cache: every part of its key separates reads that
//! differ only in that part, and cached results are byte-identical to
//! recomputed ones over random queries, across commits, state patches,
//! write-ahead log delta patches, overlays and reconstructed reads.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use common::*;
use normadb_query::{QueryEngine, QueryRequest, QueryResponse, ReplayLevel};
use normadb_store::{layout, DatabaseStore};
use normadb_types::{Identity, Tx, VersionId};
use normadb_write::build::staging::save_built;
use normadb_write::build::SegmentBuilder;
use normadb_write::commit::{estimate_ids, CommitOutcome, GroupOp};
use serde_json::{json, Value};

const SEALED: &str = "court:sealed";

/// An engine over `store` whose stage 1 cache holds `bytes`.
fn engine(store: &Arc<DatabaseStore>, bytes: u64) -> QueryEngine {
    QueryEngine::new(Arc::clone(store))
        .with_today(today())
        .with_eligibility_cache_bytes(bytes)
}

fn state(from: &str, extra: Value) -> Value {
    let mut s = json!({"valid_from": from, "tier": "machine", "asserted_at": "2001-01-01"});
    if let Value::Object(m) = extra {
        for (k, v) in m {
            s[k] = v;
        }
    }
    json!({ "state": s })
}

fn node(uri: &str, kind: &str, scope: &str, issuer: &str) -> Value {
    json!({"uri": uri, "kind": kind, "scope": scope, "attrs": {"issuer": issuer}})
}

/// One node per key component, each the only one a filter on that
/// component excludes or keeps; every passage mentions annual leave.
fn dataset() -> B {
    let mut b = B::new();
    let rows: [(&str, &str, &str, &str, &str, Value); 11] = [
        (
            "/us/ny/a",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({}),
        ),
        (
            "/us/ny/b",
            "statute_section",
            "us/ny",
            "legislature",
            "2010-01-01",
            json!({}),
        ),
        (
            "/us/ny/c",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({"tier": "reviewed"}),
        ),
        (
            "/us/ny/d",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({"acl": {"allow": [SEALED]}}),
        ),
        (
            "/us/ny/e",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({"flags": ["transitional"]}),
        ),
        (
            "/us/ny/f",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({}),
        ),
        (
            "/us/ny/g",
            "guidance",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({}),
        ),
        (
            "/us/ca/h",
            "statute_section",
            "us/ca",
            "legislature",
            "2000-01-01",
            json!({}),
        ),
        (
            "/us/ny/i",
            "statute_section",
            "us/ny",
            "agency",
            "2000-01-01",
            json!({}),
        ),
        (
            "/us/ny/j",
            "statute_section",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({"asserted_at": "2021-01-01"}),
        ),
        (
            "/us/ny/k",
            "guidance",
            "us/ny",
            "legislature",
            "2000-01-01",
            json!({"lifecycle": "verified"}),
        ),
    ];
    for (uri, kind, scope, issuer, from, extra) in rows {
        let r = uri.rsplit('/').next().unwrap();
        let mut version = state(from, extra);
        if r == "f" {
            version["variant"] = json!("fr");
        }
        b = b.node_raw(node(uri, kind, scope, issuer)).vp(
            r,
            uri,
            &format!("Annual leave rule {r}."),
            version,
        );
    }
    b.approve("version", "k")
}

/// A query for every version of the dataset, with `extra` merged in.
fn q(extra: Value) -> Value {
    let mut v = json!({
        "query": {"text": "annual leave rule"},
        "lifecycle": any_life(),
        "closure": null,
        "as_of": "2015-01-01",
        "retrieval": {"top_k": 100, "candidates": 400, "collapse_variants": false},
        "budget": {"max_bytes": 1_000_000},
    });
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

async fn query(engine: &QueryEngine, who: &Identity, req: &Value) -> QueryResponse {
    let r: QueryRequest = serde_json::from_value(req.clone()).unwrap();
    engine.query(who, &r).await.unwrap()
}

/// The response of the cached engine, checked byte for byte against the
/// engine without a stage 1 cache.
async fn checked(db: &Db, cold: &QueryEngine, who: &Identity, req: &Value) -> QueryResponse {
    let warm = query(&db.engine, who, req).await;
    let reference = query(cold, who, req).await;
    assert_eq!(
        serde_json::to_vec(&warm).unwrap(),
        serde_json::to_vec(&reference).unwrap(),
        "cached and recomputed responses differ for {req}"
    );
    warm
}

fn items(r: &QueryResponse) -> Vec<(String, VersionId)> {
    r.pack
        .items
        .iter()
        .map(|i| (i.node.uri.clone(), i.version.version_id))
        .collect()
}

async fn setup() -> (Db, QueryEngine) {
    let db = db(LEGAL).await;
    db.ok(&dataset()).await;
    let cold = engine(&db.store, 0);
    (db, cold)
}

/// Warms the cache with `(who_a, a)` (the second run is served from it),
/// then checks that `(who_b, b)`, differing only in one key component,
/// gets its own correct result rather than `a`'s.
async fn separates(
    db: &Db,
    cold: &QueryEngine,
    who_a: &Identity,
    a: Value,
    who_b: &Identity,
    b: Value,
) {
    let first = checked(db, cold, who_a, &a).await;
    let before = db.engine.eligibility_cache_stats();
    let again = checked(db, cold, who_a, &a).await;
    let after = db.engine.eligibility_cache_stats();
    assert!(after.hits > before.hits, "{a} was not served warm");
    assert_eq!(after.misses, before.misses, "{a} recomputed a segment");
    assert_eq!(items(&first), items(&again));
    let other = checked(db, cold, who_b, &b).await;
    assert_ne!(items(&first), items(&other), "{a} and {b} must differ");
}

#[tokio::test(flavor = "multi_thread")]
async fn as_of_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    separates(
        &db,
        &cold,
        &r,
        q(json!({})),
        &r,
        q(json!({"as_of": "2005-01-01"})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn assertion_cutoff_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    separates(
        &db,
        &cold,
        &r,
        q(json!({})),
        &r,
        q(json!({"assertion_cutoff": "2020-01-01"})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn satisfied_acl_sets_are_part_of_the_key() {
    let (db, cold) = setup().await;
    separates(
        &db,
        &cold,
        &reader(&[]),
        q(json!({})),
        &reader(&[SEALED]),
        q(json!({})),
    )
    .await;
    separates(
        &db,
        &cold,
        &reader(&[SEALED]),
        q(json!({})),
        &reader(&[SEALED]),
        q(json!({"labels": ["public"]})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lifecycle_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    separates(
        &db,
        &cold,
        &r,
        q(json!({})),
        &r,
        q(json!({"lifecycle": ["verified"]})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn min_tier_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    separates(
        &db,
        &cold,
        &r,
        q(json!({})),
        &r,
        q(json!({"min_tier": "reviewed"})),
    )
    .await;
    separates(
        &db,
        &cold,
        &r,
        q(json!({"min_tier": "reviewed"})),
        &r,
        q(json!({"min_tier": "counsel"})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exclude_flags_are_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    separates(
        &db,
        &cold,
        &r,
        q(json!({})),
        &r,
        q(json!({"filter": {"exclude_flags": ["transitional"]}})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fixed_filter_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    for filter in [
        json!({"kinds": ["guidance"]}),
        json!({"scope": ["us/ca"]}),
        json!({"variants": ["fr"]}),
        json!({"variants": [""]}),
        json!({"facets": {"issuer": ["agency"]}}),
    ] {
        separates(
            &db,
            &cold,
            &r,
            q(json!({})),
            &r,
            q(json!({ "filter": filter })),
        )
        .await;
    }
    separates(
        &db,
        &cold,
        &r,
        q(json!({"filter": {"kinds": ["guidance"]}})),
        &r,
        q(json!({"filter": {"kinds": ["statute_section"]}})),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_resolved_node_set_is_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    let a = q(json!({"filter": {"nodes": ["/us/ny/a"]}}));
    separates(
        &db,
        &cold,
        &r,
        a.clone(),
        &r,
        q(json!({"filter": {"nodes": ["/us/ny/b"]}})),
    )
    .await;
    let before = items(&checked(&db, &cold, &r, &a).await);
    db.ok(&B::new().redirect("/us/ny/b", Some("/us/ny/a")))
        .await;
    let after = items(&checked(&db, &cold, &r, &a).await);
    assert_ne!(before, after, "the redirect widens the resolved node set");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_segment_and_a_state_patch_change_the_result() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    let all = q(json!({}));
    let first = items(&checked(&db, &cold, &r, &all).await);
    db.ok(&B::new()
        .node_raw(node("/us/ny/z", "statute_section", "us/ny", "legislature"))
        .vp(
            "z",
            "/us/ny/z",
            "Annual leave rule z.",
            state("2000-01-01", json!({})),
        ))
    .await;
    let before = db.engine.eligibility_cache_stats();
    let second = items(&checked(&db, &cold, &r, &all).await);
    let after = db.engine.eligibility_cache_stats();
    assert!(
        after.hits > before.hits,
        "the unchanged segment survives the commit"
    );
    assert_eq!(second.len(), first.len() + 1);
    let a = first.iter().find(|(u, _)| u == "/us/ny/a").unwrap().1;
    db.ok(&B::new().change("version", a.get(), json!({"acl": {"allow": [SEALED]}})))
        .await;
    let third = items(&checked(&db, &cold, &r, &all).await);
    assert!(!third.iter().any(|(u, _)| u == "/us/ny/a"), "{third:?}");
    assert_eq!(third.len(), second.len() - 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_delta_patches_are_part_of_the_key() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    let all = q(json!({}));
    let first = items(&checked(&db, &cold, &r, &all).await);
    let id = |uri: &str| first.iter().find(|(u, _)| u == uri).unwrap().1;
    let mut gone = Vec::new();
    for uri in ["/us/ny/a", "/us/ny/c"] {
        let change = B::new().change(
            "version",
            id(uri).get(),
            json!({"acl": {"allow": [SEALED]}}),
        );
        let out =
            db.c.commit_wal_group(&[GroupOp::new(change.0, alice())])
                .await;
        let tx = out[0].as_ref().unwrap().tx;
        gone.push(uri);
        let got = items(&checked(&db, &cold, &r, &all).await);
        for g in &gone {
            assert!(
                !got.iter().any(|(u, _)| u == g),
                "{g} after tx {tx}: {got:?}"
            );
        }
        assert_eq!(got.len(), first.len() - gone.len());
        let head = db.engine.cached_commit(tx).unwrap();
        assert!(
            head.segments.iter().any(|s| s.is_layered()),
            "a delta patch is layered"
        );
    }
}

/// Builds a batch on the head without committing it.
async fn build_overlay(db: &Db, b: &B) -> normadb_types::BatchId {
    let reservation = db.c.reserve_ids(estimate_ids(&b.0)).await.unwrap();
    let head = db.head().await;
    let target = head.tx.checked_next().unwrap();
    let built = SegmentBuilder::new()
        .build_batch(&db.store, &b.0, head.tx, target, reservation, &alice())
        .await
        .unwrap();
    save_built(&db.store, &built).await.unwrap();
    b.id()
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_bypass_the_cache() {
    let (db, cold) = setup().await;
    let r = reader(&[]);
    let all = q(json!({}));
    let base = items(&checked(&db, &cold, &r, &all).await);
    let a = base.iter().find(|(u, _)| u == "/us/ny/a").unwrap().1;
    let batch = build_overlay(
        &db,
        &B::new().change("version", a.get(), json!({"acl": {"allow": [SEALED]}})),
    )
    .await;
    checked(&db, &cold, &r, &all).await;
    let before = db.engine.eligibility_cache_stats();
    let mut ov = all.clone();
    ov["overlay"] = json!(batch.to_string());
    let got = items(&checked(&db, &cold, &r, &ov).await);
    assert_eq!(
        db.engine.eligibility_cache_stats(),
        before,
        "an overlay read neither reads nor fills the cache"
    );
    assert_eq!(got.len(), base.len() - 1, "{got:?}");
    assert_eq!(items(&checked(&db, &cold, &r, &all).await), base);
}

#[tokio::test(flavor = "multi_thread")]
async fn reconstructed_reads_bypass_the_cache() {
    let db = db(LEGAL).await;
    let o: CommitOutcome = db.ok(&dataset()).await;
    let tx1: Tx = o.tx;
    db.ok(&B::new().change(
        "version",
        vid(&o, "a").get(),
        json!({"acl": {"allow": [SEALED]}}),
    ))
    .await;
    db.store
        .client()
        .delete(&layout::manifest_path(tx1))
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let warm =
        engine(&store, normadb_query::DEFAULT_ELIGIBILITY_CACHE_BYTES).with_max_cached_commits(1);
    let cold = engine(&store, 0).with_max_cached_commits(1);
    let r = reader(&[]);
    let head = q(json!({}));
    let mut old = head.clone();
    old["tx"] = json!(tx1.get());
    for _ in 0..2 {
        let a = query(&warm, &r, &head).await;
        assert_eq!(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&query(&cold, &r, &head).await).unwrap()
        );
    }
    let stats = warm.eligibility_cache_stats();
    assert!(stats.hits > 0);
    let a = query(&warm, &r, &old).await;
    let b = query(&cold, &r, &old).await;
    assert_eq!(a.pack.replay.level, ReplayLevel::Reconstructed);
    assert_eq!(
        serde_json::to_vec(&a).unwrap(),
        serde_json::to_vec(&b).unwrap()
    );
    assert_eq!(warm.eligibility_cache_stats(), stats);
    assert!(items(&a).iter().any(|(u, _)| u == "/us/ny/a"));
    assert!(!items(&query(&warm, &r, &head).await)
        .iter()
        .any(|(u, _)| u == "/us/ny/a"));
}

/// A deterministic pseudo-random sequence (xorshift64).
struct Rng(u64);

impl Rng {
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        &xs[usize::try_from(self.0 % xs.len() as u64).unwrap()]
    }
}

/// A random query over the dataset's dimensions, and its reader.
fn random_query(rng: &mut Rng) -> (Identity, Value) {
    let who = if *rng.pick(&[false, true]) {
        reader(&[SEALED])
    } else {
        reader(&[])
    };
    let mut v = q(json!({
        "as_of": rng.pick(&["1999-01-01", "2005-01-01", "2015-01-01"]),
        "lifecycle": rng.pick(&[any_life(), json!(["proposed"]), json!(["verified"])]),
    }));
    if let Some(c) = rng.pick(&[None, Some("2020-01-01"), Some("2000-06-01")]) {
        v["assertion_cutoff"] = json!(c);
    }
    if let Some(t) = rng.pick(&[None, Some("machine"), Some("reviewed")]) {
        v["min_tier"] = json!(t);
    }
    v["filter"] = rng
        .pick(&[
            json!({}),
            json!({"exclude_flags": ["transitional"]}),
            json!({"kinds": ["statute_section"]}),
            json!({"scope": ["us/ny"]}),
            json!({"variants": ["en"]}),
            json!({"facets": {"issuer": ["legislature"]}}),
            json!({"nodes": ["/us/ny/a", "/us/ny/b", "/us/ny/z"]}),
        ])
        .clone();
    (who, v)
}

/// A fixed pool of random queries, repeated by every round, and as many
/// fresh ones, on the cached engine, on one whose cache holds a few
/// entries (constant eviction) and on one without a cache, all
/// byte-identical; returns the cached engine's hits.
async fn random_round(
    db: &Db,
    cold: &QueryEngine,
    tiny: &QueryEngine,
    pool: &[(Identity, Value)],
    rng: &mut Rng,
) -> u64 {
    let before = db.engine.eligibility_cache_stats().hits;
    let fresh: Vec<(Identity, Value)> = (0..pool.len()).map(|_| random_query(rng)).collect();
    for (who, req) in pool.iter().chain(&fresh) {
        let want = serde_json::to_vec(&checked(db, cold, who, req).await).unwrap();
        assert_eq!(
            serde_json::to_vec(&query(tiny, who, req).await).unwrap(),
            want,
            "{req}"
        );
        let s = tiny.eligibility_cache_stats();
        assert!(s.bytes <= s.max_bytes, "{s:?}");
    }
    db.engine.eligibility_cache_stats().hits - before
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_matches_recomputed_over_random_queries() {
    let (db, cold) = setup().await;
    let tiny = engine(&db.store, 2048);
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let pool: Vec<(Identity, Value)> = (0..24).map(|_| random_query(&mut rng)).collect();
    random_round(&db, &cold, &tiny, &pool, &mut rng).await;
    assert!(random_round(&db, &cold, &tiny, &pool, &mut rng).await > 0);
    db.ok(&B::new()
        .node_raw(node("/us/ny/z", "statute_section", "us/ny", "legislature"))
        .vp(
            "z",
            "/us/ny/z",
            "Annual leave rule z.",
            state("2000-01-01", json!({"acl": {"allow": [SEALED]}})),
        ))
    .await;
    assert!(random_round(&db, &cold, &tiny, &pool, &mut rng).await > 0);
    let all = items(&query(&db.engine, &reader(&[SEALED]), &q(json!({}))).await);
    let id = |uri: &str| all.iter().find(|(u, _)| u == uri).unwrap().1;
    db.ok(&B::new()
        .change(
            "version",
            id("/us/ny/a").get(),
            json!({"flags_set": ["transitional"]}),
        )
        .change("version", id("/us/ny/c").get(), json!({"tier": "machine"}))
        .change(
            "version",
            id("/us/ny/e").get(),
            json!({"acl": {"allow": [SEALED]}}),
        ))
    .await;
    assert!(random_round(&db, &cold, &tiny, &pool, &mut rng).await > 0);
    let change = B::new().change(
        "version",
        id("/us/ny/b").get(),
        json!({"flags_set": ["transitional"]}),
    );
    db.c.commit_wal_group(&[GroupOp::new(change.0, alice())])
        .await[0]
        .as_ref()
        .unwrap();
    assert!(random_round(&db, &cold, &tiny, &pool, &mut rng).await > 0);
    let s = db.engine.eligibility_cache_stats();
    assert!(s.bytes <= s.max_bytes && s.entries > 0, "{s:?}");
}
