//! Phrase queries (`query.phrase`) against the canonical oracle.
//!
//! `vectors/phrase_queries.json` fixes the passages each phrase matches
//! over `vectors/phrase.pack.toml`; the engine and the oracle's
//! [`phrase_passages`] (which analyses the canonical text and never reads a
//! sidecar) must both return them. Seeded random multi-segment corpora then
//! compare the engine with the oracle on random phrases.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::{BTreeMap, BTreeSet};

use normadb_conformance::golden::{empty_db_with_pack, reader, GoldenDb, GoldenKind};
use normadb_conformance::oracle::{load_segment, load_wal, phrase_passages, SegmentTables};
use normadb_query::QueryRequest;
use normadb_types::VersionId;
use serde_json::{json, Value};

const PACK: &str = include_str!("../vectors/phrase.pack.toml");
const VECTORS: &str = include_str!("../vectors/phrase_queries.json");

/// Commits each document as one node with one version whose passages are
/// its strings joined by one space.
async fn commit_documents(db: &mut GoldenDb, docs: &[(String, String, Vec<String>)]) {
    let mut b = db.batch().scope("p");
    for (r, title, passages) in docs {
        let uri = format!("/doc/{r}");
        let text = passages.join(" ");
        b = b
            .node(&uri, "doc", json!({}))
            .version(r, &uri, &text, json!({"title": title}));
        let mut at = 0;
        for (seq, p) in passages.iter().enumerate() {
            b = b.passage_at(r, u32::try_from(seq).unwrap(), at, p.len(), None);
            at += p.len() + 1;
        }
    }
    db.commit(b).await.expect("documents commit");
}

async fn canonical_tables(db: &GoldenDb) -> Vec<SegmentTables> {
    let (head, _) = db.store.read_head(None).await.unwrap();
    let mut out = Vec::new();
    for seg in &head.segments {
        out.push(load_segment(&db.store, seg).await.unwrap());
    }
    for w in &head.wal {
        out.push(load_wal(&db.store, w).await.unwrap());
    }
    out
}

/// The passages the engine returns for `phrase`, every match included.
async fn engine_matches(db: &GoldenDb, phrase: &str) -> BTreeSet<(VersionId, u32)> {
    let req: QueryRequest = serde_json::from_value(json!({
        "query": {"phrase": phrase}, "lifecycle": ["proposed", "verified"], "closure": null,
        "retrieval": {"top_k": 100, "candidates": 2000, "passages_per_version": 100},
        "budget": {"max_bytes": 10_000_000}
    }))
    .unwrap();
    let resp = db.engine.query(&reader(&[]).unwrap(), &req).await.unwrap();
    resp.pack
        .items
        .iter()
        .flat_map(|i| i.passages.iter().map(|p| (i.version.version_id, p.seq)))
        .collect()
}

fn oracle_matches(
    db: &GoldenDb,
    tables: &[SegmentTables],
    phrase: &str,
) -> BTreeSet<(VersionId, u32)> {
    phrase_passages(&db.pack, tables, phrase, "")
        .unwrap()
        .into_values()
        .flatten()
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn phrase_vectors_hold_for_the_engine_and_the_oracle() {
    let v: Value = serde_json::from_str(VECTORS).unwrap();
    let mut db = empty_db_with_pack(GoldenKind::Legal, PACK, false)
        .await
        .unwrap();
    let docs: Vec<(String, String, Vec<String>)> = v["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| {
            (
                d["ref"].as_str().unwrap().to_owned(),
                d["title"].as_str().unwrap().to_owned(),
                d["passages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p.as_str().unwrap().to_owned())
                    .collect(),
            )
        })
        .collect();
    commit_documents(&mut db, &docs).await;
    let tables = canonical_tables(&db).await;
    let refs: BTreeMap<VersionId, String> = docs
        .iter()
        .map(|(r, _, _)| (VersionId::new(db.refs[r].0).unwrap(), r.clone()))
        .collect();
    let named = |set: BTreeSet<(VersionId, u32)>| -> BTreeSet<String> {
        set.into_iter()
            .map(|(v, seq)| format!("{}#{seq}", refs[&v]))
            .collect()
    };
    for q in v["queries"].as_array().unwrap() {
        let (name, phrase) = (q["name"].as_str().unwrap(), q["phrase"].as_str().unwrap());
        let expected: BTreeSet<String> = q["expected"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            named(oracle_matches(&db, &tables, phrase)),
            expected,
            "oracle: {name}"
        );
        assert_eq!(
            named(engine_matches(&db, phrase).await),
            expected,
            "engine: {name}"
        );
    }
}

struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n).unwrap()).unwrap()
    }
}

const WORDS: [&str; 7] = ["wage", "Wages", "rule", "ruling", "the", "Tipped", "pay"];

fn words(r: &mut Mix, max: usize) -> String {
    let n = 1 + r.below(max);
    (0..n)
        .map(|_| WORDS[r.below(WORDS.len())])
        .collect::<Vec<_>>()
        .join(" ")
}

#[tokio::test(flavor = "multi_thread")]
async fn engine_phrases_agree_with_the_oracle_on_seeded_random_corpora() {
    for seed in [3u64, 17, 2026] {
        let mut r = Mix(seed);
        let mut db = empty_db_with_pack(GoldenKind::Legal, PACK, false)
            .await
            .unwrap();
        for batch in 0..3 {
            let docs: Vec<(String, String, Vec<String>)> = (0..12)
                .map(|i| {
                    let passages = (0..1 + r.below(3)).map(|_| words(&mut r, 9)).collect();
                    (format!("b{batch}d{i}"), words(&mut r, 3), passages)
                })
                .collect();
            commit_documents(&mut db, &docs).await;
        }
        let tables = canonical_tables(&db).await;
        let mut matched = 0usize;
        for _ in 0..25 {
            let phrase = words(&mut r, 3);
            let want = oracle_matches(&db, &tables, &phrase);
            matched += want.len();
            assert_eq!(
                engine_matches(&db, &phrase).await,
                want,
                "seed {seed}: {phrase:?}"
            );
        }
        assert!(matched > 0, "seed {seed} matched no phrase");
    }
}
