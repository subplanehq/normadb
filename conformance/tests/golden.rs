//! Builder conformance (spec 09 §9 part 1, G-REBUILD): golden databases for
//! both reference packs, with the SHA-256 of every sidecar pinned in
//! `vectors/golden_hashes.json`.
//!
//! 1. Building a golden database from scratch reproduces every pinned
//!    sidecar hash (and the head manifest hash).
//! 2. `rebuild_segment_sidecars_from_canonical` on every segment, and the
//!    independent canonical patch rebuild, reproduce every sidecar byte for
//!    byte.
//! 3. `normad verify` with all five checks passes.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;

use normadb_conformance::golden::{self, GoldenKind, GOLDEN_COMMITTED_AT};
use normadb_conformance::sidecars::{
    manifest_sidecar_hashes, rebuilt_sidecar_hashes, sidecar_kinds, stored_sidecar_hashes,
};
use normadb_conformance::vectors::check_vector_file;
use normadb_maint::{verify, VerifyCheck};
use serde_json::{json, Value};

const FILE: &str = "golden_hashes.json";

/// The sidecar kinds every golden database must exercise.
const REQUIRED_KINDS: [&str; 13] = [
    "bitmaps",
    "graph.in",
    "graph.out",
    "hints",
    "lexical.body",
    "lexical.body_stem",
    "lexical.title",
    "patch",
    "rows",
    "temporal",
    "uri",
    "vector.default",
    "temporal",
];

async fn inventory(kind: GoldenKind) -> (golden::GoldenDb, Value) {
    let db = golden::build(kind).await.expect("golden database builds");
    let (head, sha) = db.head().await.unwrap();
    let hashes = manifest_sidecar_hashes(&head);
    let entry = json!({
        "pack": {"id": db.pack.id(), "version": db.pack.version(), "sha256": db.pack.hash().to_hex()},
        "db_id": head.db_id.to_string(),
        "committed_at": GOLDEN_COMMITTED_AT.0,
        "head_tx": head.tx.get(),
        "head_manifest_sha256": sha.to_hex(),
        "segments": head.segments.len(),
        "sidecars": hashes,
    });
    (db, entry)
}

#[tokio::test(flavor = "multi_thread")]
async fn golden_databases_rebuild_to_the_pinned_hashes() {
    let mut all = BTreeMap::new();
    for kind in GoldenKind::ALL {
        let (db, entry) = inventory(kind).await;
        let (head, _) = db.head().await.unwrap();
        assert!(
            head.segments.len() >= 5,
            "{}: multi-segment history expected",
            kind.name()
        );
        assert!(head.committed_at == GOLDEN_COMMITTED_AT);
        let recorded = manifest_sidecar_hashes(&head);
        let kinds = sidecar_kinds(&recorded);
        for k in REQUIRED_KINDS {
            assert!(
                kinds.iter().any(|x| x == k),
                "{}: no {k} sidecar",
                kind.name()
            );
        }
        let stored = stored_sidecar_hashes(&db.store, &head).await.unwrap();
        assert_eq!(stored, recorded, "{}: stored bytes", kind.name());
        all.insert(kind.name().to_owned(), entry);
    }
    check_vector_file(FILE, &json!(all)).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_build_is_byte_identical() {
    for kind in GoldenKind::ALL {
        let (_, a) = inventory(kind).await;
        let (_, b) = inventory(kind).await;
        assert_eq!(a, b, "{}", kind.name());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_sidecar_rebuilds_from_canonical_byte_for_byte() {
    for kind in GoldenKind::ALL {
        let db = golden::build(kind).await.unwrap();
        let (head, _) = db.head().await.unwrap();
        let recorded = manifest_sidecar_hashes(&head);
        let rebuilt = rebuilt_sidecar_hashes(&db.store, &head, &db.pack)
            .await
            .unwrap();
        assert_eq!(
            rebuilt.len(),
            recorded.len(),
            "{}: rebuilt {:?} vs recorded {:?}",
            kind.name(),
            rebuilt.keys().collect::<Vec<_>>(),
            recorded.keys().collect::<Vec<_>>()
        );
        for (k, h) in &recorded {
            assert_eq!(rebuilt.get(k), Some(h), "{}: {k}", kind.name());
        }
        let published = normadb_conformance::vectors::read_vector_file(FILE);
        if let Ok(p) = published {
            let pinned = &p[kind.name()]["sidecars"];
            for (k, h) in &rebuilt {
                assert_eq!(pinned[k].as_str(), Some(h.as_str()), "{}: {k}", kind.name());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_passes_all_five_checks() {
    for kind in GoldenKind::ALL {
        let db = golden::build(kind).await.unwrap();
        let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
        assert_eq!(r.checks.len(), 5);
        for c in &r.checks {
            assert!(
                c.passed,
                "{}: {:?} failed: {:#?}",
                kind.name(),
                c.check,
                c.issues
            );
            assert!(
                c.checked > 0,
                "{}: {:?} checked nothing",
                kind.name(),
                c.check
            );
        }
        assert!(r.passed);
    }
}
