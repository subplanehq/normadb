//! Stale derived sidecars: an older known lexical kind version is stale,
//! not corrupt; reads answer unavailable, verify reports stale, and
//! maintenance rebuilds every segment at the next layout epoch.

mod common;

use bytes::Bytes;
use common::*;
use normadb_maint::{rebuild_stale_sidecars, stale_sidecar_segments, verify, VerifyCheck};
use normadb_sidecar::container::LEXICAL_KIND_VERSION;
use normadb_sidecar::{KindVersion, LazyLexicalSidecar, NrmxLayout};
use normadb_store::{layout, DatabaseStore};
use normadb_types::{CommitKind, ErrorCode, Sha256};
use normadb_write::commit::Committer;
use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
async fn stale_lexical_sidecars_are_rejected_then_rebuilt() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let old = db.head().await;
    let old_stats = old.lexical_stats.clone();
    let epoch = old.layout_epoch;
    let q = json!({"query": {"text": "0"}, "lifecycle": any_life()});
    let before = db.query(q.clone()).await;
    let expected: Vec<(String, u64)> = before
        .pack
        .items
        .iter()
        .map(|i| (i.node.uri.clone(), i.version.version_id.get()))
        .collect();
    assert!(
        !expected.is_empty(),
        "fresh v2 analyzer matches component 0"
    );

    let client = db.store.client().clone();
    let mut modified = old.clone();
    let mut changed = 0usize;
    for seg in &mut modified.segments {
        seg.digests = None;
        for f in &mut seg.index {
            if !f.name.starts_with("lexical.") {
                continue;
            }
            let mut bytes = client.get(&f.path).await.unwrap().to_vec();
            let header = NrmxLayout::parse_header(&bytes).unwrap();
            assert_eq!(header.kind_version, LEXICAL_KIND_VERSION);
            assert_eq!(header.version_state(), KindVersion::Current);
            bytes[8..12].copy_from_slice(&1u32.to_le_bytes());
            f.sha256 = Sha256::digest(&bytes);
            f.size = u64::try_from(bytes.len()).unwrap();
            client
                .put_overwrite(&f.path, Bytes::from(bytes))
                .await
                .unwrap();
            changed += 1;
        }
    }
    assert!(changed > 0);
    for stats in modified.lexical_stats.values_mut() {
        stats.total_len = 0;
    }
    let raw = modified.to_canonical_bytes().unwrap();
    client
        .put_overwrite(&layout::manifest_path(old.tx), Bytes::from(raw))
        .await
        .unwrap();

    let store = std::sync::Arc::new(DatabaseStore::new(client.clone()));
    let engine = normadb_query::QueryEngine::new(std::sync::Arc::clone(&store)).with_today(today());
    let req: normadb_query::QueryRequest = serde_json::from_value(q.clone()).unwrap();
    let e = engine.query(&reader(&[]), &req).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::Unavailable, "{e:?}");
    assert!(normadb_sidecar::is_stale_sidecar(&e), "{e:?}");
    assert!(e.message().contains("lexical index of segment"), "{e:?}");
    assert!(
        e.message().contains("is being rebuilt to kind version 2"),
        "{e:?}"
    );

    let report = verify(&store, &VerifyCheck::ALL).await.unwrap();
    assert!(!report.passed);
    let files = report.check(VerifyCheck::Files).unwrap();
    assert!(files.passed, "{files:#?}");
    let rebuild = report.check(VerifyCheck::Rebuild).unwrap();
    assert!(!rebuild.passed, "{rebuild:#?}");
    assert!(!rebuild.issues.is_empty());
    for issue in &rebuild.issues {
        assert_eq!(issue.rule, "stale", "{issue:?}");
        assert!(issue.message.contains("stale"), "{issue:?}");
        assert!(issue.message.contains("needs a rebuild"), "{issue:?}");
    }

    let committer = Committer::start(std::sync::Arc::clone(&store), "writer-2")
        .await
        .unwrap();
    let (head, _) = store.read_head(None).await.unwrap();
    let stale: Vec<_> = stale_sidecar_segments(&store, &head).await.unwrap();
    assert_eq!(
        stale,
        head.segments.iter().map(|s| s.id).collect::<Vec<_>>()
    );
    let (m, _sha) = rebuild_stale_sidecars(&committer).await.unwrap().unwrap();
    assert_eq!(m.kind, CommitKind::Compaction);
    assert_eq!(m.pack, head.pack);
    assert_eq!(m.layout_epoch.get(), epoch.get() + 1);
    assert_eq!(m.segments.len(), head.segments.len());
    for (a, b) in head.segments.iter().zip(&m.segments) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.canonical, b.canonical);
        for f in &b.index {
            assert!(
                f.path
                    .contains(&format!("/index/e{}/", m.layout_epoch.get())),
                "{}",
                f.path
            );
        }
        if let Some(p) = &b.patch {
            assert_eq!(p.tx, m.tx);
        }
    }
    assert_eq!(
        m.lexical_stats, old_stats,
        "rebuilt statistics are recomputed from the rebuilt sidecars"
    );
    let mut component_seen = false;
    for seg in &m.segments {
        for f in &seg.index {
            if !f.name.starts_with("lexical.") {
                continue;
            }
            let bytes = client.get(&f.path).await.unwrap();
            assert_eq!(Sha256::digest(&bytes), f.sha256);
            let header = NrmxLayout::parse_header(&bytes).unwrap();
            assert_eq!(header.kind_version, LEXICAL_KIND_VERSION);
            assert_eq!(header.version_state(), KindVersion::Current);
            if f.name == "lexical.body" {
                let lx = LazyLexicalSidecar::open(bytes).unwrap();
                component_seen |= lx.lookup_term(b"0").unwrap().is_some();
            }
        }
    }
    assert!(
        component_seen,
        "rebuilt lexical index holds component token 0"
    );
    assert!(rebuild_stale_sidecars(&committer).await.unwrap().is_none());
    assert_eq!(store.read_head(None).await.unwrap().0.tx, m.tx);

    let after = engine.query(&reader(&[]), &req).await.unwrap();
    let got: Vec<(String, u64)> = after
        .pack
        .items
        .iter()
        .map(|i| (i.node.uri.clone(), i.version.version_id.get()))
        .collect();
    assert_eq!(got, expected);
    assert!(got.iter().any(|(uri, _)| uri == "/s/0"));
    let report = verify(&store, &VerifyCheck::ALL).await.unwrap();
    assert!(report.passed, "{report:#?}");
}
