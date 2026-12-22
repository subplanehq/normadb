//! End-to-end builds over the legal pack: realistic delta segments,
//! G-REBUILD from canonical files, determinism across runs and thread
//! counts, sidecar content, errors and overlays.

#![expect(
    clippy::cast_possible_truncation,
    reason = "test fixtures use small literal counts"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "build_common/mod.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::*;
use normadb_sidecar::{
    BitmapsSidecar, FetchedRanges, HintsSidecar, LazyGraphSidecar, LazyLexicalSidecar,
    LazyUriSidecar, LazyVectorSidecar, NrmxReader, RowsSidecar, SidecarKind, TemporalSidecar,
    HAST_UNDATED,
};
use normadb_store::{DatabaseStore, FileRef, Manifest, NextIds};
use normadb_types::{
    Day, ErrorCode, Identity, Lifecycle, Permission, Sha256, TargetType, VersionKey,
};
use normadb_write::build::*;

struct Built {
    store: DatabaseStore,
    m1: Manifest,
    m2: Manifest,
    req1: CommitRequest,
    side1: BuiltSidecars,
}

async fn build_first() -> Built {
    let (store, m1) = create_db().await;
    let (res, next) = reserve(&m1);
    let (req1, side1) = SegmentBuilder::new()
        .build_batch(
            &store,
            &batch1(),
            res,
            &writer(),
            &loaded(&store, &m1).await,
        )
        .await
        .unwrap();
    let m2 = commit(&store, &m1, &req1, next).await;
    Built {
        store,
        m1,
        m2,
        req1,
        side1,
    }
}

fn index_hashes(entry: &normadb_store::SegmentEntry) -> BTreeMap<String, Sha256> {
    entry
        .index
        .iter()
        .map(|f| (f.name.clone(), f.sha256))
        .collect()
}

#[tokio::test]
async fn builds_a_realistic_delta_segment() {
    let b = build_first().await;
    let req = &b.req1;
    let pack = legal_pack();

    assert_eq!(req.base_tx, tx(1));
    assert_eq!(req.target_tx, tx(2));
    assert_eq!(req.kind, normadb_types::CommitKind::Ingest);
    assert_eq!(req.pack_sha256, pack.hash());
    assert_eq!(req.layout_epoch, epoch());
    assert_eq!(req.segment.tx_min, tx(2));
    assert_eq!(req.segment.level, 0);
    assert_eq!(req.segment.id.get(), 1);
    assert_eq!(req.added_counts["nodes"], 8);
    assert_eq!(req.added_counts["versions"], 7);
    assert_eq!(req.added_counts["edges"], 6);
    assert_eq!(req.added_counts["mentions"], 2);
    assert_eq!(req.added_counts["reviews"], 3);
    assert_eq!(req.state_change_count, 0);

    assert_eq!(req.assigned.nodes["/us/usc"].get(), 1);
    assert_eq!(req.assigned.nodes["/us/usc/42/1983"].get(), 2);
    assert_eq!(req.assigned.nodes.len(), 8);
    assert_eq!(req.assigned.versions["usc1983_en"].get(), 1);
    assert_eq!(req.assigned.versions["holding"].get(), 7);
    assert_eq!(req.assigned.edges["e_overrules"].get(), 1);
    assert_eq!(req.assigned.mentions["m_civil"].get(), 2);

    let ts = &req.touch_set;
    assert!(ts.created_uris.contains("/us/usc/42/1983"));
    assert!(ts.created_uris.contains("urn:usc:42:1983"));
    let n1983 = req.assigned.nodes["/us/usc/42/1983"];
    assert!(ts.version_keys.contains(&VersionKey::new(n1983, "en")));
    assert!(ts.version_keys.contains(&VersionKey::new(n1983, "fr")));
    assert!(ts.edge_endpoints.contains(&req.assigned.nodes["/us/usc"]));
    assert!(ts
        .edge_endpoints
        .contains(&req.assigned.nodes["/us/scotus/1978/monell/h1"]));
    assert!(!ts
        .edge_endpoints
        .contains(&req.assigned.nodes["/us/scotus/1961/monroe-dup"]));
    assert!(
        ts.referenced_mentions.is_empty(),
        "batch mentions are not external"
    );

    let data = load_segment_data(&b.store, &req.segment, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(data.acl_sets.len(), 3);
    assert_eq!(data.acl_sets[1].allow, ["team:a", "team:b"]);
    assert_eq!(data.acl_sets[1].deny, ["wall:x"]);

    let vf: Vec<Day> = data
        .versions
        .iter()
        .map(|v| {
            data.version_state
                .iter()
                .find(|s| s.version_id == v.version_id)
                .unwrap()
                .valid_from
        })
        .collect();
    assert!(vf.windows(2).all(|w| w[0] <= w[1]), "{vf:?}");
    assert_eq!(data.versions[0].version_id, req.assigned.versions["monroe"]);
    let statute = req.assigned.versions["usc1983_en"];
    let blocks: Vec<_> = data
        .text_blocks
        .iter()
        .filter(|t| t.version_id == statute)
        .collect();
    assert!(blocks.len() >= 3);
    assert!(blocks.iter().all(|b| b.text.len() <= 65_536));
    let text = data.version_texts().unwrap().remove(&statute).unwrap();
    let row = data
        .versions
        .iter()
        .find(|v| v.version_id == statute)
        .unwrap();
    assert_eq!(Sha256::digest(text.as_bytes()), row.text_sha256);
    assert_eq!(text.len() as u32, row.text_len);
    let pos: BTreeMap<_, _> = data
        .versions
        .iter()
        .enumerate()
        .map(|(i, v)| (v.version_id, i))
        .collect();
    let pkeys: Vec<(usize, u32)> = data
        .passages
        .iter()
        .map(|p| (pos[&p.version_id], p.seq))
        .collect();
    assert!(pkeys.windows(2).all(|w| w[0] < w[1]));
    let vecs = &data.vectors["default"];
    let vkeys: Vec<(usize, u32)> = vecs.iter().map(|r| (pos[&r.version_id], r.seq)).collect();
    assert!(vkeys.windows(2).all(|w| w[0] < w[1]));
    assert!(vecs.len() < data.passages.len());
    assert!(vecs.iter().all(|r| r.vector.len() == 1024));

    let e = &req.segment;
    assert_eq!(e.rows.versions, 7);
    assert_eq!(e.rows.nodes, 8);
    assert_eq!(e.rows.edges, 6);
    assert_eq!(e.rows.passages as usize, data.passages.len());
    assert_eq!(e.ids.node, Some([1, 8]));
    assert_eq!(e.ids.version, Some([1, 7]));
    assert_eq!(e.ids.edge, Some([1, 6]));
    assert_eq!(
        e.zone.min_valid_from,
        Some(Day::parse_iso("1961-02-20").unwrap())
    );
    assert_eq!(e.zone.max_valid_to, Some(normadb_types::DAY_MAX));
    assert_eq!(e.zone.scopes, ["sa", "us"]);
    let names: Vec<&str> = e.index.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "bitmaps",
            "graph.in",
            "graph.out",
            "hints",
            "lexical.body",
            "lexical.body_stem",
            "lexical.title",
            "rows",
            "temporal",
            "uri",
            "vector.default"
        ]
    );
    for f in &e.index {
        assert_eq!(
            f.path,
            format!("segments/0000000000000001/index/e2/{}.nrmx", f.name)
        );
        let bytes = b
            .store
            .read_file(&FileRef::new(f.path.clone(), f.size, f.sha256))
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), b.side1.files[&f.name].as_slice());
        let r = NrmxReader::open(bytes).unwrap();
        assert_eq!(r.header().params.segment_id, 1);
        assert_eq!(r.header().params.layout_epoch, 2);
        assert_eq!(r.header().params.pack_sha256, pack.hash().0);
    }
    let tables: Vec<&str> = e.canonical.iter().map(|f| f.table.as_str()).collect();
    assert_eq!(
        tables,
        [
            "nodes",
            "uri_aliases",
            "versions",
            "text_blocks",
            "version_state",
            "passages",
            "vectors.default",
            "edges",
            "edge_state",
            "mentions",
            "mention_state",
            "reviews",
            "acl_sets"
        ]
    );
    assert_eq!(
        req.lexical_stats_delta["body"].docs as usize,
        data.passages.len()
    );
    assert!(req.lexical_stats_delta["body_stem"].total_len > 0);
}

#[tokio::test]
async fn sidecars_reflect_the_rows() {
    let b = build_first().await;
    let req = &b.req1;
    let f = |n: &str| bytes::Bytes::from(b.side1.files[n].clone());
    let data = load_segment_data(&b.store, &req.segment, LoadScope::All)
        .await
        .unwrap();
    let node = |u: &str| req.assigned.nodes[u];

    let rows = RowsSidecar::open(f("rows")).unwrap();
    assert_eq!(rows.version_count(), 7);
    assert_eq!(rows.edge_count(), 6);
    let statute = req.assigned.versions["usc1983_en"];
    let vord = rows.find_version_ord(statute).unwrap();
    assert_eq!(rows.node_id(vord), Some(node("/us/usc/42/1983")));
    assert!(rows.block_range(vord).len() >= 3);

    let temporal = TemporalSidecar::open(f("temporal")).unwrap();
    let in_force = temporal
        .in_force(Day::parse_iso("2020-01-01").unwrap(), None)
        .unwrap();
    assert_eq!(in_force.len(), 7);
    let in_1970 = temporal
        .in_force(Day::parse_iso("1970-01-01").unwrap(), None)
        .unwrap();
    assert_eq!(in_1970.len(), 1, "only Monroe had started");

    let bitmaps = BitmapsSidecar::open(f("bitmaps")).unwrap();
    assert_eq!(bitmaps.get_or_empty("kind/judgment").unwrap().len(), 2);
    assert_eq!(bitmaps.get_or_empty("scope/us").unwrap().len(), 6);
    assert_eq!(bitmaps.get_or_empty("scope/sa").unwrap().len(), 1);
    assert_eq!(bitmaps.get_or_empty("scope/").unwrap().len(), 7);
    assert_eq!(bitmaps.get_or_empty("variant/ar").unwrap().len(), 1);
    assert_eq!(bitmaps.get_or_empty("lifecycle/verified").unwrap().len(), 3);
    assert_eq!(bitmaps.get_or_empty("flag/translation").unwrap().len(), 1);
    assert_eq!(bitmaps.get_or_empty("tier/counsel").unwrap().len(), 1);
    assert_eq!(bitmaps.get_or_empty("auth/80").unwrap().len(), 4);
    assert_eq!(bitmaps.get_or_empty("facet/court/scotus").unwrap().len(), 2);
    assert_eq!(bitmaps.get_or_empty("class/claim").unwrap().len(), 1);

    let out = LazyGraphSidecar::open(f("graph.out")).unwrap();
    let inb = LazyGraphSidecar::open(f("graph.in")).unwrap();
    let none = FetchedRanges::new();
    let monell = out
        .node_entries(node("/us/scotus/1978/monell"), &[], 0..usize::MAX, &none)
        .unwrap();
    assert_eq!(monell.len(), 2);
    let pack = legal_pack();
    let overrules = pack.edge_kind_by_name("overrules").unwrap().id;
    let first = monell.first().unwrap();
    assert_eq!(first.kind, overrules, "negative kinds come first");
    assert_eq!(first.neighbour, node("/us/scotus/1961/monroe").get());
    assert_eq!(first.severity, 200);
    assert_eq!(first.authority, 50);
    assert!(monell.iter().any(|e| e.neighbour == 0));
    assert_eq!(inb.node_len(node("/us/scotus/1961/monroe")), 1);
    assert_eq!(inb.node_len(node("/us/usc/42/1983")), 2);

    let hints = HintsSidecar::open(f("hints")).unwrap();
    let h = hints.lookup(node("/us/scotus/1961/monroe")).unwrap();
    assert_eq!(h.hday, Day::parse_iso("1978-06-06").unwrap());
    assert_eq!(h.hmask, 1 << 1);
    assert_eq!(h.hast, HAST_UNDATED, "the overrules edge is undated");
    assert!(hints.lookup(node("/us/usc/42/1983")).is_none());

    let vector = LazyVectorSidecar::open(f("vector.default")).unwrap();
    assert_eq!(vector.passage_count(), data.passages.len());

    let body = LazyLexicalSidecar::open(f("lexical.body")).unwrap();
    assert_eq!(body.docs() as usize, data.passages.len());
    assert!(body
        .lookup_term("42 U.S.C. § 1983".as_bytes())
        .unwrap()
        .is_some());
    let stem = LazyLexicalSidecar::open(f("lexical.body_stem")).unwrap();
    assert!(stem.lookup_term(b"liabl").unwrap().is_some());
    assert!(stem.lookup_term("المادة 5".as_bytes()).unwrap().is_some());
    assert!(stem.lookup_term(b"tribunal").unwrap().is_some());
    let title = LazyLexicalSidecar::open(f("lexical.title")).unwrap();
    assert!(title.lookup_term(b"monell").unwrap().is_some());

    let uri = LazyUriSidecar::open(f("uri")).unwrap();
    let lookup = |u: &str| uri.lookup(u, &none, 1).unwrap().done().unwrap();
    assert_eq!(lookup("urn:usc:42:1983"), Some(node("/us/usc/42/1983")));
    assert_eq!(lookup("/us/usc"), Some(node("/us/usc")));
    assert_eq!(lookup("/nope"), None);

    for (name, bytes) in &b.side1.files {
        let kind = NrmxReader::open(bytes.clone()).unwrap().header().kind;
        let expected = match name.split('.').next().unwrap() {
            "rows" => SidecarKind::Rows,
            "temporal" => SidecarKind::Temporal,
            "bitmaps" => SidecarKind::Bitmaps,
            "graph" => SidecarKind::Graph,
            "hints" => SidecarKind::Hints,
            "vector" => SidecarKind::Vector,
            "lexical" => SidecarKind::Lexical,
            "uri" => SidecarKind::Uri,
            other => panic!("unexpected sidecar {other}"),
        };
        assert_eq!(kind, expected, "{name}");
    }
}

#[tokio::test]
async fn g_rebuild_every_sidecar_from_canonical_files() {
    let b = build_first().await;
    let (res2, next2) = reserve(&b.m2);
    let (req2, side2) = SegmentBuilder::new()
        .build_batch(
            &b.store,
            &batch2(&b.req1.assigned),
            res2,
            &writer(),
            &loaded(&b.store, &b.m2).await,
        )
        .await
        .unwrap();
    let m3 = commit(&b.store, &b.m2, &req2, next2).await;
    let pack = legal_pack();

    for (seg, side, entry) in [
        (b.req1.segment.id, &b.side1, &b.req1.segment),
        (req2.segment.id, &side2, &req2.segment),
    ] {
        for manifest in [&b.m2, &m3] {
            if manifest.segment(seg).is_none() {
                continue;
            }
            let rebuilt =
                rebuild_segment_sidecars_from_canonical(&b.store, manifest, &pack, seg, epoch())
                    .await
                    .unwrap();
            assert_eq!(rebuilt.hashes().len(), side.files.len());
            for (name, h) in side.hashes() {
                assert_eq!(rebuilt.hashes()[&name], h, "segment {seg} sidecar {name}");
            }
            assert_eq!(rebuilt.hashes(), index_hashes(entry));
            assert_eq!(rebuilt.lexical_stats, side.lexical_stats);
            assert_eq!(rebuilt.zone, entry.zone);
            assert_eq!(&rebuilt, side);
        }
    }

    let e3 = normadb_types::LayoutEpoch::new(3).unwrap();
    let other =
        rebuild_segment_sidecars_from_canonical(&b.store, &m3, &pack, b.req1.segment.id, e3)
            .await
            .unwrap();
    for (name, bytes) in &other.files {
        assert_eq!(
            NrmxReader::open(bytes.clone())
                .unwrap()
                .header()
                .params
                .layout_epoch,
            3
        );
        assert_eq!(bytes[16..], b.side1.files[name][16..], "{name}");
    }
}

#[tokio::test]
async fn second_batch_completes_state_from_the_base() {
    let b = build_first().await;
    let a1 = &b.req1.assigned;
    let (res2, _) = reserve(&b.m2);
    let (req2, _) = SegmentBuilder::new()
        .build_batch(
            &b.store,
            &batch2(a1),
            res2,
            &writer(),
            &loaded(&b.store, &b.m2).await,
        )
        .await
        .unwrap();
    assert_eq!(req2.kind, normadb_types::CommitKind::Ingest);
    assert_eq!(req2.state_change_count, 5);
    assert_eq!(
        req2.immediate_erasures,
        [(TargetType::Version, a1.versions["holding"].get())]
    );
    assert_eq!(
        req2.expect_txs,
        [(TargetType::Version, a1.versions["monroe"].get(), tx(2))]
    );
    let ts = &req2.touch_set;
    assert!(ts.changed_versions.contains(&a1.versions["monroe"]));
    assert!(ts.changed_versions.contains(&a1.versions["holding"]));
    assert!(ts.changed_edges.contains(&a1.edges["e_overrules"]));
    assert!(ts.changed_mentions.contains(&a1.mentions["m_civil"]));
    assert!(ts
        .changed_nodes
        .contains(&a1.nodes["/us/scotus/1961/monroe-dup"]));
    assert!(ts.intersects(&b.req1.touch_set));

    let data = load_segment_data(&b.store, &req2.segment, LoadScope::All)
        .await
        .unwrap();
    let monroe = data
        .version_state
        .iter()
        .find(|s| s.version_id == a1.versions["monroe"])
        .unwrap();
    assert_eq!(monroe.valid_to, Day::parse_iso("1978-06-06").unwrap());
    assert_eq!(monroe.valid_from, Day::parse_iso("1961-02-20").unwrap());
    assert_eq!(monroe.flags.bits(), 0, "set then cleared");
    assert_eq!(monroe.acl_set_id.get(), 1, "public, reused from segment 1");
    assert_eq!(monroe.tier, "machine");
    assert_eq!(monroe.tx, tx(3));
    let a = data
        .version_state
        .iter()
        .find(|s| s.version_id == a1.versions["usc1983a"])
        .unwrap();
    assert_eq!(a.valid_to, normadb_types::DAY_MAX, "null clears valid_to");
    assert_eq!(a.flags.bits(), 1 << 9, "untouched flags are kept");
    let edge = &data.edge_state[0];
    assert_eq!(edge.lifecycle, Lifecycle::Verified);
    assert_eq!(edge.tier, "reviewed");
    assert_eq!(
        data.mention_state[0].node_id,
        Some(a1.nodes["/us/usc/42/1983"])
    );
    assert_eq!(data.mention_state[0].confidence, 6000);
    assert_eq!(
        data.node_state[0].redirect_to,
        Some(a1.nodes["/us/scotus/1961/monroe"])
    );
    assert_eq!(data.erasures[0].principal, "alice@example.org");
    assert!(data.acl_sets.is_empty(), "no new ACL set");
    assert_eq!(data.reviews[0].review_id.get(), res2.review_id.start);

    let rows_file = req2
        .segment
        .index
        .iter()
        .find(|f| f.name == "rows")
        .unwrap();
    let rows_bytes = b
        .store
        .read_file(&FileRef::new(
            rows_file.path.clone(),
            rows_file.size,
            rows_file.sha256,
        ))
        .await
        .unwrap();
    let rows = RowsSidecar::open(rows_bytes).unwrap();
    assert_eq!(rows.edge_count(), 2);
    assert_eq!(rows.canonical_edge_count(), 1);
    let found = rows.find_edge_ords(&[a1.edges["e_overrules"]], &FetchedRanges::new(), 1);
    assert!(found.unwrap().done().unwrap()[0].is_some());
    assert!(rows
        .find_redirect(a1.nodes["/us/scotus/1961/monroe-dup"])
        .is_some());
}

#[tokio::test]
async fn builds_are_deterministic_across_runs_and_thread_counts() {
    let a = build_first().await;
    let b = build_first().await;
    assert_eq!(a.side1, b.side1);
    assert_eq!(index_hashes(&a.req1.segment), index_hashes(&b.req1.segment));
    assert_eq!(a.req1.touch_set, b.req1.touch_set);
    assert_eq!(a.req1.assigned, b.req1.assigned);
    let da = load_segment_data(&a.store, &a.req1.segment, LoadScope::All)
        .await
        .unwrap();
    let db = load_segment_data(&b.store, &b.req1.segment, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(da, db, "logical canonical rows are identical");

    let pack = legal_pack();
    let analyzers = PackAnalyzers::compile(&pack).unwrap();
    let snapshot = DatabaseSnapshot::empty(Some(tx(1)));
    let (res, _) = reserve(&a.m1);
    let run = |threads: usize| {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap();
        pool.install(|| {
            let plan = plan_batch(&batch1(), &pack, &snapshot, tx(2), res, &writer()).unwrap();
            let mut data = plan.data;
            let ctx = SidecarBuildContext::derive(&data, &snapshot).unwrap();
            sort_segment_data(&mut data, &ctx.valid_from_map()).unwrap();
            build_all_sidecars_with(&data, &ctx, &pack, &analyzers, epoch(), plan.segment_id)
                .unwrap()
        })
    };
    let one = run(1);
    let many = run(8);
    assert_eq!(one.hashes(), many.hashes());
    assert_eq!(one, many);
    assert_eq!(one, a.side1, "the pure pipeline equals build_batch");
}

#[tokio::test]
async fn invalid_rows_are_all_reported() {
    let (store, m1) = create_db().await;
    let mut batch = batch1();
    batch.versions[1].node = "/does/not/exist".into();
    batch.passages[0].version = ItemRef::Ref("nope".into());
    batch.edges[0].kind = "befriends".into();
    batch.versions[2].state.tier = "platinum".into();
    batch.passages[1].byte_len = u32::MAX;
    let (res, _) = reserve(&m1);
    let err = SegmentBuilder::new()
        .build_batch(&store, &batch, res, &writer(), &loaded(&store, &m1).await)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
    assert!(err.details().len() >= 5, "{:?}", err.details());
    let targets: Vec<String> = err
        .details()
        .iter()
        .map(|d| {
            d.target.as_ref().unwrap()["table"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    for t in ["versions", "passages", "edges"] {
        assert!(targets.iter().any(|x| x == t), "{t}: {targets:?}");
    }
    assert!(store
        .client()
        .list_prefix("segments")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn nodes_repeated_in_a_batch_stay_one_node_and_must_agree() {
    let (store, m1) = create_db().await;
    let snapshot = loaded(&store, &m1).await;
    let mut batch = batch1();
    let rows = batch.nodes.len();
    let distinct: BTreeSet<String> = batch.nodes.iter().map(|n| n.uri.clone()).collect();
    for i in 0..rows {
        let mut again = batch.nodes[i].clone();
        again.aliases = vec![format!("urn:again:{i}")];
        batch.nodes.push(again);
    }
    let (res, _) = reserve(&m1);
    let (req, _) = SegmentBuilder::new()
        .build_batch(&store, &batch, res, &writer(), &snapshot)
        .await
        .unwrap();
    let data = load_segment_data(&store, &req.segment, LoadScope::All)
        .await
        .unwrap();
    assert_eq!(data.nodes.len(), distinct.len());
    for (i, node) in batch.nodes[..rows].iter().enumerate() {
        let alias = format!("urn:again:{i}");
        let row = data.uri_aliases.iter().find(|a| a.uri == alias).unwrap();
        assert_eq!(row.node_id, req.assigned.nodes[&node.uri]);
    }

    batch.nodes[rows + 1].scope = "sa".into();
    let (res, _) = reserve(&m1);
    let err = SegmentBuilder::new()
        .build_batch(&store, &batch, res, &writer(), &snapshot)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
    let [detail] = err.details() else {
        panic!("one conflicting row: {err}");
    };
    assert!(detail.message.contains("exists with kind"), "{detail:?}");
}

#[tokio::test]
async fn segment_passage_cap_refuses_oversized_batches() {
    let (store, m1) = create_db().await;
    let batch = batch1();
    let passages = u64::try_from(batch.passages.len()).unwrap();
    assert!(passages >= 2);
    assert_eq!(
        SegmentBuilder::new().max_segment_passages,
        DEFAULT_MAX_SEGMENT_PASSAGES
    );
    assert_eq!(DEFAULT_MAX_SEGMENT_PASSAGES, 4_000_000);

    let (res, _) = reserve(&m1);
    let err = SegmentBuilder::new()
        .with_max_segment_passages(passages - 1)
        .build_batch(&store, &batch, res, &writer(), &loaded(&store, &m1).await)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
    assert!(err.message().contains("passages"), "{err}");
    assert!(store
        .client()
        .list_prefix("segments")
        .await
        .unwrap()
        .is_empty());

    let (res, _) = reserve(&m1);
    let (req, _) = SegmentBuilder::new()
        .with_max_segment_passages(passages)
        .build_batch(&store, &batch, res, &writer(), &loaded(&store, &m1).await)
        .await
        .unwrap();
    assert_eq!(u64::from(req.segment.rows.passages), passages);

    assert!(check_segment_passages(4_000_000, DEFAULT_MAX_SEGMENT_PASSAGES).is_ok());
    assert_eq!(
        check_segment_passages(4_000_001, DEFAULT_MAX_SEGMENT_PASSAGES)
            .unwrap_err()
            .code(),
        ErrorCode::InvalidRequest
    );
}

#[tokio::test]
async fn permissions_and_preconditions() {
    let (store, m1) = create_db().await;
    let (res, _) = reserve(&m1);
    let writer_only =
        Identity::new("bot", "model", ["team:a"], ["legal"], [Permission::Write]).unwrap();
    let err = SegmentBuilder::new()
        .build_batch(
            &store,
            &batch1(),
            res,
            &writer_only,
            &loaded(&store, &m1).await,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Forbidden);

    let b = build_first().await;
    let (res2, _) = reserve(&b.m2);
    let mut batch = batch2(&b.req1.assigned);
    batch.state_changes[0].expect_tx = Some(1);
    let err = SegmentBuilder::new()
        .build_batch(
            &b.store,
            &batch,
            res2,
            &writer(),
            &loaded(&b.store, &b.m2).await,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);

    let no_erase =
        Identity::new("rev", "human", ["team:a"], ["legal"], [Permission::Review]).unwrap();
    let err = SegmentBuilder::new()
        .build_batch(
            &b.store,
            &batch2(&b.req1.assigned),
            res2,
            &no_erase,
            &loaded(&b.store, &b.m2).await,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Forbidden);

    let tiny = IdReservation::from_next(
        &NextIds::default(),
        &ReservationRequest {
            node_id: 2,
            version_id: 64,
            edge_id: 64,
            mention_id: 64,
            review_id: 64,
            acl_set_id: 16,
            segment_id: 1,
        },
    )
    .unwrap()
    .0;
    let err = SegmentBuilder::new()
        .build_batch(
            &store,
            &batch1(),
            tiny,
            &writer(),
            &loaded(&store, &m1).await,
        )
        .await
        .unwrap_err();
    assert!(err
        .details()
        .iter()
        .any(|d| d.message.contains("exhausted")));

    let err = SegmentBuilder::new()
        .build_batch(
            &store,
            &batch1(),
            res,
            &writer(),
            &DatabaseSnapshot::empty(None),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn staging_round_trip_and_overlay_record() {
    let b = build_first().await;
    let batch = batch1();
    staging::save_staged_batch(&b.store, &batch).await.unwrap();
    let loaded = staging::load_staged_batch(&b.store, &batch.meta.batch_id)
        .await
        .unwrap();
    assert_eq!(loaded, batch);

    let extra = br#"{"target":{"type":"version","id":1},"verdict":"reject"}"#;
    let n = staging::save_upload_part(
        &b.store,
        &batch.meta.batch_id,
        InputTable::Reviews,
        1,
        staging::CONTENT_TYPE_NDJSON,
        extra,
    )
    .await
    .unwrap();
    assert_eq!(n, 1);
    let loaded = staging::load_staged_batch(&b.store, &batch.meta.batch_id)
        .await
        .unwrap();
    assert_eq!(loaded.reviews.len(), batch.reviews.len() + 1);
    assert_eq!(loaded.reviews.last().unwrap().target.item, ItemRef::Id(1));

    assert!(staging::load_built(&b.store, &batch.meta.batch_id)
        .await
        .unwrap()
        .is_none());
    staging::save_built(&b.store, &b.req1).await.unwrap();
    let built = staging::load_built(&b.store, &batch.meta.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(built, b.req1);
    let _ = &b.m1;
}

#[tokio::test]
async fn snapshot_views_the_head() {
    let b = build_first().await;
    let s = DatabaseSnapshot::load(&b.store, &b.m2).await.unwrap();
    let a = &b.req1.assigned;
    let n1983 = a.nodes["/us/usc/42/1983"];
    assert_eq!(s.resolve_uri("urn:usc:42:1983"), Some(n1983));
    assert_eq!(s.resolve_uri("/us/usc/42/1983"), Some(n1983));
    assert_eq!(
        s.node(n1983).unwrap().aliases,
        ["urn:usc:42:1983", "usc42-1983"]
    );
    assert_eq!(s.versions_of_node(n1983).count(), 2);
    assert_eq!(
        s.versions_of_key(&VersionKey::new(n1983, "fr"))
            .collect::<Vec<_>>(),
        [a.versions["usc1983_fr"]]
    );
    let v = s.version(a.versions["monell"]).unwrap();
    assert_eq!(v.segment(), Some(b.req1.segment.id));
    assert_eq!(v.state().unwrap().lifecycle, Lifecycle::Verified);
    assert_eq!(
        s.mention_target(a.mentions["m_monroe"]),
        Some(a.nodes["/us/scotus/1961/monroe"])
    );
    assert_eq!(s.mention_target(a.mentions["m_civil"]), None);
    let public = normadb_types::AclSet::public();
    assert_eq!(s.acl_set_id(&public).map(|x| x.get()), Some(1));
    assert_eq!(
        s.reviews(TargetType::Edge, a.edges["e_amends"].get()).len(),
        1
    );
    assert_eq!(
        s.state_tx(TargetType::Edge, a.edges["e_amends"].get()),
        Some(tx(2))
    );
    assert!(!s.is_erased(TargetType::Version, 1));
    let empty = DatabaseSnapshot::load_as_of(&b.store, &b.m2, tx(1))
        .await
        .unwrap();
    assert_eq!(empty.resolve_uri("/us/usc"), None);
}

#[tokio::test]
async fn incremental_snapshot_matches_a_fresh_load() {
    let fresh = build_first().await;
    let kept = build_first().await;
    let a1 = &kept.req1.assigned;
    let mut snap = DatabaseSnapshot::empty(Some(tx(1)));
    snap.advance_as_of(tx(2)).unwrap();
    snap.apply_segment_from_store(&kept.store, &kept.req1.segment)
        .await
        .unwrap();
    assert_eq!(
        snap,
        DatabaseSnapshot::load(&kept.store, &kept.m2).await.unwrap()
    );

    let (res2, next2) = reserve(&kept.m2);
    let (via_load, _) = SegmentBuilder::new()
        .build_batch(
            &fresh.store,
            &batch2(a1),
            res2,
            &writer(),
            &loaded(&fresh.store, &fresh.m2).await,
        )
        .await
        .unwrap();
    let (via_snap, _) = SegmentBuilder::new()
        .build_batch(&kept.store, &batch2(a1), res2, &writer(), &snap)
        .await
        .unwrap();
    assert_eq!(
        via_load, via_snap,
        "the snapshot path builds the same request"
    );

    let m3 = commit(&kept.store, &kept.m2, &via_snap, next2).await;
    snap.advance_as_of(tx(3)).unwrap();
    snap.apply_segment_from_store(&kept.store, &via_snap.segment)
        .await
        .unwrap();
    assert_eq!(
        snap,
        DatabaseSnapshot::load(&kept.store, &m3).await.unwrap()
    );
    check_policy_loads_and_segment_index(&kept.store, &m3).await;
}

/// `load_with_policy` equals `load` + `with_supersession_policy`, the
/// shadow-free load differs only in resolution data, and the per-segment
/// item index matches a full scan.
async fn check_policy_loads_and_segment_index(
    store: &normadb_store::DatabaseStore,
    head: &Manifest,
) {
    let pack = store.read_pack(&head.pack).await.unwrap();
    let policy = SupersessionPolicy::from_pack(&pack);
    let two_pass = DatabaseSnapshot::load(store, head)
        .await
        .unwrap()
        .with_supersession_policy(policy.clone());
    let one_pass = DatabaseSnapshot::load_with_policy(store, head, policy.clone())
        .await
        .unwrap();
    assert_eq!(one_pass, two_pass);
    let as_of = DatabaseSnapshot::load_as_of_with_policy(store, head, head.tx, policy.clone())
        .await
        .unwrap();
    assert_eq!(as_of, two_pass);
    let earlier = tx(head.tx.get() - 1);
    assert_eq!(
        DatabaseSnapshot::load_as_of_with_policy(store, head, earlier, policy.clone())
            .await
            .unwrap(),
        DatabaseSnapshot::load_as_of(store, head, earlier)
            .await
            .unwrap()
            .with_supersession_policy(policy)
    );

    let full = DatabaseSnapshot::load(store, head).await.unwrap();
    let bare = DatabaseSnapshot::load_without_shadows(store, head)
        .await
        .unwrap();
    assert!(full.derives_resolution() && !bare.derives_resolution());
    assert!(bare.shadows().is_empty() && bare.resolution_sets().next().is_none());
    assert!(full.resolution_sets().next().is_some());
    assert!(full.versions().eq(bare.versions()));
    assert!(full.edges().eq(bare.edges()));
    for k in full.version_keys() {
        assert_eq!(full.versions_for_key(k), bare.versions_for_key(k));
    }

    let mut saw_edge_states = false;
    for entry in &head.segments {
        let seg = entry.id;
        let vs: std::collections::BTreeSet<_> = full
            .versions()
            .filter(|(_, e)| e.segment() == Some(seg))
            .map(|(id, _)| id)
            .collect();
        let es: std::collections::BTreeSet<_> = full
            .edges()
            .filter(|(_, e)| e.states.iter().any(|s| s.segment == seg))
            .map(|(id, _)| id)
            .collect();
        saw_edge_states |= !es.is_empty();
        assert_eq!(full.segment_versions(seg), &vs, "segment {seg}");
        assert_eq!(full.segment_edges(seg), &es, "segment {seg}");
        assert_eq!(bare.segment_versions(seg), &vs);
        assert_eq!(bare.segment_edges(seg), &es);
    }
    assert!(saw_edge_states);
    let absent = normadb_types::SegmentId::new(u64::MAX).unwrap();
    assert!(full.segment_versions(absent).is_empty() && full.segment_edges(absent).is_empty());
}
