//! How long heavy work on a large segment keeps a Tokio worker from
//! answering anything else.

#![expect(
    clippy::unwrap_used,
    clippy::print_stdout,
    reason = "a manual measurement: a failed step must abort it, and its output is the table it prints"
)]

mod common;

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use normadb_maint::{
    apply_pack_change, compact_all, execute_compaction, execute_wal_flush, repair_patches,
    select_wal_flush_plan, verify, VerifyCheck, WalFlushTrigger,
};
use normadb_pack::model::Direction;
use normadb_pack::DomainPack;
use normadb_query::QueryEngine;
use normadb_store::{DatabaseStore, FileRef, ObjectStoreClient};
use normadb_types::{TimestampUs, VersionId};
use normadb_write::build::segment::{
    load_passage_keys, load_segment_data, load_version_texts,
    rebuild_segment_sidecars_from_canonical, LoadScope,
};
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::GroupOp;
use serde_json::json;
use tokio::runtime::{Builder, Runtime};

const DIM: usize = 64;
const PASSAGES_PER_VERSION: usize = 5;
const PASSAGE_BYTES: usize = 200;

async fn watch<T: Send + 'static>(
    op: impl Future<Output = T> + Send + 'static,
) -> (T, Duration, Duration) {
    let longest = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&longest);
    let ticks = tokio::spawn(async move {
        let mut last = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            let gap = u64::try_from(last.elapsed().as_micros()).unwrap();
            seen.fetch_max(gap, Ordering::Relaxed);
            last = Instant::now();
        }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    longest.store(0, Ordering::Relaxed);
    let start = Instant::now();
    let out = tokio::spawn(op).await.unwrap();
    let took = start.elapsed();
    tokio::time::sleep(Duration::from_millis(5)).await;
    ticks.abort();
    let gap = Duration::from_micros(longest.load(Ordering::Relaxed));
    (out, gap, took)
}

async fn probe<T: Send + 'static>(name: &str, op: impl Future<Output = T> + Send + 'static) -> T {
    let (out, gap, took) = watch(op).await;
    println!(
        "| {name} | {:.1} | {:.0} |",
        gap.as_secs_f64() * 1e3,
        took.as_secs_f64() * 1e3
    );
    out
}

fn sections(from: usize, to: usize) -> B {
    let mut b = B::new();
    for i in from..to {
        let uri = format!("/s/{i}");
        let r = format!("v{i}");
        let mut text = String::with_capacity(PASSAGES_PER_VERSION * PASSAGE_BYTES);
        let mut word = i;
        while text.len() < PASSAGES_PER_VERSION * PASSAGE_BYTES {
            word = word.wrapping_mul(6_364_136_223).wrapping_add(1_442_695);
            text.push_str(&format!("w{} ", word % 50_000));
        }
        text.truncate(PASSAGES_PER_VERSION * PASSAGE_BYTES);
        b = b
            .node(&uri, "statute_section", json!({}))
            .version(&r, &uri, &text, json!({}));
        for seq in 0..PASSAGES_PER_VERSION {
            b = b.passage(
                &r,
                u32::try_from(seq).unwrap(),
                seq * PASSAGE_BYTES,
                PASSAGE_BYTES,
                Some(json!({"default": mix(i, i / DIM + seq + 1, 0.4, DIM)})),
            );
        }
        for back in [1, 7] {
            if i >= from + back {
                let to = format!("/s/{}", i - back);
                b = b.edge(&format!("e{i}_{back}"), "cites", &uri, &to, json!({}));
            }
        }
    }
    b
}

fn runtime(workers: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

fn env(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

#[test]
fn a_worker_answers_others_while_segments_are_built_and_loaded() {
    const STEPS: [&str; 3] = ["bulk commit", "compaction", "segment load"];
    let mut least = [f64::MAX; STEPS.len()];
    for _ in 0..3 {
        let shares = runtime(1).block_on(async {
            let db = Arc::new(db(&LEGAL.replace("dim = 1024", &format!("dim = {DIM}"))).await);
            let (d, b) = (Arc::clone(&db), sections(0, 400));
            let (_, commit, committing) = watch(async move { (d.ok(&b).await, b) }).await;
            let d = Arc::clone(&db);
            let (_, compact, compacting) = watch(async move {
                let plan = compact_all(&d.head().await).unwrap();
                execute_compaction(&d.c, &plan).await.unwrap()
            })
            .await;
            let entry = db.head().await.segments[0].clone();
            let (_, load, loading) = watch(async move {
                load_segment_data(db.c.store(), &entry, LoadScope::All)
                    .await
                    .unwrap()
            })
            .await;
            [
                commit.div_duration_f64(committing),
                compact.div_duration_f64(compacting),
                load.div_duration_f64(loading),
            ]
        });
        for (l, s) in least.iter_mut().zip(shares) {
            *l = l.min(s);
        }
    }
    for (step, share) in STEPS.iter().zip(least) {
        assert!(share < 0.4, "one gap took {share:.2} of a {step}");
    }
}

#[test]
#[ignore = "manual: prints the longest gap between 1 ms ticks per heavy operation; run optimised with -- --ignored --nocapture"]
fn longest_gap_of_a_worker_per_heavy_operation() {
    let versions = env("GAP_VERSIONS", 20_000);
    let runtime = runtime(env("GAP_WORKERS", 1));
    let dir = tempfile::tempdir().unwrap();
    let open = {
        let client = ObjectStoreClient::local_fs(dir.path()).unwrap();
        move || Arc::new(DatabaseStore::new(client.clone()))
    };
    println!("| operation | longest gap (ms) | took (ms) |\n|---|---:|---:|");
    runtime.block_on(async move {
        let pack = LEGAL.replace("dim = 1024", &format!("dim = {DIM}"));
        let db = Arc::new(db_on(open(), &pack).await);
        probe("idle", tokio::time::sleep(Duration::from_millis(500))).await;
        for (name, from, to) in [
            ("bulk commit into an empty database", 0, versions / 2),
            ("bulk commit beside a segment", versions / 2, versions),
        ] {
            let (db, b) = (Arc::clone(&db), sections(from, to));
            probe(name, async move { (db.ok(&b).await, b) }).await;
        }
        let d = Arc::clone(&db);
        Box::pin(probe("compaction", async move {
            let plan = compact_all(&d.head().await).unwrap();
            execute_compaction(&d.c, &plan).await.unwrap();
        }))
        .await;

        let head = Arc::new(db.head().await);
        let entry = head.segments[0].clone();
        for f in &entry.canonical {
            println!("| ({} file, {} KiB) | | |", f.table, f.size / 1024);
        }
        for f in &entry.index {
            println!("| ({} sidecar, {} KiB) | | |", f.name, f.size / 1024);
        }
        let largest = entry.canonical.iter().max_by_key(|f| f.size).unwrap();
        let largest = FileRef::new(largest.path.clone(), largest.size, largest.sha256);
        let store = open();
        probe("read of the largest file", async move {
            store.read_file(&largest).await.unwrap()
        })
        .await;
        for (name, scope) in [
            ("segment load, all tables", LoadScope::All),
            ("segment load, metadata", LoadScope::Metadata),
        ] {
            let (store, entry) = (open(), entry.clone());
            probe(name, async move {
                load_segment_data(&store, &entry, scope).await.unwrap()
            })
            .await;
        }
        let ids: Vec<VersionId> = (1..=u64::try_from(versions).unwrap())
            .step_by(versions / 100)
            .map(|v| VersionId::new(v).unwrap())
            .collect();
        let (store, e, v) = (open(), entry.clone(), ids.clone());
        probe("texts of 100 versions", async move {
            load_version_texts(&store, &e, &v).await.unwrap()
        })
        .await;
        let (store, e) = (open(), entry.clone());
        probe("passage keys of 100 versions", async move {
            let f = e.canonical.iter().find(|f| f.table == "passages").unwrap();
            let wanted: BTreeSet<VersionId> = ids.into_iter().collect();
            load_passage_keys(&store, f, &wanted).await.unwrap()
        })
        .await;
        let (store, m) = (open(), Arc::clone(&head));
        probe("snapshot load", async move {
            DatabaseSnapshot::load(&store, &m).await.unwrap()
        })
        .await;

        let engine = Arc::new(QueryEngine::new(open()).with_today(today()));
        let e = Arc::clone(&engine);
        Box::pin(probe("cold lookup", async move {
            let req = serde_json::from_value(json!({"uris": ["/s/5"], "lifecycle": any_life()}));
            e.lookup(&reader(&[]), &req.unwrap()).await.unwrap()
        }))
        .await;
        let commit = engine.cached_commit(head.tx).unwrap();
        let c = Arc::clone(&commit);
        probe("graph sidecar, first use", async move {
            c.graph(0, Direction::Out).await.unwrap();
        })
        .await;
        let c = Arc::clone(&commit);
        probe("vector sidecar, first use", async move {
            c.vector(0, "default").await.unwrap().unwrap();
        })
        .await;
        let c = Arc::clone(&commit);
        probe("lexical sidecar, first use", async move {
            c.lexical(0, "body").await.unwrap().unwrap();
        })
        .await;
        for name in ["first search", "second search"] {
            let e = Arc::clone(&engine);
            Box::pin(probe(name, async move {
                let req = serde_json::from_value(json!({
                    "query": {"text": "w5 w77", "vectors": {"default": unit(3, DIM)}},
                    "lifecycle": any_life()
                }));
                e.query(&reader(&[]), &req.unwrap()).await.unwrap()
            }))
            .await;
        }
        let (e, m) = (Arc::clone(&engine), Arc::clone(&head));
        probe("overlay base load", async move {
            let (_, sha) = e.store().read_manifest_arc(m.tx).await.unwrap();
            e.head_overlay_base(&m, sha).await.unwrap()
        })
        .await;
        drop((commit, engine));

        for i in 0..20 {
            let b = sections(versions + i * 20, versions + i * 20 + 20);
            let op = GroupOp::new(b.0, alice());
            db.c.commit_wal_batch(op).await.unwrap();
        }
        let d = Arc::clone(&db);
        probe("wal flush of 2000 passages", async move {
            let plan =
                select_wal_flush_plan(&d.head().await, WalFlushTrigger::Force, TimestampUs::now());
            execute_wal_flush(&d.c, &plan.unwrap()).await.unwrap();
        })
        .await;
        let change = B::new().change("version", 1, json!({"valid_to": "2020-01-01"}));
        db.ok(&change).await;
        let d = Arc::clone(&db);
        Box::pin(probe("patch repair check", async move {
            repair_patches(&d.c).await.unwrap()
        }))
        .await;
        let (store, m, p) = (open(), db.head().await, db.pack.clone());
        probe("sidecar rebuild of one segment", async move {
            let id = m.segments[0].id;
            rebuild_segment_sidecars_from_canonical(&store, &m, &p, id, m.layout_epoch)
                .await
                .unwrap()
        })
        .await;
        let changed = pack.replacen("analyzer = \"en_stem\"", "analyzer = \"exact\"", 1);
        let (d, changed) = (Arc::clone(&db), DomainPack::parse(&changed).unwrap());
        Box::pin(probe("layout change", async move {
            apply_pack_change(&d.c, &changed).await.unwrap();
        }))
        .await;
        for check in VerifyCheck::ALL {
            if check == VerifyCheck::Oracle && env("GAP_ORACLE", 0) == 0 {
                continue;
            }
            let store = open();
            probe(&format!("verify {check:?}"), async move {
                assert!(verify(&store, &[check]).await.unwrap().passed);
            })
            .await;
        }
    });
}
