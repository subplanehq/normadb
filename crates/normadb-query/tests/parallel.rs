//! Parallel and sequential execution of stages 1 and 2 return the same
//! evidence packs, byte for byte (spec 09 §3: thread count never changes
//! results). Small databases normally run sequentially in one piece per
//! segment, so this forces each mode, and runs the forced mode in child
//! processes whose rayon pools have 1 and 4 threads.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_query::tuning::force_parallel;
use normadb_query::EvidencePack;
use serde_json::{json, Value};

const CHILD: &str = "NORMADB_PARALLEL_TEST_CHILD";
const PACK_LINE: &str = "PACK ";

const DIM: usize = 1024;

async fn packs(db: &Db, queries: &[Value]) -> Vec<EvidencePack> {
    let mut out = Vec::new();
    for q in queries {
        let r = db.query(q.clone()).await;
        out.push(r.pack);
    }
    out
}

/// A six-segment database and the queries every test here runs on it.
async fn corpus() -> (Db, Vec<Value>) {
    let db = db(LEGAL).await;
    let words = [
        "pension",
        "wage",
        "holiday",
        "tenancy",
        "notice",
        "liability",
    ];
    let mut first = None;
    for s in 0..6 {
        let mut b = B::new();
        for i in 0..12 {
            let uri = format!("/us/ny/par/{s}/{i}");
            let w1 = words[(s + i) % words.len()];
            let w2 = words[(s * 3 + i * 5) % words.len()];
            let text = format!("Rule {s}.{i} on {w1} and {w2}, with {w1} again.");
            let r = format!("v{i}");
            b = b
                .node(&uri, "statute_section", json!({}))
                .version(&r, &uri, &text, json!({}))
                .passage(
                    &r,
                    0,
                    0,
                    text.len(),
                    Some(json!({"default": mix(s + i, i, 0.3, DIM)})),
                );
        }
        let o = db.ok(&b).await;
        if s == 0 {
            first = Some(o);
        }
    }
    let o = first.unwrap();
    db.ok(&B::new().change(
        "version",
        vid(&o, "v3").get(),
        json!({"valid_to": "2001-01-01"}),
    ))
    .await;
    let queries = vec![
        json!({"query": {"text": "pension wage"}, "lifecycle": any_life(), "explain": true}),
        json!({"query": {"text": "holiday notice liability"}, "lifecycle": any_life(),
               "retrieval": {"top_k": 20, "candidates": 200}}),
        json!({"query": {"vectors": {"default": unit(3, DIM)}}, "lifecycle": any_life(),
               "retrieval": {"vector_mode": "exact", "top_k": 15}}),
        json!({"query": {"text": "tenancy", "vectors": {"default": mix(2, 7, 0.5, DIM)}},
               "lifecycle": any_life(), "retrieval": {"passages_per_version": 2}}),
        json!({"query": {"text": "wage"}, "lifecycle": any_life(), "as_of": "2000-06-01"}),
        json!({"query": {"text": "pension"}, "lifecycle": any_life(), "tx": o.tx.get()}),
    ];
    (db, queries)
}

#[tokio::test(flavor = "multi_thread")]
async fn thread_mode_does_not_change_packs() {
    let (db, queries) = corpus().await;
    force_parallel(Some(false));
    let seq = packs(&db, &queries).await;
    force_parallel(Some(true));
    let par = packs(&db, &queries).await;
    force_parallel(None);
    let auto = packs(&db, &queries).await;
    for ((s, p), a) in seq.iter().zip(&par).zip(&auto) {
        assert!(!s.items.is_empty());
        assert_eq!(s, p);
        assert_eq!(s.result_sha256, p.result_sha256);
        assert_eq!(s, a);
    }
}

/// The packs a child process printed, one serialised pack per query
/// without the fields naming its own database (its random ID, and the
/// manifest, token and result digest that cover it).
fn child_packs(rayon_threads: &str) -> Vec<String> {
    let exe = std::env::current_exe().unwrap();
    let out = std::process::Command::new(exe)
        .args([
            "--exact",
            "thread_count_does_not_change_packs",
            "--nocapture",
            "--test-threads",
            "1",
        ])
        .env(CHILD, "1")
        .env("RAYON_NUM_THREADS", rayon_threads)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| l.split_once(PACK_LINE).map(|(_, p)| p.to_owned()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn thread_count_does_not_change_packs() {
    if std::env::var_os(CHILD).is_some() {
        let (db, queries) = corpus().await;
        force_parallel(Some(false));
        let seq = packs(&db, &queries).await;
        force_parallel(Some(true));
        let cut = packs(&db, &queries).await;
        assert_eq!(seq, cut);
        for p in &cut {
            let mut v = serde_json::to_value(p).unwrap();
            let obj = v.as_object_mut().unwrap();
            for per_database in ["context", "replay", "result_sha256"] {
                obj.remove(per_database);
            }
            println!("{PACK_LINE}{}", serde_json::to_string(&v).unwrap());
        }
        return;
    }
    let one = child_packs("1");
    let four = child_packs("4");
    assert_eq!(one.len(), 6);
    assert_eq!(one, four);
}
