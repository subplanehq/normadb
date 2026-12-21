//! Manifest preparation cost per commit on a database with many segments:
//! a whole format 3 manifest against a format 4 root that reuses the
//! predecessor's unchanged segment lists.
#![expect(
    clippy::unwrap_used,
    reason = "a manual measurement: a failed step must abort"
)]

mod common;

use std::time::{Duration, Instant};

use common::*;
use normadb_store::*;
use normadb_types::{SegmentId, Sha256};

const TABLES: [&str; 12] = [
    "nodes",
    "uri_aliases",
    "node_state",
    "versions",
    "text_blocks",
    "version_state",
    "passages",
    "edges",
    "edge_state",
    "mentions",
    "mention_state",
    "acl_sets",
];

const SIDECARS: [&str; 14] = [
    "rows",
    "uri",
    "lexical",
    "postings",
    "vectors",
    "adjacency",
    "attrs",
    "dates",
    "scopes",
    "mentions",
    "aliases",
    "edges_by_src",
    "edges_by_dst",
    "acl",
];

fn segment(id: u64) -> SegmentEntry {
    let sha = Sha256::digest(&id.to_le_bytes());
    SegmentEntry {
        id: SegmentId::new(id).unwrap(),
        level: 1,
        tx_min: tx(1),
        tx_max: tx(1),
        rows: SegmentRowCounts {
            nodes: 120,
            versions: 4_000,
            passages: 9_000,
            edges: 15_000,
        },
        ids: SegmentIdRanges {
            node: Some([1, 100]),
            version: Some([1, 4_000]),
            edge: Some([1, 15_000]),
            added_vectors: None,
        },
        zone: SegmentZoneMap {
            min_valid_from: None,
            max_valid_to: None,
            min_asserted_at: None,
            has_undated: false,
            scopes: vec!["sa".into()],
        },
        canonical: TABLES
            .iter()
            .map(|t| CanonicalFileRef {
                table: (*t).into(),
                format: "parquet".into(),
                path: format!("segments/{id:016x}/canonical/{t}.parquet"),
                rows: 4_000,
                size: 181_234,
                sha256: sha,
            })
            .collect(),
        index: SIDECARS
            .iter()
            .map(|n| IndexFileRef {
                name: (*n).into(),
                path: format!("segments/{id:016x}/index/e1/{n}.nrmx"),
                size: 81_234,
                sha256: sha,
            })
            .collect(),
        patch: None,
        digests: Some(FileRef::new(
            format!("segments/{id:016x}/digests/e1.bin"),
            12_345,
            sha,
        )),
    }
}

fn base(n: u64) -> Manifest {
    let mut m = manifest(2, Some(Sha256::digest(b"1")));
    m.format = MANIFEST_FORMAT;
    m.prev_drop_tx = Some(tx(1));
    m.next.segment_id = n * 4 + 100;
    m.segments = (1..=n).map(segment).collect();
    m
}

fn flushed(prev: &Manifest) -> Manifest {
    let mut m = prev.clone();
    m.tx = tx(3);
    let id = m.next.segment_id - 1;
    m.segments.push(segment(id));
    m
}

fn compacted(prev: &Manifest) -> Manifest {
    let mut m = prev.clone();
    m.tx = tx(3);
    let keep = m.segments.len() - 8;
    m.segments.truncate(keep);
    let id = m.next.segment_id - 2;
    m.segments.push(segment(id));
    m
}

fn compacted_middle(prev: &Manifest) -> Manifest {
    let mut m = prev.clone();
    m.tx = tx(3);
    let mid = m.segments.len() / 2;
    m.segments.drain(mid..mid + 8);
    let id = m.next.segment_id - 2;
    m.segments.push(segment(id));
    m
}

fn time<T>(rounds: u32, mut f: impl FnMut() -> T) -> Duration {
    let start = Instant::now();
    for _ in 0..rounds {
        std::hint::black_box(f());
    }
    start.elapsed() / rounds
}

#[test]
#[ignore = "manual: prints manifest encode and hash time per commit; run with --release -- --ignored --nocapture"]
fn manifest_prepare_cost_per_commit() {
    println!(
        "| segments | commit | format 3 whole | format 4 reuse | manifest clone | root bytes | lists written |"
    );
    println!("|---:|---|---:|---:|---:|---:|---:|");
    for n in [1_000u64, 10_000] {
        let prev = base(n);
        let prepared = PreparedManifest::new(prev.clone()).unwrap();
        let lists = prepared.lists();
        for (name, next) in [
            ("flush", flushed(&prev)),
            ("compaction at the end", compacted(&prev)),
            ("compaction in the middle", compacted_middle(&prev)),
        ] {
            let mut whole = next.clone();
            whole.format = MANIFEST_FORMAT_V3;
            for s in &mut whole.segments {
                s.digests = None;
            }
            let rounds = if n > 5_000 { 5 } else { 20 };
            let before = time(rounds, || PreparedManifest::new(whole.clone()).unwrap());
            let after = time(rounds, || {
                PreparedManifest::after(next.clone(), &prev, &lists).unwrap()
            });
            let clone = time(rounds, || next.clone());
            let p = PreparedManifest::after(next.clone(), &prev, &lists).unwrap();
            println!(
                "| {n} | {name} | {:.2} ms | {:.2} ms | {:.2} ms | {} | {} |",
                before.as_secs_f64() * 1e3,
                after.as_secs_f64() * 1e3,
                clone.as_secs_f64() * 1e3,
                p.bytes().len(),
                p.new_lists().count()
            );
        }
    }
}
