//! Live heap of the compact head state against the reference snapshot,
//! counted by [`CountingAlloc`].

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "support/legal_corpus.rs"]
mod legal_corpus;

use legal_corpus::{cut, legal_corpus, Shape};
use normadb_arith::heap::CountingAlloc;
use normadb_types::{SegmentId, Tx};
use normadb_write::build::{CompactSnapshot, DatabaseSnapshot, Layered, SegmentData};

#[global_allocator]
static HEAP: CountingAlloc = CountingAlloc::new();

const SHAPE: Shape = Shape {
    nodes: 25_000,
    versions: 80_000,
    edges: 240_000,
    segments: 40,
};

fn held<T>(build: impl FnOnce() -> T) -> (T, usize) {
    let before = HEAP.live();
    let built = build();
    (built, HEAP.live().saturating_sub(before))
}

fn heaps(corpus: &[(SegmentId, SegmentData)], check: bool) -> (usize, usize) {
    let tx = Tx::try_new(SHAPE.segments).unwrap();
    let rows = || corpus.iter().map(|(i, d)| (*i, d));
    let (db, db_heap) = held(|| DatabaseSnapshot::from_segments(Some(tx), rows()));
    let (compact, compact_heap) = held(|| CompactSnapshot::from_segments(Some(tx), rows()));
    if check {
        assert_eq!(compact.convert::<Layered>(), db, "same logical state");
    }
    (db_heap, compact_heap)
}

fn per(bytes: usize, rows: u64) -> f64 {
    bytes as f64 / rows as f64
}

#[test]
fn the_compact_head_state_is_several_times_smaller() {
    let corpus = legal_corpus(SHAPE).unwrap();
    let (db_n, c_n) = heaps(&cut(&corpus, false, false), false);
    let (db_nv, c_nv) = heaps(&cut(&corpus, true, false), false);
    let (db_all, c_all) = heaps(&corpus, true);
    let node = |h: usize| per(h, u64::from(SHAPE.nodes));
    let version = |a: usize, b: usize| per(b.saturating_sub(a), SHAPE.versions);
    let edge = |a: usize, b: usize| per(b.saturating_sub(a), SHAPE.edges);
    let (db_node, c_node) = (node(db_n), node(c_n));
    let (db_version, c_version) = (version(db_n, db_nv), version(c_n, c_nv));
    let (db_edge, c_edge) = (edge(db_nv, db_all), edge(c_nv, c_all));
    let reduction = db_all as f64 / c_all as f64;
    let project = |n: f64, v: f64, e: f64, nodes: f64, versions: f64, edges: f64| {
        (n * nodes + v * versions + e * edges) / f64::from(1u32 << 30)
    };
    println!(
        "corpus: {} nodes, {} versions, {} edges in {} segments",
        SHAPE.nodes, SHAPE.versions, SHAPE.edges, SHAPE.segments
    );
    println!("DatabaseSnapshot: {db_all} B total; {db_node:.1} B/node, {db_version:.1} B/version, {db_edge:.1} B/edge");
    println!("CompactSnapshot:  {c_all} B total; {c_node:.1} B/node, {c_version:.1} B/version, {c_edge:.1} B/edge");
    println!(
        "reduction: {reduction:.2}x total, {:.2}x per version, {:.2}x per edge",
        db_version / c_version,
        db_edge / c_edge
    );
    for (name, nodes, versions, edges) in [
        ("matter20", 5.0e6, 20.0e6, 50.0e6),
        ("L100", 30.0e6, 100.0e6, 1.0e9),
    ] {
        println!(
            "projected {name} head-state heap: {:.1} GiB reference, {:.1} GiB compact",
            project(db_node, db_version, db_edge, nodes, versions, edges),
            project(c_node, c_version, c_edge, nodes, versions, edges)
        );
    }
    assert!(reduction >= 5.0, "reduction {reduction:.2}x is below 5x");
}
