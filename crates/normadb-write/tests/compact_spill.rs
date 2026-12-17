//! A compact snapshot whose chunks spill to local files reads as the
//! reference snapshot, detects damaged files, restarts warm from its
//! watermark and keeps its chunk RAM within budget.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "support/legal_corpus.rs"]
mod legal_corpus;
#[path = "support/random_history.rs"]
mod random_history;
#[path = "support/same_view.rs"]
mod same_view;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use legal_corpus::{cut, legal_corpus, Shape};
use normadb_types::{DbId, ErrorCode, SegmentId, Sha256, Tx};
use normadb_write::build::{
    load_warm_snapshot, read_watermark, save_watermark, ChunkSpillStore, CompactSnapshot,
    DatabaseSnapshot, Layered, SegmentData, SpillConfig, SupersessionPolicy, Watermark,
};
use proptest::prelude::*;
use random_history::random_history;
use same_view::{assert_same_view, Universe};

fn tx(n: usize) -> Tx {
    Tx::try_new(u64::try_from(n).unwrap().max(1)).unwrap()
}

fn open(dir: &Path, budget: usize) -> Arc<ChunkSpillStore> {
    ChunkSpillStore::open(&SpillConfig::new(dir, budget)).unwrap()
}

fn fresh(
    history: &[(SegmentId, SegmentData)],
    commits: usize,
    policy: &SupersessionPolicy,
) -> DatabaseSnapshot {
    DatabaseSnapshot::from_segments_with_policy(
        Some(tx(commits)),
        history[..commits].iter().map(|(id, d)| (*id, d)),
        policy.clone(),
    )
}

fn chunk_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "nrsc"))
        .collect();
    files.sort();
    files
}

fn flip_middle_byte(path: &Path) -> Vec<u8> {
    let clean = std::fs::read(path).unwrap();
    let mut bad = clean.clone();
    let mid = bad.len() / 2;
    bad[mid] ^= 0x10;
    std::fs::write(path, &bad).unwrap();
    clean
}

fn check_spilled(history: &[(SegmentId, SegmentData)], budget: usize, at: &str) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), budget);
    let u = Universe::of(history);
    let policy = SupersessionPolicy::exempting(["exempt"]);
    let mut head = CompactSnapshot::empty_with_policy(Some(tx(0)), policy.clone());
    for (k, (id, rows)) in history.iter().enumerate() {
        let want = fresh(history, k + 1, &policy);
        let pre = head;
        let mut post = pre.clone();
        post.advance_as_of(tx(k + 1)).unwrap();
        post.apply_segment_data(*id, rows);
        let here = format!("{at} budget {budget} commit {}", k + 1);
        assert_same_view(&post, &want, &u, &format!("{here} delta"));
        let held = (k % 2 == 0).then(|| pre.clone());
        drop(pre);
        post.fold();
        post.spill_all_chunks(&store).unwrap();
        assert_eq!(post.resident_chunk_bytes(), 0, "{here}");
        assert_eq!(post.convert::<Layered>(), want, "{here}");
        assert_same_view(&post, &want, &u, &here);
        if let Some(held) = held {
            assert_eq!(
                held.convert::<Layered>(),
                fresh(history, k, &policy),
                "{here}: a held base still reads its own commit"
            );
        }
        store.check().unwrap();
        assert!(store.stats().cached_bytes <= budget, "{here}");
        head = post;
    }
    if budget == 0 && store.stats().chunks_written > 0 {
        assert!(
            store.stats().misses > 0,
            "{at}: chunks are read back from disk"
        );
    }
    assert_eq!(
        head.verify_spilled_chunks().unwrap(),
        head.spilled_chunk_ids().len()
    );
    drop(head);
    store.collect_garbage();
    assert!(
        chunk_files(dir.path()).is_empty(),
        "{at}: every released chunk file is collected"
    );
}

#[test]
fn a_fixed_history_reads_as_the_reference_with_every_chunk_spilled() {
    let history = random_history(11, 30).unwrap();
    check_spilled(&history, 0, "seed 11");
    check_spilled(&history, 4096, "seed 11");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    #[test]
    fn spilled_snapshots_read_as_the_reference(
        seed in any::<u64>(),
        commits in 1u64..12,
        budget in prop_oneof![Just(0usize), Just(2048usize), Just(1usize << 20)],
    ) {
        check_spilled(&random_history(seed, commits).unwrap(), budget, &format!("seed {seed}"));
    }
}

#[test]
fn a_flipped_byte_in_a_spilled_chunk_reads_as_corrupt() {
    let history = random_history(5, 12).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), 0);
    let mut snap =
        CompactSnapshot::from_segments(Some(tx(12)), history.iter().map(|(i, d)| (*i, d)));
    snap.spill_all_chunks(&store).unwrap();
    assert_eq!(
        snap.convert::<Layered>(),
        DatabaseSnapshot::from_segments(Some(tx(12)), history.iter().map(|(i, d)| (*i, d)))
    );
    store.check().unwrap();
    let files = chunk_files(dir.path());
    assert!(!files.is_empty());

    let clean = flip_middle_byte(&files[0]);
    let e = snap.verify_spilled_chunks().unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "{e}");
    assert!(
        store.take_fault().is_none(),
        "verification records no fault"
    );
    drop(snap.convert::<Layered>());
    let fault = store
        .take_fault()
        .expect("a read of the damaged chunk is a fault");
    assert_eq!(fault.code(), ErrorCode::Corrupt, "{fault}");

    std::fs::write(&files[0], &clean[..clean.len() - 3]).unwrap();
    let e = snap.verify_spilled_chunks().unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "a truncated file: {e}");

    std::fs::write(&files[0], &clean).unwrap();
    assert_eq!(
        snap.verify_spilled_chunks().unwrap(),
        snap.spilled_chunk_ids().len()
    );
    std::fs::remove_file(&files[0]).unwrap();
    let e = snap.verify_spilled_chunks().unwrap_err();
    assert_eq!(e.code(), ErrorCode::Corrupt, "a missing file: {e}");
}

#[test]
fn a_watermark_restores_the_snapshot_and_rejects_any_mismatch() {
    let history = random_history(9, 16).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let policy = SupersessionPolicy::exempting(["exempt"]);
    let rows = || history.iter().map(|(i, d)| (*i, d));
    let snap = CompactSnapshot::from_segments_with_policy(Some(tx(16)), rows(), policy.clone());
    let want = fresh(&history, 16, &policy);
    let mark = Watermark {
        db_id: DbId::generate(),
        tx: tx(16),
        manifest_sha256: Sha256::digest(b"manifest 16"),
    };
    {
        let first = open(dir.path(), 1 << 20);
        let kept = save_watermark(&first, &mark, &snap).unwrap();
        assert!(kept.len() >= 2);
        assert!(snap.resident_chunk_bytes() > 0, "the source is not spilled");
    }
    assert_eq!(read_watermark(dir.path()), Some(mark));

    let restarted = open(dir.path(), 1 << 20);
    let warm = load_warm_snapshot(&restarted, &mark).unwrap().unwrap();
    assert_eq!(warm, snap);
    assert_eq!(warm.convert::<Layered>(), want);
    assert_same_view(&warm, &want, &Universe::of(&history), "warm");
    assert_eq!(warm.resident_chunk_bytes(), 0);
    assert_eq!(warm.supersession_policy(), &policy);
    assert_eq!(
        restarted.sweep().unwrap(),
        0,
        "every chunk file is referenced"
    );

    let rejected = |m: Watermark| load_warm_snapshot(&restarted, &m).unwrap().is_none();
    assert!(rejected(Watermark {
        db_id: DbId::generate(),
        ..mark
    }));
    assert!(rejected(Watermark { tx: tx(15), ..mark }));
    assert!(rejected(Watermark {
        manifest_sha256: Sha256::digest(b"another manifest"),
        ..mark
    }));

    let path = restarted.watermark_path();
    let clean = flip_middle_byte(&path);
    assert!(read_watermark(dir.path()).is_none());
    assert!(rejected(mark), "a damaged watermark");
    std::fs::write(&path, &clean).unwrap();
    assert!(!rejected(mark));

    let files = chunk_files(dir.path());
    assert!(files.len() >= 2);
    let chunk = flip_middle_byte(&files[0]);
    assert!(rejected(mark), "a corrupt chunk file");
    std::fs::write(&files[0], &chunk).unwrap();
    std::fs::remove_file(&files[1]).unwrap();
    assert!(rejected(mark), "a missing chunk file");
    std::fs::remove_file(&path).unwrap();
    assert!(rejected(mark), "no watermark");
}

#[test]
fn spilled_chunk_ram_stays_within_the_budget() {
    let shape = Shape {
        nodes: 4_000,
        versions: 70_000,
        edges: 70_000,
        segments: 4,
    };
    let corpus = legal_corpus(shape).unwrap();
    let budget = 64 << 10;
    let at = Tx::try_new(shape.segments).unwrap();
    let nodes_only = cut(&corpus, false, false);
    for (name, rows) in [("nodes only", nodes_only), ("everything", corpus)] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path(), budget);
        let resident = CompactSnapshot::from_segments(Some(at), rows.iter().map(|(i, d)| (*i, d)));
        let before = resident.resident_chunk_bytes();
        assert!(before > budget, "{name}: {before} B of chunks");

        let roomy = open(&dir.path().join("roomy"), usize::MAX);
        let unspilled = resident.clone().with_spill(&roomy).unwrap();
        assert!(
            unspilled.spilled_chunk_ids().is_empty(),
            "{name}: under budget nothing spills"
        );

        let spilled = resident.clone().with_spill(&store).unwrap();
        assert_eq!(spilled.resident_chunk_bytes(), 0, "{name}");
        assert!(!spilled.spilled_chunk_ids().is_empty(), "{name}");
        assert!(
            spilled.heap_bytes() + before / 2 < resident.heap_bytes(),
            "{name}: spilled {} B, resident {} B",
            spilled.heap_bytes(),
            resident.heap_bytes()
        );
        assert!(store.stats().cached_bytes <= budget, "{name}");
        assert_eq!(
            spilled.convert::<Layered>(),
            resident.convert::<Layered>(),
            "{name}"
        );
        let stats = store.stats();
        assert!(stats.cached_bytes <= budget, "{name}: {stats:?}");
        assert!(stats.misses > 0, "{name}: {stats:?}");
        store.check().unwrap();
        if name == "everything" {
            assert!(spilled.spilled_chunk_ids().len() >= 8, "{name}");
        }
    }
}
