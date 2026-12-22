use std::collections::{BTreeMap, BTreeSet};

use normadb_types::{DbSettings, SegmentId, Tx};
use normadb_write::build::segment::DEFAULT_MAX_SEGMENT_PASSAGES;

use super::execute::choose_tx_max;
use super::plan::{effective_max_segment_passages, is_merge, CompactionReason};
use super::pressure::rewrite_horizon;

#[test]
fn merges_are_capped_at_four_million_passages() {
    let mut settings = DbSettings::default();
    assert_eq!(effective_max_segment_passages(&settings), 4_000_000);
    settings.compaction.max_segment_passages = 10;
    assert_eq!(effective_max_segment_passages(&settings), 10);
    settings.compaction.max_segment_passages = u64::MAX;
    assert_eq!(
        effective_max_segment_passages(&settings),
        DEFAULT_MAX_SEGMENT_PASSAGES
    );
    assert!(is_merge(CompactionReason::Fanout, 2));
    assert!(is_merge(CompactionReason::Forced, 3));
    assert!(!is_merge(CompactionReason::Forced, 1));
    assert!(!is_merge(CompactionReason::Erasure, 2));
    assert!(!is_merge(CompactionReason::PatchRatio, 2));
    assert!(!is_merge(CompactionReason::TombstoneRatio, 2));
}

fn seg(id: u64) -> SegmentId {
    SegmentId::try_new(id).unwrap()
}

fn tx(t: u64) -> Tx {
    Tx::try_new(t).unwrap()
}

/// Two segments, 1 and 2, written by commit 3, log entries 4 to 6 written
/// by commits 4 to 6, and what [`choose_tx_max`] answers for segment 1 at
/// `base`: the output's `tx_max` and its inputs.
fn output_of_segment_one(base: u64) -> (Tx, Vec<u64>) {
    let txs_of: BTreeMap<SegmentId, BTreeSet<Tx>> = [(1, 3), (2, 3), (4, 4), (5, 5), (6, 6)]
        .map(|(id, t)| (seg(id), BTreeSet::from([tx(t)])))
        .into();
    let ends = BTreeMap::from([(seg(1), tx(3)), (seg(2), tx(3))]);
    let mut inputs = BTreeSet::from([seg(1)]);
    let t = choose_tx_max(tx(base), &txs_of, &ends, &mut inputs).unwrap();
    (t, inputs.iter().map(|id| id.get()).collect())
}

#[test]
fn an_output_never_ends_at_the_commit_of_a_log_entry() {
    assert_eq!(output_of_segment_one(7), (tx(7), vec![1]));
    assert_eq!(
        output_of_segment_one(6),
        (tx(3), vec![1, 2]),
        "the segment sharing the commit joins, the log entries do not"
    );
}

#[test]
fn a_rewrite_reaches_the_latest_commit_no_other_entry_holds() {
    let mut ranges = vec![
        (seg(6), tx(9), tx(9)),
        (seg(5), tx(8), tx(8)),
        (seg(3), tx(5), tx(6)),
        (seg(2), tx(2), tx(6)),
        (seg(1), tx(1), tx(4)),
    ];
    assert_eq!(rewrite_horizon(tx(9), &ranges, seg(1)), Some(tx(7)));
    ranges.insert(2, (seg(4), tx(7), tx(7)));
    assert_eq!(rewrite_horizon(tx(9), &ranges, seg(1)), Some(tx(1)));
    assert_eq!(rewrite_horizon(tx(9), &ranges, seg(2)), None);
}
