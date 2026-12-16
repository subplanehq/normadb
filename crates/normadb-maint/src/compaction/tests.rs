use normadb_types::DbSettings;
use normadb_write::build::segment::DEFAULT_MAX_SEGMENT_PASSAGES;

use super::plan::{effective_max_segment_passages, is_merge, CompactionReason};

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
