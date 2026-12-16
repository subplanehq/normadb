//! Property: a snapshot advanced by one batch over a *shared* base (the
//! batch's rows in private deltas, plan step 2) equals the snapshot a deep
//! copy would give, `pre.clone()` with the batch applied in the old sense,
//! and a fresh load of every segment, derived resolution sets and shadow
//! records included. Folding the delta changes nothing, and a chain of
//! advance-then-fold commits always equals a fresh load.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "support/random_history.rs"]
mod random_history;

use normadb_types::{SegmentId, Tx};
use normadb_write::build::{DatabaseSnapshot, SegmentData, SupersessionPolicy};
use proptest::prelude::*;
use random_history::random_history;

fn tx(n: u64) -> Tx {
    Tx::try_new(n).unwrap()
}

fn fresh(
    history: &[(SegmentId, SegmentData)],
    commits: usize,
    policy: &SupersessionPolicy,
) -> DatabaseSnapshot {
    DatabaseSnapshot::from_segments_with_policy(
        Some(tx(u64::try_from(commits).unwrap().max(1))),
        history[..commits].iter().map(|(id, d)| (*id, d)),
        policy.clone(),
    )
}

fn policies() -> [SupersessionPolicy; 2] {
    [
        SupersessionPolicy::all(),
        SupersessionPolicy::exempting(["exempt"]),
    ]
}

fn check_history(seed: u64, commits: u64) {
    let history = random_history(seed, commits).unwrap();
    for policy in policies() {
        let mut head = fresh(&history, 0, &policy);
        for (k, (id, rows)) in history.iter().enumerate() {
            let want = fresh(&history, k + 1, &policy);
            let pre = head;
            let mut post = pre.clone();
            post.advance_as_of(tx(u64::try_from(k + 1).unwrap()))
                .unwrap();
            post.apply_segment_data(*id, rows);
            assert_eq!(post, want, "seed {seed} commit {}", k + 1);
            assert_eq!(pre, fresh(&history, k, &policy), "pre, commit {}", k + 1);
            let mut derived = post.clone();
            derived.recompute_derived();
            assert_eq!(derived, post, "derived, commit {}", k + 1);
            assert_eq!(post.shadows(), want.shadows(), "shadows, commit {}", k + 1);
            assert!(post.resolution_sets().eq(want.resolution_sets()));
            drop((pre, derived));
            post.fold();
            assert_eq!(post.delta_len(), 0);
            assert_eq!(post, want, "folded, commit {}", k + 1);
            head = post;
        }
    }
}

#[test]
fn a_fixed_history_advances_exactly() {
    check_history(7, 24);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn advancing_a_shared_snapshot_equals_a_fresh_load(seed in any::<u64>(), commits in 1u64..16) {
        check_history(seed, commits);
    }
}

#[test]
fn deltas_are_proportional_to_the_batch() {
    let history = random_history(11, 64).unwrap();
    let policy = SupersessionPolicy::all();
    let pre = fresh(&history, 63, &policy);
    let (id, rows) = &history[63];
    let mut post = pre.clone();
    post.advance_as_of(tx(64)).unwrap();
    post.apply_segment_data(*id, rows);
    let batch_rows = rows.versions.len()
        + rows.version_state.len()
        + rows.edges.len()
        + rows.edge_state.len()
        + rows.nodes.len()
        + rows.mentions.len()
        + rows.mention_state.len()
        + 1;
    assert!(post.delta_len() > 0 || batch_rows == 1);
    assert!(
        post.delta_len() <= 64 * batch_rows,
        "delta {} for {batch_rows} rows",
        post.delta_len()
    );
    assert!(post.delta_len() < pre.versions().count() + pre.edges().count());
}
