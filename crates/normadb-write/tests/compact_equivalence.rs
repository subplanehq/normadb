//! The compact snapshot answers every view query as the reference snapshot.

#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

#[path = "support/random_history.rs"]
mod random_history;
#[path = "support/same_view.rs"]
mod same_view;

use normadb_types::{SegmentId, Tx};
use normadb_write::build::{
    Compact, CompactSnapshot, DatabaseSnapshot, Layered, SegmentData, SupersessionPolicy,
};
use proptest::prelude::*;
use random_history::{random_history, random_history_with, Kinds};
use same_view::{assert_same_view, Universe};

fn tx(n: usize) -> Tx {
    Tx::try_new(u64::try_from(n).unwrap().max(1)).unwrap()
}

fn policies() -> [SupersessionPolicy; 2] {
    [
        SupersessionPolicy::all(),
        SupersessionPolicy::exempting(["exempt"]),
    ]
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

fn check(history: &[(SegmentId, SegmentData)], at: &str) {
    let u = Universe::of(history);
    for policy in policies() {
        let mut head = CompactSnapshot::from_segments_with_policy(
            Some(tx(0)),
            std::iter::empty(),
            policy.clone(),
        );
        for (k, (id, rows)) in history.iter().enumerate() {
            let want = fresh(history, k + 1, &policy);
            let pre = head;
            let mut post = pre.clone();
            post.advance_as_of(tx(k + 1)).unwrap();
            post.apply_segment_data(*id, rows);
            let here = format!("{at} commit {}", k + 1);
            assert_eq!(post.convert::<Layered>(), want, "{here}");
            assert_same_view(&post, &want, &u, &here);
            assert_eq!(
                pre.convert::<Layered>(),
                fresh(history, k, &policy),
                "{here} base"
            );
            let held = (k % 3 == 0).then(|| pre.clone());
            drop(pre);
            let before = post.delta_len();
            post.fold_if_unshared(usize::MAX);
            if held.is_some() {
                assert_eq!(
                    post.delta_len(),
                    before,
                    "{here}: a shared base is not copied"
                );
            }
            assert_same_view(&post, &want, &u, &format!("{here} held"));
            drop(held);
            post.fold();
            assert_eq!(post.delta_len(), 0, "{here}");
            assert_same_view(&post, &want, &u, &format!("{here} folded"));
            let loaded = CompactSnapshot::from_segments_with_policy(
                Some(tx(k + 1)),
                history[..=k].iter().map(|(i, d)| (*i, d)),
                policy.clone(),
            );
            assert_eq!(loaded, post, "{here} compact load");
            assert_eq!(want.convert::<Compact>(), post, "{here} converted");
            head = post;
        }
    }
}

#[test]
fn a_fixed_history_reads_as_the_reference() {
    check(&random_history(11, 30).unwrap(), "seed 11");
}

#[test]
fn pack_shaped_histories_read_as_the_reference() {
    let kinds = Kinds {
        nodes: &["statute_section", "judgment", "holding", "exempt"],
        edges: &["amends", "repeals", "interprets", "cites", "supersedes"],
    };
    check(&random_history_with(17, 30, &kinds).unwrap(), "legal kinds");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn compact_snapshots_read_as_the_reference(seed in any::<u64>(), commits in 1u64..20) {
        check(&random_history(seed, commits).unwrap(), &format!("seed {seed}"));
    }
}
