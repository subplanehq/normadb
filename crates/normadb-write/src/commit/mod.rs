//! The committer: invariants, triggers and review rules.
//!
//! Applies a build to the manifest log atomically, enforcing every
//! invariant before the new manifest becomes visible.
//!
//! Layering: the commit module builds on the sibling build module and the
//! foundation crates listed in the package `Cargo.toml`.

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

mod advance;
mod attrs;
mod changelog;
mod committer;
mod conflict;
mod context;
#[cfg(test)]
mod equivalence;
mod group;
mod idempotency;
mod layout;
mod locate;
mod overlay;
mod patches;
mod reviews;
pub mod sync;
mod triggers;
mod validate;
mod wal;
mod wal_commit;

pub(crate) use crate::build::snapshot::target_type_name;

pub use crate::commit::changelog::{
    derive_changes_from_wal, encode_change_rows, read_change_rows, stored_wal_changes,
};
pub use crate::commit::committer::{
    estimate_ids, pin_holds, CommitOutcome, Committer, IdCountRequest, StageOptions,
    MAX_BUILD_ATTEMPTS, MAX_CACHED_OUTCOMES, MAX_SNAPSHOT_CATCH_UP, RESERVE_BLOCK,
};
pub use crate::commit::conflict::{is_retryable_conflict, touch_set_of, RETRYABLE_CONFLICT_RULES};
pub use crate::commit::group::{
    GroupCommitOutcome, GroupCommitter, GroupConfig, GroupOp, StateHash, WalFlushHook,
    GROUP_MAX_BYTES, GROUP_MAX_OPS, GROUP_MAX_REQUEUES, GROUP_PIPELINE_DEPTH, GROUP_QUEUE_CAP,
};
pub use crate::commit::idempotency::{
    is_idempotency_key, request_digest, IDEMPOTENCY_MISMATCH_RULE, MAX_IDEMPOTENCY_KEY_BYTES,
    REQUEST_DIGESTS_SUMMARY_KEY,
};
pub use crate::commit::locate::{BatchLocator, Located};
pub use crate::commit::overlay::{
    evaluate_overlay, evaluate_overlay_on, EvaluatedOverlay, OverlayBase,
};
pub use crate::commit::patches::{
    affected_segments, compute_wal_delta_patch, rebuild_segment_patch, rebuild_wal_delta_patch,
    rows_sidecar, segment_patch_overrides,
};
pub use crate::commit::sync::{
    execute_sync_bulk, execute_sync_bulk_with, execute_sync_wal, plan_sync, plan_sync_as,
    sync_batch_id, sync_request_digest, MatchBy, MissingPolicy, NodeAttrsMismatch, StateHashMap,
    SyncCounts, SyncEdge, SyncItem, SyncMode, SyncOutcome, SyncPassage, SyncPlan, SyncRequest,
    SyncScopeFilter, UpdateStrategy, SYNC_KEY_ATTR,
};
pub use crate::commit::validate::{
    validate_database_state, validate_snapshot_invariants, StateValidation, DUPLICATE_REVIEW_RULE,
};
pub use crate::commit::wal::{
    build_wal_segment, wal_needed_edges, wal_needed_mentions, wal_needed_nodes, WalBuildContext,
    WalSegment,
};
pub use crate::commit::wal_commit::{
    batch_state_hashes, current_state_hash, edge_row_hash, is_flush_removal_conflict,
    is_wal_flush_required, recover_assigned_wal, version_row_hash, wal_flush_required,
    LexicalStatsDelta, BACKPRESSURE_RULE, FLUSH_REMOVAL_RULE, GROUP_CONFLICT_RULE,
    MAX_WAL_ATTEMPTS, WAL_FLUSH_REQUIRED_RULE,
};
mod create;
mod ops;

pub use crate::commit::create::create_database;
pub use crate::commit::ops::{
    ReviewSubmission, ReviewTargetOutcome, ReviewsOutcome, ReviewsRequest,
};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Committer>();
    assert_send_sync::<StageOptions>();
    assert_send_sync::<CommitOutcome>();
    assert_send_sync::<EvaluatedOverlay>();
    assert_send_sync::<OverlayBase>();
    assert_send_sync::<StateValidation>();
    assert_send_sync::<LexicalStatsDelta>();
    assert_send_sync::<ReviewSubmission>();
    assert_send_sync::<ReviewsRequest>();
    assert_send_sync::<ReviewTargetOutcome>();
    assert_send_sync::<ReviewsOutcome>();
    assert_send_sync::<GroupCommitter>();
    assert_send_sync::<GroupOp>();
    assert_send_sync::<GroupCommitOutcome>();
    assert_send_sync::<GroupConfig>();
    assert_send_sync::<StateHash>();
    assert_send_sync::<WalBuildContext>();
    assert_send_sync::<WalSegment>();
    assert_send_sync::<SyncRequest>();
    assert_send_sync::<SyncItem>();
    assert_send_sync::<SyncEdge>();
    assert_send_sync::<SyncPassage>();
    assert_send_sync::<SyncScopeFilter>();
    assert_send_sync::<SyncMode>();
    assert_send_sync::<MatchBy>();
    assert_send_sync::<UpdateStrategy>();
    assert_send_sync::<NodeAttrsMismatch>();
    assert_send_sync::<MissingPolicy>();
    assert_send_sync::<SyncCounts>();
    assert_send_sync::<SyncPlan>();
    assert_send_sync::<SyncOutcome>();
};

#[cfg(test)]
mod send_assertions {
    //! The futures of the public async API are `Send`, so they can be
    //! spawned on a work-stealing runtime. Checked by type alone: nothing
    //! here runs.

    use std::collections::BTreeMap;

    use crate::build::{CommitRequest, DatabaseSnapshot, StagedBatch};
    use normadb_pack::DomainPack;
    use normadb_store::{DatabaseStore, Manifest, SegmentEntry};
    use normadb_types::{BatchId, DbSettings, Identity, SegmentId, Sha256, TargetType, Tx};

    use super::{
        create_database, evaluate_overlay, evaluate_overlay_on, validate_database_state, Committer,
        OverlayBase, ReviewsRequest,
    };

    fn require_send<T: Send>(t: T) -> T {
        t
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per input of the checked futures"
    )]
    fn public_futures(
        c: &Committer,
        store: &DatabaseStore,
        batch: &StagedBatch,
        identity: &Identity,
        req: &CommitRequest,
        reviews: ReviewsRequest,
        pack: &DomainPack,
        head: &Manifest,
        sha: Sha256,
        snap: &DatabaseSnapshot,
        batches: &[BatchId],
        targets: &[(TargetType, u64)],
        removed: &[SegmentId],
        added: &[SegmentEntry],
    ) {
        drop(require_send(c.reserve_ids(super::RESERVE_BLOCK)));
        drop(require_send(c.snapshot()));
        drop(require_send(c.commit_request(req.clone())));
        drop(require_send(c.stage_build_and_commit(batch, identity)));
        drop(require_send(c.submit_reviews(reviews.clone(), identity)));
        drop(require_send(c.submit_reviews_wal(reviews, identity)));
        drop(require_send(
            c.commit_rollback(batches, false, "", identity),
        ));
        drop(require_send(c.commit_erase(targets, "", false, identity)));
        drop(require_send(
            c.commit_erase_wal(targets, "", false, identity),
        ));
        drop(require_send(c.commit_wal_group(&[])));
        drop(require_send(c.commit_wal_batch(super::GroupOp::new(
            batch.clone(),
            identity.clone(),
        ))));
        drop(require_send(c.commit_wal_flush(
            Tx::MIN,
            removed,
            added[0].clone(),
            &crate::commit::LexicalStatsDelta::default(),
            "",
            |_| true,
        )));
        drop(require_send(c.commit_pack_change(pack, None, None)));
        drop(require_send(c.commit_sidecar_rebuild(
            added.to_vec(),
            Some(BTreeMap::new()),
        )));
        drop(require_send(c.commit_settings(DbSettings::default())));
        drop(require_send(c.commit_compaction(
            Tx::MIN,
            removed,
            added.to_vec(),
            &crate::commit::LexicalStatsDelta::default(),
        )));
        drop(require_send(evaluate_overlay(store, head, sha, req)));
        drop(require_send(OverlayBase::load(store, head, sha)));
        drop(require_send(async move {
            let base = OverlayBase::load(store, head, sha).await?;
            evaluate_overlay_on(store, &base, req).await
        }));
        drop(require_send(create_database(store, pack, None, "w")));
        drop(require_send(validate_database_state(
            store, head, pack, snap,
        )));
    }

    fn sync_futures(
        g: &super::GroupCommitter,
        c: &Committer,
        req: &super::SyncRequest,
        identity: &Identity,
    ) {
        drop(require_send(super::execute_sync_wal(g, c, req, identity)));
        drop(require_send(super::execute_sync_bulk(c, req, identity)));
    }

    #[test]
    fn public_futures_are_send() {
        let _ = public_futures;
        let _ = sync_futures;
    }
}
