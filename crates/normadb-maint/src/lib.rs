//! Maintenance: compaction, leases, pins and garbage collection.
//!
//! Background work that keeps a database compact and reclaims files no
//! manifest or pin still references (spec 07). Maintenance never changes a
//! fact: every operation here is logically neutral, except physical erasure,
//! which makes an already-effective erasure physical.
//!
//! Modules:
//!
//! * [`compaction`]: the compaction policy (spec 07 §2.1) and procedure
//!   (§2.2, §2.3);
//! * [`pack_migration`]: atomic layout-epoch pack changes (spec 05 §11) and
//!   stale derived sidecar rebuilds;
//! * [`leases`]: reader leases (spec 07 §3.1);
//! * [`pins`]: commit pins (spec 07 §3.2);
//! * [`gc`]: liveness, two-phase garbage collection and physical erasure
//!   (spec 07 §4, §5);
//! * [`verify`](mod@verify): the five checks of `normad verify` (spec 07 §7);
//! * [`repair`]: the operator repair of state patches that `verify` reports;
//! * [`wal_flush`]: the background write-ahead log flush (spec 07 §3.2).
//!
//! Layering: this crate may depend only on the `normadb-*` crates listed in
//! its `Cargo.toml`; see `ARCHITECTURE.md` for the repository layout.

pub mod compaction;
pub mod gc;
pub mod leases;
pub mod pack_migration;
pub mod pins;
pub mod repair;
pub mod scrub;
pub mod verify;
pub mod wal_flush;

mod content;
mod fanout;
mod gc_delete;
mod kway;
mod wal_context;

pub use content::RemovedContent;

pub use compaction::{
    compact_all, compact_segments, effective_max_segment_passages, execute_compaction,
    select_compaction_plan, CompactionOutcome, CompactionPlan, CompactionReason,
};
pub use gc::{
    abort_stale_multipart_uploads, check_exact_replay, compute_liveness, gc_plan, gc_run, gc_sweep,
    remove_stale_staged_files, run_erasure_pipeline, ErasureGcReport, GcPlanReport, GcSweepReport,
    Liveness, MultipartGcReport, StagedGcReport, STAGED_MIN_AGE_SECS,
};
pub use leases::{
    list_active_leases, store_now, LeaseGuard, LeaseManager, CLOCK_LEASE, STALE_LEASE_RULE,
};
pub use pack_migration::{apply_pack_change, rebuild_stale_sidecars, stale_sidecar_segments};
pub use pins::{create_pin, delete_pin, get_pin, list_active_pins, list_pins};
pub use repair::{repair_patches, PatchRepair};
pub use scrub::{names_erased_node, scrub_erasure_traces, ScrubReport};
pub use verify::{verify, CheckResult, VerifyCheck, VerifyIssue, VerifyReport};
pub use wal_flush::{
    execute_wal_flush, plan_wal_flush, run_wal_flush, select_wal_flush_plan, WalFlushPlan,
    WalFlushReason, WalFlushTrigger,
};

/// The version of this crate, as set in the workspace manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<LeaseManager>();
    assert_send_sync::<LeaseGuard>();
    assert_send_sync::<Liveness>();
    assert_send_sync::<GcPlanReport>();
    assert_send_sync::<GcSweepReport>();
    assert_send_sync::<MultipartGcReport>();
    assert_send_sync::<ErasureGcReport>();
    assert_send_sync::<CompactionPlan>();
    assert_send_sync::<CompactionOutcome>();
    assert_send_sync::<CompactionReason>();
    assert_send_sync::<RemovedContent>();
    assert_send_sync::<ScrubReport>();
    assert_send_sync::<VerifyReport>();
    assert_send_sync::<CheckResult>();
    assert_send_sync::<VerifyIssue>();
    assert_send_sync::<VerifyCheck>();
    assert_send_sync::<WalFlushPlan>();
    assert_send_sync::<WalFlushReason>();
    assert_send_sync::<WalFlushTrigger>();
};

#[cfg(test)]
mod send_tests {
    //! The futures of the async API must be `Send`, so callers can
    //! `tokio::spawn` them (`api-types-send`, `async-no-lock-await`: a
    //! `parking_lot` guard held across an `.await` would make them `!Send`).
    //! The futures are only constructed, never polled, so the check is
    //! purely a type-level one.

    use std::sync::Arc;

    use normadb_pack::DomainPack;
    use normadb_store::{DatabaseStore, Manifest};
    use normadb_types::{SegmentId, TimestampUs, Tx};
    use normadb_write::commit::Committer;

    use super::*;

    fn assert_send<T: Send>(_: T) {}

    fn futures_are_send(
        committer: &Committer,
        store: &Arc<DatabaseStore>,
        plan: &CompactionPlan,
        pack: &DomainPack,
        manifest: &Manifest,
        lease: &LeaseManager,
    ) {
        let now = TimestampUs(0);
        let tx = Tx::MIN;
        assert_send(execute_compaction(committer, plan));
        assert_send(run_erasure_pipeline(committer, false));
        let flush = WalFlushPlan {
            reason: WalFlushReason::Forced,
            entries: vec![SegmentId::MIN],
            base_tx: tx,
            planned_tx: tx,
        };
        assert_send(execute_wal_flush(committer, &flush));
        assert_send(run_wal_flush(committer, now));
        assert_send(plan_wal_flush(store, now));
        assert_send(apply_pack_change(committer, pack));
        assert_send(rebuild_stale_sidecars(committer));
        assert_send(stale_sidecar_segments(store, manifest));
        assert_send(compute_liveness(store, now));
        assert_send(gc_plan(store, now));
        assert_send(gc_sweep(store, now, false));
        assert_send(gc_run(store));
        assert_send(store_now(store));
        assert_send(abort_stale_multipart_uploads(store, now, 0));
        assert_send(check_exact_replay(store, tx));
        assert_send(list_active_leases(store, now));
        assert_send(create_pin(store, "p", tx, "me", "why", None));
        assert_send(get_pin(store, "p"));
        assert_send(delete_pin(store, "p"));
        assert_send(list_pins(store));
        assert_send(list_active_pins(store, now));
        let snap = normadb_write::build::DatabaseSnapshot::empty(None);
        assert_send(scrub_erasure_traces(store, manifest, &snap));
        assert_send(verify::check_invariants(store, manifest));
        assert_send(lease.renew());
        assert_send(lease.release());
        let _ = compact_segments(manifest, &[SegmentId::MIN]);
    }

    #[test]
    fn async_api_futures_are_send() {
        let f: fn(
            &Committer,
            &Arc<DatabaseStore>,
            &CompactionPlan,
            &DomainPack,
            &Manifest,
            &LeaseManager,
        ) = futures_are_send;
        let _ = f;
    }
}
