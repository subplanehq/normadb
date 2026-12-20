//! Phase 2 of collection: the sweep, its due rule, the abort of stale
//! multipart uploads and the removal of stale staged files, and
//! [`gc_run`], the pass a GC node runs by the store's clock.

use std::collections::BTreeSet;

use normadb_store::{layout, DatabaseStore, GcPlan};
use normadb_types::{Result, TimestampUs, Tx};
use serde::{Deserialize, Serialize};

use super::{compute_liveness, gc_plan, is_protected_prefix, is_under, secs_us};
use crate::gc_delete::SweepDeletes;
use crate::leases::store_now;

/// The result of [`abort_stale_multipart_uploads`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartGcReport {
    /// Keys of the segment files whose stale uploads were aborted.
    pub aborted: Vec<String>,
    /// Uploads younger than `grace_secs`, left alone.
    pub pending: u64,
    /// Stale uploads whose abort failed; a later sweep retries them.
    pub failed: u64,
}

/// Aborts every journaled multipart upload whose record is at least
/// `grace_secs` old at `now_us` (store time) and deletes its record
/// (spec 02 §2.1). A failed abort is logged and counted, not returned: the
/// record stays and a later run retries it.
///
/// # Errors
///
/// Store errors from listing or reading the journal, and `corrupt` for an
/// unreadable record.
pub async fn abort_stale_multipart_uploads(
    store: &DatabaseStore,
    now_us: TimestampUs,
    grace_secs: u64,
) -> Result<MultipartGcReport> {
    let grace = secs_us(grace_secs);
    let mut report = MultipartGcReport::default();
    for upload in store.client().list_multipart_uploads().await? {
        if now_us.0.saturating_sub(upload.last_modified.0) < grace {
            report.pending += 1;
            continue;
        }
        match store.client().abort_multipart_upload(&upload).await {
            Ok(()) => report.aborted.push(upload.record.path),
            Err(e) => {
                tracing::warn!(
                    path = %upload.record.path,
                    error = %e,
                    "cannot abort a stale multipart upload"
                );
                report.failed += 1;
            }
        }
    }
    Ok(report)
}

/// The youngest a staged local file may be when GC removes it, whatever
/// `grace_secs` says. Far beyond the write bound, so no write that may
/// still publish its staged file has one this old, even across a clock
/// step.
pub const STAGED_MIN_AGE_SECS: u64 = 3_600;

/// The result of [`remove_stale_staged_files`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedGcReport {
    /// Keys (`<key>#<n>`) of the staged files removed.
    pub removed: Vec<String>,
    /// Staged files younger than the age limit, left alone.
    pub pending: u64,
}

/// Removes every staged file of a local directory store (`<key>#<n>`,
/// left behind by a write a crash cut short) last modified at least
/// `grace_secs`, and never less than [`STAGED_MIN_AGE_SECS`], before
/// `now_us` (store time). A write still in progress keeps changing its
/// staged file or publishes it within the write bound, so only abandoned
/// files are this old. Other backends have no staged files.
///
/// # Errors
///
/// Store errors from listing or deleting staged files.
pub async fn remove_stale_staged_files(
    store: &DatabaseStore,
    now_us: TimestampUs,
    grace_secs: u64,
) -> Result<StagedGcReport> {
    let min_age = secs_us(grace_secs.max(STAGED_MIN_AGE_SECS));
    let mut report = StagedGcReport::default();
    for staged in store.client().list_staged().await? {
        if now_us.0.saturating_sub(staged.last_modified.0) < min_age {
            report.pending += 1;
            continue;
        }
        store.client().delete_staged(&staged.path).await?;
        report.removed.push(staged.path);
    }
    Ok(report)
}

/// The result of [`gc_sweep`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcSweepReport {
    /// Files (and lease / pin records) deleted by this call.
    pub deleted: Vec<String>,
    /// Planned files kept because they became live again.
    pub kept_live: Vec<String>,
    /// Planned files already gone (a resumed sweep).
    pub already_missing: u64,
    /// Planned files whose plan is still inside the grace window.
    pub pending: u64,
    /// Plans finished and deleted.
    pub plans_completed: Vec<Tx>,
    /// Plans still inside the grace window.
    pub plans_pending: Vec<Tx>,
    /// Stale multipart uploads aborted, by segment-file key.
    #[serde(default)]
    pub aborted_uploads: Vec<String>,
    /// Multipart uploads still inside the grace window.
    #[serde(default)]
    pub pending_uploads: u64,
    /// Stale staged files of a local directory removed, by key.
    #[serde(default)]
    pub removed_staged: Vec<String>,
    /// Staged files of a local directory still too young to remove.
    #[serde(default)]
    pub pending_staged: u64,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum SweepMode {
    /// Only due plans (and `immediate` erasures).
    Normal,
    /// Every plan, whatever its age.
    ForceAll,
    /// Normal, plus every erasure-forced file at once.
    ForceErasure,
}

pub(super) async fn sweep(
    store: &DatabaseStore,
    now_us: TimestampUs,
    mode: SweepMode,
) -> Result<GcSweepReport> {
    let lv = compute_liveness(store, now_us).await?;
    let grace_start = TimestampUs(now_us.0.saturating_sub(secs_us(lv.grace_secs)));
    let settled_by = (mode != SweepMode::ForceAll).then_some(grace_start);
    let draft_cutoff = TimestampUs(now_us.0.saturating_sub(secs_us(lv.draft_ttl_secs)));
    let mut report = GcSweepReport::default();
    let mut handled: BTreeSet<String> = BTreeSet::new();
    let mut deletes = SweepDeletes::default();
    for (tx, _) in store.list_gc_plans().await? {
        let Some(plan) = store.read_gc_plan(tx).await? else {
            continue;
        };
        let due = mode == SweepMode::ForceAll || plan_due(store, &plan, now_us).await?;
        for f in &plan.files {
            if !handled.insert(f.clone()) {
                continue;
            }
            if let Some(reader) = layout::json_stem(layout::LEASES, f) {
                if !due {
                    report.pending += 1;
                    continue;
                }
                match store.read_lease(reader).await? {
                    None => report.already_missing += 1,
                    Some(l) if l.is_expired(now_us) => {
                        store.delete_lease(reader).await?;
                        report.deleted.push(f.clone());
                    }
                    Some(_) => report.kept_live.push(f.clone()),
                }
                continue;
            }
            if let Some(pin_id) = layout::json_stem(layout::PINS, f) {
                if !due {
                    report.pending += 1;
                    continue;
                }
                match store.read_pin(pin_id).await? {
                    None => report.already_missing += 1,
                    Some(p) if p.is_expired(now_us) => {
                        store.delete_pin(pin_id).await?;
                        report.deleted.push(f.clone());
                    }
                    Some(_) => report.kept_live.push(f.clone()),
                }
                continue;
            }
            if is_protected_prefix(f) {
                continue;
            }
            if is_under(f, layout::STAGING) {
                if due {
                    deletes.delete(store, f, None, &mut report).await?;
                } else {
                    report.pending += 1;
                }
                continue;
            }
            if layout::parse_draft_path(f).is_some() {
                if due {
                    deletes
                        .delete(store, f, Some(draft_cutoff), &mut report)
                        .await?;
                } else {
                    report.pending += 1;
                }
                continue;
            }
            if lv.is_live(f) {
                report.kept_live.push(f.clone());
                continue;
            }
            let forced_now = lv.erasure_forced.contains(f)
                && (lv.immediate.contains(f) || mode == SweepMode::ForceErasure);
            if forced_now {
                deletes.delete(store, f, None, &mut report).await?;
            } else if due {
                deletes.delete(store, f, settled_by, &mut report).await?;
            } else {
                report.pending += 1;
            }
        }
        if due {
            deletes.complete_plan(tx);
        } else {
            report.plans_pending.push(tx);
        }
    }
    for f in &lv.erasure_forced {
        if handled.contains(f) {
            continue;
        }
        if lv.immediate.contains(f) || mode == SweepMode::ForceErasure {
            deletes.delete(store, f, None, &mut report).await?;
        }
    }
    deletes.finish(store, &mut report).await?;
    if lv.head_tx.is_some() {
        let uploads = abort_stale_multipart_uploads(store, now_us, lv.grace_secs).await?;
        report.aborted_uploads = uploads.aborted;
        report.pending_uploads = uploads.pending;
        let staged = remove_stale_staged_files(store, now_us, lv.grace_secs).await?;
        report.removed_staged = staged.removed;
        report.pending_staged = staged.pending;
    }
    tracing::info!(
        deleted = report.deleted.len(),
        kept = report.kept_live.len(),
        pending = report.pending,
        "gc sweep"
    );
    Ok(report)
}

/// Phase 2 (spec 07 §4.2): for each due plan (older than the `grace_secs`
/// of its own head; every plan with `force_grace_override`), recomputes
/// liveness against the current manifests, leases and pins and deletes
/// every planned file that is still not live, then deletes the plan. Files of erasures marked `immediate`
/// are deleted without waiting. Without `force_grace_override`, a planned
/// data file the store modified less than `grace_secs` before `now_us` is
/// kept for a later sweep. Multipart uploads journaled more than
/// `grace_secs` ago are aborted ([`abort_stale_multipart_uploads`]), and
/// stale staged files of a local directory are removed
/// ([`remove_stale_staged_files`]).
/// Idempotent and crash-safe.
///
/// `now_us` is store time and must not run ahead of the store's clock
/// ([`store_now`]): a later time would expire live leases and shorten
/// retention and grace. A pin created while a forced sweep runs is not
/// protected against it.
///
/// # Errors
///
/// Any store error from the liveness computation, reading plans, leases or
/// pins, or deleting a file. Files deleted before the error stay deleted; a
/// re-run finishes the sweep.
pub async fn gc_sweep(
    store: &DatabaseStore,
    now_us: TimestampUs,
    force_grace_override: bool,
) -> Result<GcSweepReport> {
    let mode = if force_grace_override {
        SweepMode::ForceAll
    } else {
        SweepMode::Normal
    };
    sweep(store, now_us, mode).await
}

/// Whether `plan` is due at store time `now_us`: the `grace_secs` of the
/// plan's own head have passed since it was planned. The plan's head never
/// changes, so every sweep and every pin creation judge a plan alike,
/// whatever settings later commits carry.
///
/// # Errors
///
/// Any store error reading the manifest of the plan's head.
pub(crate) async fn plan_due(
    store: &DatabaseStore,
    plan: &GcPlan,
    now_us: TimestampUs,
) -> Result<bool> {
    let (head, _) = store.read_manifest_arc(plan.tx).await?;
    Ok(now_us.0.saturating_sub(plan.planned_at.0) >= secs_us(head.settings.grace_secs))
}

/// One collection pass by the store's clock, as a GC node runs it: reads
/// the store's time ([`store_now`]), writes the plan for the head
/// ([`gc_plan`]) and sweeps every due plan ([`gc_sweep`], not forced). The
/// node's own clock plays no part, so a node whose clock runs ahead of the
/// store neither expires live leases nor shortens retention or grace.
///
/// # Errors
///
/// `not_found` when the manifest log is empty, and any error of
/// [`store_now`], [`gc_plan`] or [`gc_sweep`].
pub async fn gc_run(store: &DatabaseStore) -> Result<GcSweepReport> {
    let now = store_now(store).await?;
    gc_plan(store, now).await?;
    sweep(store, now, SweepMode::Normal).await
}
