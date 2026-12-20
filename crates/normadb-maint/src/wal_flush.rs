//! Background write-ahead log flush (spec 07 §3.2, decision D44).
//!
//! A flush replaces the oldest WAL entries (a prefix of the head's `wal`)
//! with one level-0 segment built from their rows, through the committer's
//! [`Committer::commit_wal_flush`]. The policy:
//!
//! 1. **Erasure.** A WAL entry holding content of an erased or purged item
//!    is flushed, with every older entry, so that the content is removed
//!    before the files are collected (`CompactionReason::Erasure`, D28).
//! 2. **Thresholds.** Once the log reaches `flush_max_entries`,
//!    `flush_max_bytes`, `flush_max_passages` or the oldest entry is
//!    `flush_max_age_secs` old, the log is flushed, capped so the output
//!    stays within the segment passage limit.
//!
//! The output segment is built exactly as a compaction output is: erased
//! and purged content is removed, rows are sorted and every sidecar is
//! built from the output's rows plus the live segments below its `tx_max`
//! (the flushed range's last commit), so `verify` rebuilds it byte for
//! byte. The committer materializes the state patches of the output and of
//! every segment a flushed delta patch targets.

use std::collections::BTreeMap;

use normadb_pack::DomainPack;
use normadb_sidecar::TempLocation;
use normadb_store::{is_missing_object, DatabaseStore, Manifest, WalEntry};
use normadb_types::{ErrorCode, LayoutEpoch, NormaError, Result, SegmentId, TimestampUs, Tx};
use normadb_write::build::segment::{
    build_all_sidecars_streamed, build_all_sidecars_with, load_wal_data, sort_segment_data,
    write_segment_to_store_streamed, EmptyContext, SegmentData, SidecarBuildContext,
};
use normadb_write::build::{PackAnalyzers, ReservationRequest};
use normadb_write::commit::{is_flush_removal_conflict, Committer, LexicalStatsDelta};
use serde::{Deserialize, Serialize};

use crate::compaction::{effective_max_segment_passages, CompactionOutcome, CompactionReason};
use crate::content::{strip_removed_content, Removal};
use crate::wal_context::SegmentsContext;

/// What asks for a write-ahead log flush.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum WalFlushTrigger {
    /// The background policy: flush once a `flush_max_*` threshold is met.
    Thresholds {
        /// When the oldest entry was committed, for `flush_max_age_secs`.
        oldest_committed_at: Option<TimestampUs>,
    },
    /// Flush the whole log (capped by the segment passage limit).
    Force,
    /// Flush every entry up to and including this one, which holds erased
    /// or purged content.
    Erasure {
        /// The newest entry to flush.
        through: SegmentId,
    },
}

/// Why a flush was planned.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalFlushReason {
    /// An entry holds content of an erased or purged item.
    Erasure,
    /// The log holds `flush_max_entries` entries.
    Entries,
    /// The log holds `flush_max_bytes` bytes.
    Bytes,
    /// The log holds `flush_max_passages` passages.
    Passages,
    /// The oldest entry is `flush_max_age_secs` old.
    Age,
    /// Requested explicitly.
    Forced,
}

impl WalFlushReason {
    /// The compaction reason the flush is reported under.
    #[must_use]
    pub fn compaction_reason(self) -> CompactionReason {
        match self {
            Self::Erasure => CompactionReason::Erasure,
            Self::Entries | Self::Bytes | Self::Passages | Self::Age | Self::Forced => {
                CompactionReason::Forced
            }
        }
    }

    /// The snake-case name recorded in the flush commit's summary.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Erasure => "erasure",
            Self::Entries => "entries",
            Self::Bytes => "bytes",
            Self::Passages => "passages",
            Self::Age => "age",
            Self::Forced => "forced",
        }
    }
}

/// A planned flush of the oldest WAL entries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalFlushPlan {
    /// Why.
    pub reason: WalFlushReason,
    /// The entries to flush: a prefix of the head's `wal`, oldest first.
    pub entries: Vec<SegmentId>,
    /// The commit of the newest flushed entry: the output's `tx_max`.
    pub base_tx: Tx,
    /// The head the plan was made at.
    pub planned_tx: Tx,
}

fn entry_bytes(w: &WalEntry) -> u64 {
    w.data
        .size
        .saturating_add(w.delta_patch.as_ref().map_or(0, |p| p.size))
}

fn capped(head: &Manifest, cap: u64) -> usize {
    let mut total = 0_u64;
    let mut k = 0;
    for w in &head.wal {
        total = total.saturating_add(u64::from(w.rows.passages));
        if k > 0 && total > cap {
            break;
        }
        k += 1;
    }
    k
}

/// The flush the policy asks for at `head`, or `None` (spec 07 §3.2):
/// erasure first, then the `flush_max_*` thresholds. A threshold or forced
/// flush takes the longest prefix whose passages fit the segment passage
/// limit (at least one entry).
#[must_use]
pub fn select_wal_flush_plan(
    head: &Manifest,
    trigger: WalFlushTrigger,
    now: TimestampUs,
) -> Option<WalFlushPlan> {
    if head.wal.is_empty() {
        return None;
    }
    let cap = effective_max_segment_passages(&head.settings);
    let (reason, k) = match trigger {
        WalFlushTrigger::Erasure { through } => {
            let pos = head.wal.iter().position(|w| w.id == through)?;
            (WalFlushReason::Erasure, pos + 1)
        }
        WalFlushTrigger::Force => (WalFlushReason::Forced, capped(head, cap)),
        WalFlushTrigger::Thresholds {
            oldest_committed_at,
        } => {
            let s = &head.settings.wal;
            let entries = u64::try_from(head.wal.len()).unwrap_or(u64::MAX);
            let bytes = head
                .wal
                .iter()
                .fold(0_u64, |a, w| a.saturating_add(entry_bytes(w)));
            let passages = head
                .wal
                .iter()
                .fold(0_u64, |a, w| a.saturating_add(u64::from(w.rows.passages)));
            let age_us = oldest_committed_at.map(|t| now.0.saturating_sub(t.0));
            let max_age_us =
                i64::try_from(s.flush_max_age_secs.saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            let reason = if entries >= u64::from(s.flush_max_entries) {
                WalFlushReason::Entries
            } else if bytes >= s.flush_max_bytes {
                WalFlushReason::Bytes
            } else if passages >= u64::from(s.flush_max_passages) {
                WalFlushReason::Passages
            } else if age_us.is_some_and(|a| a >= max_age_us) {
                WalFlushReason::Age
            } else {
                return None;
            };
            (reason, capped(head, cap))
        }
    };
    let flushed = head.wal.get(..k)?;
    let base_tx = flushed.last()?.tx;
    Some(WalFlushPlan {
        reason,
        entries: flushed.iter().map(|w| w.id).collect(),
        base_tx,
        planned_tx: head.tx,
    })
}

/// The background policy's flush at the current head, reading the commit
/// time of the oldest entry for `flush_max_age_secs`.
///
/// # Errors
///
/// Store errors reading the head or the oldest entry's manifest.
pub async fn plan_wal_flush(
    store: &DatabaseStore,
    now: TimestampUs,
) -> Result<Option<WalFlushPlan>> {
    let (head, _) = store.read_head(None).await?;
    let Some(first) = head.wal.first() else {
        return Ok(None);
    };
    let oldest_committed_at = match store.read_manifest_arc(first.tx).await {
        Ok((m, _)) => Some(m.committed_at),
        Err(e) if is_missing_object(&e) => None,
        Err(e) => return Err(e),
    };
    Ok(select_wal_flush_plan(
        &head,
        WalFlushTrigger::Thresholds {
            oldest_committed_at,
        },
        now,
    ))
}

/// Plans and runs the background flush, when the policy asks for one.
///
/// # Errors
///
/// As [`plan_wal_flush`] and [`execute_wal_flush`].
pub async fn run_wal_flush(
    committer: &Committer,
    now: TimestampUs,
) -> Result<Option<CompactionOutcome>> {
    let Some(plan) = plan_wal_flush(committer.store(), now).await? else {
        return Ok(None);
    };
    Box::pin(execute_wal_flush(committer, &plan))
        .await
        .map(Some)
}

fn merge_into(into: &mut SegmentData, d: SegmentData) {
    into.nodes.extend(d.nodes);
    into.uri_aliases.extend(d.uri_aliases);
    into.node_state.extend(d.node_state);
    into.versions.extend(d.versions);
    into.text_blocks.extend(d.text_blocks);
    into.version_state.extend(d.version_state);
    into.passages.extend(d.passages);
    for (space, rows) in d.vectors {
        into.vectors.entry(space).or_default().extend(rows);
    }
    into.edges.extend(d.edges);
    into.edge_state.extend(d.edge_state);
    into.mentions.extend(d.mentions);
    into.mention_state.extend(d.mention_state);
    into.reviews.extend(d.reviews);
    into.acl_sets.extend(d.acl_sets);
    into.erasures.extend(d.erasures);
    into.withdrawals.extend(d.withdrawals);
}

fn lexical_stats_of(
    mut data: SegmentData,
    ctx: &SidecarBuildContext,
    pack: &DomainPack,
    analyzers: &PackAnalyzers,
    epoch: LayoutEpoch,
    id: SegmentId,
) -> Result<BTreeMap<String, normadb_store::LexicalFieldStats>> {
    sort_segment_data(&mut data, &ctx.valid_from_map())?;
    Ok(build_all_sidecars_with(&data, ctx, pack, analyzers, epoch, id)?.lexical_stats)
}

/// Deletes the files of a flush output that will never be committed, so
/// content removed during its build does not wait for GC. A failed delete
/// leaves the file to GC.
async fn discard_output(store: &DatabaseStore, files: &[String]) {
    for path in files {
        if let Err(e) = store.client().delete(path).await {
            tracing::warn!(path = %path, error = %e, "could not delete a discarded flush output");
        }
    }
}

/// Builds of one flush before an erasure that keeps landing during the
/// build makes it give up for this round.
const MAX_FLUSH_BUILDS: usize = 4;

/// Runs a planned flush and commits it.
///
/// 1. Reserves the output's segment ID and checks the plan's entries are
///    still the oldest entries of the head's log.
/// 2. Reads their rows, removes erased and purged content, sorts the rows
///    and builds every sidecar against the live segments below the
///    output's `tx_max`.
/// 3. Writes the segment and commits the flush; `lexical_stats` change
///    only by the content removed. The commit re-checks removal at the
///    head it lands on: when an erasure or purge committed during the
///    build made more of the output's content removable, nothing is
///    committed and the flush is built again from that head.
///
/// # Errors
///
/// `conflict` when the plan's entries are no longer the oldest entries of
/// the log, or (rule `flush_removal`) when erasures kept landing during
/// four builds; build, store and commit errors otherwise.
/// Nothing is committed on error.
pub async fn execute_wal_flush(
    committer: &Committer,
    plan: &WalFlushPlan,
) -> Result<CompactionOutcome> {
    if plan.entries.is_empty() {
        return Err(NormaError::invalid_request("WAL flush plan has no entry"));
    }
    let _flush = committer.lock_flush().await;
    let mut builds = 1;
    loop {
        match Box::pin(build_and_commit(committer, plan)).await {
            Err(e) if builds < MAX_FLUSH_BUILDS && is_flush_removal_conflict(&e) => builds += 1,
            done => return done,
        }
    }
}

async fn build_and_commit(committer: &Committer, plan: &WalFlushPlan) -> Result<CompactionOutcome> {
    let store: &DatabaseStore = committer.store();
    let reservation = committer
        .reserve_ids(ReservationRequest {
            segment_id: 1,
            ..ReservationRequest::default()
        })
        .await?;
    let out_id = SegmentId::try_new(reservation.segment_id.start)?;
    let (head, _sha, snap) = committer.head_and_snapshot().await?;
    let k = plan.entries.len();
    if head.wal.len() < k
        || head
            .wal
            .iter()
            .zip(&plan.entries)
            .any(|(w, id)| w.id != *id)
    {
        return Err(NormaError::new(
            ErrorCode::Conflict,
            format!(
                "the planned WAL entries are no longer the oldest entries of the log at tx {}",
                head.tx
            ),
        ));
    }
    let flushed = &head.wal[..k];
    let base = flushed[k - 1].tx;
    let tx_min = flushed[0].tx;
    let pack = store.read_pack(&head.pack).await?;
    let mut data = SegmentData::default();
    for w in flushed {
        merge_into(&mut data, load_wal_data(store, w).await?);
    }
    let removal = Removal::for_rows(&data, &*snap);
    let unstripped = data.clone();
    let removed_content = strip_removed_content(&mut data, &removal);
    let stripped = Removal::for_rows(&data, &*snap);
    let analyzers = PackAnalyzers::compile(&pack)?;
    let mut others = base
        .get()
        .checked_sub(1)
        .and_then(Tx::new)
        .map(|as_of| SegmentsContext::new(&*snap, &head, as_of));
    if let Some(o) = &mut others {
        o.prepare_nodes(store, &data).await?;
    }
    let ctx = match &others {
        Some(o) => SidecarBuildContext::derive(&data, o)?,
        None => SidecarBuildContext::derive(&data, &EmptyContext)?,
    };
    sort_segment_data(&mut data, &ctx.valid_from_map())?;
    let location = TempLocation::system();
    let mut sidecars = build_all_sidecars_streamed(
        &data,
        &ctx,
        &pack,
        &analyzers,
        head.layout_epoch,
        out_id,
        &location,
    )?;
    drop(ctx);
    let added_stats = std::mem::take(&mut sidecars.lexical_stats);
    let stats = if removed_content == crate::RemovedContent::default() {
        LexicalStatsDelta::default()
    } else {
        let removed = {
            let ctx = match &others {
                Some(o) => SidecarBuildContext::derive(&unstripped, o)?,
                None => SidecarBuildContext::derive(&unstripped, &EmptyContext)?,
            };
            lexical_stats_of(
                unstripped,
                &ctx,
                &pack,
                &analyzers,
                head.layout_epoch,
                out_id,
            )?
        };
        LexicalStatsDelta {
            removed,
            added: added_stats,
        }
    };
    drop(others);
    drop(snap);
    let entry = Box::pin(write_segment_to_store_streamed(
        store,
        head.db_id,
        0,
        tx_min,
        base,
        out_id,
        head.layout_epoch,
        &data,
        sidecars,
        &pack,
        &location,
    ))
    .await?;
    let rows = entry.rows;
    let written: Vec<String> = entry.files().map(|f| f.path).collect();
    let ids: Vec<SegmentId> = flushed.iter().map(|w| w.id).collect();
    let (m, sha) = match committer
        .commit_wal_flush(base, &ids, entry, &stats, plan.reason.as_str(), |now| {
            Removal::for_rows(&data, now) == stripped
        })
        .await
    {
        Err(e) if is_flush_removal_conflict(&e) => {
            discard_output(store, &written).await;
            return Err(e);
        }
        committed => committed?,
    };
    tracing::info!(
        tx = %m.tx,
        base = %base,
        flushed = ids.len(),
        reason = plan.reason.as_str(),
        "write-ahead log flush committed"
    );
    Ok(CompactionOutcome {
        tx: m.tx,
        manifest_sha256: sha,
        base_tx: base,
        removed: ids,
        added: Some(out_id),
        output_tx_max: Some(base),
        rows,
        removed_content,
        pruned_state_rows: 0,
        extra_outputs: Vec::new(),
    })
}
