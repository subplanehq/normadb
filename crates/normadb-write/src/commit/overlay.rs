//! Steps 3–5 of the commit pipeline (spec 03 §7) in memory, and overlay
//! evaluation (spec 03 §13).
//!
//! [`evaluate`] validates a commit's main segment against the head, runs
//! commit triggers and mention re-indexing, builds the segments the
//! committer adds (a rebuilt main segment, a trigger segment) and computes
//! the cumulative state patches, all in memory. It only reads from the
//! store. The committer then writes what it built and creates the manifest;
//! a query node calls [`evaluate_overlay`] instead and serves the batch as
//! if it had been committed, without writing anything.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::build::{
    build_all_sidecars, load_segment_data, sort_segment_data, BuiltSidecars, CommitRequest,
    CompactSnapshot, IdReservation, LoadScope, MapFamily, SegmentData, SidecarBuildContext,
    Snapshot,
};
use normadb_pack::DomainPack;
use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, LexicalFieldStats, Manifest, SegmentEntry};
use normadb_types::{NormaError, Result, SegmentId, Sha256, Tx, VersionId};

use crate::commit::advance::{live_ids, step_commit};
use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::committer::{add_stats, MainSegment, FOLD_DELTA_CAP, MAX_SNAPSHOT_CATCH_UP};
use crate::commit::conflict::check_conflicts;
use crate::commit::context::{load_older_texts, policy_of, Adjacency, AdjacencySpec, IdCursor};
use crate::commit::locate::name_new_targets;
use crate::commit::patches::{affected_segments, compute_patches};
use crate::commit::triggers::{run_triggers, TriggerOutput};
use crate::commit::validate::{validate, ValidationInput, ValidationMode};

/// What a commit's evaluation needs besides the store.
pub(crate) struct EvalRequest<'a, M: MapFamily> {
    pub(crate) pack: &'a DomainPack,
    pub(crate) head: &'a Manifest,
    /// The state at `head`.
    pub(crate) pre: &'a Snapshot<M>,
    /// The adjacency of `pre`.
    pub(crate) pre_adj: &'a Adjacency,
    /// The attribute index of `pre` for the keys of `pack`.
    pub(crate) pre_attrs: &'a AttrIndex,
    pub(crate) main: MainSegment,
    pub(crate) mode: ValidationMode,
    pub(crate) reservation: Option<&'a IdReservation>,
    pub(crate) batch_id: &'a str,
    pub(crate) run_triggers: bool,
}

/// A segment built in memory: its ID, sorted rows and sidecars.
pub(crate) struct NewSegment {
    pub(crate) id: SegmentId,
    pub(crate) data: SegmentData,
    pub(crate) sidecars: BuiltSidecars,
}

/// The in-memory result of steps 3–5.
pub(crate) struct Evaluation<M: MapFamily> {
    /// The committing transaction (`head.tx + 1`).
    pub(crate) tx: Tx,
    /// IDs the commit drew above the head's marks.
    pub(crate) ids: IdCursor,
    /// The builder's segment, when it is committed unchanged (already
    /// written by the builder).
    pub(crate) main_entry: Option<SegmentEntry>,
    /// The main segment's ID and sorted rows (every table).
    pub(crate) main_id: SegmentId,
    pub(crate) main_data: SegmentData,
    /// The main segment's sidecars when the committer built it (rows of its
    /// own, or the builder's rows plus re-index rows): it must be written.
    pub(crate) main_sidecars: Option<BuiltSidecars>,
    /// The trigger segment, if any trigger fired.
    pub(crate) trigger: Option<NewSegment>,
    /// Trigger and re-index rows, with their causes.
    pub(crate) trig: TriggerOutput,
    /// The state at `tx`: `pre` (shared) plus the commit's rows, held in
    /// the deltas of its maps (see [`Snapshot::fold`]).
    pub(crate) post: Snapshot<M>,
    /// The adjacency of `post`, likewise a delta over `pre`'s.
    pub(crate) adj: Adjacency,
    /// The attribute index of `post`, likewise a delta over `pre`'s.
    pub(crate) attrs: AttrIndex,
    /// Patch bytes per affected older segment (`None`: patch becomes
    /// `null`).
    pub(crate) patches: BTreeMap<SegmentId, Option<Vec<u8>>>,
    /// What the commit adds to `lexical_stats`.
    pub(crate) lexical: BTreeMap<String, LexicalFieldStats>,
}

/// Sorts `data` and builds its sidecars against `pre` (the state at
/// `tx - 1`), without writing anything.
pub(crate) fn build_segment_in_memory<M: MapFamily>(
    pack: &DomainPack,
    head: &Manifest,
    id: SegmentId,
    mut data: SegmentData,
    pre: &Snapshot<M>,
) -> Result<NewSegment> {
    let ctx = SidecarBuildContext::derive(&data, pre)?;
    sort_segment_data(&mut data, &ctx.valid_from_map())?;
    let sidecars = build_all_sidecars(&data, &ctx, pack, head.layout_epoch, id)?;
    Ok(NewSegment { id, data, sidecars })
}

/// `pre` advanced to `tx` with the in-memory segments `extra` applied,
/// under the supersession policy of `pack`. The clone of `pre` is shallow
/// (its maps are shared), so this costs O(`extra`) when `pre` already runs
/// the pack's policy: the rows land in private deltas over `pre`'s maps.
fn advanced<M: MapFamily>(
    pack: &DomainPack,
    pre: &Snapshot<M>,
    tx: Tx,
    extra: &[(SegmentId, &SegmentData)],
) -> Result<Snapshot<M>> {
    let mut s = pre.clone();
    s.set_supersession_policy(policy_of(pack));
    s.advance_as_of(tx)?;
    for (id, d) in extra {
        s.apply_segment_data(*id, d);
    }
    Ok(s)
}

/// Steps 3–5 of spec 03 §7 in memory; see the module documentation. Reads
/// the main segment (when built by a builder), the texts of older versions
/// its spans point into and the `rows` sidecars of affected segments.
pub(crate) async fn evaluate<M: MapFamily>(
    store: &DatabaseStore,
    r: EvalRequest<'_, M>,
) -> Result<Evaluation<M>> {
    let (pack, head, pre) = (r.pack, r.head, r.pre);
    let tx = head
        .tx
        .checked_next()
        .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
    let mut ids = IdCursor::new(head.next);

    let (main_id, main_data, built_entry, mut lexical) = match r.main {
        MainSegment::Built { entry, lexical } => {
            let data = load_segment_data(store, &entry, LoadScope::All).await?;
            (entry.id, data, Some(entry), lexical)
        }
        MainSegment::Fresh { data } => (ids.segment()?, data, None, BTreeMap::new()),
    };
    if head.segment(main_id).is_some() {
        return Err(NormaError::invalid_request(format!(
            "segment {main_id} is already live"
        )));
    }

    let post0 = in_place(|| advanced(pack, pre, tx, &[(main_id, &main_data)]))?;
    let own: BTreeSet<VersionId> = main_data.versions.iter().map(|v| v.version_id).collect();
    let mut span_versions: BTreeSet<VersionId> = BTreeSet::new();
    for v in &main_data.versions {
        span_versions.extend(v.evidence.iter().map(|s| s.version_id));
    }
    for e in &main_data.edges {
        span_versions.extend(
            e.evidence
                .iter()
                .chain(e.target_span.iter())
                .map(|s| s.version_id),
        );
    }
    span_versions.extend(main_data.mentions.iter().map(|m| m.span.version_id));
    span_versions.retain(|v| !own.contains(v));
    let older = load_older_texts(store, pre, &head.segments, &head.wal, &span_versions).await?;
    let existing = crate::commit::context::load_existing_passages(
        store,
        &head.segments,
        &head.wal,
        None,
        &main_data,
    )
    .await?;
    let (adj0, attrs0, trig) = in_place(|| {
        let adj0 = r.pre_adj.advanced(pre, &post0, &[&main_data]);
        let attrs0 = r.pre_attrs.advanced(pre, &post0, &[&main_data]);
        validate(&ValidationInput {
            pack,
            pre,
            post: &post0,
            adj: &adj0,
            pre_attrs: r.pre_attrs,
            attrs: &attrs0,
            data: &main_data,
            tx,
            head_next: &head.next,
            reservation: r.reservation,
            segment_id: main_id,
            older_texts: &older,
            existing: &existing,
            mode: r.mode,
        })?;

        let trig = if r.run_triggers {
            run_triggers(pack, pre, &post0, &adj0, &main_data, tx, r.batch_id)?
        } else {
            TriggerOutput::default()
        };
        Ok::<_, NormaError>((adj0, attrs0, trig))
    })?;

    let rebuild = built_entry.is_none() || !trig.reindexed.is_empty();
    let mut main_data = main_data;
    main_data
        .edge_state
        .extend(trig.reindexed.iter().map(|(row, _)| row.clone()));
    let (main_entry, main_id, main_data, main_sidecars) = if rebuild {
        let id = if built_entry.is_some() {
            ids.segment()?
        } else {
            main_id
        };
        let built = in_place(|| build_segment_in_memory(pack, head, id, main_data, pre))?;
        lexical.clone_from(&built.sidecars.lexical_stats);
        (None, built.id, built.data, Some(built.sidecars))
    } else {
        (built_entry, main_id, main_data, None)
    };

    let mut trigger = None;
    if !trig.version_states.is_empty() || !trig.edge_states.is_empty() {
        let d = SegmentData {
            version_state: trig
                .version_states
                .iter()
                .map(|(row, _)| row.clone())
                .collect(),
            edge_state: trig
                .edge_states
                .iter()
                .map(|(row, _)| row.clone())
                .collect(),
            ..Default::default()
        };
        let id = ids.segment()?;
        let built = in_place(|| build_segment_in_memory(pack, head, id, d, pre))?;
        add_stats(&mut lexical, &built.sidecars.lexical_stats);
        trigger = Some(built);
    }

    let (post, adj, attrs) = if main_sidecars.is_none() && trigger.is_none() {
        (post0, adj0, attrs0)
    } else {
        drop((post0, adj0, attrs0));
        let mut extra: Vec<(SegmentId, &SegmentData)> = vec![(main_id, &main_data)];
        if let Some(t) = &trigger {
            extra.push((t.id, &t.data));
        }
        in_place(|| {
            let post = advanced(pack, pre, tx, &extra)?;
            let rows: Vec<&SegmentData> = extra.iter().map(|(_, d)| *d).collect();
            let adj = r.pre_adj.advanced(pre, &post, &rows);
            let attrs = r.pre_attrs.advanced(pre, &post, &rows);
            Ok::<_, NormaError>((post, adj, attrs))
        })?
    };
    let mut new_ids = BTreeSet::from([main_id]);
    let mut new_data: Vec<&SegmentData> = vec![&main_data];
    if let Some(t) = &trigger {
        new_ids.insert(t.id);
        new_data.push(&t.data);
    }
    let affected = in_place(|| affected_segments(pack, &post, &new_data, &new_ids));
    if let Some(w) = head.wal.iter().find(|w| affected.contains(&w.id)) {
        return Err(crate::commit::wal_commit::wal_flush_required(format!(
            "the commit changes items of write-ahead log entry {}; it goes through the log",
            w.id
        )));
    }
    let patches = compute_patches(
        store,
        pack,
        head.layout_epoch,
        &post,
        &head.segments,
        &affected,
        tx,
    )
    .await?;

    Ok(Evaluation {
        tx,
        ids,
        main_entry,
        main_id,
        main_data,
        main_sidecars,
        trigger,
        trig,
        post,
        adj,
        attrs,
        patches,
        lexical,
    })
}

/// The head state overlays are evaluated on: the head's manifest, pack,
/// [`CompactSnapshot`] (the chunked, memory-lean head state), adjacency
/// and attribute indexes. Loading it costs O(database) once per head;
/// every overlay evaluated on it then costs O(batch): the overlay's
/// post-state is a private delta over the shared base (spec 03 §13), and
/// the base is never changed.
#[derive(Clone)]
pub struct OverlayBase {
    head: Manifest,
    sha: Sha256,
    pack: DomainPack,
    snap: Arc<CompactSnapshot>,
    adj: Arc<Adjacency>,
    attrs: Arc<AttrIndex>,
}

impl std::fmt::Debug for OverlayBase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlayBase")
            .field("tx", &self.head.tx)
            .field("sha", &self.sha)
            .finish_non_exhaustive()
    }
}

impl OverlayBase {
    /// Loads the state at `head_manifest`, whose stored hash must be
    /// `head_sha256`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `head_sha256` is not the stored hash of
    /// `head_manifest`, and store errors reading the manifest, pack or
    /// segments.
    pub async fn load(
        store: &DatabaseStore,
        head_manifest: &Manifest,
        head_sha256: Sha256,
    ) -> Result<Self> {
        let head = head_manifest;
        let (_, stored) = store.read_manifest_arc(head.tx).await?;
        if stored != head_sha256 {
            return Err(NormaError::invalid_request(format!(
                "manifest {} has hash {stored}, not {head_sha256}",
                head.tx
            )));
        }
        let pack = store.read_pack(&head.pack).await?;
        let snap = CompactSnapshot::load_with_policy(store, head, policy_of(&pack)).await?;
        let adj = Adjacency::build(&snap, AdjacencySpec::from_pack(&pack));
        let attrs = AttrIndex::build(AttrIndexSpec::from_pack(&pack), &snap);
        Ok(Self {
            head: head.clone(),
            sha: head_sha256,
            pack,
            snap: Arc::new(snap),
            adj: Arc::new(adj),
            attrs: Arc::new(attrs),
        })
    }

    /// The base at `head_manifest` (stored hash `head_sha256`), advanced
    /// from `self` across the commits in between with the rows they added:
    /// O(those rows) instead of O(database), and equal to
    /// [`OverlayBase::load`] of that head. `None` when advancing is not
    /// exact or not worth it: the head is not ahead of `self`, more than
    /// [`MAX_SNAPSHOT_CATCH_UP`] commits ahead, on another pack, or not
    /// reached by a hash chain of one writer epoch whose segments are only
    /// added or compacted. The caller then loads it instead.
    ///
    /// # Errors
    ///
    /// Store errors reading the manifests, segments or log entries.
    pub async fn advanced(
        &self,
        store: &DatabaseStore,
        head_manifest: &Manifest,
        head_sha256: Sha256,
    ) -> Result<Option<Self>> {
        let (from, to) = (self.head.tx.get(), head_manifest.tx.get());
        if to <= from || to - from > MAX_SNAPSHOT_CATCH_UP || head_manifest.pack != self.head.pack {
            return Ok(None);
        }
        let mut snap = CompactSnapshot::clone(&self.snap);
        let mut adj = Adjacency::clone(&self.adj);
        let mut attrs = AttrIndex::clone(&self.attrs);
        let mut live = live_ids(&self.head);
        let mut prev_sha = self.sha;
        for t in from + 1..=to {
            let pre = snap.clone();
            let tx = Tx::try_new(t)?;
            let Some(step) = step_commit(
                store,
                &mut snap,
                tx,
                prev_sha,
                &live,
                self.head.writer.epoch,
            )
            .await?
            else {
                return Ok(None);
            };
            let added: Vec<&SegmentData> = step.added.iter().map(|(_, d)| d).collect();
            adj.apply(&pre, &snap, &added);
            let touched: Vec<&SegmentData> = step
                .compacted
                .iter()
                .chain(&step.added)
                .map(|(_, d)| d)
                .collect();
            attrs.apply(&pre, &snap, &touched);
            live = step.live;
            prev_sha = step.sha;
        }
        if prev_sha != head_sha256 {
            return Ok(None);
        }
        snap.fold_if_unshared(FOLD_DELTA_CAP);
        adj.fold();
        attrs.fold_if_unshared(FOLD_DELTA_CAP);
        Ok(Some(Self {
            head: head_manifest.clone(),
            sha: head_sha256,
            pack: self.pack.clone(),
            snap: Arc::new(snap),
            adj: Arc::new(adj),
            attrs: Arc::new(attrs),
        }))
    }

    /// The adjacency and attribute index of the base.
    #[cfg(test)]
    pub(crate) fn indexes(&self) -> (&Adjacency, &AttrIndex) {
        (&self.adj, &self.attrs)
    }

    /// The head commit.
    #[must_use]
    pub fn tx(&self) -> Tx {
        self.head.tx
    }

    /// The stored hash of the head manifest.
    #[must_use]
    pub fn manifest_sha256(&self) -> Sha256 {
        self.sha
    }

    /// The state at the head, as overlays read it before their batch.
    #[must_use]
    pub fn snapshot(&self) -> &CompactSnapshot {
        &self.snap
    }
}

/// A built, uncommitted batch evaluated in memory as if it were committed
/// on its pinned head (spec 03 §13). Nothing here is written to the store.
///
/// It holds what the commit would add to the head (segments built in
/// memory, state patches over the head's segments, statistics), which a
/// query node serves through its index over the head's sidecars; it does
/// not hold a post-commit snapshot.
#[derive(Clone, Debug)]
pub struct EvaluatedOverlay {
    /// The commit the overlay would become (`head.tx + 1`).
    pub tx: Tx,
    /// The builder's segment, as written by the builder. When mention
    /// re-indexing added edge rows, the committer would commit
    /// [`rebuilt_main`](Self::rebuilt_main) in its place.
    pub main_segment: SegmentEntry,
    /// The main segment rebuilt in memory with the re-index rows (ID,
    /// sorted rows, sidecars), if any edge had to be re-indexed.
    pub rebuilt_main: Option<(SegmentId, SegmentData, BuiltSidecars)>,
    /// The trigger segment built in memory (ID, sorted rows, sidecars), if
    /// any commit trigger fired.
    pub trigger_segment_data: Option<(SegmentId, SegmentData, BuiltSidecars)>,
    /// Cumulative `.nrmx` state patch bytes, as of `tx`, for every affected
    /// older live segment.
    pub patches: BTreeMap<SegmentId, Vec<u8>>,
    /// Affected older segments left with no override (their patch would
    /// become `null`).
    pub cleared_patches: BTreeSet<SegmentId>,
    /// `lexical_stats` of the head with the overlay's segments added.
    pub lexical_stats: BTreeMap<String, LexicalFieldStats>,
    /// State rows produced by triggers.
    pub triggered: u64,
}

/// Evaluates a built batch as an overlay on `head_manifest` (spec 03 §13):
/// runs the conflict check, every kernel and pack invariant with review
/// rules, commit triggers, mention re-indexing and state patch
/// materialisation in memory, exactly as the committer would for commit
/// `head.tx + 1`, and returns what that commit would add.
///
/// `head_sha256` must be the hash of `head_manifest` as stored. The request
/// must be built on `head_manifest` (otherwise `conflict`, as at commit
/// time). A violation is `invariant_violation` (or `review_required`), as
/// at commit time. Nothing is written to the store.
///
/// This loads the head state first; a caller evaluating several overlays
/// on one head loads an [`OverlayBase`] once and calls
/// [`evaluate_overlay_on`].
///
/// # Errors
///
/// `invalid_request` when `head_sha256` is not the stored hash of
/// `head_manifest`; `conflict` when the request is not built on it;
/// `invariant_violation` or `review_required` for a violation; and store
/// errors reading the manifest, pack or segments.
pub async fn evaluate_overlay(
    store: &DatabaseStore,
    head_manifest: &Manifest,
    head_sha256: Sha256,
    req: &CommitRequest,
) -> Result<EvaluatedOverlay> {
    let base = OverlayBase::load(store, head_manifest, head_sha256).await?;
    Box::pin(evaluate_overlay_on(store, &base, req)).await
}

/// [`evaluate_overlay`] on a loaded head state. The work is O(batch): the
/// base is shared, never copied or changed.
///
/// # Errors
///
/// `conflict` when the request is not built on the base's head;
/// `invariant_violation` or `review_required` for a violation; and store
/// errors reading manifests or segments.
pub async fn evaluate_overlay_on(
    store: &DatabaseStore,
    base: &OverlayBase,
    req: &CommitRequest,
) -> Result<EvaluatedOverlay> {
    let head = &base.head;
    let pack = &base.pack;
    let pre: &CompactSnapshot = &base.snap;
    check_conflicts(store, req, head, pre, pack).await?;
    let mode = if req.import {
        ValidationMode::Import
    } else {
        ValidationMode::Full
    };
    let ev = evaluate(
        store,
        EvalRequest {
            pack,
            head,
            pre,
            pre_adj: &base.adj,
            pre_attrs: &base.attrs,
            main: MainSegment::Built {
                entry: req.segment.clone(),
                lexical: req.lexical_stats_delta.clone(),
            },
            mode,
            reservation: Some(&req.reservation),
            batch_id: req.batch_id.as_str(),
            run_triggers: true,
        },
    )
    .await
    .map_err(|e| name_new_targets(e, &req.assigned))?;
    let mut lexical_stats = head.lexical_stats.clone();
    add_stats(&mut lexical_stats, &ev.lexical);
    let mut patches = BTreeMap::new();
    let mut cleared_patches = BTreeSet::new();
    for (id, bytes) in ev.patches {
        match bytes {
            Some(b) => {
                patches.insert(id, b);
            }
            None => {
                cleared_patches.insert(id);
            }
        }
    }
    let triggered = ev.trig.triggered_count();
    Ok(EvaluatedOverlay {
        tx: ev.tx,
        main_segment: req.segment.clone(),
        rebuilt_main: ev.main_sidecars.map(|sc| (ev.main_id, ev.main_data, sc)),
        trigger_segment_data: ev.trigger.map(|t| (t.id, t.data, t.sidecars)),
        patches,
        cleared_patches,
        lexical_stats,
        triggered,
    })
}
