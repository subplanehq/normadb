use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use normadb_store::{layout, CommitSummary, FileRef, Manifest, SegmentEntry};
use normadb_types::{
    BatchId, CommitKind, ErrorCode, ErrorDetail, NormaError, Result, SegmentId, Sha256, Tx,
};
use serde_json::{json, Value};

use crate::build::{CompactSnapshot, SegmentData, SnapshotView};
use crate::commit::attrs::{AttrIndex, AttrIndexSpec};
use crate::commit::changelog::{encode_change_log, encode_view_bytes, put_change_log, ChangeLog};
use crate::commit::committer::{
    add_stats, head_adjacency, head_attrs, take_spill_fault, CachedSnapshot, CommitOutcome,
    Committer, FactCommit, FactResult, MainSegment, State, FOLD_DELTA_CAP,
};
use crate::commit::context::{max_next, policy_of, Adjacency, AdjacencySpec};
use crate::commit::group::GroupCommitOutcome;
use crate::commit::idempotency::record_digests;
use crate::commit::patches::compute_wal_delta_patch;
use crate::commit::wal::WalBuildContext;

use super::commit::Published;
use super::planning::{
    entry_of, group_kind, rule_error, wal_bytes, Admitted, AttemptEnd, FreshOp, Group, WalInput,
    BACKPRESSURE_RULE, MAX_WAL_ATTEMPTS,
};
use super::state::{batch_state_hashes_by_batch, sub_stats, LexicalStatsDelta};

impl Committer {
    pub(super) async fn wal_attempt(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        inputs: &[WalInput<'_>],
        pending: &[usize],
    ) -> Result<AttemptEnd> {
        let store = &**self.store();
        self.coalesce_ms
            .store(head.settings.wal.group_coalesce_ms, Ordering::Relaxed);
        let tx = head
            .tx
            .checked_next()
            .ok_or_else(|| NormaError::invalid_request("tx overflow"))?;
        let ws = &head.settings.wal;
        let entries = u64::try_from(head.wal.len()).unwrap_or(u64::MAX);
        if entries >= u64::from(ws.hard_max_entries) || wal_bytes(head) >= ws.hard_max_bytes {
            let msg = format!(
                "the write-ahead log holds {entries} entries ({} bytes); flush it first",
                wal_bytes(head)
            );
            return Ok(AttemptEnd::Done {
                outs: pending
                    .iter()
                    .map(|&i| {
                        (
                            i,
                            Err(rule_error(
                                ErrorCode::Unavailable,
                                BACKPRESSURE_RULE,
                                msg.clone(),
                            )),
                        )
                    })
                    .collect(),
                published: None,
            });
        }
        let pack = store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(st, head, sha).await?;
        let pre_adj = head_adjacency(st, &pre, &AdjacencySpec::from_pack(&pack));
        let pre_attrs = head_attrs(st, &pre, &AttrIndexSpec::from_pack(&pack));
        let wal_id = SegmentId::try_new(head.next.segment_id.max(st.wal_floor))?;
        let mut tent = CompactSnapshot::clone(&pre);
        tent.set_supersession_policy(policy_of(&pack));
        tent.advance_as_of(tx)?;
        let mut cursor = head.next;
        cursor.segment_id = wal_id
            .get()
            .checked_add(1)
            .ok_or_else(|| NormaError::invalid_request("segment ID overflow"))?;
        let mut g = Group {
            store,
            pack: &pack,
            head,
            pin_floor: self.pin_floor(head).await?,
            tx,
            wal_id,
            tent,
            adj: Adjacency::clone(&pre_adj),
            attrs: AttrIndex::clone(&pre_attrs),
            cursor,
            touches: Vec::new(),
            texts: BTreeMap::new(),
            rows: SegmentData::default(),
        };
        drop((pre_adj, pre_attrs));
        let mut outs: Vec<(usize, Result<GroupCommitOutcome>)> = Vec::new();
        let mut admitted: Vec<Admitted> = Vec::new();
        for &i in pending {
            match Box::pin(g.admit(i, &inputs[i])).await {
                Ok(a) => admitted.push(a),
                Err(e) => outs.push((i, Err(e))),
            }
        }
        if admitted.is_empty() {
            return Ok(AttemptEnd::Done {
                outs,
                published: None,
            });
        }
        let Group {
            tent,
            adj,
            attrs,
            cursor,
            rows,
            ..
        } = g;
        let ctx = WalBuildContext::from_source(&rows, &*pre);
        let analyzers = Self::analyzers_for(st, &pack)?;
        let epoch = head.layout_epoch;
        let db_id = head.db_id;
        let built = tokio::task::spawn_blocking(move || {
            crate::commit::wal::build_wal_entry(&analyzers, rows, &ctx)
        })
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the WAL build task failed: {e}"),
            )
        })??;
        let tables = built.data.to_wal_tables();
        let encode_task = tokio::task::spawn_blocking(move || {
            let n = u64::try_from(tables.row_count()).unwrap_or(u64::MAX);
            let bytes = normadb_canonical::encode_wal_parquet(db_id, wal_id, tx, &tables)?;
            Ok::<_, NormaError>((bytes, n))
        });
        let patch: Option<Bytes> =
            compute_wal_delta_patch(&pack, &tent, &built.data, wal_id, tx, epoch)?.map(Bytes::from);

        let mut m = self.successor(head, sha, group_kind(&admitted))?;
        m.batches = admitted
            .iter()
            .flat_map(|a| a.batches.iter().cloned())
            .collect();
        m.next = max_next(&head.next, &cursor);
        add_stats(&mut m.lexical_stats, &built.lexical_stats);
        let mut added: BTreeMap<String, u64> = BTreeMap::new();
        let mut fired: BTreeMap<String, u64> = BTreeMap::new();
        let mut by_batch: BTreeMap<String, u64> = BTreeMap::new();
        let mut immediate = Vec::new();
        let mut extra: BTreeMap<String, Value> = BTreeMap::new();
        let mut state_changes = 0u64;
        let mut triggered = 0u64;
        for a in &admitted {
            for (k, v) in &a.added {
                let e = added.entry(k.clone()).or_insert(0);
                *e = e.saturating_add(*v);
            }
            for (n, c) in &a.fired {
                let e = fired.entry(n.clone()).or_insert(0);
                *e = e.saturating_add(*c);
            }
            if a.triggered > 0 {
                by_batch.insert(a.batch_id.clone(), a.triggered);
            }
            state_changes = state_changes.saturating_add(a.state_changes);
            triggered = triggered.saturating_add(a.triggered);
            immediate.extend(
                a.immediate
                    .iter()
                    .map(|(t, id)| json!({"type": crate::commit::target_type_name(*t), "id": id})),
            );
            for (k, v) in &a.extra {
                if let (Some(Value::Array(have)), Value::Array(more)) = (extra.get_mut(k), v) {
                    have.extend(more.iter().cloned());
                } else {
                    extra.insert(k.clone(), v.clone());
                }
            }
        }
        if !immediate.is_empty() {
            match extra.get_mut("immediate_erasures") {
                Some(Value::Array(have)) => have.extend(immediate),
                _ => {
                    extra.insert("immediate_erasures".to_owned(), Value::Array(immediate));
                }
            }
        }
        if !fired.is_empty() {
            extra.insert(
                "triggers".to_owned(),
                json!(fired
                    .iter()
                    .map(|(n, c)| json!({"name": n, "targets": c}))
                    .collect::<Vec<_>>()),
            );
        }
        if !by_batch.is_empty() {
            extra.insert("triggered_by_batch".to_owned(), json!(by_batch));
        }
        record_digests(
            &mut extra,
            admitted
                .iter()
                .filter_map(|a| a.digest.as_ref().map(|d| (a.batch_id.as_str(), d))),
        );
        m.summary = CommitSummary {
            added,
            state_changes,
            triggered,
            extra,
        };
        if let Some(fault) = take_spill_fault(st) {
            st.cached_snapshot = None;
            st.wal_floor = st.wal_floor.max(floor_of(wal_id));
            return Err(fault);
        }
        let (prev_drop_tx, next_drop_tx) = match st.drop_chain {
            Some((t, d)) if t == head.tx => (d, d),
            _ => self.drop_history_of(st, &m).await?,
        };
        m.prev_drop_tx = prev_drop_tx;
        let floor = floor_of(wal_id);
        let uris = m.settings.changelog_uris;
        let mut log = ChangeLog::default();
        log.record_wal(&m, &built.data, &tent);
        let recorded = log.entries.len();
        for i in inputs {
            if let WalInput::Fresh(f) = i {
                log.entries.extend_from_slice(&f.extra_changes);
            }
        }
        let derivable = log.entries.len() == recorded;
        let (parquet, row_count) = encode_task.await.map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("the WAL encode task failed: {e}"),
            )
        })??;
        let parquet = Bytes::from(parquet);
        let data_path = layout::wal_path(wal_id);
        let patch_path = layout::wal_patch_path(wal_id);
        let data_ref = FileRef::of_bytes(data_path.clone(), &parquet);
        let patch_ref = patch
            .as_ref()
            .map(|p| FileRef::of_bytes(patch_path.clone(), p));
        let entry = entry_of(
            wal_id,
            tx,
            &built.data,
            built.zone.clone(),
            data_ref,
            row_count,
            patch_ref,
        )?;
        m.wal.push(entry);
        let upload = async {
            futures::future::try_join(store.put_wal_file(&data_path, parquet), async {
                match patch {
                    Some(p) => store.put_wal_file(&patch_path, p).await.map(Some),
                    None => Ok(None),
                }
            })
            .await
        };
        let prepare_store = Arc::clone(self.store());
        let staging = async {
            let prepared = tokio::task::spawn_blocking(move || prepare_store.prepare_manifest(m))
                .await
                .map_err(|e| {
                    NormaError::new(
                        ErrorCode::Unavailable,
                        format!("the manifest prepare task failed: {e}"),
                    )
                })??;
            let (manifest, sha) = (Arc::clone(prepared.manifest()), prepared.sha256());
            let view = tokio::task::spawn_blocking(move || encode_view_bytes(&manifest, sha).ok());
            let staged = store.stage_manifest(&prepared).await?;
            Ok::<_, NormaError>((prepared, staged, view.await.ok().flatten()))
        };
        let change_log = async {
            let bytes =
                tokio::task::spawn_blocking(move || encode_change_log(db_id, tx, &log, uris))
                    .await
                    .map_err(|e| {
                        NormaError::new(
                            ErrorCode::Unavailable,
                            format!("the change log encode task failed: {e}"),
                        )
                    })??;
            if derivable {
                return Ok(Some(bytes));
            }
            put_change_log(store, tx, bytes).await?;
            Ok::<_, NormaError>(None)
        };
        let (uploaded, staged_res, logged) = tokio::join!(upload, staging, change_log);
        let (uploaded, change_log) = match logged {
            Ok(later) => (uploaded.map(drop), later),
            Err(e) if derivable => {
                tracing::warn!(tx = %tx, error = %e, "change log not encoded");
                (uploaded.map(drop), None)
            }
            Err(e) => (uploaded.and(Err(e)), None),
        };
        if let Err(e) = uploaded {
            if let Ok((_, staged, _)) = staged_res {
                store.client().discard_staged(staged).await;
            }
            st.wal_floor = st.wal_floor.max(floor);
            if e.code() == ErrorCode::Conflict {
                tracing::debug!(wal = %wal_id, "WAL key taken by an orphan; retrying above it");
                return Ok(AttemptEnd::Retry { stale: false });
            }
            return Err(e);
        }
        let (prepared, staged, view_bytes) = staged_res.inspect_err(|_| {
            st.wal_floor = st.wal_floor.max(floor);
        })?;
        let new_sha = match store.publish_manifest(&prepared, staged).await {
            Ok(Some(h)) => h,
            Ok(None) => {
                st.wal_floor = st.wal_floor.max(floor);
                self.load_head(st).await?;
                tracing::debug!(tx = %tx, "the head moved; re-planning the group");
                return Ok(AttemptEnd::Retry { stale: true });
            }
            Err(e) => {
                st.wal_floor = st.wal_floor.max(floor);
                st.last_head = None;
                if e.code() == ErrorCode::NotCommitter {
                    self.fence();
                }
                return Err(e);
            }
        };
        st.last_head = Some((tx, new_sha));
        st.drop_chain = Some((tx, next_drop_tx));
        st.wal_floor = st.wal_floor.max(floor);
        if let Some(rt) = st.spill.as_mut() {
            rt.since_watermark = rt.since_watermark.saturating_add(1);
        }
        st.cached_snapshot = None;
        drop(pre);
        let mut post = tent;
        post.fold_if_unshared(FOLD_DELTA_CAP);
        let post = Box::pin(self.settle_snapshot(st, tx, new_sha, Arc::new(post))).await;
        let mut adj = adj;
        adj.fold();
        let mut attrs = attrs;
        attrs.fold_if_unshared(FOLD_DELTA_CAP);
        st.cached_snapshot = Some(CachedSnapshot::new(
            tx,
            new_sha,
            post,
            Some(Arc::new(adj)),
            Some(Arc::new(attrs)),
        ));
        let m = prepared.manifest();
        self.notify_wal_committed(m);
        let state_hashes = batch_state_hashes_by_batch(&built.data);
        for a in admitted {
            let o = GroupCommitOutcome {
                batch_id: BatchId::parse(&a.batch_id)?,
                tx: m.tx,
                manifest_sha256: new_sha,
                kind: m.kind,
                idempotent_replay: false,
                state_hashes: state_hashes.get(&a.batch_id).cloned().unwrap_or_default(),
                assigned: a.assigned,
                triggered: a.triggered,
                wal_id: Some(wal_id),
            };
            st.wal_outcomes
                .insert(a.batch_id.clone(), o.clone(), a.digest);
            st.outcomes.insert(
                a.batch_id,
                CommitOutcome {
                    batch_id: o.batch_id.clone(),
                    tx: o.tx,
                    manifest_sha256: o.manifest_sha256,
                    kind: o.kind,
                    idempotent_replay: false,
                    assigned: o.assigned.clone(),
                    triggered: o.triggered,
                    segments: Vec::new(),
                },
                a.digest,
            );
            outs.push((a.index, Ok(o)));
        }
        tracing::info!(tx = %m.tx, wal = %wal_id, ops = outs.len(), "published to the write-ahead log");
        Ok(AttemptEnd::Done {
            outs,
            published: Some(Published {
                tx,
                view: view_bytes,
                change_log,
            }),
        })
    }

    /// Commits a fact commit the committer produced itself through the
    /// write-ahead log, on `head` (its rows carry `head.tx + 1`). Changes
    /// the entry does not hold (`extra_changes`) are durable in the change
    /// log before the manifest is published, since nothing could recover
    /// them after it. A lost manifest create is `conflict` (`stale_base`),
    /// as on the segment path.
    pub(crate) async fn commit_fresh_wal(
        &self,
        st: &mut State,
        head: &Manifest,
        sha: Sha256,
        fc: FactCommit,
    ) -> Result<FactResult> {
        let MainSegment::Fresh { data } = fc.main else {
            return Err(NormaError::invalid_request(
                "only rows the committer produced go through the write-ahead log here",
            ));
        };
        let inputs = [WalInput::Fresh(Box::new(FreshOp {
            kind: fc.kind,
            batch_id: fc.batch_id,
            batches: fc.batches,
            data,
            mode: fc.mode,
            added_counts: fc.added_counts,
            state_change_count: fc.state_change_count,
            extra_summary: fc.extra_summary,
            extra_changes: fc.extra_changes,
            run_triggers: fc.run_triggers,
        }))];
        for _ in 0..MAX_WAL_ATTEMPTS {
            match Box::pin(self.wal_attempt(st, head, sha, &inputs, &[0])).await? {
                AttemptEnd::Done {
                    mut outs,
                    published,
                } => {
                    let (_, r) = outs
                        .pop()
                        .ok_or_else(|| NormaError::new(ErrorCode::Unavailable, "no outcome"))?;
                    let o = r?;
                    self.make_durable(published).await?;
                    let (m, _) = self.store().read_manifest_arc(o.tx).await?;
                    return Ok(FactResult {
                        manifest: (*m).clone(),
                        sha: o.manifest_sha256,
                        triggered: o.triggered,
                        segments: Vec::new(),
                    });
                }
                AttemptEnd::Retry { stale: false } => {}
                AttemptEnd::Retry { stale: true } => return Err(stale_base(head.tx)),
            }
        }
        Err(stale_base(head.tx))
    }

    /// Replaces the oldest write-ahead log entries `flushed` (a prefix of
    /// the head's `wal`, every one at or below `base_tx`) with the level-0
    /// segment `added`, built from their rows and written by maintenance
    /// (spec 07 §3.2). `stats` is applied to the head's `lexical_stats`
    /// (it differs from zero only when the flush removed erased content).
    /// The later entries stay; the state patches of the new segment and of
    /// every segment a flushed delta patch targets are materialized at the
    /// commit, so the flushed deltas are folded in.
    ///
    /// `removal_holds` is asked, with the head's snapshot under the commit
    /// lock, whether `added` already lacks every content that snapshot
    /// makes removable. Erased or purged content therefore never enters a
    /// committed segment, even when the erasure commits while the flush
    /// builds.
    ///
    /// # Errors
    ///
    /// `conflict` with rule [`FLUSH_REMOVAL_RULE`](crate::commit::FLUSH_REMOVAL_RULE)
    /// when `removal_holds` answers false (a fresh build resolves it);
    /// `conflict` when an entry of `flushed` is no longer in the head's
    /// write-ahead log (a concurrent flush took it); `invalid_request` when
    /// `flushed` is empty or otherwise not a prefix of the log, or `added`
    /// is live or unreserved; `conflict` (rule `compaction_base`) when a
    /// flushed entry is newer than `base_tx`; `not_committer` when fenced
    /// out; and store errors.
    pub async fn commit_wal_flush(
        &self,
        base_tx: Tx,
        flushed: &[SegmentId],
        added: SegmentEntry,
        stats: &LexicalStatsDelta,
        reason: &str,
        removal_holds: impl FnOnce(&dyn SnapshotView) -> bool + Send,
    ) -> Result<(Manifest, Sha256)> {
        let mut st = self.lock().await;
        let (head, sha) = self.load_head(&mut st).await?;
        let store = &**self.store();
        if flushed.is_empty() {
            return Err(NormaError::invalid_request("a WAL flush flushes no entry"));
        }
        if flushed.len() > head.wal.len() || head.wal.iter().zip(flushed).any(|(w, id)| w.id != *id)
        {
            if let Some(gone) = flushed.iter().find(|id| head.wal_entry(**id).is_none()) {
                return Err(NormaError::new(
                    ErrorCode::Conflict,
                    format!(
                        "WAL entry {gone} is no longer in the write-ahead log at tx {}",
                        head.tx
                    ),
                ));
            }
            return Err(NormaError::invalid_request(
                "flushed entries must be the oldest entries of the write-ahead log",
            ));
        }
        if let Some(w) = head.wal[..flushed.len()].iter().find(|w| w.tx > base_tx) {
            return Err(rule_error(
                ErrorCode::Conflict,
                "compaction_base",
                format!("WAL entry {} is newer than base_tx {base_tx}", w.id),
            ));
        }
        if head.segment(added.id).is_some()
            || head.wal_entry(added.id).is_some()
            || added.id.get() >= head.next.segment_id
        {
            return Err(NormaError::invalid_request(format!(
                "added segment {} is live or was never reserved",
                added.id
            )));
        }
        if !removal_holds(&*self.head_snapshot(&mut st, &head, sha).await?) {
            return Err(rule_error(
                ErrorCode::Conflict,
                super::planning::FLUSH_REMOVAL_RULE,
                format!(
                    "WAL flush output {} holds content removed since its build",
                    added.id
                ),
            ));
        }
        let pack = store.read_pack(&head.pack).await?;
        let removed: BTreeSet<SegmentId> = flushed.iter().copied().collect();
        let live: BTreeSet<SegmentId> = head.segments.iter().map(|s| s.id).collect();
        let mut affected: BTreeSet<SegmentId> = BTreeSet::from([added.id]);
        for w in &head.wal[..flushed.len()] {
            let Some(p) = &w.delta_patch else { continue };
            let bytes = store
                .read_file(&normadb_store::FileRef::new(
                    p.path.clone(),
                    p.size,
                    p.sha256,
                ))
                .await?;
            let parsed = normadb_sidecar::DeltaPatchSidecar::parse(bytes, pack.hash())?;
            affected.extend(
                parsed
                    .touched_segments()
                    .into_iter()
                    .filter(|s| live.contains(s)),
            );
        }
        let mut m = self.successor(&head, sha, CommitKind::Compaction)?;
        let post = Box::pin(self.compacted_head(
            &mut st,
            &head,
            sha,
            m.tx,
            &removed,
            std::slice::from_ref(&added),
        ))
        .await?;
        let mut segments = head.segments.clone();
        let added_id = added.id;
        segments.push(added);
        segments.sort_by_key(|s| s.id);
        crate::commit::patches::materialize_patches(
            store,
            &pack,
            head.layout_epoch,
            post.snapshot(),
            &mut segments,
            &affected,
            m.tx,
        )
        .await?;
        m.segments = segments;
        m.wal = head.wal[flushed.len()..].to_vec();
        sub_stats(&mut m.lexical_stats, &stats.removed);
        add_stats(&mut m.lexical_stats, &stats.added);
        m.summary.extra.insert(
            "wal_flush".to_owned(),
            json!({
                "base_tx": base_tx,
                "flushed": flushed.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "added": added_id.to_string(),
                "reason": reason,
            }),
        );
        let sha = self.finish_commit(&mut st, &mut m, None).await?;
        self.install_compacted(&mut st, m.tx, sha, post).await;
        drop(st);
        tracing::info!(tx = %m.tx, flushed = flushed.len(), segment = %added_id, "write-ahead log flushed");
        Ok((m, sha))
    }
}

#[inline]
fn floor_of(wal_id: SegmentId) -> u64 {
    wal_id.get().saturating_add(1)
}

#[cold]
#[inline(never)]
fn stale_base(tx: Tx) -> NormaError {
    NormaError::with_details(
        ErrorCode::Conflict,
        format!("another writer committed above tx {tx} first"),
        vec![ErrorDetail::rule(
            "stale_base",
            "the head moved during the commit",
        )],
    )
}
