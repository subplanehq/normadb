use std::collections::BTreeMap;
use std::sync::Arc;

use crate::build::{write_segment_to_store, SegmentData, SnapshotView};
use normadb_store::{CommitSummary, Manifest, SegmentEntry};
use normadb_types::{CommitKind, NormaError, Result, Sha256};

use crate::commit::attrs::AttrIndexSpec;
use crate::commit::changelog::ChangeLog;
use crate::commit::context::{marks_above, max_next, AdjacencySpec};
use crate::commit::overlay::{evaluate, EvalRequest};
use crate::commit::patches::write_patches;

use super::planning::{add_stats, head_adjacency, head_attrs};
use super::{
    CachedSnapshot, Committer, FactCommit, FactResult, MainSegment, State, FOLD_DELTA_CAP,
};

impl Committer {
    /// The commit pipeline for fact commits (spec 03 §7 steps 3–8). The
    /// caller holds the lock, has loaded `head` and checked conflicts.
    /// Steps 3–5 run in memory ([`evaluate`]); this writes what they built,
    /// the change log and the manifest.
    pub(crate) async fn commit_facts(
        &self,
        st: &mut State,
        head: &Manifest,
        head_sha: Sha256,
        fc: FactCommit,
    ) -> Result<FactResult> {
        if matches!(fc.main, MainSegment::Fresh { .. }) && (fc.wal || !head.wal.is_empty()) {
            return Box::pin(self.commit_fresh_wal(st, head, head_sha, fc)).await;
        }
        let store = &*self.store;
        let pack = store.read_pack(&head.pack).await?;
        let pre = self.head_snapshot(st, head, head_sha).await?;
        let pre_adj = head_adjacency(st, &pre, &AdjacencySpec::from_pack(&pack));
        let pre_attrs = head_attrs(st, &pre, &AttrIndexSpec::from_pack(&pack));
        let ev = evaluate(
            store,
            EvalRequest {
                pack: &pack,
                head,
                pre: &pre,
                pre_adj: &pre_adj,
                pre_attrs: &pre_attrs,
                main: fc.main,
                mode: fc.mode,
                reservation: fc.reservation.as_ref(),
                batch_id: &fc.batch_id,
                run_triggers: fc.run_triggers,
            },
        )
        .await?;
        drop((pre, pre_adj, pre_attrs));
        let tx = ev.tx;

        let main_entry = match (ev.main_entry, &ev.main_sidecars) {
            (_, Some(sidecars)) => {
                write_segment_to_store(
                    store,
                    head.db_id,
                    0,
                    tx,
                    tx,
                    ev.main_id,
                    head.layout_epoch,
                    &ev.main_data,
                    sidecars,
                    &pack,
                )
                .await?
            }
            (Some(entry), None) => entry,
            (None, None) => return Err(NormaError::invalid_request("missing segment")),
        };
        let main_sorted = ev.main_data;
        let mut trig_seg: Option<(SegmentEntry, SegmentData)> = None;
        if let Some(t) = ev.trigger {
            let entry = write_segment_to_store(
                store,
                head.db_id,
                0,
                tx,
                tx,
                t.id,
                head.layout_epoch,
                &t.data,
                &t.sidecars,
                &pack,
            )
            .await?;
            trig_seg = Some((entry, t.data));
        }
        let main_id = main_entry.id;
        let mut segments = Vec::with_capacity(head.segments.len() + 2);
        segments.extend_from_slice(&head.segments);
        segments.push(main_entry);
        if let Some((e, _)) = &trig_seg {
            segments.push(e.clone());
        }
        segments.sort_by_key(|s| s.id);
        write_patches(store, &mut segments, ev.patches, tx).await?;

        let post = ev.post;
        let trig = ev.trig;
        let reindex_causes: BTreeMap<u64, &String> = trig
            .reindexed
            .iter()
            .map(|(r, c)| (r.edge_id.get(), c))
            .collect();
        let mut log = ChangeLog::default();
        log.record_segment(&main_sorted, &post, &fc.batch_id, fc.cause);
        for e in &mut log.entries {
            if e.op == "state" && e.entity == "edge" {
                if let Some(c) = reindex_causes.get(&e.id) {
                    e.cause.clone_from(c);
                }
            }
        }
        for (r, cause) in &trig.version_states {
            let uri = post
                .version_content(r.version_id)
                .and_then(|v| post.node(v.node_id))
                .map(|n| n.row.uri.clone());
            log.push(
                "state",
                "version",
                r.version_id.get(),
                uri,
                &fc.batch_id,
                cause,
            );
        }
        for (r, cause) in &trig.edge_states {
            let uri = post
                .edge_content(r.edge_id)
                .and_then(|e| post.node(e.src_node))
                .map(|n| n.row.uri.clone());
            log.push("state", "edge", r.edge_id.get(), uri, &fc.batch_id, cause);
        }
        log.entries.extend(fc.extra_changes);

        let mut m = self.successor(head, head_sha, fc.kind)?;
        m.batches = fc.batches;
        let mut next = max_next(&head.next, &ev.ids.next);
        next = max_next(&next, &marks_above(&main_sorted, main_id));
        if let Some((e, d)) = &trig_seg {
            next = max_next(&next, &marks_above(d, e.id));
        }
        m.next = next;
        m.segments = segments;
        add_stats(&mut m.lexical_stats, &ev.lexical);
        let triggered = trig.triggered_count();
        m.summary = CommitSummary {
            added: fc.added_counts,
            state_changes: fc.state_change_count,
            triggered,
            extra: fc.extra_summary,
        };
        if !trig.fired.is_empty() {
            m.summary.extra.insert(
                "triggers".to_owned(),
                serde_json::json!(trig
                    .fired
                    .iter()
                    .map(|(n, c)| serde_json::json!({"name": n, "targets": c}))
                    .collect::<Vec<_>>()),
            );
        }
        let fact = matches!(
            m.kind,
            CommitKind::Ingest | CommitKind::State | CommitKind::Erase | CommitKind::Rollback
        );
        let sha = self
            .finish_commit(st, &mut m, if fact { Some(&log) } else { None })
            .await?;
        let mut post = post;
        post.fold_if_unshared(FOLD_DELTA_CAP);
        let post = Box::pin(self.settle(st, m.tx, sha, Arc::new(post))).await;
        let mut adj = ev.adj;
        adj.fold();
        let mut attrs = ev.attrs;
        attrs.fold_if_unshared(FOLD_DELTA_CAP);
        st.cached_snapshot = Some(CachedSnapshot {
            tx: m.tx,
            sha,
            snap: post,
            adj: Some(Arc::new(adj)),
            attrs: Some(Arc::new(attrs)),
        });
        let mut segs = Vec::with_capacity(2);
        segs.push(main_id);
        segs.extend(trig_seg.as_ref().map(|(e, _)| e.id));
        tracing::info!(tx = %m.tx, kind = ?m.kind, triggered, "committed");
        Ok(FactResult {
            manifest: m,
            sha,
            triggered,
            segments: segs,
        })
    }
}
