//! Erasure traces outside the hash chain (W9, spec 07 §5): the node URIs
//! that `changes/<tx>.parquet` recorded for erased nodes, and the
//! `staging/<batch_id>/` inputs of batches that wrote erased items.
//!
//! Change logs are rewritten in place (they are not named by manifests, so
//! G-LINEAR is untouched): every row whose node is erased loses its `uri`.
//! Only the commits at which the head still records a row of an erased
//! node, of one of its versions, of an edge incident to it or of a mention
//! resolved to it are read. Staging directories of the batches that created
//! or changed an erased item are deleted.

use std::collections::BTreeSet;

use normadb_canonical::{
    batches_to_rows, rows_to_batch, CanonicalFormat, ChangeRow, FileWriteMeta, ParquetFormat,
};
use normadb_store::{layout, DatabaseStore, Manifest};
use normadb_types::{EdgeId, MentionId, NodeId, Result, TargetType, Tx, VersionId};
use normadb_write::build::{erasure_node as erasure_node_id, SnapshotView};
use serde::{Deserialize, Serialize};

/// What [`scrub_erasure_traces`] removed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScrubReport {
    /// Commits whose `changes/<tx>.parquet` was rewritten.
    pub changes_rewritten: Vec<Tx>,
    /// Objects deleted under `staging/`.
    pub staging_deleted: u64,
}

/// The erased nodes of `snap`.
fn erased_nodes(snap: &dyn SnapshotView) -> BTreeSet<NodeId> {
    snap.erasures()
        .filter(|e| e.target_type == TargetType::Node.as_str())
        .filter_map(|e| erasure_node_id(e.target_id))
        .collect()
}

/// The node a change row's `uri` names.
fn row_node(snap: &dyn SnapshotView, r: &ChangeRow) -> Option<NodeId> {
    match r.entity.as_str() {
        "node" => erasure_node_id(r.id),
        "version" => VersionId::new(r.id)
            .and_then(|v| snap.version_content(v))
            .map(|c| c.node_id),
        "edge" => EdgeId::new(r.id)
            .and_then(|e| snap.edge_content(e))
            .map(|c| c.src_node),
        "mention" => MentionId::new(r.id).and_then(|m| snap.mention_target(m)),
        _ => None,
    }
}

/// Whether the `uri` of a change row names a node erased in `snap`: the
/// scrub removes it, and a reader must not show it before then.
#[must_use]
pub fn names_erased_node(snap: &dyn SnapshotView, r: &ChangeRow) -> bool {
    r.uri.is_some()
        && row_node(snap, r).is_some_and(|n| snap.is_erased(TargetType::Node, u64::from(n.get())))
}

/// The commits that wrote a row about an erased node, and the batches that
/// created or changed an erased item.
fn traces(snap: &dyn SnapshotView, nodes: &BTreeSet<NodeId>) -> (BTreeSet<Tx>, BTreeSet<String>) {
    let mut txs: BTreeSet<Tx> = BTreeSet::new();
    let mut batches: BTreeSet<String> = BTreeSet::new();
    for n in nodes {
        if let Some(e) = snap.node(*n) {
            txs.insert(e.row.created_tx);
            for s in &e.states {
                txs.insert(s.row.tx);
                batches.insert(s.row.batch_id.clone());
            }
        }
        for v in snap.versions_of_node(*n) {
            if let Some(e) = snap.version(v) {
                txs.extend(e.row().map(|c| c.created_tx));
                for s in &e.states {
                    txs.insert(s.row.tx);
                }
            }
        }
    }
    if !nodes.is_empty() {
        for (_, e) in snap.edges() {
            let Some(c) = e.row() else {
                continue;
            };
            if nodes.contains(&c.src_node) {
                txs.insert(c.created_tx);
                txs.extend(e.states.iter().map(|s| s.row.tx));
            }
        }
        for (m, e) in snap.mentions() {
            if snap.mention_target(m).is_some_and(|n| nodes.contains(&n)) {
                txs.extend(e.row().map(|c| c.created_tx));
                txs.extend(e.states.iter().map(|s| s.row.tx));
            }
        }
    }
    for er in snap.erasures() {
        let Ok(t) = er.target_type.parse::<TargetType>() else {
            continue;
        };
        match t {
            TargetType::Version => {
                if let Some(e) = VersionId::new(er.target_id).and_then(|v| snap.version(v)) {
                    batches.extend(e.states.iter().map(|s| s.row.batch_id.clone()));
                }
            }
            TargetType::Edge => {
                if let Some(e) = EdgeId::new(er.target_id).and_then(|v| snap.edge(v)) {
                    batches.extend(e.states.iter().map(|s| s.row.batch_id.clone()));
                }
            }
            TargetType::Mention => {
                if let Some(e) = MentionId::new(er.target_id).and_then(|v| snap.mention(v)) {
                    batches.extend(e.states.iter().map(|s| s.row.batch_id.clone()));
                }
            }
            TargetType::Node | TargetType::NodeAttrs => {
                if let Some(e) = erasure_node_id(er.target_id).and_then(|n| snap.node(n)) {
                    batches.extend(e.states.iter().map(|s| s.row.batch_id.clone()));
                }
            }
        }
    }
    (txs, batches)
}

/// Rewrites the change logs and deletes the staging inputs that still carry
/// erased content (see the module docs). Idempotent: a change log with
/// nothing to remove is left untouched.
///
/// # Errors
///
/// Store errors, and `corrupt` for an unreadable change log.
pub async fn scrub_erasure_traces(
    store: &DatabaseStore,
    head: &Manifest,
    snap: &dyn SnapshotView,
) -> Result<ScrubReport> {
    let nodes = erased_nodes(snap);
    let (txs, batches) = traces(snap, &nodes);
    let mut report = ScrubReport::default();
    let format = ParquetFormat::new();
    for tx in txs.into_iter().filter(|t| *t <= head.tx) {
        let path = layout::change_path(tx);
        let Some(bytes) = store.client().get_opt(&path).await? else {
            continue;
        };
        let batches = format.scan(&bytes, None, None)?;
        let mut rows: Vec<ChangeRow> = batches_to_rows(&batches)?;
        let mut changed = false;
        for r in &mut rows {
            if names_erased_node(snap, r) {
                r.uri = None;
                changed = true;
            }
        }
        if !changed {
            continue;
        }
        let batch = rows_to_batch(&rows)?;
        let out = format.write_table(
            &FileWriteMeta::changes(head.db_id),
            batch.schema(),
            &[batch],
        )?;
        store.client().put_overwrite(&path, out).await?;
        report.changes_rewritten.push(tx);
    }
    for b in batches.iter().filter(|b| layout::is_valid_name(b)) {
        let dir = format!("{}/{b}", layout::STAGING);
        let n = store.delete_prefix_all(&dir).await?;
        report.staging_deleted += u64::try_from(n).unwrap_or(u64::MAX);
    }
    Ok(report)
}
