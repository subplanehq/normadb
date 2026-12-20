use std::collections::{BTreeMap, BTreeSet};

use crate::build::{BatchMetadata, InputTable, SnapshotView, StagedBatch};
use normadb_pack::DomainPack;
use normadb_types::{BatchId, EdgeId, Identity, NodeId, NormaError, Result};

use super::diff::VersionRes;
use super::edges::edge_index;
use super::origins::{Origin, RowOrigins};
use super::types::{
    sync_batch_id, MatchBy, SyncCounts, SyncMode, SyncPlan, SyncRequest, SyncScopeFilter,
};

/// Plans a sync under the batch ID of [`sync_batch_id`].
///
/// # Errors
///
/// As [`plan_sync_as`].
pub fn plan_sync(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    req: &SyncRequest,
    identity: &Identity,
) -> Result<SyncPlan> {
    let batch_id = sync_batch_id(req.idempotency_key.as_deref())?;
    plan_sync_as(pack, snap, req, identity, batch_id)
}

/// Plans a sync as batch `batch_id` against `snap`: the rows that bring
/// the database to the request's state, and what they change. Nothing is
/// validated beyond the request itself; committing the batch does that.
///
/// # Errors
///
/// `invalid_request` for a malformed request (a duplicate item or edge, a
/// missing source, a `scoped_reconcile` without a scope, an undeclared
/// flag, a span ref that names no earlier item); `invariant_violation`
/// when an item names an existing node with another kind or scope (K1) or,
/// under `node_attrs_mismatch = "error"`, other attributes (K3).
pub fn plan_sync_as(
    pack: &DomainPack,
    snap: &dyn SnapshotView,
    req: &SyncRequest,
    identity: &Identity,
    batch_id: BatchId,
) -> Result<SyncPlan> {
    check_request(req)?;
    let producer = req
        .producer
        .clone()
        .unwrap_or_else(|| identity.principal.clone());
    let mut meta = BatchMetadata::new(batch_id, producer.clone());
    meta.producer_version.clone_from(&req.producer_version);
    let mut p = Planner {
        pack,
        snap,
        req,
        producer,
        batch: StagedBatch::new(meta),
        counts: SyncCounts::default(),
        kinds: BTreeMap::new(),
        node_rows: BTreeMap::new(),
        present: BTreeMap::new(),
        refs: BTreeMap::new(),
        matched: BTreeSet::new(),
        origins: RowOrigins::default(),
    };
    for (i, item) in req.items.iter().enumerate() {
        p.item(item).map_err(|e| Origin::Item(i).name(e))?;
        p.origins.close(Origin::Item(i), &p.batch);
    }
    let reconcile = req.mode == SyncMode::ScopedReconcile;
    let scope = match (&req.scope_filter, reconcile) {
        (Some(f), true) => scope_nodes(snap, f)?,
        _ => Vec::new(),
    };
    let mut srcs: BTreeSet<NodeId> = req
        .edges
        .iter()
        .filter_map(|e| snap.resolve_uri(&e.src_uri))
        .collect();
    if reconcile && !req.edges.is_empty() {
        srcs.extend(scope.iter().map(|n| n.id));
    }
    let index = edge_index(snap, &srcs);
    p.edges(&index)?;
    if reconcile {
        p.reconcile_versions(&scope);
        p.reconcile_edges(&scope, &index);
        p.origins.close(Origin::MissingPolicy, &p.batch);
    }
    let is_empty = InputTable::ALL
        .into_iter()
        .all(|t| p.batch.table_len(t) == 0);
    Ok(SyncPlan {
        batch: p.batch,
        counts: p.counts,
        is_empty,
        origins: p.origins,
    })
}

fn check_request(req: &SyncRequest) -> Result<()> {
    if req.mode == SyncMode::ScopedReconcile {
        let f = req.scope_filter.as_ref().ok_or_else(|| {
            NormaError::invalid_request("scoped_reconcile needs a scope_filter")
                .with_param("scope_filter")
        })?;
        if f.uri_prefix.as_deref().is_none_or(str::is_empty) && !f.allow_full_scan {
            return Err(NormaError::invalid_request(
                "scope_filter.uri_prefix must not be empty unless allow_full_scan is true",
            )
            .with_param("scope_filter.uri_prefix"));
        }
    }
    let mut keys: BTreeSet<(&str, &str)> = BTreeSet::new();
    for (i, item) in req.items.iter().enumerate() {
        if item.state.is_none() {
            continue;
        }
        if !keys.insert((item.uri.as_str(), item.variant.as_str())) {
            return Err(NormaError::invalid_request(format!(
                "item {:?} variant {:?} appears twice",
                item.uri, item.variant
            ))
            .with_param(format!("items[{i}]")));
        }
        let Some(source) = &item.source else {
            return Err(NormaError::invalid_request(format!(
                "item {:?} syncs a version without a source",
                item.uri
            ))
            .with_param(format!("items[{i}].source")));
        };
        if req.match_by == MatchBy::SourceSha256 && source.sha256.is_none() {
            return Err(NormaError::invalid_request(format!(
                "item {:?} has no source.sha256, which match_by = \"source_sha256\" needs",
                item.uri
            ))
            .with_param(format!("items[{i}].source.sha256")));
        }
    }
    Ok(())
}

pub(super) struct ScopeNode {
    pub(super) id: NodeId,
    pub(super) uri: String,
}

fn scope_nodes(snap: &dyn SnapshotView, filter: &SyncScopeFilter) -> Result<Vec<ScopeNode>> {
    let prefix = filter.uri_prefix.as_deref().unwrap_or("");
    if prefix.is_empty() && !filter.allow_full_scan {
        return Err(NormaError::invalid_request(
            "scope_filter.uri_prefix must not be empty unless allow_full_scan is true",
        ));
    }
    let candidates: Box<dyn Iterator<Item = NodeId> + '_> = if prefix.is_empty() {
        Box::new(snap.nodes().map(|n| n.row.node_id))
    } else {
        Box::new(snap.uris_with_prefix(prefix).map(|(_, id)| id))
    };
    let mut seen: BTreeSet<NodeId> = BTreeSet::new();
    let mut out = Vec::new();
    for id in candidates {
        if !seen.insert(id) || snap.redirect_target(id).is_some() {
            continue;
        }
        let Some(row) = snap.node_content(id) else {
            continue;
        };
        if !row.uri.starts_with(prefix)
            || (!filter.node_kinds.is_empty() && !filter.node_kinds.contains(&row.kind))
            || filter.scope.as_ref().is_some_and(|s| *s != row.scope)
        {
            continue;
        }
        out.push(ScopeNode {
            id,
            uri: row.uri.clone(),
        });
    }
    Ok(out)
}

pub(super) struct Planner<'a> {
    pub(super) pack: &'a DomainPack,
    pub(super) snap: &'a dyn SnapshotView,
    pub(super) req: &'a SyncRequest,
    pub(super) producer: String,
    pub(super) batch: StagedBatch,
    pub(super) counts: SyncCounts,
    pub(super) kinds: BTreeMap<&'a str, (&'a str, &'a str)>,
    pub(super) node_rows: BTreeMap<String, usize>,
    pub(super) present: BTreeMap<NodeId, BTreeSet<String>>,
    pub(super) refs: BTreeMap<String, VersionRes>,
    pub(super) matched: BTreeSet<EdgeId>,
    pub(super) origins: RowOrigins,
}
