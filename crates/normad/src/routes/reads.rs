//! Read endpoints: `head`, `query`, `lookup`, `text`, `traverse`, `scan`,
//! `replay`, `changes`, `manifests` and `views`. `query`, `lookup`, `text`,
//! `traverse`, `scan` and `replay` hold a reader-lease guard on the commit
//! they read for as long as they run (spec 07 §3.1).

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use normadb_canonical::ChangeRow;
use normadb_maint::names_erased_node;
use normadb_query::state::RedirectTable;
use normadb_query::{
    scan_cursor_tx, LookupRequest, QueryRequest, ReplayRequest, ScanRequest, TextRequest,
    TraverseRequest,
};
use normadb_store::{is_missing_object, layout, Manifest};
use normadb_types::{
    AclSetId, Day, EdgeId, ErrorCode, MentionId, NodeId, Permission, Sha256, TargetType, Tx,
    VersionId,
};
use normadb_write::build::SnapshotView;
use normadb_write::commit::{current_state_hash, read_change_rows};
use serde_json::{json, Value};

use super::{pack_json, parse_tx_path, query_params, sha_hex, Reply, St, StrictJson};
use crate::error::{no_commit, ApiError, ApiResult};
use crate::extract::{authorize, AuthHeaders, DbCtx, Need};
use crate::state::HeadState;

pub(super) fn head_json(m: &Manifest, sha: &Sha256) -> Value {
    json!({
        "db_id": m.db_id,
        "tx": m.tx,
        "manifest_sha256": sha_hex(sha),
        "committed_at": m.committed_at,
        "layout_epoch": m.layout_epoch,
        "kind": m.kind,
        "pack": pack_json(&m.pack),
        "settings": m.settings,
        "segments": m.segments.len(),
    })
}

pub(super) async fn head(
    State(st): St,
    Path(db): Path<String>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, &headers, &db, &[Permission::Read], Need::Query).await?;
    let (m, sha) = ctx.db.head().await.map_err(|e| ctx.err(e))?;
    Reply::json(StatusCode::OK, &head_json(&m, &sha), Some(m.tx.get()))
}

/// Checks a read's `assertion_cutoff` (spec 08 §5): absent or `null` is
/// unbounded; a supplied value must be a real `YYYY-MM-DD` date. The JSON
/// decoder already rejects malformed dates and the `DAY_MIN`/`DAY_MAX`
/// sentinels; this also rejects expanded years (`+YYYYYY-MM-DD`), which the
/// published schema does not allow.
pub(super) fn check_cutoff(cutoff: Option<Day>) -> ApiResult<()> {
    let Some(d) = cutoff else {
        return Ok(());
    };
    let (year, _, _) = d.to_ymd();
    if d.is_sentinel() || !(0..=9999).contains(&year) {
        return Err(ApiError::invalid_with(
            "assertion_cutoff must be a YYYY-MM-DD date or null",
            Some("assertion_cutoff"),
            "pass a YYYY-MM-DD date between 0000 and 9999, or null for no cutoff",
        ));
    }
    Ok(())
}

pub(super) async fn query(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, body.headers(), &db, &[Permission::Read], Need::Query).await?;
    let req: QueryRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let _lease = ctx
        .db
        .read_lease(req.tx, req.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .query(&ctx.identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("query", started);
    let tx = resp.pack.context.tx;
    ctx.db.observe_tx(tx);
    let mut body = resp.canonical;
    if let Some(ex) = &resp.explain {
        let ex = serde_json::to_value(ex)
            .map_err(|e| ApiError::new(ErrorCode::Corrupt, e.to_string()))?;
        body.insert("explain", &ex)?;
    }
    Ok(Reply::canonical(&body, Some(tx.get())))
}

pub(super) async fn replay(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(
        &st,
        body.headers(),
        &db,
        &[Permission::Read, Permission::Audit],
        Need::Query,
    )
    .await?;
    let req: ReplayRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.request.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let _lease = ctx
        .db
        .read_lease(req.request.tx, req.request.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    let identity = if ctx.identity.has_permission(Permission::Audit)
        && !ctx.identity.permissions.contains(&Permission::Read)
    {
        let mut owned = ctx.identity.clone();
        owned.permissions.insert(Permission::Read);
        Cow::Owned(owned)
    } else {
        Cow::Borrowed(&ctx.identity)
    };
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .replay(&identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("replay", started);
    let tx = resp.pack.context.tx;
    let mut body = resp.canonical;
    if let Some(m) = resp.matches {
        body.insert("match", &Value::Bool(m))?;
    }
    Ok(Reply::canonical(&body, Some(tx.get())))
}

pub(super) async fn lookup(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, body.headers(), &db, &[Permission::Read], Need::Query).await?;
    let mut req: LookupRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let pinned = if req.tx.is_none() && req.as_of_tx_time.is_none() {
        let state = ctx.db.head_state().await.map_err(|e| ctx.err(e))?;
        state.tx().map(|tx| (state, tx))
    } else {
        None
    };
    let lease_tx = pinned.as_ref().map(|(_, tx)| *tx).or(req.tx);
    let _lease = ctx
        .db
        .read_lease(lease_tx, req.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    if let Some((_, tx)) = &pinned {
        req.tx = Some(*tx);
    }
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .lookup(&ctx.identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("lookup", started);
    let tx = resp.context.tx;
    ctx.db.observe_tx(tx);
    let mut v = serde_json::to_value(&resp)
        .map_err(|e| ctx.err(ApiError::new(ErrorCode::Corrupt, e.to_string())))?;
    if let Some((state, pinned_tx)) = &pinned {
        if *pinned_tx == tx {
            add_state_hashes(&mut v, state.snapshot());
        }
    }
    Reply::jcs(StatusCode::OK, &v, Some(tx.get()))
}

/// Adds `state_hash` (spec 08 §6.5) to every version of a lookup response
/// read at the head `snap`.
fn add_state_hashes(v: &mut Value, snap: &dyn SnapshotView) {
    let Some(results) = v.get_mut("results").and_then(Value::as_array_mut) else {
        return;
    };
    for versions in results
        .iter_mut()
        .filter_map(|r| r.get_mut("versions").and_then(Value::as_array_mut))
    {
        for ver in versions.iter_mut() {
            let Some(id) = ver.get("version_id").and_then(Value::as_u64) else {
                continue;
            };
            if let (Some(h), Value::Object(o)) =
                (current_state_hash(snap, TargetType::Version, id), ver)
            {
                o.insert("state_hash".to_owned(), Value::String(h.to_hex()));
            }
        }
    }
}

pub(super) async fn text(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, body.headers(), &db, &[Permission::Read], Need::Query).await?;
    let req: TextRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let _lease = ctx
        .db
        .read_lease(req.tx, req.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .text(&ctx.identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("text", started);
    ctx.db.observe_tx(resp.context.tx);
    Reply::jcs(StatusCode::OK, &resp, Some(resp.context.tx.get()))
}

pub(super) async fn traverse(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, body.headers(), &db, &[Permission::Read], Need::Query).await?;
    let req: TraverseRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let _lease = ctx
        .db
        .read_lease(req.tx, req.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .traverse(&ctx.identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("traverse", started);
    ctx.db.observe_tx(resp.context.tx);
    Reply::jcs(StatusCode::OK, &resp, Some(resp.context.tx.get()))
}

pub(super) async fn scan(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, body.headers(), &db, &[Permission::Read], Need::Query).await?;
    let req: ScanRequest = body.parse().map_err(|e| ctx.err(e))?;
    check_cutoff(req.assertion_cutoff).map_err(|e| ctx.err(e))?;
    let lease_tx = match (
        req.tx,
        req.as_of_tx_time.is_some(),
        req.page.cursor.as_deref(),
    ) {
        (None, false, Some(c)) => Some(scan_cursor_tx(c).map_err(|e| ctx.err(e))?),
        (tx, _, _) => tx,
    };
    let _lease = ctx
        .db
        .read_lease(lease_tx, req.as_of_tx_time.is_some())
        .await
        .map_err(|e| ctx.err(e))?;
    let started = Instant::now();
    let resp = ctx
        .db
        .engine
        .scan(&ctx.identity, &req)
        .await
        .map_err(|e| ctx.err(e))?;
    ctx.db.record_query("scan", started);
    ctx.db.observe_tx(resp.context.tx);
    Reply::jcs(StatusCode::OK, &resp, Some(resp.context.tx.get()))
}

/// Default and largest page of `GET /changes`.
const CHANGES_DEFAULT_LIMIT: usize = 1000;
const CHANGES_MAX_LIMIT: usize = 10_000;

fn acl_ok(snap: &dyn SnapshotView, acl: AclSetId, labels: &BTreeSet<String>) -> bool {
    snap.acl_set(acl).is_some_and(|s| s.satisfies(labels))
}

fn version_visible(snap: &dyn SnapshotView, v: VersionId, labels: &BTreeSet<String>) -> bool {
    !snap.is_erased(TargetType::Version, v.get())
        && snap
            .version_state(v)
            .is_some_and(|s| acl_ok(snap, s.acl_set_id, labels))
}

/// Whether `labels` allow a version, `None` when it is erased, withdrawn
/// or unknown.
fn version_allowed(
    snap: &dyn SnapshotView,
    v: VersionId,
    labels: &BTreeSet<String>,
) -> Option<bool> {
    if snap.is_erased(TargetType::Version, v.get()) || snap.version_withdrawn(v) {
        return None;
    }
    let state = snap.version_state(v)?;
    Some(acl_ok(snap, state.acl_set_id, labels))
}

/// The nodes a caller's labels withhold, decided once per survivor.
#[derive(Default)]
struct WithheldNodes {
    /// Built (one pass over every node) for the first node without a
    /// version of its own the labels allow.
    redirects: Option<RedirectTable>,
    by_survivor: BTreeMap<NodeId, bool>,
}

impl WithheldNodes {
    /// Whether `labels` withhold node `n`, by the rule of edge scans: the
    /// nodes merged with it have a version, neither erased nor withdrawn,
    /// and the labels allow none.
    fn contains(&mut self, snap: &dyn SnapshotView, n: NodeId, labels: &BTreeSet<String>) -> bool {
        let allowed = |m| {
            snap.versions_of_node(m)
                .filter_map(|v| version_allowed(snap, v, labels))
        };
        if allowed(n).any(|ok| ok) {
            return false;
        }
        let redirects = self
            .redirects
            .get_or_insert_with(|| RedirectTable::of_snapshot(snap));
        let survivor = redirects.resolve(n);
        *self.by_survivor.entry(survivor).or_insert_with(|| {
            let mut class = redirects
                .members(survivor)
                .into_iter()
                .flat_map(allowed)
                .peekable();
            class.peek().is_some() && !class.any(|ok| ok)
        })
    }
}

/// Whether a change-log row is about an item the caller can see at the
/// head (spec 08 §5.5): an edge needs what an edge scan needs, a mention
/// what a mention scan needs of its version and its resolved node.
fn change_visible(
    snap: &dyn SnapshotView,
    row: &ChangeRow,
    labels: &BTreeSet<String>,
    withheld: &mut WithheldNodes,
) -> bool {
    match row.entity.as_str() {
        "version" => VersionId::new(row.id).is_some_and(|v| version_visible(snap, v, labels)),
        "edge" => {
            let Some(id) = EdgeId::new(row.id) else {
                return false;
            };
            let (Some(edge), Some(state)) = (snap.edge_content(id), snap.edge_state(id)) else {
                return false;
            };
            let target = edge.dst_mention;
            let dst = edge
                .dst_node
                .or_else(|| target.and_then(|m| snap.mention_target(m)));
            let anchor = target
                .and_then(|m| snap.mention_content(m))
                .map(|m| m.span.version_id);
            !snap.is_erased(TargetType::Edge, row.id)
                && acl_ok(snap, state.acl_set_id, labels)
                && anchor.is_none_or(|v| version_allowed(snap, v, labels) != Some(false))
                && !withheld.contains(snap, edge.src_node, labels)
                && dst.is_none_or(|n| !withheld.contains(snap, n, labels))
        }
        "mention" => {
            let Some(id) = MentionId::new(row.id) else {
                return false;
            };
            !snap.is_erased(TargetType::Mention, row.id)
                && snap
                    .mention_content(id)
                    .is_some_and(|m| version_visible(snap, m.span.version_id, labels))
                && snap
                    .mention_target(id)
                    .is_none_or(|n| !withheld.contains(snap, n, labels))
        }
        "node" => u32::try_from(row.id)
            .ok()
            .and_then(NodeId::new)
            .is_some_and(|n| snap.node(n).is_some() && !withheld.contains(snap, n, labels)),
        _ => false,
    }
}

/// The change log as one caller reads it at the head.
struct ChangeReader {
    state: HeadState,
    /// `None` for an auditor, who reads every row.
    labels: Option<BTreeSet<String>>,
    withheld: WithheldNodes,
}

impl ChangeReader {
    /// The rows of one commit the caller can see, without the URIs of
    /// erased nodes, as the scrub leaves them.
    fn read(&mut self, mut rows: Vec<ChangeRow>, include_created_by: bool) -> Vec<Value> {
        let Self {
            state,
            labels,
            withheld,
        } = self;
        let snap = state.snapshot();
        if let Some(labels) = labels {
            rows.retain(|r| change_visible(snap, r, labels, withheld));
        }
        for r in &mut rows {
            if names_erased_node(snap, r) {
                r.uri = None;
            }
        }
        let mut out: Vec<Value> = rows.iter().map(change_json).collect();
        if include_created_by {
            for (row, author) in out.iter_mut().zip(created_by(snap, &rows)) {
                if let Value::Object(m) = row {
                    m.insert("created_by".to_owned(), json!(author));
                }
            }
        }
        out
    }
}

fn change_json(r: &ChangeRow) -> Value {
    json!({"tx": r.tx, "seq": r.seq, "op": r.op, "entity": r.entity, "id": r.id,
           "uri": r.uri, "batch_id": r.batch_id, "cause": r.cause})
}

/// Who the canonical rows record as the author of a change of their own.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Author {
    /// A principal: the `created_by` of the version, edge or mention an
    /// `add` creates, or the reviewer of a `review`.
    Principal(String),
    /// The `source.producer` of an item written before format 3, which
    /// stands for its author but need not be the batch's principal.
    Producer(String),
}

impl Author {
    fn of(created_by: Option<&String>, producer: &str) -> Self {
        created_by.map_or_else(
            || Self::Producer(producer.to_owned()),
            |p| Self::Principal(p.clone()),
        )
    }

    fn into_name(self) -> String {
        match self {
            Self::Principal(p) | Self::Producer(p) => p,
        }
    }
}

/// The author the canonical rows record for a change of its own: the
/// author of the version, edge or mention an `add` creates, or the
/// reviewer of a `review` when one principal reviewed the item in that
/// commit; `None` for every other change (state, node, resolution,
/// redirect, erasure and withdrawal rows record no principal).
fn change_author(snap: &dyn SnapshotView, r: &ChangeRow) -> Option<Author> {
    match (r.op.as_str(), r.entity.as_str()) {
        ("add", "version") => VersionId::new(r.id)
            .and_then(|id| snap.version_content(id))
            .map(|v| Author::of(v.created_by.as_ref(), &v.source.producer)),
        ("add", "edge") => EdgeId::new(r.id)
            .and_then(|id| snap.edge_content(id))
            .map(|e| Author::of(e.created_by.as_ref(), &e.source.producer)),
        ("add", "mention") => MentionId::new(r.id)
            .and_then(|id| snap.mention_content(id))
            .map(|m| Author::of(m.created_by.as_ref(), &m.source.producer)),
        ("review", entity) => {
            let target = match entity {
                "version" => TargetType::Version,
                "edge" => TargetType::Edge,
                "mention" => TargetType::Mention,
                _ => return None,
            };
            let reviews = snap.reviews(target, r.id);
            let mut principals = reviews
                .iter()
                .filter(|v| v.tx == r.tx)
                .map(|v| v.principal.as_str());
            let first = principals.next()?;
            principals
                .all(|p| p == first)
                .then(|| Author::Principal(first.to_owned()))
        }
        _ => None,
    }
}

/// The `created_by` of each of `rows`, the changes of one commit a caller
/// may read: a row's own [`change_author`], else the principal of its
/// batch. A batch is one principal's write, so any row of the same batch
/// that records a principal names it for the batch's state, node and
/// other rows; a batch no readable row names stays `None`.
fn created_by(snap: &dyn SnapshotView, rows: &[ChangeRow]) -> Vec<Option<String>> {
    let own: Vec<Option<Author>> = rows.iter().map(|r| change_author(snap, r)).collect();
    let mut batches: BTreeMap<&str, Option<&str>> = BTreeMap::new();
    for (r, a) in rows.iter().zip(&own) {
        if let Some(Author::Principal(p)) = a {
            batches
                .entry(r.batch_id.as_str())
                .and_modify(|seen| {
                    if *seen != Some(p.as_str()) {
                        *seen = None;
                    }
                })
                .or_insert(Some(p.as_str()));
        }
    }
    let batch_principal = |r: &ChangeRow| {
        batches
            .get(r.batch_id.as_str())
            .copied()
            .flatten()
            .map(str::to_owned)
    };
    rows.iter()
        .zip(own.iter().cloned())
        .map(|(r, a)| a.map(Author::into_name).or_else(|| batch_principal(r)))
        .collect()
}

pub(super) async fn changes(
    State(st): St,
    Path(db): Path<String>,
    RawQuery(raw): RawQuery,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, &headers, &db, &[Permission::Read], Need::Query).await?;
    let mut from_tx: u64 = 0;
    let mut limit = CHANGES_DEFAULT_LIMIT;
    let mut include_created_by = false;
    for (k, v) in query_params(raw.as_deref()) {
        match k {
            "include_created_by" => {
                include_created_by = match v {
                    "true" => true,
                    "false" => false,
                    _ => {
                        return Err(ctx.err(ApiError::invalid(format!(
                            "include_created_by must be true or false, not {v:?}"
                        ))))
                    }
                };
            }
            "from_tx" => {
                from_tx = v
                    .parse()
                    .map_err(|_| ctx.err(ApiError::invalid(format!("bad from_tx {v:?}"))))?;
            }
            "limit" => {
                limit = v
                    .parse()
                    .ok()
                    .filter(|n| (1..=CHANGES_MAX_LIMIT).contains(n))
                    .ok_or_else(|| {
                        ctx.err(ApiError::invalid(format!(
                            "limit must be 1 to {CHANGES_MAX_LIMIT}"
                        )))
                    })?;
            }
            other => {
                return Err(ctx.err(ApiError::invalid(format!(
                    "unknown query parameter {other:?}"
                ))))
            }
        }
    }
    read_changes(&ctx, from_tx, limit, include_created_by)
        .await
        .map_err(|e| ctx.err(e))
}

pub(super) async fn read_changes(
    ctx: &DbCtx,
    from_tx: u64,
    limit: usize,
    include_created_by: bool,
) -> ApiResult<Reply> {
    let state = ctx.db.head_state().await?;
    let head_tx = state.tx().ok_or_else(|| no_commit(&ctx.db.name))?;
    let audit = ctx.identity.has_permission(Permission::Audit);
    let mut reader = ChangeReader {
        state: state.clone(),
        labels: (!audit).then(|| ctx.identity.labels.clone()),
        withheld: WithheldNodes::default(),
    };
    let mut out: Vec<Value> = Vec::new();
    let mut next = from_tx.min(head_tx.get());
    let mut t = from_tx.saturating_add(1);
    while t <= head_tx.get() && out.len() < limit {
        let Some(tx) = Tx::new(t) else {
            t += 1;
            continue;
        };
        if let Some(rows) = read_change_rows(&ctx.db.store, tx, state.snapshot()).await? {
            let read = tokio::task::spawn_blocking(move || {
                let page = reader.read(rows, include_created_by);
                (reader, page)
            });
            let (back, page) = read.await.map_err(|e| {
                ApiError::new(
                    ErrorCode::Unavailable,
                    format!("cannot read the change log: {e}"),
                )
            })?;
            reader = back;
            out.extend(page);
        }
        next = t;
        t += 1;
    }
    Reply::json(
        StatusCode::OK,
        &json!({"changes": out, "next_from_tx": next, "head_tx": head_tx}),
        Some(head_tx.get()),
    )
}

pub(super) async fn manifest(
    State(st): St,
    Path((db, tx)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, &headers, &db, &[Permission::Audit], Need::Query).await?;
    let tx = parse_tx_path(&tx).map_err(|e| ctx.err(e))?;
    let bytes = ctx
        .db
        .store
        .client()
        .get_opt(&layout::manifest_path(tx))
        .await
        .map_err(|e| ctx.err(e))?
        .ok_or_else(|| ctx.err(ApiError::not_found(format!("no manifest for commit {tx}"))))?;
    Ok(Reply::raw_json(bytes, Some(tx.get())))
}

pub(super) async fn view(
    State(st): St,
    Path((db, tx)): Path<(String, String)>,
    headers: AuthHeaders,
) -> ApiResult<Reply> {
    let ctx = authorize(&st, &headers, &db, &[Permission::Audit], Need::Query).await?;
    let tx = parse_tx_path(&tx).map_err(|e| ctx.err(e))?;
    let view = ctx.db.store.read_view(tx).await.map_err(|e| {
        if is_missing_object(&e) {
            ctx.err(ApiError::not_found(format!("no manifest for commit {tx}")))
        } else {
            ctx.err(e)
        }
    })?;
    Reply::jcs(StatusCode::OK, &view, Some(tx.get()))
}
