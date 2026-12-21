//! The change log `changes/<tx>.parquet` (spec 03 §9) and the external
//! view `views/<tx>.json` (spec 02 §9).

use crate::build::segment::load_wal_data;
use crate::build::{SegmentData, SnapshotView};
use bytes::Bytes;
use normadb_canonical::{
    batches_to_rows, rows_to_batch, CanonicalFormat, ChangeRow, FileWriteMeta, ParquetFormat,
};
use normadb_store::records::to_record_bytes;
use normadb_store::{is_missing_object, layout, DatabaseStore, Manifest, ViewDocument};
use normadb_types::{BatchId, CommitKind, DbId, NormaError, Result, SegmentId, Sha256, Tx};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Whether a commit of this kind commits batches, and so has a change log.
#[must_use]
pub(crate) const fn has_changes(kind: CommitKind) -> bool {
    matches!(
        kind,
        CommitKind::Ingest | CommitKind::State | CommitKind::Erase | CommitKind::Rollback
    )
}

/// The `cause` of every change of a commit of this kind that no trigger
/// made.
#[must_use]
pub(crate) const fn cause_of(kind: CommitKind) -> &'static str {
    match kind {
        CommitKind::Rollback => "rollback",
        _ => "request",
    }
}

/// One change before `seq` is assigned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChangeEntry {
    pub(crate) op: &'static str,
    pub(crate) entity: &'static str,
    pub(crate) id: u64,
    pub(crate) uri: Option<String>,
    pub(crate) batch_id: String,
    pub(crate) cause: String,
}

/// Collects the changes of one commit in a fixed order.
#[derive(Clone, Debug, Default)]
pub(crate) struct ChangeLog {
    pub(crate) entries: Vec<ChangeEntry>,
}

impl ChangeLog {
    pub(crate) fn push(
        &mut self,
        op: &'static str,
        entity: &'static str,
        id: u64,
        uri: Option<String>,
        batch_id: &str,
        cause: &str,
    ) {
        self.entries.push(ChangeEntry {
            op,
            entity,
            id,
            uri,
            batch_id: batch_id.to_owned(),
            cause: cause.to_owned(),
        });
    }

    /// Records the rows of a segment: content as `add`, state rows of
    /// pre-existing items as `state` / `resolve` / `redirect`, reviews,
    /// erasures and withdrawals. `post` supplies node URIs.
    pub(crate) fn record_segment(
        &mut self,
        d: &SegmentData,
        post: &dyn SnapshotView,
        batch_id: &str,
        cause: &str,
    ) {
        let node_uri = |n: normadb_types::NodeId| post.node(n).map(|e| e.row.uri.clone());
        self.entries.reserve(
            d.nodes.len()
                + d.versions.len()
                + d.edges.len()
                + d.mentions.len()
                + d.version_state.len()
                + d.edge_state.len()
                + d.mention_state.len()
                + d.node_state.len()
                + d.reviews.len()
                + d.erasures.len(),
        );
        for n in &d.nodes {
            self.push(
                "add",
                "node",
                u64::from(n.node_id.get()),
                Some(n.uri.clone()),
                batch_id,
                cause,
            );
        }
        for v in &d.versions {
            self.push(
                "add",
                "version",
                v.version_id.get(),
                node_uri(v.node_id),
                batch_id,
                cause,
            );
        }
        for e in &d.edges {
            self.push(
                "add",
                "edge",
                e.edge_id.get(),
                node_uri(e.src_node),
                batch_id,
                cause,
            );
        }
        for m in &d.mentions {
            self.push("add", "mention", m.mention_id.get(), None, batch_id, cause);
        }
        let new_v: std::collections::BTreeSet<_> =
            d.versions.iter().map(|v| v.version_id).collect();
        let new_e: std::collections::BTreeSet<_> = d.edges.iter().map(|e| e.edge_id).collect();
        let new_m: std::collections::BTreeSet<_> =
            d.mentions.iter().map(|m| m.mention_id).collect();
        for s in d
            .version_state
            .iter()
            .filter(|s| !new_v.contains(&s.version_id))
        {
            let uri = post
                .version_content(s.version_id)
                .and_then(|r| node_uri(r.node_id));
            self.push(
                state_op(s.correction.as_deref()),
                "version",
                s.version_id.get(),
                uri,
                &s.batch_id,
                cause,
            );
        }
        for s in d.edge_state.iter().filter(|s| !new_e.contains(&s.edge_id)) {
            let uri = post
                .edge_content(s.edge_id)
                .and_then(|r| node_uri(r.src_node));
            self.push(
                state_op(s.correction.as_deref()),
                "edge",
                s.edge_id.get(),
                uri,
                &s.batch_id,
                cause,
            );
        }
        for s in d
            .mention_state
            .iter()
            .filter(|s| !new_m.contains(&s.mention_id))
        {
            self.push(
                "resolve",
                "mention",
                s.mention_id.get(),
                None,
                &s.batch_id,
                cause,
            );
        }
        for s in &d.node_state {
            self.push(
                "redirect",
                "node",
                u64::from(s.node_id.get()),
                node_uri(s.node_id),
                &s.batch_id,
                cause,
            );
        }
        for r in &d.reviews {
            if let Some(entity) = entity_name(&r.target_type) {
                self.push("review", entity, r.target_id, None, batch_id, cause);
            }
        }
        for e in &d.erasures {
            if let Some(entity) = entity_name(&e.target_type) {
                self.push("erase", entity, e.target_id, None, batch_id, cause);
            }
        }
    }

    /// Records the rows `d` of the write-ahead log entry of commit `m`
    /// (spec 03 §9.1). Content rows carry no `batch_id`, so each is
    /// attributed to the batch of the state row that created its item in the
    /// entry; a node to the batch of its first version or edge created
    /// there; a review to the batch of its target's state row there;
    /// anything else to the least batch of the commit. A pure function of
    /// the manifest and the entry's rows (and the node URIs of `post`), so a
    /// missing change log is recovered byte for byte, unless it holds the
    /// `withdraw` rows of a rollback: no row of the entry names those items.
    pub(crate) fn record_wal(&mut self, m: &Manifest, d: &SegmentData, post: &dyn SnapshotView) {
        let cause = cause_of(m.kind);
        let mut versions: BTreeMap<u64, &str> = BTreeMap::new();
        let mut edges: BTreeMap<u64, &str> = BTreeMap::new();
        let mut mentions: BTreeMap<u64, &str> = BTreeMap::new();
        for s in &d.version_state {
            versions.entry(s.version_id.get()).or_insert(&s.batch_id);
        }
        for s in &d.edge_state {
            edges.entry(s.edge_id.get()).or_insert(&s.batch_id);
        }
        for s in &d.mention_state {
            mentions.entry(s.mention_id.get()).or_insert(&s.batch_id);
        }
        let fallback = m.batches.iter().map(BatchId::as_str).min().unwrap_or("");
        let mut nodes: BTreeMap<u32, &str> = BTreeMap::new();
        for v in &d.versions {
            if let Some(b) = versions.get(&v.version_id.get()) {
                nodes.entry(v.node_id.get()).or_insert(b);
            }
        }
        for e in &d.edges {
            if let Some(b) = edges.get(&e.edge_id.get()) {
                nodes.entry(e.src_node.get()).or_insert(b);
            }
        }
        let node_uri = |n: normadb_types::NodeId| post.node(n).map(|e| e.row.uri.clone());
        for n in &d.nodes {
            let b = nodes.get(&n.node_id.get()).copied().unwrap_or(fallback);
            self.push(
                "add",
                "node",
                u64::from(n.node_id.get()),
                Some(n.uri.clone()),
                b,
                cause,
            );
        }
        for v in &d.versions {
            let b = versions
                .get(&v.version_id.get())
                .copied()
                .unwrap_or(fallback);
            self.push(
                "add",
                "version",
                v.version_id.get(),
                node_uri(v.node_id),
                b,
                cause,
            );
        }
        for e in &d.edges {
            let b = edges.get(&e.edge_id.get()).copied().unwrap_or(fallback);
            self.push(
                "add",
                "edge",
                e.edge_id.get(),
                node_uri(e.src_node),
                b,
                cause,
            );
        }
        for m in &d.mentions {
            let b = mentions
                .get(&m.mention_id.get())
                .copied()
                .unwrap_or(fallback);
            self.push("add", "mention", m.mention_id.get(), None, b, cause);
        }
        let mut states = Self::default();
        let content = SegmentData {
            version_state: d.version_state.clone(),
            edge_state: d.edge_state.clone(),
            mention_state: d.mention_state.clone(),
            node_state: d.node_state.clone(),
            versions: d.versions.clone(),
            edges: d.edges.clone(),
            mentions: d.mentions.clone(),
            ..SegmentData::default()
        };
        states.record_segment(&content, post, fallback, cause);
        self.entries
            .extend(states.entries.into_iter().filter(|e| e.op != "add"));
        for r in &d.reviews {
            if let Some(entity) = entity_name(&r.target_type) {
                let b = match entity {
                    "version" => versions.get(&r.target_id),
                    "edge" => edges.get(&r.target_id),
                    "mention" => mentions.get(&r.target_id),
                    _ => None,
                }
                .copied()
                .unwrap_or(fallback);
                self.push("review", entity, r.target_id, None, b, cause);
            }
        }
        for e in &d.erasures {
            if let Some(entity) = entity_name(&e.target_type) {
                self.push("erase", entity, e.target_id, None, fallback, cause);
            }
        }
    }

    /// The rows with `seq` assigned in insertion order; without `uris`
    /// (`changelog_uris = false`, W9) every `uri` is null.
    pub(crate) fn rows(&self, tx: Tx, uris: bool) -> Vec<ChangeRow> {
        self.entries
            .iter()
            .zip(0u32..)
            .map(|(e, seq)| ChangeRow {
                tx,
                seq,
                op: e.op.to_owned(),
                entity: e.entity.to_owned(),
                id: e.id,
                uri: e.uri.clone().filter(|_| uris),
                batch_id: e.batch_id.clone(),
                cause: e.cause.clone(),
            })
            .collect()
    }
}

#[inline]
fn entity_name(t: &str) -> Option<&'static str> {
    match t {
        "version" => Some("version"),
        "edge" => Some("edge"),
        "mention" => Some("mention"),
        "node" => Some("node"),
        "node_attrs" => Some("node_attrs"),
        _ => None,
    }
}

/// The change rows of the write-ahead log commit `manifest` whose entry
/// holds `wal_data`, at a state `snap` that knows every node the rows
/// reference (spec 03 §9.1). The committer writes exactly these rows to
/// `changes/<tx>.parquet`; a reader that finds the file missing after a
/// crash between the manifest create and the change-log write derives the
/// same rows from `wal/<id>.parquet`. The log of a rollback that withdraws
/// items holds more, and is durable before its manifest is created.
#[must_use]
pub fn derive_changes_from_wal(
    manifest: &Manifest,
    wal_data: &SegmentData,
    snap: &dyn SnapshotView,
) -> Vec<ChangeRow> {
    let mut log = ChangeLog::default();
    log.record_wal(manifest, wal_data, snap);
    log.rows(manifest.tx, manifest.settings.changelog_uris)
}

/// Derives the change rows of commit `tx` from its stored WAL entry, as
/// the committer derived them. `Ok(None)` when `tx` has no manifest or its
/// manifest names no WAL entry for `tx`; `corrupt` when the manifest names
/// a WAL entry for `tx` but the entry's file is missing.
///
/// # Errors
///
/// Store errors, `corrupt` when the WAL entry is missing or invalid, and
/// the errors of [`load_wal_data`].
pub async fn stored_wal_changes(
    store: &DatabaseStore,
    tx: Tx,
    snap: &dyn SnapshotView,
) -> Result<Option<(Arc<Manifest>, SegmentId, Vec<ChangeRow>)>> {
    let (manifest, _) = match store.read_manifest_arc(tx).await {
        Ok(manifest) => manifest,
        Err(e) if is_missing_object(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(entry) = manifest.wal.iter().find(|w| w.tx == tx) else {
        return Ok(None);
    };
    let wal_id = entry.id;
    let data = match load_wal_data(store, entry).await {
        Ok(data) => data,
        Err(e) if is_missing_object(&e) => {
            return Err(NormaError::corrupt(format!(
                "{} and the WAL entry {wal_id} for commit {tx} are both missing",
                layout::change_path(tx)
            )));
        }
        Err(e) => return Err(e),
    };
    let rows = derive_changes_from_wal(&manifest, &data, snap);
    Ok(Some((manifest, wal_id, rows)))
}

/// The change rows of commit `tx`: `changes/<tx>.parquet`, or the rows
/// derived from the commit's WAL entry when that file is missing or does
/// not parse (see [`stored_wal_changes`]). `Ok(None)` when neither exists,
/// and for a commit that changes nothing: a file there was written for a
/// commit that was never published, before this one took its `tx`.
///
/// # Errors
///
/// The parse error of the change log when no WAL entry stands in for it,
/// the errors of [`stored_wal_changes`], and store errors.
pub async fn read_change_rows(
    store: &DatabaseStore,
    tx: Tx,
    snap: &dyn SnapshotView,
) -> Result<Option<Vec<ChangeRow>>> {
    let path = layout::change_path(tx);
    let (header, bytes) = futures::join!(
        store.read_manifest_header(tx),
        store.client().get_opt(&path)
    );
    match header {
        Ok((m, _)) if has_changes(m.kind) => {}
        Ok(_) => return Ok(None),
        Err(e) if is_missing_object(&e) => return Ok(None),
        Err(e) => return Err(e),
    }
    let Some(bytes) = bytes? else {
        return Ok(stored_wal_changes(store, tx, snap)
            .await?
            .map(|(_, _, rows)| rows));
    };
    let parsed = ParquetFormat::new()
        .scan(&bytes, None, None)
        .and_then(|batches| batches_to_rows(&batches));
    match parsed {
        Ok(rows) => Ok(Some(rows)),
        Err(e) => match stored_wal_changes(store, tx, snap).await? {
            Some((_, _, rows)) => Ok(Some(rows)),
            None => Err(e.into()),
        },
    }
}

/// Encodes change rows as the bytes of `changes/<tx>.parquet`.
///
/// # Errors
///
/// When the rows cannot be encoded.
pub fn encode_change_rows(db_id: DbId, rows: &[ChangeRow]) -> Result<Bytes> {
    let batch = rows_to_batch(rows)?;
    let bytes = ParquetFormat::new().write_table(
        &FileWriteMeta::changes(db_id),
        batch.schema(),
        &[batch],
    )?;
    Ok(bytes)
}

/// Encodes the change log of commit `tx` as the bytes of
/// `changes/<tx>.parquet`, with node URIs only when `uris`
/// (`changelog_uris`). The encoding is deterministic, so the bytes can be
/// written more than once (see [`put_change_log`]).
pub(crate) fn encode_change_log(db_id: DbId, tx: Tx, log: &ChangeLog, uris: bool) -> Result<Bytes> {
    let rows = log.rows(tx, uris);
    let batch = rows_to_batch(&rows)?;
    let bytes = ParquetFormat::new().write_table(
        &FileWriteMeta::changes(db_id),
        batch.schema(),
        &[batch],
    )?;
    Ok(bytes)
}

/// Writes already encoded change-log `bytes` to `changes/<tx>.parquet`.
/// Written before the manifest create; a file left by a writer that lost
/// the race for `tx` is garbage and is replaced. `Bytes` clones are
/// reference-counted, so re-asserting the file after the create does not
/// re-encode it.
pub(crate) async fn put_change_log(store: &DatabaseStore, tx: Tx, bytes: Bytes) -> Result<()> {
    store
        .client()
        .put_overwrite(&layout::change_path(tx), bytes)
        .await
}

/// Writes change-log `bytes` to `changes/<tx>.parquet` best-effort, for a
/// WAL commit whose rows can be derived again from its WAL entry.
pub(crate) async fn put_change_log_best_effort(
    store: &DatabaseStore,
    tx: Tx,
    bytes: Bytes,
) -> Result<()> {
    store
        .client()
        .put_overwrite_best_effort(&layout::change_path(tx), bytes)
        .await
}

/// The canonical bytes of the view of `manifest` (hash `sha`).
///
/// # Errors
///
/// As [`jcs::to_jcs_bytes`].
pub(crate) fn encode_view_bytes(manifest: &Manifest, sha: Sha256) -> Result<Bytes> {
    let view = ViewDocument::from_manifest(manifest, sha);
    Ok(Bytes::from(to_record_bytes(&view)?))
}

/// Writes already encoded `views/<tx>.json` best-effort: create-if-absent,
/// overwriting a damaged or conflicting file left by a loser.
///
/// # Errors
///
/// Store errors.
pub(crate) async fn put_view_bytes(store: &DatabaseStore, tx: Tx, bytes: Bytes) -> Result<()> {
    let path = layout::view_path(tx);
    let sha256 = Sha256::digest(&bytes);
    if !store
        .client()
        .put_if_absent_best_effort(&path, bytes.clone())
        .await?
    {
        let existing = store.client().get(&path).await?;
        if Sha256::digest(&existing) != sha256 {
            store
                .client()
                .put_overwrite_best_effort(&path, bytes)
                .await?;
        }
    }
    Ok(())
}

/// Writes `views/<tx>.json` for a committed manifest. Called only after the
/// manifest create succeeded, so a loser never blocks a winner; a stale
/// view left by a loser is replaced.
pub(crate) async fn write_view(
    store: &DatabaseStore,
    manifest: &Manifest,
    sha: Sha256,
) -> Result<()> {
    let bytes = encode_view_bytes(manifest, sha)?;
    put_view_bytes(store, manifest.tx, bytes).await
}

/// The change-log `op` of a version or edge state row (spec 03 §9):
/// `correct` when it carries a non-empty `correction` note, else `state`.
pub(crate) fn state_op(correction: Option<&str>) -> &'static str {
    if crate::commit::context::has_correction(correction) {
        ChangeRow::OP_CORRECT
    } else {
        ChangeRow::OP_STATE
    }
}
