//! Batches (spec 08 §6): open, add change sets, upload them as chunked
//! NDJSON, build or commit, and poll until the batch is `committed` or
//! `rejected`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Method;
use serde::Serialize;
use serde_json::Value;

use crate::changeset::ChangeSet;
use crate::error::{ErrorKind, NormaError, Result};
use crate::reads::BoxFuture;
use crate::transport::{Body, Call, Safety};
use crate::validate::Problems;
use crate::view::DbTarget;
use normadb_protocol::{
    BatchState, BatchStatus, CommitOutcome, InputPassage, InputTable, ItemRef, OpenBatchRequest,
};

/// Options of a batch session.
#[derive(Clone, Debug)]
pub struct BatchOptions {
    /// Upper bound on the NDJSON body of one upload request. Default 8 MiB.
    pub max_upload_bytes: usize,
    /// Delay between status polls. Default 200 ms.
    pub poll_interval: Duration,
    /// Give up waiting after this long (the batch keeps going). Default 10 min.
    pub wait_timeout: Duration,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            max_upload_bytes: 8 * 1024 * 1024,
            poll_interval: Duration::from_millis(200),
            wait_timeout: Duration::from_secs(600),
        }
    }
}

/// `db.batch(producer)` being built: opens the batch when sent or
/// awaited, or opens, fills and commits it with [`run`](Self::run).
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct BatchOpen<'a> {
    db: &'a Arc<DbTarget>,
    req: OpenBatchRequest,
    opts: BatchOptions,
}

impl<'a> BatchOpen<'a> {
    pub(crate) fn new(db: &'a Arc<DbTarget>, producer: String) -> Self {
        Self {
            db,
            req: OpenBatchRequest::new(producer),
            opts: BatchOptions::default(),
        }
    }

    /// Sets the producer's version.
    pub fn producer_version(mut self, version: impl Into<String>) -> Self {
        self.req.producer_version = Some(version.into());
        self
    }

    /// Sets the batch note.
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.req.note = Some(note.into());
        self
    }

    /// Opens an import batch (admin permission): K7 lets new versions,
    /// edges and mentions start `rejected`.
    pub fn import(mut self, on: bool) -> Self {
        self.req.import = on;
        self
    }

    /// Sets the upload chunk size and polling of the session.
    pub fn options(mut self, opts: BatchOptions) -> Self {
        self.opts = opts;
        self
    }

    /// `POST /batches`: opens the batch.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty producer; API errors.
    pub async fn send(self) -> Result<BatchSession> {
        if self.req.producer.trim().is_empty() {
            return Err(NormaError::invalid("batch: producer is required"));
        }
        #[derive(serde::Deserialize)]
        struct Opened {
            batch_id: String,
        }
        let call = Call::write(
            Method::POST,
            self.db.path(&["/batches"]),
            Body::json(&self.req)?,
        );
        let o: Opened = self.db.call(call).await?.data;
        Ok(BatchSession::new(
            Arc::clone(self.db),
            o.batch_id,
            self.opts,
        ))
    }

    /// Opens the batch, lets `fill` add change sets, then commits it and
    /// waits for the result. When `fill` fails the batch is discarded (best
    /// effort: an undiscarded batch is never committed and expires) and its
    /// error returned.
    ///
    /// # Errors
    ///
    /// `fill`'s error, a rejected batch, a timeout, API errors. A batch
    /// whose commit failed ([`ErrorKind::BatchCommitFailed`]) is kept:
    /// attach the error's `batch_id` to commit it again or discard it.
    pub async fn run<E, F>(self, fill: F) -> std::result::Result<CommitOutcome, E>
    where
        E: From<NormaError>,
        F: AsyncFnOnce(&mut BatchSession) -> std::result::Result<(), E>,
    {
        let mut b = self.send().await?;
        if let Err(e) = fill(&mut b).await {
            let _best_effort_discard = b.discard().await;
            return Err(e);
        }
        Ok(b.commit().await?)
    }
}

impl<'a> std::future::IntoFuture for BatchOpen<'a> {
    type Output = Result<BatchSession>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

/// A batch being written. Change sets are checked as they are added and
/// buffered locally until [`flush`](Self::flush) (called by `commit` and
/// `build`). Refs are unique across the batch, and a span may name a
/// version of an earlier change set of the same batch.
#[derive(Debug)]
pub struct BatchSession {
    db: Arc<DbTarget>,
    path: String,
    batch_id: String,
    opts: BatchOptions,
    pending: BTreeMap<InputTable, Vec<Value>>,
    counts: BTreeMap<InputTable, usize>,
    texts: BTreeMap<String, Vec<u8>>,
    edges: BTreeSet<String>,
    mentions: BTreeSet<String>,
    last_status: Option<BatchStatus>,
}

impl BatchSession {
    pub(crate) fn new(db: Arc<DbTarget>, batch_id: String, opts: BatchOptions) -> Self {
        Self {
            path: db.path(&["/batches/", &crate::transport::enc(&batch_id)]),
            db,
            batch_id,
            opts,
            pending: BTreeMap::new(),
            counts: BTreeMap::new(),
            texts: BTreeMap::new(),
            edges: BTreeSet::new(),
            mentions: BTreeSet::new(),
            last_status: None,
        }
    }

    /// The batch ID (also its idempotency key).
    #[must_use]
    #[inline]
    pub fn batch_id(&self) -> &str {
        &self.batch_id
    }

    /// The last status received, if any.
    #[must_use]
    #[inline]
    pub fn last_status(&self) -> Option<&BatchStatus> {
        self.last_status.as_ref()
    }

    /// Number of records added to each table (uploaded or pending).
    #[must_use]
    pub fn record_counts(&self) -> BTreeMap<&'static str, usize> {
        self.counts.iter().map(|(t, n)| (t.name(), *n)).collect()
    }

    /// Number of records not yet uploaded.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending.values().map(Vec::len).sum()
    }

    /// The NDJSON lines pending for `table` (what `flush` would upload).
    ///
    /// # Errors
    ///
    /// `decode` if a record cannot be encoded.
    pub fn pending_ndjson(&self, table: InputTable) -> Result<String> {
        let mut out = Vec::new();
        for v in self.pending.get(&table).into_iter().flatten() {
            write_ndjson_line(&mut out, v)?;
        }
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    /// Adds the rows of `changes` to the batch. Inline passages become
    /// `passages` rows of their version.
    ///
    /// # Errors
    ///
    /// The set's own errors; `invalid_request` once a commit of the batch
    /// failed (commit it again or discard it), for a ref already used in
    /// the batch, a span over an unknown ref, or members a batch cannot
    /// carry (`expected_head_tx`, `state_note`, `expect_state_hash`).
    pub fn add_changeset(&mut self, changes: &ChangeSet) -> Result<()> {
        if self
            .last_status
            .as_ref()
            .is_some_and(BatchStatus::commit_failed)
        {
            return Err(NormaError::invalid(format!(
                "a commit of batch {} failed; commit it again or discard it",
                self.batch_id
            )));
        }
        let req = changes.request();
        let mut p = Problems::default();
        if changes.is_empty() {
            p.push("required", "the change set adds no row".to_owned());
        }
        if req.expected_head_tx.is_some() {
            p.push("batch", "a batch has no expected_head_tx".to_owned());
        }
        for (i, v) in req.versions.iter().enumerate() {
            let r = v.version.reference.as_deref().unwrap_or_default();
            if self.texts.contains_key(r) {
                p.push(
                    "duplicate_ref",
                    format!("versions[{i}]: duplicate ref {r:?}"),
                );
            }
        }
        for (i, e) in req.edges.iter().enumerate() {
            let r = e.reference.as_deref().unwrap_or_default();
            if self.edges.contains(r) {
                p.push("duplicate_ref", format!("edges[{i}]: duplicate ref {r:?}"));
            }
        }
        for (i, m) in req.mentions.iter().enumerate() {
            let r = m.reference.as_deref().unwrap_or_default();
            if self.mentions.contains(r) {
                p.push(
                    "duplicate_ref",
                    format!("mentions[{i}]: duplicate ref {r:?}"),
                );
            }
        }
        for (i, c) in req.state_changes.iter().enumerate() {
            if c.state_note.is_some() || c.expect_state_hash.is_some() {
                p.push(
                    "batch",
                    format!("state_changes[{i}]: a batch has no state_note or expect_state_hash"),
                );
            }
        }
        p.extend(changes.span_problems(|r| {
            changes
                .version_text(r)
                .or_else(|| self.texts.get(r).map(Vec::as_slice))
        }));
        p.finish("change set")?;
        self.stage(changes)
    }

    fn stage(&mut self, changes: &ChangeSet) -> Result<()> {
        let req = changes.request();
        let mut rows: Vec<(InputTable, Value)> = Vec::with_capacity(req.row_count());
        let mut push = |table, row: Value| rows.push((table, row));
        for n in &req.nodes {
            push(InputTable::Nodes, to_value(n)?);
        }
        for v in &req.versions {
            push(InputTable::Versions, to_value(&v.version)?);
        }
        for v in &req.versions {
            let r = v.version.reference.clone().unwrap_or_default();
            let total = u32::try_from(v.version.text.as_deref().unwrap_or_default().len())
                .unwrap_or(u32::MAX);
            for (j, x) in v.passages.iter().enumerate() {
                let start = x.byte_start.unwrap_or(0);
                let seq = x
                    .seq
                    .unwrap_or_else(|| u32::try_from(j).unwrap_or(u32::MAX));
                let mut row = InputPassage::new(
                    ItemRef::local(r.clone()),
                    seq,
                    start,
                    x.byte_len.unwrap_or_else(|| total.saturating_sub(start)),
                );
                row.vectors.clone_from(&x.vectors);
                push(InputTable::Passages, to_value(&row)?);
            }
        }
        for x in &req.passages {
            push(InputTable::Passages, to_value(x)?);
        }
        for x in &req.vectors {
            push(InputTable::Vectors, to_value(x)?);
        }
        for x in &req.edges {
            push(InputTable::Edges, to_value(x)?);
        }
        for x in &req.mentions {
            push(InputTable::Mentions, to_value(x)?);
        }
        for x in &req.state_changes {
            push(InputTable::StateChanges, to_value(&x.change)?);
        }
        for x in &req.reviews {
            push(InputTable::Reviews, to_value(x)?);
        }
        for x in &req.resolutions {
            push(InputTable::Resolutions, to_value(x)?);
        }
        for x in &req.redirects {
            push(InputTable::Redirects, to_value(x)?);
        }
        for x in &req.erasures {
            push(InputTable::Erasures, to_value(x)?);
        }
        for (table, row) in rows {
            self.pending.entry(table).or_default().push(row);
            *self.counts.entry(table).or_default() += 1;
        }
        for v in &req.versions {
            let r = v.version.reference.clone().unwrap_or_default();
            let text = v.version.text.clone().unwrap_or_default();
            self.texts.insert(r, text.into_bytes());
        }
        self.edges
            .extend(req.edges.iter().filter_map(|e| e.reference.clone()));
        self.mentions
            .extend(req.mentions.iter().filter_map(|m| m.reference.clone()));
        Ok(())
    }

    /// Uploads every pending record, one or more NDJSON requests per table,
    /// in staging order. A failed upload keeps the unsent records, so
    /// `flush` can be retried.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn flush(&mut self) -> Result<()> {
        for table in InputTable::ALL {
            let Some(rows) = self.pending.remove(&table) else {
                continue;
            };
            let mut sent = 0usize;
            let mut chunk = Vec::new();
            let mut chunk_rows = 0usize;
            let mut line = Vec::new();
            let mut result = Ok(());
            for v in &rows {
                line.clear();
                write_ndjson_line(&mut line, v)?;
                if !chunk.is_empty()
                    && chunk.len().saturating_add(line.len()) > self.opts.max_upload_bytes
                {
                    if let Err(e) = self.upload(table, std::mem::take(&mut chunk)).await {
                        result = Err(e);
                        break;
                    }
                    sent += chunk_rows;
                    chunk_rows = 0;
                }
                chunk.extend_from_slice(&line);
                chunk_rows += 1;
            }
            if result.is_ok() && !chunk.is_empty() {
                result = self.upload(table, chunk).await;
                if result.is_ok() {
                    sent += chunk_rows;
                }
            }
            if let Err(e) = result {
                self.pending
                    .insert(table, rows.into_iter().skip(sent).collect());
                return Err(e);
            }
        }
        Ok(())
    }

    async fn upload(&self, table: InputTable, ndjson: Vec<u8>) -> Result<()> {
        let body = Body::Bytes {
            bytes: ndjson,
            content_type: "application/x-ndjson",
        };
        let path = crate::transport::join(&self.path, &["/records/", table.name()]);
        self.db
            .transport
            .send(&Call::write(Method::PUT, path, body))
            .await?;
        Ok(())
    }

    /// `GET /batches/{id}`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn status(&mut self) -> Result<BatchStatus> {
        let s: BatchStatus = self.db.call(Call::get(self.path.clone())).await?.data;
        self.last_status = Some(s.clone());
        Ok(s)
    }

    /// Posts `/commit` or `/build`: repeating either returns the batch's
    /// state again, so both are retried like reads.
    async fn advance(&mut self, step: &str) -> Result<BatchStatus> {
        self.flush().await?;
        let path = crate::transport::join(&self.path, &[step]);
        let call = Call::new(Method::POST, path, Safety::Read).body(Body::empty_object());
        Ok(self.db.call(call).await?.data)
    }

    /// Flushes, commits, and polls until the batch is `committed`,
    /// `rejected` or [`commit_failed`](BatchStatus::commit_failed),
    /// returning that status without failing on the last two.
    ///
    /// # Errors
    ///
    /// `timeout` after `wait_timeout`; API errors.
    pub async fn commit_status(&mut self) -> Result<BatchStatus> {
        let first = self.advance("/commit").await?;
        self.wait_for(first, |s| {
            matches!(s.state, BatchState::Committed | BatchState::Rejected) || s.commit_failed()
        })
        .await
    }

    /// Flushes, commits and waits for the [`CommitOutcome`].
    ///
    /// # Errors
    ///
    /// A [`BatchRejected`](crate::ErrorKind::BatchRejected) error with every
    /// violation when the batch is rejected; a
    /// [`BatchCommitFailed`](crate::ErrorKind::BatchCommitFailed) error when
    /// the commit failed for a reason that is not the batch's own: its rows
    /// stay uploaded, and calling `commit` again never writes them twice;
    /// `timeout`; API errors.
    pub async fn commit(&mut self) -> Result<CommitOutcome> {
        let s = self.commit_status().await?;
        outcome(s)
    }

    /// Flushes, then builds the batch without committing it (for an
    /// overlay, spec 08 §7) and waits for the build to finish.
    ///
    /// # Errors
    ///
    /// `timeout`; API errors.
    pub async fn build(&mut self) -> Result<BatchStatus> {
        let first = self.advance("/build").await?;
        self.wait_for(first, |s| {
            !matches!(s.state, BatchState::Queued | BatchState::Building)
        })
        .await
    }

    /// `DELETE /batches/{id}`: discards an uncommitted batch and drops the
    /// pending records.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn discard(&mut self) -> Result<()> {
        let call = Call::write(Method::DELETE, self.path.clone(), Body::None);
        self.db.transport.send(&call).await?;
        self.pending.clear();
        Ok(())
    }

    async fn wait_for(
        &mut self,
        first: BatchStatus,
        done: impl Fn(&BatchStatus) -> bool,
    ) -> Result<BatchStatus> {
        let deadline_unless_unbounded = Instant::now().checked_add(self.opts.wait_timeout);
        let mut s = first;
        self.last_status = Some(s.clone());
        while !done(&s) {
            let next_poll = Instant::now().checked_add(self.opts.poll_interval);
            if deadline_unless_unbounded.is_some_and(|d| next_poll.is_none_or(|n| n > d)) {
                return Err(NormaError::timeout(format!(
                    "batch {} still {:?} after {:?}",
                    self.batch_id, s.state, self.opts.wait_timeout
                )));
            }
            tokio::time::sleep(self.opts.poll_interval).await;
            s = self.status().await?;
        }
        Ok(s)
    }
}

fn to_value<T: Serialize>(row: &T) -> Result<Value> {
    Ok(serde_json::to_value(row)?)
}

/// Appends `v` as one NDJSON line (compact JSON and `\n`) to `buf`.
fn write_ndjson_line(buf: &mut Vec<u8>, v: &Value) -> Result<()> {
    serde_json::to_writer(&mut *buf, v)?;
    buf.push(b'\n');
    Ok(())
}

/// The outcome of a terminal status.
fn outcome(s: BatchStatus) -> Result<CommitOutcome> {
    match s.state {
        BatchState::Committed => Ok(CommitOutcome {
            tx: s.tx.ok_or_else(|| {
                NormaError::invalid(format!("committed batch {} has no tx", s.batch_id))
            })?,
            batch_id: s.batch_id,
            manifest_sha256: s.manifest_sha256,
            assigned: s.assigned,
            triggered: s.triggered,
        }),
        BatchState::Rejected
        | BatchState::Open
        | BatchState::Queued
        | BatchState::Building
        | BatchState::Built
        | BatchState::Committing
        | BatchState::Unknown => {
            let kind = if s.commit_failed() {
                ErrorKind::BatchCommitFailed
            } else {
                ErrorKind::BatchRejected
            };
            let e = s.error.unwrap_or_default();
            let message = if e.message.is_empty() {
                "no error reported".to_owned()
            } else {
                e.message
            };
            Err(NormaError::batch(
                kind, s.batch_id, e.code, message, e.details,
            ))
        }
    }
}
