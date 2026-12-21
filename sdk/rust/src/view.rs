//! `ReadView`: a read context (commit, days, filters) over one database,
//! with the core reads and nothing else.

use std::marker::PhantomData;
use std::sync::Arc;

use serde::de::DeserializeOwned;

use crate::error::Result;
use crate::mode::{Plain, Raw, RawResponse, ResponseMode};
use crate::pager::Pager;
use crate::reads::{Get, Lookup, Query, Traverse};
use crate::transport::{join, Call, Transport};
use crate::validate::check_read;
use normadb_protocol::{
    AuditRecord, ChangeRow, Direction, Lifecycle, QueryInput, ReadParams, ReplayResponse,
    ScanEdgeRow, ScanMentionRow, ScanRequest, ScanRow, ScanTarget, Span, TextRequest, TextResponse,
    TimestampUs, Tx,
};

/// One database of one deployment.
#[derive(Debug)]
pub(crate) struct DbTarget {
    pub(crate) transport: Arc<Transport>,
    /// `/v1/db/{name}`, percent-encoded.
    pub(crate) prefix: String,
    pub(crate) name: String,
}

impl DbTarget {
    /// The database path followed by `parts`.
    pub(crate) fn path(&self, parts: &[&str]) -> String {
        join(&self.prefix, parts)
    }

    pub(crate) async fn call<T: DeserializeOwned>(&self, call: Call) -> Result<RawResponse<T>> {
        self.transport.json(&call).await
    }
}

/// A read-only view of a database: a read context and the core reads
/// (`query`, `get`, `lookup`, `text`, `traverse`, `scan`, `changes`,
/// `replay`). It has no write or admin method, so it is safe to hand to an
/// agent tool.
///
/// Views are pure values: building one sends nothing. Every builder method
/// returns a new view; a field it does not touch keeps this view's value,
/// and a `clear_*` method widens a field back to its default (for
/// [`clear_assertion_cutoff`](Self::clear_assertion_cutoff), unbounded).
///
/// ```no_run
/// # async fn f(db: normadb_client::Database) -> normadb_client::Result<()> {
/// let snap = db.at().as_of("2024-03-01").assertion_cutoff("2024-05-01");
/// let wide = snap.at().clear_assertion_cutoff();
/// let pack = wide.query("termination without notice").top_k(5).send().await?;
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct ReadView<M: ResponseMode = Plain> {
    pub(crate) db: Arc<DbTarget>,
    pub(crate) read: ReadParams,
    pub(crate) mode: PhantomData<M>,
}

impl<M: ResponseMode> ReadView<M> {
    pub(crate) fn new(db: Arc<DbTarget>) -> Self {
        Self {
            db,
            read: ReadParams::default(),
            mode: PhantomData,
        }
    }

    /// The database name.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.db.name
    }

    /// The read context of this view.
    #[must_use]
    #[inline]
    pub fn read_params(&self) -> &ReadParams {
        &self.read
    }

    /// A copy of this view, to derive another view from.
    #[must_use]
    #[inline]
    pub fn at(&self) -> Self {
        self.clone()
    }

    /// This view reading on top of the built, uncommitted batch
    /// `batch_id` (spec 08 §7).
    #[must_use]
    pub fn with_overlay(&self, batch_id: impl Into<String>) -> Self {
        let mut v = self.clone();
        v.read.overlay = Some(batch_id.into());
        v
    }

    /// This view with every call returning a [`RawResponse`].
    #[must_use]
    pub fn with_raw_response(&self) -> ReadView<Raw> {
        ReadView {
            db: Arc::clone(&self.db),
            read: self.read.clone(),
            mode: PhantomData,
        }
    }

    /// Reads commit `tx` (and drops `as_of_tx_time`).
    #[must_use = "views are values; use the returned view"]
    pub fn tx(mut self, tx: Tx) -> Self {
        self.read.tx = Some(tx);
        self.read.as_of_tx_time = None;
        self
    }

    /// Reads the commit in force at transaction time `micros` (and drops
    /// `tx`).
    #[must_use = "views are values; use the returned view"]
    pub fn as_of_tx_time(mut self, micros: TimestampUs) -> Self {
        self.read.as_of_tx_time = Some(micros);
        self.read.tx = None;
        self
    }

    /// Sets the valid-time day `as_of`.
    #[must_use = "views are values; use the returned view"]
    pub fn as_of(mut self, day: impl Into<String>) -> Self {
        self.read.as_of = Some(day.into());
        self
    }

    /// Sets the assertion-time cutoff.
    #[must_use = "views are values; use the returned view"]
    pub fn assertion_cutoff(mut self, day: impl Into<String>) -> Self {
        self.read.assertion_cutoff = Some(day.into());
        self
    }

    /// Sets the lifecycle filter.
    #[must_use = "views are values; use the returned view"]
    pub fn lifecycle(mut self, lifecycle: impl IntoIterator<Item = Lifecycle>) -> Self {
        self.read.lifecycle = Some(lifecycle.into_iter().collect());
        self
    }

    /// Sets the minimum tier.
    #[must_use = "views are values; use the returned view"]
    pub fn min_tier(mut self, tier: impl Into<String>) -> Self {
        self.read.min_tier = Some(tier.into());
        self
    }

    /// Narrows the caller's labels.
    #[must_use = "views are values; use the returned view"]
    pub fn labels<S: Into<String>>(mut self, labels: impl IntoIterator<Item = S>) -> Self {
        self.read.labels = Some(labels.into_iter().map(Into::into).collect());
        self
    }

    /// Reads the head again (no `tx`, no `as_of_tx_time`).
    #[must_use = "views are values; use the returned view"]
    pub fn clear_tx(mut self) -> Self {
        self.read.tx = None;
        self.read.as_of_tx_time = None;
        self
    }

    /// Reads as of the server's current day again.
    #[must_use = "views are values; use the returned view"]
    pub fn clear_as_of(mut self) -> Self {
        self.read.as_of = None;
        self
    }

    /// Widens the assertion cutoff back to unbounded.
    #[must_use = "views are values; use the returned view"]
    pub fn clear_assertion_cutoff(mut self) -> Self {
        self.read.assertion_cutoff = None;
        self
    }

    /// Restores the default lifecycle filter (`verified`).
    #[must_use = "views are values; use the returned view"]
    pub fn clear_lifecycle(mut self) -> Self {
        self.read.lifecycle = None;
        self
    }

    /// Drops the minimum tier.
    #[must_use = "views are values; use the returned view"]
    pub fn clear_min_tier(mut self) -> Self {
        self.read.min_tier = None;
        self
    }

    /// Reads with every label of the caller again.
    #[must_use = "views are values; use the returned view"]
    pub fn clear_labels(mut self) -> Self {
        self.read.labels = None;
        self
    }

    /// Reads committed data only (no overlay).
    #[must_use = "views are values; use the returned view"]
    pub fn clear_overlay(mut self) -> Self {
        self.read.overlay = None;
        self
    }

    /// `POST /query` for `text`; finish with [`send`](Query::send) or
    /// `.await`.
    pub fn query(&self, text: impl Into<String>) -> Query<'_, M> {
        Query::new(
            self,
            QueryInput {
                text: Some(text.into()),
                ..QueryInput::default()
            },
        )
    }

    /// `POST /query` for `phrase` (`query.phrase`): only passages where the
    /// analysed phrase occurs as consecutive tokens of a lexical field with
    /// `positions = true` match. A pack without one answers 400 with rule
    /// `phrase_positions`.
    pub fn query_phrase(&self, phrase: impl Into<String>) -> Query<'_, M> {
        Query::new(
            self,
            QueryInput {
                phrase: Some(phrase.into()),
                ..QueryInput::default()
            },
        )
    }

    /// `POST /query` with a query vector for `space` and no text.
    pub fn query_vector(&self, space: impl Into<String>, vector: Vec<f32>) -> Query<'_, M> {
        Query::new(self, QueryInput::default()).vector_in(space, vector)
    }

    /// The node `uri` with its versions, or `None` when it does not exist.
    pub fn get(&self, uri: impl Into<String>) -> Get<'_, M> {
        Get::new(self, uri.into())
    }

    /// `POST /lookup` for `uris`: one result per URI, in order.
    pub fn lookup<S: Into<String>>(&self, uris: impl IntoIterator<Item = S>) -> Lookup<'_, M> {
        Lookup::new(self, uris.into_iter().map(Into::into).collect())
    }

    /// `POST /traverse`: one hop of adjacency from `uri`.
    pub fn traverse(&self, uri: impl Into<String>, direction: Direction) -> Traverse<'_, M> {
        Traverse::new(self, uri.into(), direction)
    }

    /// `POST /text`: the exact text of `spans`.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed read day; API errors.
    pub async fn text(
        &self,
        spans: impl IntoIterator<Item = Span>,
    ) -> Result<M::Output<TextResponse>> {
        let req = TextRequest {
            read: self.read.clone(),
            spans: spans.into_iter().collect(),
        };
        check_read(&req.read)?;
        let call = Call::read(
            self.db.path(&["/text"]),
            crate::transport::Body::json(&req)?,
        );
        Ok(M::wrap(self.db.call(call).await?))
    }

    /// `POST /replay`: replays an audit record (see
    /// [`EvidencePack::audit_record`](crate::EvidencePack::audit_record));
    /// `matches` tells whether the result is identical. The record's own
    /// read context is replayed, not this view's.
    ///
    /// # Errors
    ///
    /// `replay_unavailable` and other API errors.
    pub async fn replay(&self, record: &AuditRecord) -> Result<M::Output<ReplayResponse>> {
        let req = record.to_replay_request();
        check_read(&req.request.read)?;
        let call = Call::read(
            self.db.path(&["/replay"]),
            crate::transport::Body::json(&req)?,
        );
        Ok(M::wrap(self.db.call(call).await?))
    }

    /// The versions of an exhaustive, ordered scan (`POST /scan`), page by
    /// page as [`Pager::next`] asks for them. Read-context fields set on
    /// `req` win over this view's.
    pub fn scan(&self, req: ScanRequest) -> Pager<ScanRow> {
        Pager::scan(self, req, ScanTarget::Versions, |p| p.rows)
    }

    /// The edges of an exhaustive scan (`target: edges`).
    pub fn scan_edges(&self, req: ScanRequest) -> Pager<ScanEdgeRow> {
        Pager::scan(self, req, ScanTarget::Edges, |p| {
            p.edges.unwrap_or_default()
        })
    }

    /// The mentions of an exhaustive scan (`target: mentions`).
    pub fn scan_mentions(&self, req: ScanRequest) -> Pager<ScanMentionRow> {
        Pager::scan(self, req, ScanTarget::Mentions, |p| {
            p.mentions.unwrap_or_default()
        })
    }

    /// The change-log rows after `from_tx` up to `to_tx` (or until caught up
    /// with the head), page by page.
    pub fn changes(&self, from_tx: Tx, to_tx: Option<Tx>) -> Pager<ChangeRow> {
        Pager::changes(Arc::clone(&self.db), from_tx, to_tx)
    }

    /// `read` with this view's context under it: fields set on `read` win.
    pub(crate) fn merged(&self, read: &ReadParams) -> ReadParams {
        let v = &self.read;
        let pinned = read.tx.is_some() || read.as_of_tx_time.is_some();
        ReadParams {
            tx: if pinned { read.tx } else { v.tx },
            as_of_tx_time: if pinned {
                read.as_of_tx_time
            } else {
                v.as_of_tx_time
            },
            as_of: read.as_of.clone().or_else(|| v.as_of.clone()),
            assertion_cutoff: read
                .assertion_cutoff
                .clone()
                .or_else(|| v.assertion_cutoff.clone()),
            lifecycle: read.lifecycle.clone().or_else(|| v.lifecycle.clone()),
            min_tier: read.min_tier.clone().or_else(|| v.min_tier.clone()),
            labels: read.labels.clone().or_else(|| v.labels.clone()),
            overlay: read.overlay.clone().or_else(|| v.overlay.clone()),
        }
    }
}
