//! Lazy auto-paging over `scan` and `changes`.

use std::collections::VecDeque;
use std::sync::Arc;

use crate::error::Result;
use crate::mode::ResponseMode;
use crate::transport::{Body, Call};
use crate::validate::check_scan;
use crate::view::{DbTarget, ReadView};
use normadb_protocol::{ChangeRow, ChangesResponse, ScanRequest, ScanResponse, ScanTarget, Tx};

/// The rows of an exhaustive read, fetched one page at a time as
/// [`next`](Self::next) needs them; paging follows the server's cursor and
/// stops when it returns none.
///
/// ```no_run
/// # async fn f(db: normadb_client::Database) -> normadb_client::Result<()> {
/// use normadb_client::{Lifecycle, ScanRequest};
/// let mut edges = db.at().lifecycle([Lifecycle::Proposed]).scan_edges(ScanRequest::default());
/// while let Some(row) = edges.next().await? {
///     println!("{} {}", row.edge.edge_id, row.edge.kind);
/// }
/// # Ok(()) }
/// ```
#[derive(Debug)]
pub struct Pager<T> {
    db: Arc<DbTarget>,
    feed: PagerFeed<T>,
    buffer: VecDeque<T>,
    done: bool,
    total_count: Option<u64>,
}

#[derive(Debug)]
enum PagerFeed<T> {
    Scan {
        req: Box<ScanRequest>,
        rows: fn(ScanResponse) -> Vec<T>,
    },
    Changes {
        from_tx: Tx,
        to_tx: Option<Tx>,
        include_created_by: bool,
        map: fn(ChangeRow) -> T,
    },
}

impl<T> Pager<T> {
    pub(crate) fn scan<M: ResponseMode>(
        view: &ReadView<M>,
        mut req: ScanRequest,
        target: ScanTarget,
        rows: fn(ScanResponse) -> Vec<T>,
    ) -> Self {
        req.read = view.merged(&req.read);
        req.target = (target != ScanTarget::Versions).then_some(target);
        Self {
            db: Arc::clone(&view.db),
            feed: PagerFeed::Scan {
                req: Box::new(req),
                rows,
            },
            buffer: VecDeque::new(),
            done: false,
            total_count: None,
        }
    }

    /// The total row count of a scan with `count: true`, once the first
    /// page is read.
    #[must_use]
    #[inline]
    pub fn total_count(&self) -> Option<u64> {
        self.total_count
    }

    /// The next row, fetching the next page when the current one is used
    /// up; `None` after the last row.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a scan the SDK refuses locally; API errors.
    /// The pager can be polled again after an error: it retries the same
    /// page.
    pub async fn next(&mut self) -> Result<Option<T>> {
        while self.buffer.is_empty() && !self.done {
            self.fetch().await?;
        }
        Ok(self.buffer.pop_front())
    }

    /// Every remaining row.
    ///
    /// # Errors
    ///
    /// As [`next`](Self::next).
    pub async fn collect_all(mut self) -> Result<Vec<T>> {
        let mut out = Vec::new();
        while let Some(row) = self.next().await? {
            out.push(row);
            out.extend(self.buffer.drain(..));
        }
        Ok(out)
    }

    async fn fetch(&mut self) -> Result<()> {
        match &mut self.feed {
            PagerFeed::Scan { req, rows } => {
                check_scan(req)?;
                let call = Call::read(self.db.path(&["/scan"]), Body::json(&**req)?);
                let page: ScanResponse = self.db.call(call).await?.data;
                if self.total_count.is_none() {
                    self.total_count = page.total_count;
                }
                let current = req.page.as_ref().and_then(|p| p.cursor.clone());
                match page.next_cursor.clone() {
                    Some(c) if Some(&c) != current.as_ref() => {
                        req.page.get_or_insert_with(Default::default).cursor = Some(c);
                    }
                    _ => self.done = true,
                }
                self.buffer.extend(rows(page));
            }
            PagerFeed::Changes {
                from_tx,
                to_tx,
                include_created_by,
                map,
            } => {
                let mut query = vec![("from_tx", from_tx.to_string())];
                if *include_created_by {
                    query.push(("include_created_by", "true".to_owned()));
                }
                let call = Call::get(self.db.path(&["/changes"])).query(query);
                let page: ChangesResponse = self.db.call(call).await?.data;
                let bound = to_tx.unwrap_or(Tx::MAX);
                let next = page.next_from_tx.unwrap_or(*from_tx);
                self.done = page.changes.is_empty()
                    || next <= *from_tx
                    || next >= bound
                    || page.head_tx.is_some_and(|h| next >= h);
                *from_tx = next;
                self.buffer
                    .extend(page.changes.into_iter().filter(|r| r.tx <= bound).map(*map));
            }
        }
        Ok(())
    }
}

impl Pager<ChangeRow> {
    pub(crate) fn changes(db: Arc<DbTarget>, from_tx: Tx, to_tx: Option<Tx>) -> Self {
        Self {
            db,
            feed: PagerFeed::Changes {
                from_tx,
                to_tx,
                include_created_by: false,
                map: std::convert::identity,
            },
            buffer: VecDeque::new(),
            done: to_tx.is_some_and(|t| t <= from_tx),
            total_count: None,
        }
    }

    /// Asks for each row's `created_by`: the principal the canonical rows
    /// record for the change, or for a state, node or other row the
    /// principal of its batch when another readable row of the batch names
    /// it (`include_created_by=true`).
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn include_created_by(mut self, on: bool) -> Self {
        if let PagerFeed::Changes {
            include_created_by, ..
        } = &mut self.feed
        {
            *include_created_by = on;
        }
        self
    }
}
