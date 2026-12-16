//! Order-preserving, bounded concurrency for independent object-store
//! reads and writes (`async-join-parallel`, `async-try-join`).
//!
//! [`OrderedTasks`] runs up to `limit` futures at a time on the current
//! Tokio runtime and yields their results **in submission order**, so
//! callers that fold the results (canonical rows, file references) produce
//! exactly what a sequential loop would. Without a runtime (a caller
//! driving the future with another executor) the futures run one after the
//! other, inline. Errors surface at the position of the failing future;
//! dropping an [`OrderedTasks`] aborts whatever is still running.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;

use normadb_types::{ErrorCode, NormaError, Result};
use tokio::task::{JoinError, JoinSet};

type BoxFuture<T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'static>>;

/// Independent futures, run concurrently and yielded in submission order.
#[must_use = "an `OrderedTasks` does nothing unless `next` is polled"]
pub(crate) struct OrderedTasks<T> {
    /// Futures not started yet, in submission order.
    queued: VecDeque<BoxFuture<T>>,
    /// Running tasks, tagged with their submission index. `None` when no
    /// Tokio runtime is available: futures then run inline.
    running: Option<JoinSet<(usize, Result<T>)>>,
    /// Finished results waiting for every earlier index.
    done: BTreeMap<usize, Result<T>>,
    /// The index of the next future to start.
    next_spawn: usize,
    /// The index of the next result to yield.
    next_yield: usize,
    /// At most this many results are started but not yet yielded, which
    /// bounds both concurrency and buffered memory.
    limit: usize,
}

impl<T> fmt::Debug for OrderedTasks<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedTasks")
            .field("queued", &self.queued.len())
            .field("concurrent", &self.running.is_some())
            .field("buffered", &self.done.len())
            .field("next_spawn", &self.next_spawn)
            .field("next_yield", &self.next_yield)
            .field("limit", &self.limit)
            .finish()
    }
}

#[cold]
#[inline(never)]
fn join_error(e: &JoinError) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("a background I/O task failed: {e}"),
    )
}

impl<T: Send + 'static> OrderedTasks<T> {
    /// Schedules `futures`, at most `limit` (at least 1) in flight at once.
    pub(crate) fn new<F, I>(futures: I, limit: usize) -> Self
    where
        I: IntoIterator<Item = F>,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let queued: VecDeque<BoxFuture<T>> = futures
            .into_iter()
            .map(|f| Box::pin(f) as BoxFuture<T>)
            .collect();
        let running = tokio::runtime::Handle::try_current()
            .ok()
            .map(|_| JoinSet::new());
        Self {
            queued,
            running,
            done: BTreeMap::new(),
            next_spawn: 0,
            next_yield: 0,
            limit: limit.max(1),
        }
    }

    /// The next result in submission order, or `None` when every future
    /// has been yielded.
    pub(crate) async fn next(&mut self) -> Option<Result<T>> {
        let Some(set) = self.running.as_mut() else {
            let fut = self.queued.pop_front()?;
            self.next_yield += 1;
            return Some(fut.await);
        };
        loop {
            while self.next_spawn - self.next_yield < self.limit {
                let Some(fut) = self.queued.pop_front() else {
                    break;
                };
                let index = self.next_spawn;
                set.spawn(async move { (index, fut.await) });
                self.next_spawn += 1;
            }
            if let Some(r) = self.done.remove(&self.next_yield) {
                self.next_yield += 1;
                return Some(r);
            }
            match set.join_next().await? {
                Ok((index, r)) => {
                    self.done.insert(index, r);
                }
                Err(e) => {
                    self.queued.clear();
                    set.abort_all();
                    return Some(Err(join_error(&e)));
                }
            }
        }
    }

    /// Every result in submission order; the first error (by position)
    /// is returned instead.
    pub(crate) async fn collect(mut self) -> Result<Vec<T>> {
        let mut out = Vec::with_capacity(self.queued.len());
        while let Some(r) = self.next().await {
            out.push(r?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn jobs(n: u64) -> Vec<impl Future<Output = Result<u64>> + Send + 'static> {
        (0..n)
            .map(|i| async move {
                tokio::time::sleep(Duration::from_millis(20 - i)).await;
                if i == 7 {
                    Err(NormaError::invalid_request(format!("job {i}")))
                } else {
                    Ok(i)
                }
            })
            .collect()
    }

    #[tokio::test]
    async fn yields_in_submission_order() {
        let got = OrderedTasks::new(jobs(6), 3).collect().await.unwrap();
        assert_eq!(got, [0, 1, 2, 3, 4, 5]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_error_by_position_wins() {
        let err = OrderedTasks::new(jobs(10), 4).collect().await.unwrap_err();
        assert_eq!(err.message(), "job 7");
    }

    #[test]
    fn runs_inline_without_a_runtime() {
        let tasks = OrderedTasks::new((0..4u64).map(|i| async move { Ok(i * 2) }), 2);
        assert!(tasks.running.is_none());
        let mut fut = std::pin::pin!(tasks.collect());
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(r) => assert_eq!(r.unwrap(), [0, 2, 4, 6]),
            std::task::Poll::Pending => panic!("inline futures complete at once"),
        }
    }

    #[test]
    fn is_send() {
        fn check<T: Send>() {}
        check::<OrderedTasks<Vec<u8>>>();
    }
}
