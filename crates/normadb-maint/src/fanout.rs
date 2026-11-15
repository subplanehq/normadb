//! Bounded, deterministic fan-out of independent async work.
//!
//! Maintenance reads many independent objects (manifests, segment metadata,
//! file heads, sidecars). Issuing them one by one leaves the object store
//! idle between round trips; issuing all of them at once is unbounded. The
//! helpers here run a bounded window of futures concurrently **inside the
//! calling task** (no `tokio::spawn`, so no `'static` bounds, no runtime
//! dependency, and dropping the caller cancels everything in flight) and
//! always hand results back **in input order**.
//!
//! The helpers take a materialized `Vec` of futures rather than a lazy
//! iterator: a `Map<_, closure>` held across an `.await` defeats rustc's
//! higher-ranked `Send` inference and would make the caller's future
//! `!Send` (api-types-send). Unstarted futures are only captured references.
//!
//! Determinism: futures are started strictly in input order. Once an output
//! satisfies the caller's `stop` predicate no further future is started, and
//! those already running finish. Every future before the earliest stopping
//! output (by input index) has therefore run, so the earliest stopping
//! output is exactly the one a sequential loop would have stopped at
//! (async-try-join with deterministic report ordering).

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

/// How many independent object-store operations run at once.
pub(crate) const IO_CONCURRENCY: usize = 16;

/// How many CPU-heavy rebuilds (each holding a segment in memory) overlap.
pub(crate) const REBUILD_CONCURRENCY: usize = 4;

/// Runs `futures` with at most `limit` in flight and returns their outputs
/// in input order. After an output satisfies `stop`, no further future is
/// started; the slots of futures never started are `None` and all lie after
/// the earliest stopping output.
pub(crate) async fn join_ordered_until<F: Future>(
    futures: Vec<F>,
    limit: usize,
    stop: impl Fn(&F::Output) -> bool,
) -> Vec<Option<F::Output>> {
    let limit = limit.max(1);
    let mut pending = futures.into_iter().enumerate();
    let mut out: Vec<Option<F::Output>> = Vec::with_capacity(pending.len());
    let mut running: Vec<(usize, Pin<Box<F>>)> = Vec::with_capacity(limit);
    let mut stopped = false;
    poll_fn(|cx| loop {
        if !stopped {
            while running.len() < limit {
                let Some((i, f)) = pending.next() else { break };
                running.push((i, Box::pin(f)));
            }
        }
        if running.is_empty() {
            return Poll::Ready(());
        }
        let mut progressed = false;
        let mut k = 0;
        while let Some((_, fut)) = running.get_mut(k) {
            match fut.as_mut().poll(cx) {
                Poll::Ready(v) => {
                    let (i, _) = running.swap_remove(k);
                    stopped |= stop(&v);
                    if out.len() <= i {
                        out.resize_with(i + 1, || None);
                    }
                    if let Some(slot) = out.get_mut(i) {
                        *slot = Some(v);
                    }
                    progressed = true;
                }
                Poll::Pending => k += 1,
            }
        }
        if !progressed {
            return Poll::Pending;
        }
    })
    .await;
    out
}

/// Runs every future (at most `limit` at once); outputs in input order.
pub(crate) async fn join_ordered<F: Future>(futures: Vec<F>, limit: usize) -> Vec<F::Output> {
    join_ordered_until(futures, limit, |_| false)
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// Runs fallible futures (at most `limit` at once) and returns their values
/// in input order, or the error of the earliest failing future in input
/// order, the same error a sequential `?` loop returns.
pub(crate) async fn try_join_ordered<F, T, E>(futures: Vec<F>, limit: usize) -> Result<Vec<T>, E>
where
    F: Future<Output = Result<T, E>>,
{
    let slots = join_ordered_until(futures, limit, Result::is_err).await;
    let mut out = Vec::with_capacity(slots.len());
    for r in slots.into_iter().flatten() {
        out.push(r?);
    }
    Ok(out)
}

/// The earliest output (in input order) satisfying `hit`, running at most
/// `limit` futures at once and starting no new one after a hit; `None` when
/// no output satisfies it.
pub(crate) async fn find_first_ordered<F: Future>(
    futures: Vec<F>,
    limit: usize,
    hit: impl Fn(&F::Output) -> bool,
) -> Option<F::Output> {
    join_ordered_until(futures, limit, &hit)
        .await
        .into_iter()
        .flatten()
        .find(|o| hit(o))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// Yields `n` times before completing, so later inputs can finish first.
    async fn after_yields(n: usize) {
        for _ in 0..n {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn outputs_keep_input_order_and_limit_is_respected() {
        let in_flight = Cell::new(0usize);
        let peak = Cell::new(0usize);
        let futs = (0..40usize).map(|i| {
            let (in_flight, peak) = (&in_flight, &peak);
            async move {
                in_flight.set(in_flight.get() + 1);
                peak.set(peak.get().max(in_flight.get()));
                after_yields(40 - i).await;
                in_flight.set(in_flight.get() - 1);
                i
            }
        });
        let got = join_ordered(futs.collect(), 5).await;
        assert_eq!(got, (0..40).collect::<Vec<_>>());
        assert!(peak.get() <= 5, "peak {} exceeds the limit", peak.get());
        assert!(peak.get() > 1, "nothing ran concurrently");
    }

    #[tokio::test]
    async fn try_join_returns_the_earliest_error_in_input_order() {
        let futs = (0..20usize).map(|i| async move {
            after_yields(if i == 3 { 30 } else { 1 }).await;
            if i == 3 || i == 7 {
                Err(i)
            } else {
                Ok(i)
            }
        });
        assert_eq!(try_join_ordered(futs.collect(), 8).await, Err(3));
        let ok = (0..10usize).map(|i| async move { Ok::<_, ()>(i * 2) });
        assert_eq!(
            try_join_ordered(ok.collect(), 3).await,
            Ok((0..10).map(|i| i * 2).collect())
        );
    }

    #[tokio::test]
    async fn find_first_stops_starting_work_after_a_hit() {
        let started = Cell::new(0usize);
        let futs = (0..100usize).map(|i| {
            let started = &started;
            async move {
                started.set(started.get() + 1);
                after_yields(1).await;
                i
            }
        });
        assert_eq!(
            find_first_ordered(futs.collect(), 4, |i| *i >= 2).await,
            Some(2)
        );
        assert!(started.get() < 100);
        let none = (0..5usize).map(|i| async move { i });
        assert_eq!(
            find_first_ordered(none.collect(), 4, |i| *i > 10).await,
            None
        );
    }
}
