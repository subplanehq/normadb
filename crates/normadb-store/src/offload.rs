//! Keeping CPU-heavy and blocking work off the async workers, so a server
//! that hashes, decodes or builds a large segment keeps answering small
//! requests.
//!
//! * [`off_worker`] hands owned work to Tokio's blocking pool and awaits
//!   it, so several run in parallel within one task.
//! * [`in_place`] runs borrowed work on the calling thread while another
//!   thread takes over the worker's other tasks. It never waits for the
//!   blocking pool, so code that a blocking thread may be driving (an
//!   overlay base load, a commit adoption, a [`CachedByteRangeReader`])
//!   uses it.
//!
//! [`CachedByteRangeReader`]: crate::reader::CachedByteRangeReader

use normadb_types::{ErrorCode, NormaError, Result};
use tokio::runtime::{Handle, RuntimeFlavor};

/// Up to this many bytes are hashed inline.
const INLINE_HASH_BYTES: usize = 64 * 1024;

/// Runs blocking or CPU-heavy `f` on Tokio's blocking pool, off the async
/// workers (inline when there is no runtime). Work already started runs to
/// its end when the caller is dropped.
///
/// # Errors
///
/// The error of `f`, or `unavailable` when the task is cancelled (runtime
/// shutdown); a panic in `f` resumes on the caller.
pub async fn off_worker<T: Send + 'static>(
    what: &'static str,
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    if Handle::try_current().is_err() {
        return f();
    }
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(NormaError::new(
            ErrorCode::Unavailable,
            format!("{what} was cancelled: {e}"),
        )),
    }
}

/// Runs CPU-heavy or blocking `f` on this thread after handing the async
/// worker it occupies, if any, to another thread. Other futures of the same
/// task still wait for `f`. A current-thread runtime has no other thread,
/// so there `f` runs inline.
pub fn in_place<T>(f: impl FnOnce() -> T) -> T {
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// Runs `f`, which hashes `bytes`: [`in_place`] when they are many, inline
/// when handing the worker over would cost more than the hash.
pub fn hash_in_place<T>(bytes: &[u8], f: impl FnOnce(&[u8]) -> T) -> T {
    if bytes.len() <= INLINE_HASH_BYTES {
        f(bytes)
    } else {
        in_place(|| f(bytes))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use tokio::runtime::{Builder, Runtime};

    use super::*;

    const LONG: Duration = Duration::from_secs(60);

    fn one_of_each() -> Runtime {
        Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn the_only_worker_serves_other_tasks_during_work_in_place() {
        let rt = one_of_each();
        let (tx, rx) = mpsc::channel();
        let bytes = vec![7; INLINE_HASH_BYTES + 1];
        let work = rt.spawn(async move {
            tokio::spawn(async move { tx.send(()) });
            hash_in_place(&bytes, |b| (b.len(), rx.recv_timeout(LONG)))
        });
        assert_eq!(rt.block_on(work).unwrap(), (INLINE_HASH_BYTES + 1, Ok(())));
    }

    #[test]
    fn work_in_place_ends_while_the_blocking_pool_is_full() {
        let rt = one_of_each();
        let (free, held) = mpsc::channel::<()>();
        let blocker = rt.spawn_blocking(move || held.recv_timeout(LONG));
        assert_eq!(rt.block_on(rt.spawn(async { in_place(|| 1) })).unwrap(), 1);
        free.send(()).unwrap();
        rt.block_on(blocker).unwrap().unwrap();
        let handle = rt.handle().clone();
        let nested = rt.spawn_blocking(move || handle.block_on(async { in_place(|| 2) }));
        assert_eq!(rt.block_on(nested).unwrap(), 2);
    }

    #[test]
    fn work_runs_inline_without_another_thread() {
        let id = || std::thread::current().id();
        let here = id();
        assert_eq!(in_place(id), here);
        let rt = Builder::new_current_thread().build().unwrap();
        assert_eq!(rt.block_on(async { in_place(id) }), here);
        let owned = off_worker("work", move || Ok(id()));
        assert_eq!(futures::executor::block_on(owned).unwrap(), here);
    }

    #[test]
    fn work_cancelled_by_a_shutdown_is_unavailable() {
        let rt = one_of_each();
        let handle = rt.handle().clone();
        rt.shutdown_background();
        let _entered = handle.enter();
        let work = off_worker("a decode", || Ok(()));
        let e = futures::executor::block_on(work).unwrap_err();
        assert_eq!(e.code(), ErrorCode::Unavailable);
        assert!(e.message().starts_with("a decode was cancelled"), "{e}");
    }
}
