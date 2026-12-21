//! Execution tuning that never changes results.
//!
//! Stages 1 and 2 spread per-segment work over the rayon pool only when
//! there is enough of it to repay waking the pool, and stage 2 cuts a large
//! segment's scoring into pieces of a fixed amount of work. Results are
//! identical either way; [`force_parallel`] exists so tests can prove that
//! on small databases.

use std::sync::atomic::{AtomicU8, Ordering};

static MODE: AtomicU8 = AtomicU8::new(0);

/// Overrides the parallelism decision process-wide: `Some(true)` always
/// parallelises per-segment work (when there are several pieces) and cuts
/// every segment's scoring into the smallest pieces, `Some(false)` never
/// parallelises, `None` restores the work-size heuristic.
#[doc(hidden)]
pub fn force_parallel(mode: Option<bool>) {
    let v = match mode {
        None => 0,
        Some(true) => 1,
        Some(false) => 2,
    };
    MODE.store(v, Ordering::Relaxed);
}

/// Whether to run `items` independent pieces of work in parallel, given
/// the heuristic's verdict `worthwhile`.
#[inline]
pub(crate) fn parallel(items: usize, worthwhile: bool) -> bool {
    if items < 2 {
        return false;
    }
    match MODE.load(Ordering::Relaxed) {
        1 => true,
        2 => false,
        _ => worthwhile && rayon::current_num_threads() > 1,
    }
}

/// The units of work per piece when stage 2 cuts one segment's scoring
/// into pieces: `natural`, or one unit when parallelism is forced.
#[inline]
pub(crate) fn piece_work(natural: u64) -> u64 {
    match MODE.load(Ordering::Relaxed) {
        1 => 1,
        _ => natural,
    }
}
