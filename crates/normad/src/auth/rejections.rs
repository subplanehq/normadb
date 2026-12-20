//! Rate limit on the warnings logged for rejected OIDC tokens, so a client
//! that keeps sending bad tokens cannot flood the log.
//!
//! Each cause is logged at most once per [`REJECTION_WARN_INTERVAL`]: the
//! first rejection of a cause is logged at once and opens a window, later
//! ones inside the window are counted, and the first one after it is logged
//! with that count and opens the next window. Causes come from a bounded
//! set (one per configured key, plus an unknown `kid`), never from token
//! contents, so the limiter's state stays bounded too.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// The shortest time between two warnings of one cause.
pub(super) const REJECTION_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Why a token was rejected, as far as the warning log tells causes apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Rejection {
    /// The token's `kid` names no configured key.
    UnknownKid,
    /// The token claims more than the ceiling of the configured key at
    /// this index allows.
    OverCeiling(usize),
}

#[derive(Debug)]
struct Window {
    opened: Instant,
    suppressed: u64,
}

/// The warning windows of every cause seen so far.
#[derive(Debug, Default)]
pub(super) struct RejectionLog {
    windows: Mutex<BTreeMap<Rejection, Window>>,
}

impl RejectionLog {
    /// Records a rejection of `cause` at `now`. Returns how many rejections
    /// of that cause went unlogged since its last warning when this one is
    /// to be logged, or `None` when it is suppressed.
    pub(super) fn admit(&self, cause: Rejection, now: Instant) -> Option<u64> {
        let mut windows = self.windows.lock();
        let admitted = match windows.get_mut(&cause) {
            Some(w) if now.saturating_duration_since(w.opened) < REJECTION_WARN_INTERVAL => {
                w.suppressed = w.suppressed.saturating_add(1);
                None
            }
            Some(w) => {
                w.opened = now;
                Some(std::mem::take(&mut w.suppressed))
            }
            None => {
                windows.insert(
                    cause,
                    Window {
                        opened: now,
                        suppressed: 0,
                    },
                );
                Some(0)
            }
        };
        drop(windows);
        admitted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_warning_per_cause_per_interval_with_the_suppressed_count() {
        let log = RejectionLog::default();
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        assert_eq!(log.admit(Rejection::UnknownKid, at(0)), Some(0));
        assert_eq!(log.admit(Rejection::UnknownKid, at(1)), None);
        assert_eq!(log.admit(Rejection::UnknownKid, at(59)), None);
        assert_eq!(log.admit(Rejection::OverCeiling(0), at(30)), Some(0));
        assert_eq!(log.admit(Rejection::OverCeiling(1), at(30)), Some(0));
        assert_eq!(log.admit(Rejection::OverCeiling(0), at(31)), None);
        assert_eq!(log.admit(Rejection::UnknownKid, at(60)), Some(2));
        assert_eq!(log.admit(Rejection::UnknownKid, at(61)), None);
        assert_eq!(log.admit(Rejection::OverCeiling(0), at(89)), None);
        assert_eq!(log.admit(Rejection::OverCeiling(0), at(90)), Some(2));
        assert_eq!(log.admit(Rejection::UnknownKid, at(500)), Some(1));
        assert_eq!(log.admit(Rejection::UnknownKid, at(560)), Some(0));
        assert_eq!(log.admit(Rejection::OverCeiling(1), at(10)), None);
    }
}
