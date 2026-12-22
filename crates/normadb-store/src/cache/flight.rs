//! Single-flight cold downloads: one leader fetches a file while concurrent
//! callers wait on its verified outcome.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use normadb_types::Result;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::verified::VerifiedBytes;
use super::{FileKey, TwoTierCache};

#[derive(Clone)]
pub(super) enum ColdFetch {
    Whole(VerifiedBytes),
    Streamed,
}

pub(super) type ColdFetchState = Option<Result<ColdFetch>>;

pub(super) struct InFlight {
    tx: watch::Sender<ColdFetchState>,
    id: u64,
}

pub(super) type FlightMap = Mutex<BTreeMap<FileKey, InFlight>>;

pub(super) enum ColdFetchRole<'a> {
    Leader(ColdFetchGuard<'a>),
    Waiter(watch::Receiver<ColdFetchState>),
}

pub(super) struct ColdFetchGuard<'a> {
    flights: &'a FlightMap,
    key: FileKey,
    id: u64,
}

impl ColdFetchGuard<'_> {
    pub(super) fn publish(&self, outcome: Result<ColdFetch>) {
        let flights = self.flights.lock();
        let Some(flight) = flights.get(&self.key).filter(|f| f.id == self.id) else {
            return;
        };
        flight.tx.send_replace(Some(outcome));
        drop(flights);
    }
}

impl Drop for ColdFetchGuard<'_> {
    fn drop(&mut self) {
        let removed = {
            let mut flights = self.flights.lock();
            if flights.get(&self.key).is_some_and(|f| f.id == self.id) {
                flights.remove(&self.key)
            } else {
                None
            }
        };
        drop(removed);
    }
}

pub(super) async fn await_cold_fetch(rx: &mut watch::Receiver<ColdFetchState>) -> ColdFetchState {
    match rx.wait_for(Option::is_some).await {
        Ok(state) => state.clone(),
        Err(_) => None,
    }
}

impl TwoTierCache {
    /// The number of callers waiting on the in-flight cold download of `key`,
    /// or `None` when no download of it is in flight (for diagnostics and
    /// tests).
    #[doc(hidden)]
    #[must_use]
    pub fn cold_fetch_waiters(&self, key: &FileKey) -> Option<usize> {
        self.flights.lock().get(key).map(|f| f.tx.receiver_count())
    }

    pub(super) fn join_cold_fetch(&self, key: &FileKey) -> ColdFetchRole<'_> {
        let mut flights = self.flights.lock();
        if let Some(flight) = flights.get(key) {
            let rx = flight.tx.subscribe();
            drop(flights);
            return ColdFetchRole::Waiter(rx);
        }
        let id = self.flight_seq.fetch_add(1, Ordering::Relaxed);
        flights.insert(
            key.clone(),
            InFlight {
                tx: watch::Sender::new(None),
                id,
            },
        );
        drop(flights);
        ColdFetchRole::Leader(ColdFetchGuard {
            flights: &self.flights,
            key: key.clone(),
            id,
        })
    }
}
