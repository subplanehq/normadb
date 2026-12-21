//! Reader leases (spec 07 §3.1).
//!
//! A query node that serves reads keeps `leases/<reader_id>.json` with the
//! oldest commit it may still read (`tx_min`). [`LeaseManager`] tracks the
//! commits running queries use, rewrites the lease at least every 60 s and
//! refuses to serve commits older than the last verified head once it has
//! failed to renew for 240 s.
//!
//! Expiry of *other* readers' leases is judged against the object store's
//! clock: a lease expires 300 s after the store's last-modified time of the
//! object, compared with a "now" that also comes from the store (the
//! last-modified time of an object just written, see
//! [`LeaseManager::store_now`] and [`store_now`]).
//!
//! Locking: the shared state sits behind a `parking_lot::Mutex` that is only
//! ever held for a few field reads or writes, never across an `.await`
//! (async-no-lock-await), so every async method's future stays `Send`.

use std::collections::BTreeMap;
use std::sync::Arc;

use normadb_store::{
    layout, DatabaseStore, ReaderLease, StoredLease, LEASE_RENEW_SECS, LEASE_STOP_SECS,
};
use normadb_types::{ErrorCode, ErrorDetail, NormaError, Result, TimestampUs, Tx};
use parking_lot::Mutex;

const MICROS: i64 = 1_000_000;

/// The rule of the `unavailable` refusal to serve a commit older than the
/// last verified head while this node's lease is stale (spec 07 §3.1):
/// retrying the same commit on this node does not help, reading at the
/// head or from another node does.
pub const STALE_LEASE_RULE: &str = "stale_lease";

#[cold]
#[inline(never)]
fn stale_lease(reader_id: &str, tx: Tx, head: Tx) -> NormaError {
    let message = format!(
        "lease {reader_id} has not been renewed for {LEASE_STOP_SECS} s; commit {tx} is older \
         than the last verified head {head}"
    );
    NormaError::with_details(
        ErrorCode::Unavailable,
        message.clone(),
        vec![ErrorDetail::rule(STALE_LEASE_RULE, message)],
    )
}

#[derive(Debug)]
struct State {
    /// Running queries per commit.
    active: BTreeMap<Tx, usize>,
    /// The newest head this node verified and adopted.
    head: Tx,
    /// Local time of the last successful renewal.
    last_renewed_local: Option<TimestampUs>,
    /// Store time of the last successful renewal.
    last_renewed_store: Option<TimestampUs>,
    /// The `tx_min` last written.
    written_tx_min: Option<Tx>,
}

/// One query node's lease. Cheap to clone; clones share state.
#[derive(Clone, Debug)]
pub struct LeaseManager {
    store: Arc<DatabaseStore>,
    reader_id: String,
    state: Arc<Mutex<State>>,
}

/// Keeps one commit pinned in the lease while a query runs on it; dropping
/// it releases the commit (the next renewal may advance `tx_min`).
#[derive(Debug)]
pub struct LeaseGuard {
    manager: LeaseManager,
    tx: Tx,
}

impl LeaseGuard {
    /// The pinned commit.
    #[must_use]
    #[inline]
    pub fn tx(&self) -> Tx {
        self.tx
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.manager.release_tx(self.tx);
    }
}

impl LeaseManager {
    /// A lease for `reader_id`, starting at the verified head `head`.
    /// Nothing is written until [`LeaseManager::renew`].
    ///
    /// # Errors
    ///
    /// `invalid_request` when `reader_id` is not a valid lease key.
    pub fn new(store: Arc<DatabaseStore>, reader_id: impl Into<String>, head: Tx) -> Result<Self> {
        let reader_id = reader_id.into();
        layout::lease_path(&reader_id)?;
        Ok(Self {
            store,
            reader_id,
            state: Arc::new(Mutex::new(State {
                active: BTreeMap::new(),
                head,
                last_renewed_local: None,
                last_renewed_store: None,
                written_tx_min: None,
            })),
        })
    }

    /// The reader ID.
    #[must_use]
    pub fn reader_id(&self) -> &str {
        &self.reader_id
    }

    /// The oldest commit this node may still read: the oldest commit a
    /// running query uses, else the head.
    #[must_use]
    pub fn tx_min(&self) -> Tx {
        let st = self.state.lock();
        st.active
            .keys()
            .next()
            .copied()
            .unwrap_or(st.head)
            .min(st.head)
    }

    /// The last verified head.
    #[must_use]
    pub fn head(&self) -> Tx {
        self.state.lock().head
    }

    /// Adopts a newer verified head (spec 07 §6.3). Queries already running
    /// keep their commits; `tx_min` advances once they finish.
    pub fn adopt_head(&self, head: Tx) {
        let mut st = self.state.lock();
        if head > st.head {
            st.head = head;
        }
    }

    /// Registers a query on `tx`. Fails (`unavailable`) when the lease could
    /// not be renewed for 240 s and `tx` is older than the last verified
    /// head (see [`LeaseManager::check_serving`]).
    ///
    /// # Errors
    ///
    /// `unavailable` as described above.
    pub fn acquire_tx(&self, tx: Tx) -> Result<LeaseGuard> {
        self.check_serving_at(tx, TimestampUs::now())?;
        *self.state.lock().active.entry(tx).or_insert(0) += 1;
        Ok(LeaseGuard {
            manager: self.clone(),
            tx,
        })
    }

    /// Unregisters one query on `tx`.
    pub fn release_tx(&self, tx: Tx) {
        let mut st = self.state.lock();
        if let Some(n) = st.active.get_mut(&tx) {
            *n -= 1;
            if *n == 0 {
                st.active.remove(&tx);
            }
        }
    }

    /// Whether a commit may be served now.
    ///
    /// # Errors
    ///
    /// `unavailable` (see [`LeaseManager::check_serving_at`]).
    pub fn check_serving(&self, tx: Tx) -> Result<()> {
        self.check_serving_at(tx, TimestampUs::now())
    }

    /// Whether `tx` may be served at local time `now`: a node that has not
    /// renewed its lease for more than 240 s MUST stop serving commits older
    /// than the head it last verified (spec 07 §3.1).
    ///
    /// # Errors
    ///
    /// `unavailable` when `tx` is older than the last verified head and the
    /// lease is stale at `now`.
    pub fn check_serving_at(&self, tx: Tx, now: TimestampUs) -> Result<()> {
        let (head, stale) = {
            let st = self.state.lock();
            (st.head, Self::stale(&st, now))
        };
        if tx < head && stale {
            return Err(stale_lease(&self.reader_id, tx, head));
        }
        Ok(())
    }

    fn stale(st: &State, now: TimestampUs) -> bool {
        st.last_renewed_local
            .is_none_or(|t| now.0.saturating_sub(t.0) > LEASE_STOP_SECS * MICROS)
    }

    /// Whether commits older than the last verified head may be served now:
    /// `false` once the lease has gone unrenewed for more than 240 s, or was
    /// never written.
    #[must_use]
    pub fn can_serve_historical(&self) -> bool {
        self.can_serve_historical_at(TimestampUs::now())
    }

    /// [`LeaseManager::can_serve_historical`] at local time `now`.
    #[must_use]
    pub fn can_serve_historical_at(&self, now: TimestampUs) -> bool {
        !Self::stale(&self.state.lock(), now)
    }

    /// Whether the lease must be written before serving `tx` at local time
    /// `now`: it was never written, renewal is due, or the written `tx_min`
    /// does not cover `tx`.
    #[must_use]
    pub fn needs_write_for(&self, tx: Tx, now: TimestampUs) -> bool {
        let st = self.state.lock();
        st.last_renewed_local
            .is_none_or(|t| now.0.saturating_sub(t.0) >= LEASE_RENEW_SECS * MICROS)
            || st.written_tx_min.is_none_or(|w| tx < w)
    }

    /// Whether the lease is overdue for renewal at local time `now`.
    #[must_use]
    pub fn renewal_due_at(&self, now: TimestampUs) -> bool {
        let st = self.state.lock();
        st.last_renewed_local
            .is_none_or(|t| now.0.saturating_sub(t.0) >= LEASE_RENEW_SECS * MICROS)
            || st.written_tx_min != Some(st.active.keys().next().copied().unwrap_or(st.head))
    }

    /// Writes the lease now; returns the store's last-modified time of the
    /// written object (store time).
    ///
    /// # Errors
    ///
    /// Any store error writing the lease object.
    pub async fn renew(&self) -> Result<TimestampUs> {
        self.renew_at(TimestampUs::now()).await
    }

    /// Writes the lease, recording `local_now` as the local renewal time.
    ///
    /// # Errors
    ///
    /// Any store error writing the lease object; the recorded renewal times
    /// are then left unchanged.
    pub async fn renew_at(&self, local_now: TimestampUs) -> Result<TimestampUs> {
        let tx_min = self.tx_min();
        let lease = ReaderLease {
            reader_id: self.reader_id.clone(),
            tx_min,
            written_at: local_now,
        };
        let meta = self.store.write_lease(&lease).await?;
        {
            let mut st = self.state.lock();
            st.last_renewed_local = Some(local_now);
            st.last_renewed_store = Some(meta.last_modified);
            st.written_tx_min = Some(tx_min);
        }
        Ok(meta.last_modified)
    }

    /// The store's clock: the last-modified time of this node's lease,
    /// written now. Use it as `store_now` when judging other leases.
    ///
    /// # Errors
    ///
    /// Any store error writing the lease object.
    pub async fn store_now(&self) -> Result<TimestampUs> {
        self.renew().await
    }

    /// Store time of the last successful renewal.
    #[must_use]
    pub fn last_renewed_store(&self) -> Option<TimestampUs> {
        self.state.lock().last_renewed_store
    }

    /// Deletes the lease (a node shutting down cleanly).
    ///
    /// # Errors
    ///
    /// Any store error deleting the lease object.
    pub async fn release(&self) -> Result<()> {
        self.store.delete_lease(&self.reader_id).await
    }

    /// Spawns a task that renews the lease every `interval` (at most 60 s
    /// is required). Renewal failures are logged and retried; serving is
    /// restricted by [`LeaseManager::check_serving`] once they persist.
    #[must_use = "dropping the handle detaches the renewal task; keep it to abort the task"]
    pub fn spawn_renewal(&self, interval: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let me = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            loop {
                tick.tick().await;
                if let Err(e) = me.renew().await {
                    tracing::warn!(reader = %me.reader_id, error = %e, "lease renewal failed");
                }
            }
        })
    }
}

/// The reader ID of the lease [`store_now`] writes.
pub const CLOCK_LEASE: &str = "_clock";

/// The store's clock: the last-modified time of `leases/_clock.json`
/// ([`CLOCK_LEASE`]), written now with `tx_min` set to the head. The store
/// stamped it on a write that has completed, so it never runs ahead of the
/// store's clock at any later moment, whatever the caller's own clock says.
/// GC and pin creation judge time by it. The lease holds only the head,
/// which is live anyway, and expires like any other lease.
///
/// # Errors
///
/// `not_found` when the manifest log is empty, and store errors.
pub async fn store_now(store: &DatabaseStore) -> Result<TimestampUs> {
    let Some(head) = store.find_head_tx(None).await? else {
        return Err(NormaError::new(
            ErrorCode::NotFound,
            "the manifest log is empty",
        ));
    };
    let lease = ReaderLease {
        reader_id: CLOCK_LEASE.to_owned(),
        tx_min: head,
        written_at: TimestampUs::now(),
    };
    Ok(store.write_lease(&lease).await?.last_modified)
}

/// Every lease in the store, split at `store_now` (a time reported by the
/// object store) into unexpired leases and the keys of expired ones.
///
/// # Errors
///
/// Any store error while listing or reading leases, or an invalid lease key.
pub async fn list_active_leases(
    store: &DatabaseStore,
    store_now: TimestampUs,
) -> Result<(Vec<ReaderLease>, Vec<String>)> {
    let leases: Vec<StoredLease> = store.list_leases().await?;
    let mut active = Vec::new();
    let mut expired = Vec::new();
    for l in leases {
        if l.is_expired(store_now) {
            expired.push(layout::lease_path(&l.lease.reader_id)?);
        } else {
            active.push(l.lease);
        }
    }
    Ok((active, expired))
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_store::ObjectStoreClient;

    fn tx(n: u64) -> Tx {
        Tx::new(n).unwrap()
    }

    #[tokio::test]
    async fn staleness_and_write_needs() {
        let client = ObjectStoreClient::from_url("memory:///lease-unit").unwrap();
        let store = Arc::new(DatabaseStore::new(client));
        let lease = LeaseManager::new(store, "node", tx(5)).unwrap();
        let t0 = TimestampUs(1_000 * MICROS);
        assert!(!lease.can_serve_historical_at(t0));
        assert!(lease.needs_write_for(tx(5), t0));
        assert!(lease.acquire_tx(tx(5)).is_ok());
        assert_eq!(
            lease.acquire_tx(tx(4)).unwrap_err().code(),
            ErrorCode::Unavailable
        );

        lease.renew_at(t0).await.unwrap();
        assert!(lease.can_serve_historical_at(t0));
        assert!(!lease.needs_write_for(tx(5), t0));
        assert!(lease.needs_write_for(tx(4), t0));
        let t60 = TimestampUs(t0.0 + LEASE_RENEW_SECS * MICROS);
        assert!(lease.needs_write_for(tx(5), t60));
        assert!(lease.can_serve_historical_at(t60));
        let t241 = TimestampUs(t0.0 + (LEASE_STOP_SECS + 1) * MICROS);
        assert!(!lease.can_serve_historical_at(t241));
        let e = lease.check_serving_at(tx(4), t241).unwrap_err();
        assert_eq!(e.rule(), Some(STALE_LEASE_RULE));
        assert!(lease.check_serving_at(tx(5), t241).is_ok());
    }
}
