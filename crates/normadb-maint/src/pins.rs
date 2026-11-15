//! Commit pins (spec 07 §3.2, spec 08 §6.4).
//!
//! A pin keeps every file of one commit alive, except where erasure
//! applies (spec 07 §5). It is created with create-if-absent at
//! `pins/<pin_id>.json` and removed by deleting the object.

use normadb_store::{CommitPin, DatabaseStore};
use normadb_types::{ErrorCode, NormaError, Result, TimestampUs, Tx};

use crate::fanout::{find_first_ordered, IO_CONCURRENCY};

/// Whether commit `tx` is still fully retained: its manifest exists and
/// every file it names exists with the recorded size. Files are probed
/// concurrently (bounded); the verdict and any error are those of the first
/// missing, wrong-sized or failing file in manifest order.
pub(crate) async fn fully_retained(store: &DatabaseStore, tx: Tx) -> Result<bool> {
    let manifest = match store.read_manifest_arc(tx).await {
        Ok((m, _)) => m,
        Err(e) if e.code() == ErrorCode::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let probes: Vec<_> = manifest
        .files()
        .map(|f| async move {
            match store.client().head(&f.path).await {
                Ok(meta) => Ok(meta.size == f.size),
                Err(e) if e.code() == ErrorCode::NotFound => Ok(false),
                Err(e) => Err(e),
            }
        })
        .collect();
    find_first_ordered(probes, IO_CONCURRENCY, |r| !matches!(r, Ok(true)))
        .await
        .unwrap_or(Ok(true))
}

/// Creates pin `pin_id` on commit `tx`.
///
/// * The commit must be fully retained (`replay_unavailable` otherwise).
/// * A pin with the same ID already existing is `conflict`.
///
/// # Errors
///
/// `invalid_request` for an invalid `pin_id` or an `expires_at` in the
/// past, `replay_unavailable`, `conflict` as above, or a store error.
pub async fn create_pin(
    store: &DatabaseStore,
    pin_id: &str,
    tx: Tx,
    created_by: &str,
    reason: &str,
    expires_at: Option<TimestampUs>,
) -> Result<CommitPin> {
    normadb_store::layout::pin_path(pin_id)?;
    if !fully_retained(store, tx).await? {
        return Err(NormaError::new(
            ErrorCode::ReplayUnavailable,
            format!("commit {tx} is not fully retained and cannot be pinned"),
        ));
    }
    let created_at = TimestampUs::now();
    if expires_at.is_some_and(|e| e <= created_at) {
        return Err(NormaError::invalid_request("expires_at is in the past"));
    }
    let pin = CommitPin {
        pin_id: pin_id.to_owned(),
        tx,
        created_by: created_by.to_owned(),
        reason: reason.to_owned(),
        created_at,
        expires_at,
    };
    if !store.create_pin(&pin).await? {
        return Err(NormaError::new(
            ErrorCode::Conflict,
            format!("pin {pin_id:?} already exists"),
        ));
    }
    Ok(pin)
}

/// Reads one pin; missing is `not_found`.
///
/// # Errors
///
/// `not_found`, or a store error.
pub async fn get_pin(store: &DatabaseStore, pin_id: &str) -> Result<CommitPin> {
    store
        .read_pin(pin_id)
        .await?
        .ok_or_else(|| NormaError::new(ErrorCode::NotFound, format!("pin {pin_id:?} not found")))
}

/// Deletes one pin; missing is `not_found`.
///
/// # Errors
///
/// `not_found`, or a store error.
pub async fn delete_pin(store: &DatabaseStore, pin_id: &str) -> Result<()> {
    get_pin(store, pin_id).await?;
    store.delete_pin(pin_id).await
}

/// Every pin, expired or not, sorted by ID.
///
/// # Errors
///
/// Any store error while listing or reading pins.
pub async fn list_pins(store: &DatabaseStore) -> Result<Vec<CommitPin>> {
    store.list_pins().await
}

/// The pins that have not expired at `now`, sorted by ID.
///
/// # Errors
///
/// Any store error while listing or reading pins.
pub async fn list_active_pins(store: &DatabaseStore, now: TimestampUs) -> Result<Vec<CommitPin>> {
    Ok(store
        .list_pins()
        .await?
        .into_iter()
        .filter(|p| !p.is_expired(now))
        .collect())
}
