//! The write permit of a database location, which fences writes against a
//! deletion run by any node.
//!
//! A node writes to a location only while it holds a valid permit. A
//! renewal reads `_deleting.json`, which must be absent, then
//! `_normadb.json`, which must be present and name the database the permit
//! was first granted for. The permit is then valid for
//! [`FenceTiming::permit`], measured on the monotonic clock from just
//! before the first read. Every mutating call of a fenced
//! [`ObjectStoreClient`] is issued only under a valid permit and abandoned
//! when it has not completed within [`FenceTiming::write_bound`]. A
//! deletion that wrote `_deleting.json` and then waits
//! [`FenceTiming::horizon`] knows that no write issued under any node's
//! permit can still land.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use normadb_types::{DbId, ErrorCode, ErrorDetail, NormaError, Result};

use crate::layout;
use crate::records::{from_record_bytes, DbMarker};

use super::client::ObjectStoreClient;
use super::retry::default_write_bound;

/// The margin a deletion waits beyond the permit and the write bound:
/// clock-rate drift and a request the store applies just after the client
/// abandoned it.
pub const FENCE_SLACK: Duration = Duration::from_secs(5);

/// How long a renewed permit stays valid under the fence protocol (`P`).
/// It is a protocol constant, not a setting: a deletion waits out only the
/// permit it knows, so every node sharing a store must use the same one.
pub const FENCE_PERMIT: Duration = Duration::from_secs(10);

/// The rule of the error of a write refused for lack of a valid permit.
pub const WRITE_PERMIT_RULE: &str = "write_permit";

/// The durations of the delete fence on one node.
///
/// Every node sharing a store follows [`FenceTiming::protocol`]; other
/// values exist only so tests can run the fence in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceTiming {
    /// How long a renewed permit stays valid (`P`).
    pub permit: Duration,
    /// How long a write issued under a permit may take before it is
    /// abandoned (`W`).
    pub write_bound: Duration,
    /// The margin a deletion adds to `P + W` (`δ`).
    pub slack: Duration,
}

impl FenceTiming {
    /// The timing of the fence protocol: permits valid for
    /// [`FENCE_PERMIT`], the write bound of the default retry policy
    /// ([`default_write_bound`]) and [`FENCE_SLACK`].
    #[must_use]
    pub fn protocol() -> Self {
        Self {
            permit: FENCE_PERMIT,
            write_bound: default_write_bound(),
            slack: FENCE_SLACK,
        }
    }

    /// How long a deletion waits after writing `_deleting.json` before it
    /// deletes anything: `P + W + δ`.
    #[must_use]
    pub fn horizon(&self) -> Duration {
        self.permit
            .saturating_add(self.write_bound)
            .saturating_add(self.slack)
    }
}

/// Whether `e` is a write refused for lack of a valid permit: the
/// location is being deleted, holds no database or another one, or the
/// permit could not be renewed.
#[must_use]
pub fn is_write_refused(e: &NormaError) -> bool {
    e.details()
        .iter()
        .any(|d| d.rule.as_deref() == Some(WRITE_PERMIT_RULE))
}

/// Why a permit can never be granted again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Revocation {
    Deleting,
    NoDatabase,
    Replaced,
    Revoked,
}

impl Revocation {
    fn reason(self) -> &'static str {
        match self {
            Self::Deleting => "a deletion is in progress",
            Self::NoDatabase => "no database is there anymore",
            Self::Replaced => "another database was created there",
            Self::Revoked => "this node is deleting the database",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Grant {
    Unproven,
    Proven { db_id: DbId, until: Instant },
    Revoked(Revocation),
}

enum Standing {
    Valid { db_id: DbId, renew_soon: bool },
    Lapsed,
    Revoked(Revocation),
}

/// The write permit of one location on one node, shared by every fenced
/// client of that location on the node.
///
/// A renewal reads `_deleting.json`, which must be absent, then
/// `_normadb.json`, which must be present and name the database the permit
/// was first granted for; the permit is then valid for
/// [`FenceTiming::permit`] from the monotonic instant taken just before
/// the first read. Seeing the tombstone, no marker or another database
/// revokes it for good. Writes are issued only while it is valid and
/// abandoned after [`FenceTiming::write_bound`], so a deletion that waits
/// [`FenceTiming::horizon`] after writing `_deleting.json` outlives every
/// write any node issued under a permit.
#[derive(Debug)]
pub struct WritePermit {
    reader: ObjectStoreClient,
    timing: FenceTiming,
    grant: parking_lot::Mutex<Grant>,
    renewing: tokio::sync::Mutex<()>,
    background: AtomicBool,
}

impl WritePermit {
    fn new(reader: ObjectStoreClient, timing: FenceTiming) -> Self {
        Self {
            reader,
            timing,
            grant: parking_lot::Mutex::new(Grant::Unproven),
            renewing: tokio::sync::Mutex::new(()),
            background: AtomicBool::new(false),
        }
    }

    /// The durations this permit follows.
    #[must_use]
    pub fn timing(&self) -> FenceTiming {
        self.timing
    }

    /// Whether the permit can never be granted again.
    #[must_use]
    pub fn is_revoked(&self) -> bool {
        matches!(*self.grant.lock(), Grant::Revoked(_))
    }

    /// Revokes the permit for good: every later write through it fails.
    pub fn revoke(&self) {
        self.revoke_for(Revocation::Revoked);
    }

    fn revoke_for(&self, why: Revocation) {
        let mut grant = self.grant.lock();
        if !matches!(*grant, Grant::Revoked(_)) {
            *grant = Grant::Revoked(why);
        }
    }

    fn standing(&self, now: Instant) -> Standing {
        match *self.grant.lock() {
            Grant::Unproven => Standing::Lapsed,
            Grant::Proven { db_id, until } if now < until => Standing::Valid {
                db_id,
                renew_soon: until.saturating_duration_since(now) < self.timing.permit / 2,
            },
            Grant::Proven { .. } => Standing::Lapsed,
            Grant::Revoked(why) => Standing::Revoked(why),
        }
    }

    /// The deadline of a write issued now and the database the permit is
    /// proven for, renewing the permit first when it lapsed.
    pub(super) async fn issue(self: &Arc<Self>) -> Result<(Instant, DbId)> {
        if let Some(issued) = self.deadline_now()? {
            return Ok(issued);
        }
        self.renew().await?;
        self.deadline_now()?
            .ok_or_else(|| self.unrenewed("it lapsed during its renewal"))
    }

    fn deadline_now(self: &Arc<Self>) -> Result<Option<(Instant, DbId)>> {
        let now = Instant::now();
        match self.standing(now) {
            Standing::Valid { db_id, renew_soon } => {
                if renew_soon {
                    self.renew_in_background();
                }
                Ok(Some((
                    now.checked_add(self.timing.write_bound).unwrap_or(now),
                    db_id,
                )))
            }
            Standing::Lapsed => Ok(None),
            Standing::Revoked(why) => Err(self.refused(why)),
        }
    }

    async fn renew(&self) -> Result<()> {
        let _turn = self.renewing.lock().await;
        if !matches!(
            self.standing(Instant::now()),
            Standing::Lapsed
                | Standing::Valid {
                    renew_soon: true,
                    ..
                }
        ) {
            return Ok(());
        }
        let started = Instant::now();
        let proof = self
            .read_proof()
            .await
            .map_err(|e| self.unrenewed(e.message()))?;
        let until = started.checked_add(self.timing.permit).unwrap_or(started);
        let mut grant = self.grant.lock();
        *grant = match (*grant, proof) {
            (Grant::Revoked(why), _) | (_, Err(why)) => Grant::Revoked(why),
            (Grant::Proven { db_id, .. }, Ok(seen)) if db_id != seen => {
                Grant::Revoked(Revocation::Replaced)
            }
            (Grant::Proven { until: held, .. }, Ok(db_id)) => Grant::Proven {
                db_id,
                until: held.max(until),
            },
            (Grant::Unproven, Ok(db_id)) => Grant::Proven { db_id, until },
        };
        drop(grant);
        Ok(())
    }

    async fn read_proof(&self) -> Result<std::result::Result<DbId, Revocation>> {
        if self.reader.get_opt(layout::DELETING).await?.is_some() {
            return Ok(Err(Revocation::Deleting));
        }
        Ok(match self.reader.get_opt(layout::MARKER).await? {
            None => Err(Revocation::NoDatabase),
            Some(bytes) => Ok(from_record_bytes::<DbMarker>(layout::MARKER, &bytes)?.db_id),
        })
    }

    fn renew_in_background(self: &Arc<Self>) {
        if self.background.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.background.store(false, Ordering::Release);
            return;
        };
        let permit = Arc::clone(self);
        rt.spawn(async move {
            if let Err(e) = permit.renew().await {
                tracing::debug!(location = %permit.reader, error = %e,
                    "background renewal of a write permit failed");
            }
            permit.background.store(false, Ordering::Release);
        });
    }

    #[cold]
    #[inline(never)]
    pub(super) fn refused_for_another_database(&self) -> NormaError {
        self.refused(Revocation::Replaced)
    }

    #[cold]
    #[inline(never)]
    fn refused(&self, why: Revocation) -> NormaError {
        let message = format!("{}: writes are refused: {}", self.reader, why.reason());
        NormaError::with_details(
            ErrorCode::NotFound,
            message.clone(),
            vec![ErrorDetail::rule(WRITE_PERMIT_RULE, message)],
        )
    }

    #[cold]
    #[inline(never)]
    fn unrenewed(&self, why: &str) -> NormaError {
        let message = format!("{}: cannot renew the write permit: {why}", self.reader);
        NormaError::with_details(
            ErrorCode::Unavailable,
            message.clone(),
            vec![ErrorDetail::rule(WRITE_PERMIT_RULE, message)],
        )
    }
}

/// Runs `op`, a store call not yet polled, until `deadline`; `None` runs it
/// unbounded.
///
/// # Errors
///
/// `unavailable` when `op` did not complete by `deadline` and was dropped.
pub(super) async fn bounded<T>(
    deadline: Option<Instant>,
    what: &str,
    op: impl Future<Output = T>,
) -> Result<T> {
    match deadline {
        None => Ok(op.await),
        Some(deadline) => tokio::time::timeout_at(deadline.into(), op)
            .await
            .map_err(|_| abandoned(what)),
    }
}

/// The error of a write abandoned at its deadline.
#[cold]
#[inline(never)]
fn abandoned(what: &str) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("{what}: write abandoned: it did not complete within its write bound"),
    )
}

/// Whether a write with `deadline` may still publish now.
///
/// # Errors
///
/// The [`abandoned`] error once `deadline` has passed.
pub(crate) fn within(deadline: Option<Instant>, what: &std::path::Path) -> Result<()> {
    match deadline {
        Some(d) if Instant::now() >= d => Err(abandoned(&what.display().to_string())),
        _ => Ok(()),
    }
}

/// The write permits of one node, one per location (keyed by storage
/// URL), shared by every client of that location the node fences.
#[derive(Debug)]
pub struct WritePermits {
    timing: FenceTiming,
    by_location: parking_lot::Mutex<BTreeMap<String, Weak<WritePermit>>>,
}

impl WritePermits {
    /// A node's permits, all following `timing`.
    #[must_use]
    pub fn new(timing: FenceTiming) -> Self {
        Self {
            timing,
            by_location: parking_lot::Mutex::new(BTreeMap::new()),
        }
    }

    /// The durations every permit of the node follows.
    #[must_use]
    pub fn timing(&self) -> FenceTiming {
        self.timing
    }

    /// `client` fenced by the node's permit for `location`: the permit
    /// another client of the location holds, or a new one when none does
    /// or it was revoked.
    #[must_use]
    pub fn fence(&self, location: &str, client: ObjectStoreClient) -> ObjectStoreClient {
        let mut by_location = self.by_location.lock();
        let held = by_location
            .get(location)
            .and_then(Weak::upgrade)
            .filter(|p| !p.is_revoked());
        let permit = match held {
            Some(permit) => permit,
            None => {
                by_location.retain(|_, p| p.strong_count() > 0);
                let permit = Arc::new(WritePermit::new(client.unfenced(), self.timing));
                by_location.insert(location.to_owned(), Arc::downgrade(&permit));
                permit
            }
        };
        drop(by_location);
        client.with_permit(permit)
    }
}
