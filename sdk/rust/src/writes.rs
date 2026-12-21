//! Builders of the core writes. Only a [`Database`] makes them; a
//! [`ReadView`](crate::ReadView) has none.

use reqwest::Method;

use crate::changeset::ChangeSet;
use crate::database::Database;
use crate::error::Result;
use crate::mode::ResponseMode;
use crate::outcome::MutationOutcome;
use crate::reads::into_future;
use crate::transport::{new_idempotency_key, Body, Call};
use crate::validate::Problems;
use normadb_protocol::{
    CommitResult, EraseRequest, ErasureTarget, InputAcl, InteractiveReviewsRequest, Lifecycle,
    PatchField, RetractRequest, ReviewItem, ReviewsOutcome, StatePatchRequest, SyncOutcome,
    SyncRequest, TargetId, Tx,
};

/// `db.mutate(&changeset)` being built: commits the set synchronously.
///
/// Without [`idempotency_key`](Self::idempotency_key) a random key is sent,
/// so a retry after a lost response can never commit twice; pass a
/// deterministic key to make a job idempotent across crashes.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Mutate<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    changes: &'a ChangeSet,
    key: Option<String>,
}

impl<'a, M: ResponseMode> Mutate<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, changes: &'a ChangeSet) -> Self {
        Self {
            db,
            changes,
            key: None,
        }
    }

    /// Sets the `Idempotency-Key`: repeating it returns the original
    /// commit with `idempotent_replay: true`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Validates the set and commits it.
    ///
    /// # Errors
    ///
    /// The set's validation errors; `invalid_request` for a malformed key;
    /// `conflict`, `invariant_violation` and other API errors.
    pub async fn send(self) -> Result<M::Output<MutationOutcome>> {
        self.changes.validate()?;
        let key = self.key.unwrap_or_else(new_idempotency_key);
        let call = Call::write(
            Method::POST,
            self.db.db.path(&["/mutate"]),
            Body::json(self.changes.request())?,
        )
        .idempotency_key(Some(&key))?;
        let res = self
            .db
            .db
            .call::<normadb_protocol::MutationOutcome>(call)
            .await?;
        Ok(M::wrap(res.map(MutationOutcome::from)))
    }
}

into_future!(Mutate, MutationOutcome);

/// `db.sync(request)` being built: commits only what differs from the
/// declared state. A request without an idempotency key gets a random one.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct SyncCall<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    req: SyncRequest,
    bulk: bool,
}

impl<'a, M: ResponseMode> SyncCall<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, req: SyncRequest) -> Self {
        Self {
            db,
            req,
            bulk: false,
        }
    }

    /// Commits as a bulk batch without the interactive limits
    /// (`POST /sync/bulk`).
    pub fn bulk(mut self) -> Self {
        self.bulk = true;
        self
    }

    /// Sends the sync.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed key; API errors.
    pub async fn send(mut self) -> Result<M::Output<SyncOutcome>> {
        let key = self
            .req
            .idempotency_key
            .get_or_insert_with(new_idempotency_key)
            .clone();
        let path = if self.bulk { "/sync/bulk" } else { "/sync" };
        let call = Call::write(
            Method::POST,
            self.db.db.path(&[path]),
            Body::json(&self.req)?,
        )
        .idempotency_key(Some(&key))?;
        Ok(M::wrap(self.db.db.call(call).await?))
    }
}

into_future!(SyncCall, SyncOutcome);

/// `update_version_state(id)` / `update_edge_state(id)` being built. A
/// time coordinate left untouched keeps its value; a `clear_*` method sends
/// an explicit `null`.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct StateUpdate<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    target: TargetId,
    req: StatePatchRequest,
}

impl<'a, M: ResponseMode> StateUpdate<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, target: TargetId) -> Self {
        Self {
            db,
            target,
            req: StatePatchRequest::default(),
        }
    }

    /// Sets `valid_from`.
    pub fn valid_from(mut self, day: impl Into<String>) -> Self {
        self.req.set.valid_from = PatchField::Set(day.into());
        self
    }

    /// Sets `valid_to`.
    pub fn valid_to(mut self, day: impl Into<String>) -> Self {
        self.req.set.valid_to = PatchField::Set(day.into());
        self
    }

    /// Sets `asserted_at` (a dated item needs a [`correction`](Self::correction), K13).
    pub fn asserted_at(mut self, day: impl Into<String>) -> Self {
        self.req.set.asserted_at = PatchField::Set(day.into());
        self
    }

    /// Sets `end_asserted_at` (edges only, K14).
    pub fn end_asserted_at(mut self, day: impl Into<String>) -> Self {
        self.req.set.end_asserted_at = PatchField::Set(day.into());
        self
    }

    /// Resets `valid_from` to the beginning of time.
    pub fn clear_valid_from(mut self) -> Self {
        self.req.set.valid_from = PatchField::Null;
        self
    }

    /// Makes the item open-ended (`valid_to: null`).
    pub fn clear_valid_to(mut self) -> Self {
        self.req.set.valid_to = PatchField::Null;
        self
    }

    /// Makes the assertion day unknown.
    pub fn clear_asserted_at(mut self) -> Self {
        self.req.set.asserted_at = PatchField::Null;
        self
    }

    /// Clears `end_asserted_at` (edges only).
    pub fn clear_end_asserted_at(mut self) -> Self {
        self.req.set.end_asserted_at = PatchField::Null;
        self
    }

    /// Sets the lifecycle.
    pub fn lifecycle(mut self, lifecycle: Lifecycle) -> Self {
        self.req.set.lifecycle = Some(lifecycle);
        self
    }

    /// Sets the tier.
    pub fn tier(mut self, tier: impl Into<String>) -> Self {
        self.req.set.tier = Some(tier.into());
        self
    }

    /// Sets the ACL.
    pub fn acl(mut self, acl: InputAcl) -> Self {
        self.req.set.acl = Some(acl);
        self
    }

    /// Sets these flags.
    pub fn flags_set<S: Into<String>>(mut self, flags: impl IntoIterator<Item = S>) -> Self {
        self.req.set.flags_set = flags.into_iter().map(Into::into).collect();
        self
    }

    /// Clears these flags.
    pub fn flags_clear<S: Into<String>>(mut self, flags: impl IntoIterator<Item = S>) -> Self {
        self.req.set.flags_clear = flags.into_iter().map(Into::into).collect();
        self
    }

    /// The K13 correction note explaining a change of time coordinates.
    pub fn correction(mut self, note: impl Into<String>) -> Self {
        self.req.correction = Some(note.into());
        self
    }

    /// The audit note of the state row.
    pub fn state_note(mut self, note: impl Into<String>) -> Self {
        self.req.state_note = Some(note.into());
        self
    }

    /// Commits only while the item's state `tx` is still `tx`.
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.req.expect_tx = Some(tx);
        self
    }

    /// Commits only while the item's state hash is still `hash`.
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.req.expect_state_hash = Some(hash.into());
        self
    }

    /// Commits only while the head is still `tx`.
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.req.expected_head_tx = Some(tx);
        self
    }

    /// Sets the `Idempotency-Key`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.req.idempotency_key = Some(key.into());
        self
    }

    /// Checks the patch locally (days, K13, K14) and commits it.
    ///
    /// # Errors
    ///
    /// Local `invalid_request` / `invariant_violation`; `conflict` when a
    /// precondition no longer holds; API errors.
    pub async fn send(self) -> Result<M::Output<MutationOutcome>> {
        let (noun, is_edge) = match self.target.target_type {
            normadb_protocol::TargetType::Edge => ("edges", true),
            _ => ("versions", false),
        };
        let mut p = Problems::default();
        p.patch(
            "state",
            &self.req.set,
            self.req.correction.as_deref(),
            is_edge,
        );
        p.finish("state update")?;
        let id = self.target.id.to_string();
        let call = Call::write(
            Method::PATCH,
            self.db.db.path(&["/", noun, "/", &id, "/state"]),
            Body::json(&self.req)?,
        )
        .idempotency_key(self.req.idempotency_key.as_deref())?;
        let res = self
            .db
            .db
            .call::<normadb_protocol::MutationOutcome>(call)
            .await?;
        Ok(M::wrap(res.map(MutationOutcome::from)))
    }
}

into_future!(StateUpdate, MutationOutcome);

/// `retract_version(id)` / `retract_edge(id)` being built: sets
/// `lifecycle = retracted`.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Retract<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    target: TargetId,
    req: RetractRequest,
}

impl<'a, M: ResponseMode> Retract<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, target: TargetId) -> Self {
        Self {
            db,
            target,
            req: RetractRequest::default(),
        }
    }

    /// The audit note of the state row.
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.req.note = Some(note.into());
        self
    }

    /// Commits only while the item's state `tx` is still `tx`.
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.req.expect_tx = Some(tx);
        self
    }

    /// Commits only while the item's state hash is still `hash`.
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.req.expect_state_hash = Some(hash.into());
        self
    }

    /// Commits only while the head is still `tx`.
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.req.expected_head_tx = Some(tx);
        self
    }

    /// Sets the `Idempotency-Key`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.req.idempotency_key = Some(key.into());
        self
    }

    /// Sends the retraction.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed key; `conflict` when a
    /// precondition no longer holds; API errors.
    pub async fn send(self) -> Result<M::Output<MutationOutcome>> {
        let noun = match self.target.target_type {
            normadb_protocol::TargetType::Edge => "edges",
            _ => "versions",
        };
        let id = self.target.id.to_string();
        let call = Call::write(
            Method::POST,
            self.db.db.path(&["/", noun, "/", &id, "/retract"]),
            Body::json(&self.req)?,
        )
        .idempotency_key(self.req.idempotency_key.as_deref())?;
        let res = self
            .db
            .db
            .call::<normadb_protocol::MutationOutcome>(call)
            .await?;
        Ok(M::wrap(res.map(MutationOutcome::from)))
    }
}

into_future!(Retract, MutationOutcome);

/// `db.review(item)` being built: reviews committed atomically with their
/// preconditions (`POST /reviews`).
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Review<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    req: InteractiveReviewsRequest,
}

impl<'a, M: ResponseMode> Review<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, item: ReviewItem) -> Self {
        Self {
            db,
            req: InteractiveReviewsRequest::new(vec![item]),
        }
    }

    /// Adds another review to the same commit.
    pub fn and(mut self, item: ReviewItem) -> Self {
        self.req.reviews.push(item);
        self
    }

    /// Moves targets to `verified` (or `rejected`) per the review rules.
    pub fn apply(mut self, on: bool) -> Self {
        self.req.apply = on;
        self
    }

    /// Commits only while the head is still `tx`.
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.req.expected_head_tx = Some(tx);
        self
    }

    /// Sets the `Idempotency-Key`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.req.idempotency_key = Some(key.into());
        self
    }

    /// Sends the reviews.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed key; `conflict` when a
    /// precondition no longer holds; API errors.
    pub async fn send(self) -> Result<M::Output<ReviewsOutcome>> {
        let call = Call::write(
            Method::POST,
            self.db.db.path(&["/reviews"]),
            Body::json(&self.req)?,
        )
        .idempotency_key(self.req.idempotency_key.as_deref())?;
        Ok(M::wrap(self.db.db.call(call).await?))
    }
}

into_future!(Review, ReviewsOutcome);

/// `db.erase(targets, reason)` being built (`POST /erase`).
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct Erase<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    req: EraseRequest,
    key: Option<String>,
}

impl<'a, M: ResponseMode> Erase<'a, M> {
    pub(crate) fn new(db: &'a Database<M>, targets: Vec<ErasureTarget>, reason: String) -> Self {
        Self {
            db,
            req: EraseRequest {
                targets,
                reason,
                immediate: false,
            },
            key: None,
        }
    }

    /// Runs the erasure pipeline now.
    pub fn immediate(mut self, on: bool) -> Self {
        self.req.immediate = on;
        self
    }

    /// Sets the `Idempotency-Key`: a repeat returns the original commit.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Sends the erasure.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty reason or a malformed key; API
    /// errors.
    pub async fn send(self) -> Result<M::Output<CommitResult>> {
        if self.req.reason.trim().is_empty() {
            return Err(crate::error::NormaError::invalid(
                "erase: reason is required",
            ));
        }
        let call = Call::write(
            Method::POST,
            self.db.db.path(&["/erase"]),
            Body::json(&self.req)?,
        )
        .idempotency_key(self.key.as_deref())?;
        Ok(M::wrap(self.db.db.call(call).await?))
    }
}

into_future!(Erase, CommitResult);
