//! `Database`: the core reads of a [`ReadView`], the core writes, and the
//! `drafts()` and `admin()` namespaces.

use std::sync::Arc;

use crate::batch::{BatchOpen, BatchSession};
use crate::changeset::ChangeSet;
use crate::error::Result;
use crate::mode::{Raw, ResponseMode};
use crate::namespaces::{Admin, Drafts};
use crate::outcome::MutationOutcome;
use crate::pin::PinOpen;
use crate::transport::Call;
use crate::view::{DbTarget, ReadView};
use crate::writes::{Erase, Mutate, Retract, Review, StateUpdate, SyncCall};
use normadb_protocol::{
    EdgeId, ErasureTarget, HeadResponse, InputRedirect, InputResolution, Lifecycle, MentionId,
    MutateRequest, ReviewItem, SyncRequest, TargetId, VersionId,
};

/// One database: the core reads (it dereferences to a [`ReadView`] with no
/// read context), the core writes, and the [`drafts`](Self::drafts) and
/// [`admin`](Self::admin) namespaces. Cheap to clone.
///
/// ```no_run
/// # async fn f(client: normadb_client::NormaClient) -> normadb_client::Result<()> {
/// use normadb_client::{ChangeSet, InputState, Source};
/// let db = client.database("ny-law");
/// let mut cs = ChangeSet::new("statute-extractor");
/// cs.node("/us/ny/lab/s201", "statute_section", "us/ny")?;
/// let v = cs
///     .version("/us/ny/lab/s201", "Text.", Source::new("https://gazette.example", "statute-extractor"),
///         InputState::tier("machine").valid_from("2019-01-01").asserted_at("2018-11-20"))?
///     .reference();
/// let out = db.mutate(&cs).await?;
/// let v1 = out.version(&v)?;
/// db.update_version_state(v1.id)
///     .valid_to("2030-01-01")
///     .correction("Amended by 2025 session law")
///     .expect_state_hash(v1.state_hash)
///     .await?;
/// let pack = db.at().tx(out.tx).query("notice").send().await?;
/// assert_eq!(db.replay(&pack.audit_record()).await?.matches, Some(true));
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct Database<M: ResponseMode = crate::mode::Plain> {
    view: ReadView<M>,
}

impl<M: ResponseMode> std::ops::Deref for Database<M> {
    type Target = ReadView<M>;

    #[inline]
    fn deref(&self) -> &ReadView<M> {
        &self.view
    }
}

impl<M: ResponseMode> Database<M> {
    pub(crate) fn new(db: Arc<DbTarget>) -> Self {
        Self {
            view: ReadView::new(db),
        }
    }

    /// This database with every call returning a
    /// [`RawResponse`](crate::RawResponse).
    #[must_use]
    pub fn with_raw_response(&self) -> Database<Raw> {
        Database::new(Arc::clone(&self.view.db))
    }

    /// A view pinned to the current head commit (one `GET /head`), so that
    /// several reads see the same state.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn snapshot(&self) -> Result<ReadView<M>> {
        let head: HeadResponse = self
            .db
            .call(Call::get(self.db.path(&["/head"])))
            .await?
            .data;
        Ok(self.at().tx(head.tx))
    }

    /// Drafts: work-in-progress change sets, saved without committing.
    #[must_use]
    pub fn drafts(&self) -> Drafts<'_, M> {
        Drafts::new(self)
    }

    /// Administration: head, settings, pack, compaction, verification,
    /// rollback, audit documents and pins.
    #[must_use]
    pub fn admin(&self) -> Admin<'_, M> {
        Admin::new(self)
    }

    /// Commits `changes` synchronously (`POST /mutate`), with a random
    /// `Idempotency-Key` unless one is set.
    pub fn mutate<'a>(&'a self, changes: &'a ChangeSet) -> Mutate<'a, M> {
        Mutate::new(self, changes)
    }

    /// Declarative sync (`POST /sync`): commits only what differs.
    pub fn sync(&self, req: SyncRequest) -> SyncCall<'_, M> {
        SyncCall::new(self, req)
    }

    /// Opens a batch for bulk ingest by `producer`.
    pub fn batch(&self, producer: impl Into<String>) -> BatchOpen<'_> {
        BatchOpen::new(&self.view.db, producer.into())
    }

    /// A session for an existing batch, e.g. to poll it from another
    /// process.
    #[must_use]
    pub fn attach_batch(&self, batch_id: impl Into<String>) -> BatchSession {
        BatchSession::new(
            Arc::clone(&self.view.db),
            batch_id.into(),
            Default::default(),
        )
    }

    /// Patches the state of version `id` (`PATCH /versions/{id}/state`).
    pub fn update_version_state(&self, id: VersionId) -> StateUpdate<'_, M> {
        StateUpdate::new(self, TargetId::version(id))
    }

    /// Patches the state of edge `id` (`PATCH /edges/{id}/state`).
    pub fn update_edge_state(&self, id: EdgeId) -> StateUpdate<'_, M> {
        StateUpdate::new(self, TargetId::edge(id))
    }

    /// Retracts version `id`, a verified version; withdraw a `proposed`
    /// one with [`withdraw_version`](Self::withdraw_version). Retracting a
    /// version the caller created needs only the `write` permission and
    /// records no review; retracting another principal's version needs
    /// the `review` permission (else `forbidden` with rule
    /// `reject_needs_review`) and records a `reject` review.
    pub fn retract_version(&self, id: VersionId) -> Retract<'_, M> {
        Retract::new(self, TargetId::version(id))
    }

    /// Retracts edge `id`, under the same rule as
    /// [`retract_version`](Self::retract_version).
    pub fn retract_edge(&self, id: EdgeId) -> Retract<'_, M> {
        Retract::new(self, TargetId::edge(id))
    }

    /// Withdraws version `id`: a state patch setting `lifecycle =
    /// rejected` (add a note with [`StateUpdate::state_note`]). On a
    /// `proposed` version the caller created this is a withdrawal, which
    /// needs only the `write` permission and records no review. On a
    /// version another principal created the same request is a rejection:
    /// it needs the `review` permission (else `forbidden` with rule
    /// `reject_needs_review`) and records a `reject` review.
    pub fn withdraw_version(&self, id: VersionId) -> StateUpdate<'_, M> {
        self.update_version_state(id).lifecycle(Lifecycle::Rejected)
    }

    /// Withdraws edge `id`, as [`withdraw_version`](Self::withdraw_version).
    pub fn withdraw_edge(&self, id: EdgeId) -> StateUpdate<'_, M> {
        self.update_edge_state(id).lifecycle(Lifecycle::Rejected)
    }

    /// Reviews an item (`POST /reviews`); add more with
    /// [`Review::and`].
    pub fn review(&self, item: ReviewItem) -> Review<'_, M> {
        Review::new(self, item)
    }

    /// Erases items (`POST /erase`): versions, edges and mentions by
    /// [`TargetId`], nodes and node attributes by [`ErasureTarget`].
    pub fn erase<T: Into<ErasureTarget>>(
        &self,
        targets: impl IntoIterator<Item = T>,
        reason: impl Into<String>,
    ) -> Erase<'_, M> {
        Erase::new(
            self,
            targets.into_iter().map(Into::into).collect(),
            reason.into(),
        )
    }

    /// Resolves mention `mention` to node `node_uri`, as a one-row mutation.
    ///
    /// # Errors
    ///
    /// As [`mutate`](Self::mutate).
    pub async fn resolve_mention(
        &self,
        mention: MentionId,
        node_uri: impl Into<String>,
    ) -> Result<M::Output<MutationOutcome>> {
        let cs = ChangeSet::try_from(MutateRequest {
            resolutions: vec![InputResolution {
                mention,
                node: Some(node_uri.into()),
                confidence: None,
                lifecycle: None,
            }],
            ..MutateRequest::default()
        })?;
        self.mutate(&cs).send().await
    }

    /// Redirects node `from_uri` to the survivor `to_uri`, as a one-row
    /// mutation.
    ///
    /// # Errors
    ///
    /// As [`mutate`](Self::mutate).
    pub async fn redirect_node(
        &self,
        from_uri: impl Into<String>,
        to_uri: impl Into<String>,
    ) -> Result<M::Output<MutationOutcome>> {
        let cs = ChangeSet::try_from(MutateRequest {
            redirects: vec![InputRedirect {
                node: from_uri.into(),
                to: Some(to_uri.into()),
            }],
            ..MutateRequest::default()
        })?;
        self.mutate(&cs).send().await
    }

    /// Pins a commit for external engines; read its Parquet files with
    /// [`PinnedSnapshot::parquet_files`](crate::PinnedSnapshot::parquet_files)
    /// and release it when done.
    pub fn pin(&self) -> PinOpen<'_> {
        PinOpen::new(&self.view.db)
    }
}
