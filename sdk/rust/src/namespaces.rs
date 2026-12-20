//! The secondary namespaces of a database: `drafts()` and `admin()`.

use reqwest::Method;
use serde::Deserialize;
use serde_json::Value;

use crate::changeset::ChangeSet;
use crate::database::Database;
use crate::error::{NormaError, Result};
use crate::mode::ResponseMode;
use crate::outcome::MutationOutcome;
use crate::pack::EvidencePack;
use crate::pin::CanonicalView;
use crate::reads::into_future;
use crate::transport::{enc, new_idempotency_key, Body, Call, Safety};
use crate::validate::check_read;
use normadb_protocol::{
    CommitResult, CompactReport, CompactRequest, CreateDraftRequest, Draft, DraftCreated,
    DraftDeleted, DraftPreview, DraftSummary, HeadResponse, InputAcl, PackInfo, Pin, QueryRequest,
    RollbackRequest, SaveDraftRequest, SettingsInfo, Tx, VerifyCheck, VerifyReport,
};

/// Work-in-progress change sets, saved on the server without committing.
#[derive(Debug)]
pub struct Drafts<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
}

impl<'a, M: ResponseMode> Drafts<'a, M> {
    pub(crate) fn new(db: &'a Database<M>) -> Self {
        Self { db }
    }

    fn path(&self, id: &str, suffix: &str) -> String {
        self.db.db.path(&["/drafts/", &enc(id), suffix])
    }

    /// `POST /drafts`: saves `changes` as a new draft.
    ///
    /// # Errors
    ///
    /// The set's validation errors; API errors.
    pub async fn create(&self, changes: &ChangeSet) -> Result<M::Output<DraftCreated>> {
        self.create_draft(changes, None).await
    }

    /// As [`create`](Self::create), shared with the labels of `acl`.
    ///
    /// # Errors
    ///
    /// As [`create`](Self::create).
    pub async fn create_with_acl(
        &self,
        changes: &ChangeSet,
        acl: InputAcl,
    ) -> Result<M::Output<DraftCreated>> {
        self.create_draft(changes, Some(acl)).await
    }

    async fn create_draft(
        &self,
        changes: &ChangeSet,
        acl: Option<InputAcl>,
    ) -> Result<M::Output<DraftCreated>> {
        changes.validate()?;
        let mut req = CreateDraftRequest::new(changes.request().clone());
        req.acl = acl;
        let call = Call::write(
            Method::POST,
            self.db.db.path(&["/drafts"]),
            Body::json(&req)?,
        );
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `GET /drafts/{id}`: a draft with its payload
    /// (`ChangeSet::try_from(draft.mutation()?)` makes it a set again).
    ///
    /// # Errors
    ///
    /// `not_found` (also for a draft the caller may not see); API errors.
    pub async fn get(&self, id: &str) -> Result<M::Output<Draft>> {
        Ok(M::wrap(
            self.db.db.call(Call::get(self.path(id, ""))).await?,
        ))
    }

    /// `PUT /drafts/{id}`: replaces revision `expect_rev` with `changes`.
    ///
    /// # Errors
    ///
    /// The set's validation errors; `conflict` (rule `expect_rev`) when the
    /// draft changed; API errors.
    pub async fn update(
        &self,
        id: &str,
        expect_rev: u64,
        changes: &ChangeSet,
    ) -> Result<M::Output<DraftSummary>> {
        changes.validate()?;
        let req = SaveDraftRequest::new(expect_rev, changes.request().clone());
        let call = Call::write(Method::PUT, self.path(id, ""), Body::json(&req)?);
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `POST /drafts/{id}/preview`: validates the draft against the head
    /// without committing it (an invalid draft is `valid: false`).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn preview(&self, id: &str) -> Result<M::Output<DraftPreview>> {
        let call = Call::read(self.path(id, "/preview"), Body::empty_object());
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `POST /drafts/{id}/preview` with a query: its pack with the draft as
    /// an overlay.
    ///
    /// # Errors
    ///
    /// The draft's violations and other API errors.
    pub async fn preview_query(
        &self,
        id: &str,
        query: &QueryRequest,
    ) -> Result<M::Output<EvidencePack>> {
        check_read(&query.read)?;
        let body = Body::json(&serde_json::json!({ "query": query }))?;
        let res = self
            .db
            .db
            .call::<normadb_protocol::QueryResult>(Call::read(self.path(id, "/preview"), body))
            .await?;
        Ok(M::wrap(res.map(|r| {
            EvidencePack::new(r.pack, r.explain, query.clone())
        })))
    }

    /// `POST /drafts/{id}/submit`: commits the draft as `mutate` would and
    /// deletes it, with a random `Idempotency-Key` unless one is set.
    pub fn submit(&self, id: impl Into<String>) -> DraftSubmit<'a, M> {
        DraftSubmit {
            db: self.db,
            id: id.into(),
            key: None,
        }
    }

    /// `DELETE /drafts/{id}`.
    ///
    /// # Errors
    ///
    /// `not_found` and other API errors.
    pub async fn delete(&self, id: &str) -> Result<M::Output<DraftDeleted>> {
        let call = Call::write(Method::DELETE, self.path(id, ""), Body::None);
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `GET /drafts`: the drafts the caller may see, without payloads.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list(&self) -> Result<M::Output<Vec<DraftSummary>>> {
        #[derive(Deserialize)]
        struct Drafts {
            drafts: Vec<DraftSummary>,
        }
        let res = self
            .db
            .db
            .call::<Drafts>(Call::get(self.db.db.path(&["/drafts"])))
            .await?;
        Ok(M::wrap(res.map(|d| d.drafts)))
    }
}

/// `drafts().submit(id)` being built.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct DraftSubmit<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
    id: String,
    key: Option<String>,
}

impl<M: ResponseMode> DraftSubmit<'_, M> {
    /// Sets the `Idempotency-Key`.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Submits the draft.
    ///
    /// # Errors
    ///
    /// `invalid_request` for a malformed key; API errors.
    pub async fn send(self) -> Result<M::Output<MutationOutcome>> {
        let key = self.key.unwrap_or_else(new_idempotency_key);
        let path = self.db.db.path(&["/drafts/", &enc(&self.id), "/submit"]);
        let call =
            Call::write(Method::POST, path, Body::empty_object()).idempotency_key(Some(&key))?;
        let res = self
            .db
            .db
            .call::<normadb_protocol::MutationOutcome>(call)
            .await?;
        Ok(M::wrap(res.map(MutationOutcome::from)))
    }
}

into_future!(DraftSubmit, MutationOutcome);

/// Administration of one database.
#[derive(Debug)]
pub struct Admin<'a, M: ResponseMode = crate::mode::Plain> {
    db: &'a Database<M>,
}

impl<'a, M: ResponseMode> Admin<'a, M> {
    pub(crate) fn new(db: &'a Database<M>) -> Self {
        Self { db }
    }

    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        parts: &[&str],
    ) -> Result<crate::mode::RawResponse<T>> {
        self.db.db.call(Call::get(self.db.db.path(parts))).await
    }

    async fn write<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Body,
    ) -> Result<M::Output<T>> {
        let call = Call::write(method, self.db.db.path(&[path]), body);
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `GET /head`: the head commit, pack and settings.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn info(&self) -> Result<M::Output<HeadResponse>> {
        Ok(M::wrap(self.get(&["/head"]).await?))
    }

    /// The settings in force (from `GET /head`).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn settings(&self) -> Result<M::Output<SettingsInfo>> {
        let res = self.get::<HeadResponse>(&["/head"]).await?;
        Ok(M::wrap(res.map(|h| SettingsInfo {
            tx: Some(h.tx),
            manifest_sha256: h.manifest_sha256,
            settings: h.settings.unwrap_or(Value::Null),
        })))
    }

    /// `PATCH /settings` with a partial settings document.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn update_settings(&self, patch: &Value) -> Result<M::Output<SettingsInfo>> {
        self.write(Method::PATCH, "/settings", Body::json(patch)?)
            .await
    }

    /// `PUT /pack`: activates a pack version, given its TOML source.
    ///
    /// # Errors
    ///
    /// `pack_change_forbidden` and other API errors.
    pub async fn update_pack(&self, pack_toml: &str) -> Result<M::Output<PackInfo>> {
        let body = Body::Bytes {
            bytes: pack_toml.as_bytes().to_vec(),
            content_type: "application/toml",
        };
        self.write(Method::PUT, "/pack", body).await
    }

    /// `POST /compact`: requests compaction.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn compact(&self, req: &CompactRequest) -> Result<M::Output<CompactReport>> {
        self.write(Method::POST, "/compact", Body::json(req)?).await
    }

    /// `POST /verify`: runs verification checks (all of them for an empty
    /// list).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn verify(&self, checks: &[VerifyCheck]) -> Result<M::Output<VerifyReport>> {
        let body = if checks.is_empty() {
            Body::empty_object()
        } else {
            Body::json(&serde_json::json!({ "checks": checks }))?
        };
        let call = Call::new(Method::POST, self.db.db.path(&["/verify"]), Safety::Read).body(body);
        Ok(M::wrap(self.db.db.call(call).await?))
    }

    /// `POST /rollback`: withdraws batches.
    ///
    /// # Errors
    ///
    /// `invalid_request` without a batch or a reason; API errors.
    pub async fn rollback(&self, req: &RollbackRequest) -> Result<M::Output<CommitResult>> {
        if req.batch_ids.is_empty() || req.reason.trim().is_empty() {
            return Err(NormaError::invalid(
                "rollback: batch_ids and reason are required",
            ));
        }
        self.write(Method::POST, "/rollback", Body::json(req)?)
            .await
    }

    /// `GET /manifests/{tx}` (audit).
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn manifest(&self, tx: Tx) -> Result<M::Output<Value>> {
        Ok(M::wrap(self.get(&["/manifests/", &tx.to_string()]).await?))
    }

    /// `GET /views/{tx}` (audit): the canonical files live at `tx`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn view(&self, tx: Tx) -> Result<M::Output<CanonicalView>> {
        Ok(M::wrap(self.get(&["/views/", &tx.to_string()]).await?))
    }

    /// `GET /pins`: the pins of the database.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn pins(&self) -> Result<M::Output<Vec<Pin>>> {
        #[derive(Deserialize)]
        struct Pins {
            pins: Vec<Pin>,
        }
        Ok(M::wrap(self.get::<Pins>(&["/pins"]).await?.map(|p| p.pins)))
    }
}
