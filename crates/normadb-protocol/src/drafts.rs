//! Draft request and response types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::batch::AssignedIds;
use crate::common::{TimestampUs, Tx};
use crate::error::ErrorDetail;
use crate::input::InputAcl;
use crate::mutate::MutateRequest;

/// `POST /v1/db/{db}/drafts`. The server assigns the draft ID.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CreateDraftRequest {
    /// Who else may see it (default: the owner only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// The draft content.
    pub payload: MutateRequest,
}

impl CreateDraftRequest {
    /// A draft of `payload`.
    #[must_use]
    pub fn new(payload: MutateRequest) -> Self {
        Self {
            payload,
            ..Self::default()
        }
    }

    /// Sets `acl`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn acl(mut self, acl: InputAcl) -> Self {
        self.acl = Some(acl);
        self
    }
}

/// `PUT /v1/db/{db}/drafts/{id}`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SaveDraftRequest {
    /// The revision being replaced.
    pub expect_rev: u64,
    /// A new ACL (default: unchanged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// The new content.
    pub payload: MutateRequest,
}

impl SaveDraftRequest {
    /// Replaces revision `expect_rev` with `payload`.
    #[must_use]
    pub fn new(expect_rev: u64, payload: MutateRequest) -> Self {
        Self {
            expect_rev,
            acl: None,
            payload,
        }
    }

    /// Sets `acl`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn acl(mut self, acl: InputAcl) -> Self {
        self.acl = Some(acl);
        self
    }
}

/// The result of `POST /drafts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DraftCreated {
    /// The draft ID.
    pub draft_id: String,
    /// The revision (1).
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Save time (µs).
    pub updated_at: TimestampUs,
}

/// A draft without its payload (`GET /drafts`, `PUT /drafts/{id}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DraftSummary {
    /// The draft ID.
    pub draft_id: String,
    /// The revision.
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Who else may see it.
    pub acl: InputAcl,
    /// Last save time (µs).
    pub updated_at: TimestampUs,
}

/// A draft with its payload (`GET /drafts/{id}`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Draft {
    /// The draft ID.
    pub draft_id: String,
    /// The revision.
    pub draft_rev: u64,
    /// The owner.
    pub owner_principal: String,
    /// Who else may see it.
    pub acl: InputAcl,
    /// Last save time (µs).
    pub updated_at: TimestampUs,
    /// The content, a mutation request.
    pub payload: Value,
}

impl Draft {
    /// The payload as a [`MutateRequest`].
    ///
    /// # Errors
    ///
    /// A JSON error when the payload is not a mutation request.
    pub fn mutation(&self) -> serde_json::Result<MutateRequest> {
        MutateRequest::deserialize(&self.payload)
    }
}

/// The result of `DELETE /drafts/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DraftDeleted {
    /// The draft ID.
    pub draft_id: String,
    /// Always `true`.
    pub deleted: bool,
}

/// The result of `POST /drafts/{id}/preview` without a query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct DraftPreview {
    /// The draft ID.
    pub draft_id: String,
    /// The revision previewed.
    pub draft_rev: u64,
    /// Whether the draft would commit.
    pub valid: bool,
    /// The error code when invalid.
    #[serde(default)]
    pub code: Option<String>,
    /// The error message when invalid.
    #[serde(default)]
    pub message: Option<String>,
    /// Every violation found.
    #[serde(default)]
    pub violations: Vec<ErrorDetail>,
    /// State rows triggers would produce.
    #[serde(default)]
    pub triggered: u64,
    /// The commit the preview is based on.
    #[serde(default)]
    pub base_tx: Option<Tx>,
    /// IDs the commit would assign.
    #[serde(default)]
    pub assigned: Option<AssignedIds>,
}
