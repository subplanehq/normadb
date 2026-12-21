//! Review request and outcome types.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::batch::AssignedIds;
use crate::common::{is_false, EdgeId, NodeId, TargetType, Tx, Verdict, VersionId};
use crate::input::TargetId;
use crate::rows::InputReview;

/// One review of `POST /reviews` with preconditions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReviewItem {
    /// The item.
    pub target: TargetId,
    /// The verdict.
    pub verdict: Verdict,
    /// The tier reviewed at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// A note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The state `tx` the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_tx: Option<Tx>,
    /// The state hash the item must still have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_state_hash: Option<String>,
}

impl ReviewItem {
    /// An approval of `target`.
    #[must_use]
    pub fn approve(target: TargetId) -> Self {
        Self {
            target,
            verdict: Verdict::Approve,
            tier: None,
            note: None,
            expect_tx: None,
            expect_state_hash: None,
        }
    }

    /// A rejection of `target`.
    #[must_use]
    pub fn reject(target: TargetId) -> Self {
        Self {
            verdict: Verdict::Reject,
            ..Self::approve(target)
        }
    }

    /// Sets `tier`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn tier(mut self, tier: impl Into<String>) -> Self {
        self.tier = Some(tier.into());
        self
    }

    /// Sets `note`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.note = Some(note.into());
        self
    }

    /// Sets `expect_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_tx(mut self, tx: Tx) -> Self {
        self.expect_tx = Some(tx);
        self
    }

    /// Sets `expect_state_hash`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expect_state_hash(mut self, hash: impl Into<String>) -> Self {
        self.expect_state_hash = Some(hash.into());
        self
    }
}

/// `POST /reviews` with an idempotency key and preconditions (spec 08
/// §6.3), committed atomically with its checks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct InteractiveReviewsRequest {
    /// The reviews.
    pub reviews: Vec<ReviewItem>,
    /// Move targets to `verified` (or `rejected`) per the review rules.
    #[serde(default, skip_serializing_if = "is_false")]
    pub apply: bool,
    /// Makes the request idempotent (also sent as `Idempotency-Key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Commit only while the head is this commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_tx: Option<Tx>,
}

impl InteractiveReviewsRequest {
    /// A request for `reviews`.
    #[must_use]
    pub fn new(reviews: Vec<ReviewItem>) -> Self {
        Self {
            reviews,
            ..Self::default()
        }
    }

    /// Sets `apply`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn apply(mut self, on: bool) -> Self {
        self.apply = on;
        self
    }

    /// Sets `idempotency_key`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Sets `expected_head_tx`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn expected_head_tx(mut self, tx: Tx) -> Self {
        self.expected_head_tx = Some(tx);
        self
    }
}

/// New state hashes by ID (decimal string) of the versions and edges whose
/// state a commit wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct StateHashes {
    /// Version ID → state hash.
    #[serde(default)]
    pub versions: BTreeMap<String, String>,
    /// Edge ID → state hash.
    #[serde(default)]
    pub edges: BTreeMap<String, String>,
}

impl StateHashes {
    /// The new state hash of version `id`.
    #[must_use]
    pub fn version(&self, id: VersionId) -> Option<&str> {
        self.versions.get(&id.to_string()).map(String::as_str)
    }

    /// The new state hash of edge `id`.
    #[must_use]
    pub fn edge(&self, id: EdgeId) -> Option<&str> {
        self.edges.get(&id.to_string()).map(String::as_str)
    }
}

/// The synchronous result of an interactive write (spec 08 §6.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct MutationOutcome {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// The batch.
    pub batch_id: String,
    /// The commit kind.
    #[serde(default)]
    pub kind: Option<String>,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// IDs assigned to batch-local names.
    #[serde(default)]
    pub assigned: AssignedIds,
    /// New state hashes.
    #[serde(default)]
    pub state_hashes: StateHashes,
    /// State rows produced by triggers.
    #[serde(default)]
    pub triggered: u64,
    /// The version created by `POST /versions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<VersionId>,
    /// The submitted draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
    /// Whether the submitted draft was deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_deleted: Option<bool>,
}

impl MutationOutcome {
    /// The ID assigned to version ref `r`.
    #[must_use]
    pub fn version(&self, r: &str) -> Option<VersionId> {
        self.assigned.versions.get(r).copied()
    }

    /// The ID assigned to edge ref `r`.
    #[must_use]
    pub fn edge(&self, r: &str) -> Option<EdgeId> {
        self.assigned.edges.get(r).copied()
    }

    /// The ID assigned to the new node `uri`.
    #[must_use]
    pub fn node(&self, uri: &str) -> Option<NodeId> {
        self.assigned.nodes.get(uri).copied()
    }
}

/// `POST /reviews` (spec 08 §6.3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReviewsRequest {
    /// The reviews.
    pub reviews: Vec<InputReview>,
    /// Move targets to `verified` when the review rules are satisfied.
    #[serde(default, skip_serializing_if = "is_false")]
    pub apply: bool,
}

/// What happened to one reviewed target.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReviewTargetOutcome {
    /// The type.
    pub target_type: TargetType,
    /// The ID.
    pub target_id: u64,
    /// Whether verified after the commit.
    pub verified: bool,
    /// Approvals still required.
    pub remaining_approvals: u32,
    /// Whether a reject blocks verification.
    pub blocked_by_reject: bool,
}

/// The result of `POST /reviews`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReviewsOutcome {
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: String,
    /// The batch recorded.
    pub batch_id: String,
    /// IDs of the recorded reviews.
    #[serde(default)]
    pub review_ids: Vec<u64>,
    /// One per distinct target.
    pub targets: Vec<ReviewTargetOutcome>,
    /// Trigger rows.
    #[serde(default)]
    pub triggered: u64,
    /// The commit kind (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Whether the idempotency key was already committed.
    #[serde(default)]
    pub idempotent_replay: bool,
    /// New state hashes (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_hashes: Option<StateHashes>,
    /// The targets now `rejected` (requests with a key or a precondition).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected: Vec<TargetId>,
}
