//! Batch open, status and commit types.

use std::collections::BTreeMap;

use serde::de::Deserializer;
use serde::{Deserialize, Serialize};

use crate::common::{is_false, EdgeId, MentionId, NodeId, Tx, VersionId};
use crate::error::ErrorBody;

/// The state of a batch (spec 08 §6.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum BatchState {
    /// Accepting uploads, unless `error` says why its last commit failed:
    /// then it waits to be committed again or discarded.
    Open,
    /// Waiting for the committer.
    Queued,
    /// Being built.
    Building,
    /// Built (overlay ready).
    Built,
    /// Being committed.
    Committing,
    /// Committed.
    Committed,
    /// Rejected for good; `error` says why.
    Rejected,
    /// A state this SDK does not know.
    #[serde(other)]
    Unknown,
}

/// `POST /batches`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct OpenBatchRequest {
    /// The batch ID to open, a ULID; default one the server assigns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    /// The producer.
    pub producer: String,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
    /// A note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Import mode: new items may start `rejected` (K7) and the committing
    /// principal needs `admin`. Only `/batches` accepts this opt-in.
    #[serde(default, skip_serializing_if = "is_false")]
    pub import: bool,
}

impl OpenBatchRequest {
    /// A request for `producer`.
    pub fn new(producer: impl Into<String>) -> Self {
        Self {
            producer: producer.into(),
            ..Default::default()
        }
    }

    /// Sets the batch ID (a ULID) instead of letting the server assign one.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn batch_id(mut self, id: impl Into<String>) -> Self {
        self.batch_id = Some(id.into());
        self
    }

    /// Sets the producer version.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn producer_version(mut self, v: impl Into<String>) -> Self {
        self.producer_version = Some(v.into());
        self
    }

    /// Sets the note.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn note(mut self, n: impl Into<String>) -> Self {
        self.note = Some(n.into());
        self
    }

    /// Sets import mode.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn import(mut self, on: bool) -> Self {
        self.import = on;
        self
    }
}

/// IDs assigned to batch-local names.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct AssignedIds {
    /// New node URI → node ID.
    #[serde(default)]
    pub nodes: BTreeMap<String, NodeId>,
    /// Version ref → version ID.
    #[serde(default)]
    pub versions: BTreeMap<String, VersionId>,
    /// Edge ref → edge ID.
    #[serde(default)]
    pub edges: BTreeMap<String, EdgeId>,
    /// Mention ref → mention ID.
    #[serde(default)]
    pub mentions: BTreeMap<String, MentionId>,
}

/// `GET /batches/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct BatchStatus {
    /// The batch.
    pub batch_id: String,
    /// Its state.
    pub state: BatchState,
    /// The commit that made it visible.
    #[serde(default)]
    pub tx: Option<Tx>,
    /// That manifest's hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// IDs assigned to batch-local names.
    #[serde(default, deserialize_with = "null_default")]
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    #[serde(default, deserialize_with = "null_default")]
    pub triggered: u64,
    /// Every violation, when rejected; why the last commit failed, when
    /// open.
    #[serde(default)]
    pub error: Option<ErrorBody>,
    /// Whether a build is staged for overlay queries.
    #[serde(default)]
    pub overlay_ready: bool,
    /// The commit the staged build is based on.
    #[serde(default)]
    pub base_tx: Option<Tx>,
}

impl BatchStatus {
    /// Whether the last commit failed for a reason that is not the batch's
    /// own (`error` says which), so that committing it again may succeed.
    #[must_use]
    pub fn commit_failed(&self) -> bool {
        self.state == BatchState::Open && self.error.is_some()
    }
}

fn null_default<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
    d: D,
) -> Result<T, D::Error> {
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// The result of a committed batch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct CommitOutcome {
    /// The batch.
    pub batch_id: String,
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// IDs assigned to batch-local names.
    pub assigned: AssignedIds,
    /// State rows produced by triggers.
    pub triggered: u64,
}

impl CommitOutcome {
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
    /// The ID assigned to mention ref `r`.
    #[must_use]
    pub fn mention(&self, r: &str) -> Option<MentionId> {
        self.assigned.mentions.get(r).copied()
    }
}
