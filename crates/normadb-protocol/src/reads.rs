//! Head and change-log request and response types.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::common::{PackEcho, TimestampUs, Tx};

/// `GET /head`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct HeadResponse {
    /// The database ID.
    #[serde(default)]
    pub db_id: Option<String>,
    /// The head commit.
    pub tx: Tx,
    /// Its manifest hash.
    #[serde(default)]
    pub manifest_sha256: Option<String>,
    /// When it was committed (µs).
    #[serde(default)]
    pub committed_at: Option<TimestampUs>,
    /// Layout epoch.
    #[serde(default)]
    pub layout_epoch: Option<u64>,
    /// The pack in force.
    #[serde(default)]
    pub pack: Option<PackEcho>,
    /// The settings in force.
    #[serde(default)]
    pub settings: Option<Value>,
    /// Number of live segments.
    #[serde(default)]
    pub segments: Option<u64>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A change-log row (spec 03 §9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChangeRow {
    /// The commit.
    pub tx: Tx,
    /// Order within it.
    pub seq: u64,
    /// `add`, `state`, `correct`, `review`, `resolve`, `redirect`, `erase`,
    /// `withdraw`.
    pub op: String,
    /// `node`, `version`, `edge`, `mention`.
    pub entity: String,
    /// The item's ID.
    pub id: u64,
    /// The node URI, if any.
    #[serde(default)]
    pub uri: Option<String>,
    /// The batch.
    pub batch_id: String,
    /// `request`, `trigger:<name>` or `rollback`.
    pub cause: String,
    /// The principal the canonical rows record for the change, with
    /// `include_created_by`: the author of the version, edge or mention an
    /// `add` creates, or the reviewer of a `review` when one principal
    /// reviewed the item in that commit. Any other row (state, node and
    /// the rest record no principal) carries the principal of its batch
    /// when another readable row of the batch names it; `None` otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
}

/// `GET /changes`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ChangesResponse {
    /// Rows.
    pub changes: Vec<ChangeRow>,
    /// Cursor for the next call.
    #[serde(default)]
    pub next_from_tx: Option<Tx>,
    /// The head when the page was read.
    #[serde(default)]
    pub head_tx: Option<Tx>,
}
