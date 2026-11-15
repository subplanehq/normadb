//! Request bodies. Every DTO denies unknown fields (spec 08 §1).

use normadb_maint::VerifyCheck;
use normadb_types::{SegmentId, Sha256, TargetType, Verdict};
use serde::Deserialize;
use serde_json::Value;

/// A target `{"type": "version"|"edge"|"mention", "id": n}`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TargetDto {
    #[serde(rename = "type")]
    pub(super) target_type: TargetType,
    pub(super) id: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateDatabaseBody {
    pub(super) name: String,
    pub(super) pack_toml: String,
    #[serde(default)]
    pub(super) storage_url: Option<String>,
    #[serde(default)]
    pub(super) settings: Option<Value>,
    #[serde(default)]
    pub(super) start_committer: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeleteDatabaseBody {
    pub(super) confirm_database: String,
    #[serde(default)]
    pub(super) delete_data: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenBatchBody {
    #[serde(default)]
    pub(super) batch_id: Option<String>,
    pub(super) producer: String,
    #[serde(default)]
    pub(super) producer_version: Option<String>,
    #[serde(default)]
    pub(super) note: Option<String>,
}

/// An empty JSON object (bodies that take no fields).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Empty {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewItem {
    pub(super) target: TargetDto,
    pub(super) verdict: Verdict,
    #[serde(default)]
    pub(super) tier: Option<String>,
    #[serde(default)]
    pub(super) note: Option<String>,
    #[serde(default)]
    pub(super) expect_tx: Option<u64>,
    #[serde(default)]
    pub(super) expect_state_hash: Option<Sha256>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewsBody {
    pub(super) reviews: Vec<ReviewItem>,
    #[serde(default)]
    pub(super) apply: bool,
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
    #[serde(default)]
    pub(super) expected_head_tx: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RollbackBody {
    pub(super) batch_ids: Vec<String>,
    #[serde(default)]
    pub(super) purge: bool,
    pub(super) reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EraseBody {
    pub(super) targets: Vec<TargetDto>,
    pub(super) reason: String,
    #[serde(default)]
    pub(super) immediate: bool,
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PinBody {
    pub(super) pin_id: String,
    pub(super) tx: u64,
    pub(super) reason: String,
    #[serde(default)]
    pub(super) expires_at: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PackBody {
    pub(super) pack_toml: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CompactBody {
    #[serde(default)]
    pub(super) all: bool,
    #[serde(default)]
    pub(super) segment_ids: Vec<SegmentId>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VerifyBody {
    #[serde(default)]
    pub(super) checks: Option<Vec<VerifyCheck>>,
}
