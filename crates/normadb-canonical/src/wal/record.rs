use normadb_types::jcs::to_jcs_string;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;

use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VectorRow, VersionRow,
    VersionStateRow, WithdrawalRow,
};
use crate::schema::CREATED_BY_COLUMN;

use super::WalRecordType;

#[cold]
#[inline(never)]
pub(super) fn corrupt(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::corrupt(format!("wal: {}", msg.into()))
}

#[cold]
#[inline(never)]
pub(super) fn invalid(msg: impl Into<String>) -> CanonicalError {
    CanonicalError::invalid(format!("wal: {}", msg.into()))
}

/// A row stored as a log record; its serde form is the record's payload.
pub(super) trait WalRecord: Serialize + DeserializeOwned {
    const TYPE: WalRecordType;

    fn entity_id(&self) -> u64;

    fn text(&self) -> Option<&str> {
        None
    }

    fn check(&self) -> std::result::Result<(), String> {
        Ok(())
    }
}

impl WalRecord for TextBlockRow {
    const TYPE: WalRecordType = WalRecordType::TextBlock;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn text(&self) -> Option<&str> {
        Some(&self.text)
    }
}

macro_rules! wal_record {
    ($row:ident, $type:ident, |$r:ident| $entity_id:expr $(, $check:path)?) => {
        impl WalRecord for $row {
            const TYPE: WalRecordType = WalRecordType::$type;

            fn entity_id(&self) -> u64 {
                let $r = self;
                $entity_id
            }

            $(fn check(&self) -> std::result::Result<(), String> {
                $check(self)
            })?
        }
    };
}

wal_record!(NodeRow, Node, |r| r.node_id.get().into());
wal_record!(UriAliasRow, UriAlias, |r| r.node_id.get().into());
wal_record!(NodeStateRow, NodeState, |r| r.node_id.get().into());
wal_record!(VersionRow, Version, |r| r.version_id.get());
wal_record!(VersionStateRow, VersionState, |r| r.version_id.get());
wal_record!(PassageRow, Passage, |r| r.version_id.get());
wal_record!(VectorRow, Vector, |r| r.version_id.get());
wal_record!(EdgeRow, Edge, |r| r.edge_id.get());
wal_record!(EdgeStateRow, EdgeState, |r| r.edge_id.get());
wal_record!(MentionRow, Mention, |r| r.mention_id.get());
wal_record!(MentionStateRow, MentionState, |r| r.mention_id.get());
wal_record!(ReviewRow, Review, |r| r.review_id.get(), ReviewRow::check);
wal_record!(
    AclSetRow,
    AclSet,
    |r| r.acl_set_id.get().into(),
    AclSetRow::check
);
wal_record!(ErasureRow, Erasure, |r| r.target_id, ErasureRow::check);
wal_record!(WithdrawalRow, Withdrawal, |_r| 0);

/// The `batch_id` and `payload_jcs` columns of `row`. A schema version 2
/// payload has no `created_by`.
pub(super) fn encode_payload<R: WalRecord>(
    row: &R,
    v2: bool,
) -> std::result::Result<(String, String), String> {
    row.check()?;
    let mut payload = serde_json::to_value(row).map_err(|e| e.to_string())?;
    if let (true, Value::Object(members)) = (v2, &mut payload) {
        members.remove(CREATED_BY_COLUMN);
    }
    let batch_id = payload["batch_id"].as_str().unwrap_or_default().to_owned();
    let jcs = to_jcs_string(&payload).map_err(|e| e.to_string())?;
    Ok((batch_id, jcs))
}

/// Decodes a row from the only payload that encodes it. Comparing with that
/// encoding rejects unknown, missing and repeated members.
pub(super) fn decode_payload<R: WalRecord>(
    payload: &str,
    entity_id: u64,
    batch_id: &str,
    v2: bool,
) -> Result<R> {
    let what = R::TYPE.as_str();
    let row: R = serde_json::from_str(payload).map_err(|e| corrupt(format!("{what}: {e}")))?;
    let (expected_batch_id, canonical) =
        encode_payload(&row, v2).map_err(|e| corrupt(format!("{what}: {e}")))?;
    if canonical != payload {
        return Err(corrupt(format!(
            "{what}: payload is not the canonical encoding of its row"
        )));
    }
    if row.entity_id() != entity_id || expected_batch_id != batch_id {
        return Err(corrupt(format!(
            "{what}: entity_id or batch_id column does not match the payload"
        )));
    }
    Ok(row)
}
