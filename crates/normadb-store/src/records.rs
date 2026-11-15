//! Small JSON records of the layout: the database marker, the head hint,
//! views (spec 02 §9), reader leases, pins (spec 07 §3) and GC plans
//! (spec 07 §4.2), and the journal of in-flight multipart uploads
//! (spec 02 §2.1).

use std::collections::BTreeMap;

use normadb_types::{jcs, AclSet, DbId, NormaError, Result, Sha256, TimestampUs, Tx};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::manifest::Manifest;

/// The format number of `_normadb.json`.
pub const MARKER_FORMAT: u32 = 1;

/// `_normadb.json`: `{"format": 1, "db_id": "<uuid>", "created_at": <µs>}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbMarker {
    /// Always [`MARKER_FORMAT`].
    pub format: u32,
    /// The database.
    pub db_id: DbId,
    /// Creation time.
    pub created_at: TimestampUs,
}

/// `_head.json`: `{"tx": N}`. A hint only; it may lag.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadHint {
    /// The latest committed `tx` known to the writer of the hint.
    pub tx: Tx,
}

/// One canonical file listed by a view.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewFileEntry {
    /// Root-relative key.
    pub path: String,
    /// Canonical format name.
    pub format: String,
    /// Row count.
    pub rows: u64,
}

/// `views/<tx>.json`: the canonical files live at a commit, per table, for
/// external engines (spec 02 §9). Derived; carries no authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewDocument {
    /// The database.
    pub db_id: DbId,
    /// The commit.
    pub tx: Tx,
    /// Hash of manifest `tx`.
    pub manifest_sha256: Sha256,
    /// Files per table, in segment order.
    pub tables: BTreeMap<String, Vec<ViewFileEntry>>,
    /// The write-ahead log files live at the commit, in `id` order
    /// (omitted when empty).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wal: Vec<ViewFileEntry>,
}

impl ViewDocument {
    /// The view of a manifest whose hash is `manifest_sha256`.
    #[must_use]
    pub fn from_manifest(manifest: &Manifest, manifest_sha256: Sha256) -> Self {
        let mut tables: BTreeMap<String, Vec<ViewFileEntry>> = BTreeMap::new();
        for seg in &manifest.segments {
            for f in &seg.canonical {
                tables
                    .entry(f.table.clone())
                    .or_default()
                    .push(ViewFileEntry {
                        path: f.path.clone(),
                        format: f.format.clone(),
                        rows: f.rows,
                    });
            }
        }
        let wal = manifest
            .wal
            .iter()
            .map(|w| ViewFileEntry {
                path: w.data.path.clone(),
                format: w.data.format.clone(),
                rows: w.data.rows,
            })
            .collect();
        Self {
            db_id: manifest.db_id,
            tx: manifest.tx,
            manifest_sha256,
            tables,
            wal,
        }
    }
}

/// The format number of `drafts/<draft_id>.json` and `_deleting.json`.
pub const DRAFT_FORMAT: u32 = 1;

/// `drafts/<draft_id>.json`: a mutable work-in-progress draft (spec 02 §3).
/// Drafts live outside the manifest log: saving one writes no manifest and
/// allocates no ID.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftRecord {
    /// Always [`DRAFT_FORMAT`].
    pub format: u32,
    /// The draft ID; equals the name in the key.
    pub draft_id: String,
    /// The revision, starting at 1 and bumped by every save.
    pub draft_rev: u64,
    /// The principal that created the draft.
    pub owner_principal: String,
    /// Who else may see the draft.
    pub acl: AclSet,
    /// Last save time, in microseconds since the Unix epoch.
    pub updated_at: i64,
    /// The draft content (a mutation request).
    pub payload: serde_json::Value,
}

impl DraftRecord {
    /// Checks the record against the key it is stored under.
    ///
    /// # Errors
    ///
    /// `corrupt` when the format, ID or revision is invalid.
    pub fn check(&self, draft_id: &str) -> Result<()> {
        if self.format != DRAFT_FORMAT {
            return Err(NormaError::corrupt(format!(
                "draft {draft_id}: unsupported format {}",
                self.format
            )));
        }
        if self.draft_id != draft_id || !crate::layout::is_valid_name(&self.draft_id) {
            return Err(NormaError::corrupt(format!(
                "draft {draft_id}: record names draft {:?}",
                self.draft_id
            )));
        }
        if self.draft_rev == 0 {
            return Err(NormaError::corrupt(format!("draft {draft_id}: revision 0")));
        }
        Ok(())
    }
}

/// `_deleting.json`: written first when a database is deleted, so a crash
/// mid-deletion resumes instead of resurrecting the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletingMarker {
    /// Always [`DRAFT_FORMAT`].
    pub format: u32,
    /// When the deletion started, in microseconds since the Unix epoch.
    pub started_at: i64,
    /// Who asked for it.
    pub principal: String,
}

/// A lease expires this long after the store's last-modified time of the
/// lease object (spec 07 §3.1).
pub const LEASE_TTL_SECS: i64 = 300;
/// A node rewrites its lease at least this often.
pub const LEASE_RENEW_SECS: i64 = 60;
/// A node that cannot renew within this long stops serving old commits.
pub const LEASE_STOP_SECS: i64 = 240;

/// `leases/<reader_id>.json` (spec 07 §3.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderLease {
    /// The query node.
    pub reader_id: String,
    /// The oldest commit the node may still read.
    pub tx_min: Tx,
    /// The node's own clock when written (informative; expiry uses the
    /// store's last-modified time).
    pub written_at: TimestampUs,
}

/// A lease as stored, with the store's last-modified time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredLease {
    /// The lease.
    pub lease: ReaderLease,
    /// The store's last-modified time of the lease object.
    pub last_modified: TimestampUs,
}

impl StoredLease {
    /// Whether the lease has expired at `store_now`, a time reported by the
    /// object store (for example the last-modified time of an object the
    /// caller just wrote).
    #[must_use]
    #[inline]
    pub const fn is_expired(&self, store_now: TimestampUs) -> bool {
        lease_expired(self.last_modified, store_now)
    }
}

/// Whether a lease last modified at `last_modified` (store time) has expired
/// at `store_now` (store time).
#[must_use]
#[inline]
pub const fn lease_expired(last_modified: TimestampUs, store_now: TimestampUs) -> bool {
    store_now.0.saturating_sub(last_modified.0) > LEASE_TTL_SECS.saturating_mul(1_000_000)
}

/// `pins/<pin_id>.json` (spec 07 §3.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitPin {
    /// The pin's ID; also its key.
    pub pin_id: String,
    /// The pinned commit.
    pub tx: Tx,
    /// Who created it.
    pub created_by: String,
    /// Why.
    pub reason: String,
    /// Creation time.
    pub created_at: TimestampUs,
    /// Expiry time, or `null` for none.
    pub expires_at: Option<TimestampUs>,
}

impl CommitPin {
    /// Whether the pin has expired at `now`.
    #[must_use]
    #[inline]
    pub const fn is_expired(&self, now: TimestampUs) -> bool {
        match self.expires_at {
            Some(t) => t.0 <= now.0,
            None => false,
        }
    }
}

/// `gc/<tx>.json` (spec 07 §4.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcPlan {
    /// The head when the plan was made.
    pub tx: Tx,
    /// When the plan was made.
    pub planned_at: TimestampUs,
    /// Root-relative keys of every file that was not live, sorted.
    pub files: Vec<String>,
}

/// The format number of `multipart/<upload_hash>.json`.
pub const MULTIPART_RECORD_FORMAT: u32 = 1;

/// `multipart/<upload_hash>.json`: one multipart upload of a segment file
/// that has been started and not yet completed or aborted (spec 02 §2.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultipartUploadRecord {
    /// Always [`MULTIPART_RECORD_FORMAT`].
    pub format: u32,
    /// Root-relative key of the segment file being uploaded.
    pub path: String,
    /// The store's multipart upload ID.
    pub upload_id: String,
}

impl MultipartUploadRecord {
    /// The record of upload `upload_id` of `path`.
    #[must_use]
    pub fn new(path: &str, upload_id: &str) -> Self {
        Self {
            format: MULTIPART_RECORD_FORMAT,
            path: path.to_owned(),
            upload_id: upload_id.to_owned(),
        }
    }
}

/// An in-flight multipart upload as journaled, with the store's
/// last-modified time of its record (its age is judged against store time,
/// spec 07 §4.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingMultipartUpload {
    /// Root-relative key of the journal record.
    pub record_key: String,
    /// The record.
    pub record: MultipartUploadRecord,
    /// The store's last-modified time of the record.
    pub last_modified: TimestampUs,
}

/// Canonical JSON bytes of a record.
///
/// # Errors
///
/// `invalid_request` when `value` cannot be serialized canonically (see
/// [`jcs::to_jcs_bytes`]).
pub fn to_record_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    jcs::to_jcs_bytes(value)
}

/// Parses a stored record; a parse failure is `corrupt`.
///
/// # Errors
///
/// `corrupt` naming `what` when `bytes` do not parse as `T`.
pub fn from_record_bytes<T: DeserializeOwned>(what: &str, bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes)
        .map_err(|e| NormaError::corrupt(format!("{what} does not parse: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_shapes() {
        let lease: ReaderLease = serde_json::from_str(
            r#"{"reader_id": "q-7f3a", "tx_min": 1180, "written_at": 1765500000000000}"#,
        )
        .unwrap();
        assert_eq!(lease.tx_min.get(), 1180);
        let pin: CommitPin = serde_json::from_str(
            r#"{"pin_id": "audit-2026-q4", "tx": 1021, "created_by": "alice@example.org",
             "reason": "regulatory audit", "created_at": 1765500000000000,
             "expires_at": null}"#,
        )
        .unwrap();
        assert!(!pin.is_expired(TimestampUs(i64::MAX)));
        let bytes = to_record_bytes(&pin).unwrap();
        assert!(String::from_utf8(bytes)
            .unwrap()
            .contains(r#""expires_at":null"#));
        let marker = DbMarker {
            format: 1,
            db_id: DbId::generate(),
            created_at: TimestampUs(5),
        };
        let b = to_record_bytes(&marker).unwrap();
        assert_eq!(from_record_bytes::<DbMarker>("marker", &b).unwrap(), marker);
        assert_eq!(
            String::from_utf8(to_record_bytes(&HeadHint { tx: Tx::MIN }).unwrap()).unwrap(),
            r#"{"tx":1}"#
        );
        assert!(from_record_bytes::<HeadHint>("head", b"{\"tx\":0}").is_err());
    }

    #[test]
    fn multipart_record_round_trips() {
        let r = MultipartUploadRecord::new("segments/00000000000000a1/canonical/v.parquet", "id-1");
        let b = to_record_bytes(&r).unwrap();
        assert_eq!(
            String::from_utf8(b.clone()).unwrap(),
            r#"{"format":1,"path":"segments/00000000000000a1/canonical/v.parquet","upload_id":"id-1"}"#
        );
        assert_eq!(
            from_record_bytes::<MultipartUploadRecord>("m", &b).unwrap(),
            r
        );
        assert!(from_record_bytes::<MultipartUploadRecord>("m", b"{\"path\":1}").is_err());
    }

    #[test]
    fn lease_expiry_uses_store_time() {
        let t = TimestampUs(1_000_000_000);
        assert!(!lease_expired(t, TimestampUs(t.0 + 300_000_000)));
        assert!(lease_expired(t, TimestampUs(t.0 + 300_000_001)));
        assert!(!lease_expired(t, TimestampUs(0)));
    }
}
