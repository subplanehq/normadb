//! Logical rows of every canonical table (spec 02 §5) and of the change log
//! (spec 03 §9).
//!
//! Permanent IDs use the non-zero ID types of `normadb-types`; a zero ID in a
//! file is reported as corrupt on read. Strings whose vocabulary is owned by
//! the pack or by later spec revisions (`kind`, `tier`, `op`, …) stay `String`
//! so that the canonical layer never rejects a well-formed file.
//!
//! `attrs` maps are [`BTreeMap`]s, so keys are always serialized in sorted
//! order and the logical rows of a file are deterministic.
//!
//! The serde form of a row is the payload of its write-ahead log record
//! ([`crate::wal`]): every field but `text` and `vector`, `null` for an
//! absent one, days as numbers.

use std::collections::BTreeMap;

use normadb_types::{
    AclSetId, Assertion, Day, EdgeId, Flags, Lifecycle, MentionId, NodeId, ReviewId, Sha256,
    Source, Span, TargetType, TimestampUs, Tx, VersionId,
};
use serde::{Deserialize, Serialize};

use crate::text_blocks::MAX_TEXT_BLOCK_BYTES;

/// A string-to-string attribute map, sorted by key.
pub type Attrs = BTreeMap<String, String>;

#[derive(Serialize, Deserialize)]
#[serde(remote = "Day")]
struct DayNumber(i32);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Source")]
struct FullSource {
    uri: String,
    locator: Option<String>,
    retrieved_at: Option<TimestampUs>,
    sha256: Option<Sha256>,
    producer: String,
    producer_version: Option<String>,
}

mod assertion {
    use normadb_types::{Assertion, Day};
    use serde::{de, ser, Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(a: &Assertion, s: S) -> Result<S::Ok, S::Error> {
        if !a.is_valid() {
            return Err(ser::Error::custom("DAY_MAX is not a valid assertion day"));
        }
        a.as_day().map(|d| d.0).serialize(s)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Assertion, D::Error> {
        match Option::<i32>::deserialize(d)? {
            None => Ok(Assertion::UNKNOWN),
            Some(day) => Assertion::try_known(Day(day))
                .ok_or_else(|| de::Error::custom("a sentinel is not an assertion day")),
        }
    }
}

/// SHA-256 of the empty string: the `text_sha256` of a void version (§5.4).
pub const EMPTY_TEXT_SHA256: Sha256 = Sha256([
    0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f, 0xb9, 0x24,
    0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b, 0x78, 0x52, 0xb8, 0x55,
]);

/// A row of `nodes` (§5.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRow {
    /// The node.
    pub node_id: NodeId,
    /// Its canonical URI.
    pub uri: String,
    /// Node kind declared by the pack (dictionary-encoded).
    pub kind: String,
    /// Top-level scope (dictionary-encoded).
    pub scope: String,
    /// Free-form attributes.
    pub attrs: Attrs,
    /// The commit that created the node.
    pub created_tx: Tx,
}

/// A row of `uri_aliases` (§5.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UriAliasRow {
    /// The alias URI.
    pub uri: String,
    /// The node it names.
    pub node_id: NodeId,
    /// The commit that created the alias.
    pub created_tx: Tx,
}

/// A row of `node_state` (§5.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStateRow {
    /// The node.
    pub node_id: NodeId,
    /// The commit that set this state.
    pub tx: Tx,
    /// The node this one redirects to, if merged.
    pub redirect_to: Option<NodeId>,
    /// The batch that made the change.
    pub batch_id: String,
}

/// A row of `versions` (§5.4). The text itself is in `text_blocks`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionRow {
    /// The version.
    pub version_id: VersionId,
    /// Its node.
    pub node_id: NodeId,
    /// Variant (dictionary-encoded).
    pub variant: String,
    /// Optional title.
    pub title: Option<String>,
    /// Length of the text in UTF-8 bytes.
    pub text_len: u32,
    /// SHA-256 of the text.
    pub text_sha256: Sha256,
    /// Free-form attributes.
    pub attrs: Attrs,
    /// Evidence spans.
    pub evidence: Vec<Span>,
    /// Provenance.
    #[serde(with = "FullSource")]
    pub source: Source,
    /// Whether this is a void version (spec 01 §5.7): no content over its
    /// valid interval. A void version has `text_len = 0`,
    /// [`EMPTY_TEXT_SHA256`], no evidence and no blocks, passages or vectors.
    pub void: bool,
    /// The commit that created the version.
    pub created_tx: Tx,
    /// The authenticated principal that committed the version (schema version
    /// 3); `None` in older files, where `source.producer` stands in for it.
    pub created_by: Option<String>,
}

impl VersionRow {
    /// The principal that `forbid_self_review` compares reviewers with:
    /// `created_by`, or `source.producer` for a version written before
    /// schema version 3.
    #[must_use]
    #[inline]
    pub fn author(&self) -> &str {
        self.created_by.as_deref().unwrap_or(&self.source.producer)
    }

    /// Checks the storage-level shape of a void version (§5.4): `text_len =
    /// 0`, the SHA-256 of the empty string and an empty `evidence` list.
    /// Always `Ok` for a non-void version.
    ///
    /// This is a validator for callers (the commit path checks staged rows
    /// with it); the Parquet conversion deliberately does not enforce it, so
    /// that untrusted void rows can still be read and then rejected.
    ///
    /// # Errors
    ///
    /// A message naming the first rule a void version breaks.
    pub fn check_void_shape(&self) -> std::result::Result<(), String> {
        if !self.void {
            return Ok(());
        }
        if self.text_len != 0 {
            return Err(format!(
                "void version {} has text_len {}",
                self.version_id, self.text_len
            ));
        }
        if self.text_sha256 != EMPTY_TEXT_SHA256 {
            return Err(format!(
                "void version {} has a text_sha256 other than that of the empty string",
                self.version_id
            ));
        }
        if !self.evidence.is_empty() {
            return Err(format!("void version {} has evidence", self.version_id));
        }
        Ok(())
    }
}

/// A row of `text_blocks` (§5.5). See [`crate::text_blocks`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextBlockRow {
    /// The version whose text this block belongs to.
    pub version_id: VersionId,
    /// 0-based block number.
    pub block_no: u32,
    /// UTF-8 byte offset of this block in the version's text.
    pub byte_offset: u32,
    /// The block's text: at most 65,536 bytes.
    #[serde(skip)]
    pub text: String,
}

impl TextBlockRow {
    /// Checks the block size.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.text.len() > MAX_TEXT_BLOCK_BYTES {
            return Err(format!(
                "block {} of version {} has {} bytes (max {MAX_TEXT_BLOCK_BYTES})",
                self.block_no,
                self.version_id,
                self.text.len()
            ));
        }
        Ok(())
    }
}

/// A row of `version_state` (§5.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionStateRow {
    /// The version.
    pub version_id: VersionId,
    /// The commit that set this state.
    pub tx: Tx,
    /// Start of validity, inclusive.
    #[serde(with = "DayNumber")]
    pub valid_from: Day,
    /// End of validity, exclusive.
    #[serde(with = "DayNumber")]
    pub valid_to: Day,
    /// Assertion day; [`Assertion::UNKNOWN`] is stored as `null`.
    #[serde(with = "assertion")]
    pub asserted_at: Assertion,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Verification tier (dictionary-encoded).
    pub tier: String,
    /// Flag bits.
    pub flags: Flags,
    /// ACL set.
    pub acl_set_id: AclSetId,
    /// Note justifying a correction of time coordinates (spec 01 §5.9).
    /// Set only by K13 corrections (`op = correct` in the change log).
    pub correction: Option<String>,
    /// The batch that made the change.
    pub batch_id: String,
    /// A free-form audit note on the change, for example why an item was
    /// retracted (schema version 2; `null` in version 1 files). Never a
    /// correction.
    pub state_note: Option<String>,
}

/// A row of `passages` (§5.7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassageRow {
    /// The version.
    pub version_id: VersionId,
    /// 0-based order within the version.
    pub seq: u32,
    /// Span start, in bytes.
    pub byte_start: u32,
    /// Span length, in bytes.
    pub byte_len: u32,
}

/// A row of `vectors.<space>` (§5.8).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VectorRow {
    /// The version of the passage.
    pub version_id: VersionId,
    /// The passage's `seq`.
    pub seq: u32,
    /// The vector; every row of a table has the same dimension.
    #[serde(skip)]
    pub vector: Vec<f32>,
}

/// A row of `edges` (§5.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeRow {
    /// The edge.
    pub edge_id: EdgeId,
    /// Edge kind (dictionary-encoded).
    pub kind: String,
    /// Source node.
    pub src_node: NodeId,
    /// Target node; exactly one of `dst_node`, `dst_mention` is set.
    pub dst_node: Option<NodeId>,
    /// Target mention.
    pub dst_mention: Option<MentionId>,
    /// Severity, meaning declared per edge kind.
    pub severity: u8,
    /// Supporting excerpt.
    pub evidence: Option<Span>,
    /// The part of the target the edge refers to.
    pub target_span: Option<Span>,
    /// Free-form attributes.
    pub attrs: Attrs,
    /// Provenance.
    #[serde(with = "FullSource")]
    pub source: Source,
    /// The commit that created the edge.
    pub created_tx: Tx,
    /// The authenticated principal that committed the edge (schema version
    /// 3); `None` in older files, where `source.producer` stands in for it.
    pub created_by: Option<String>,
}

impl EdgeRow {
    /// Checks that the edge has exactly one target.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.dst_node.is_some() == self.dst_mention.is_some() {
            return Err(format!(
                "edge {}: exactly one of dst_node, dst_mention must be set",
                self.edge_id
            ));
        }
        Ok(())
    }

    /// The principal that `forbid_self_review` compares reviewers with:
    /// `created_by`, or `source.producer` for an item written before
    /// schema version 3.
    #[must_use]
    #[inline]
    pub fn author(&self) -> &str {
        self.created_by.as_deref().unwrap_or(&self.source.producer)
    }
}

/// A row of `edge_state` (§5.10): the columns of `version_state` with
/// `edge_id` in place of `version_id`, plus `end_asserted_at`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeStateRow {
    /// The edge.
    pub edge_id: EdgeId,
    /// The commit that set this state.
    pub tx: Tx,
    /// Start of validity, inclusive.
    #[serde(with = "DayNumber")]
    pub valid_from: Day,
    /// End of validity, exclusive.
    #[serde(with = "DayNumber")]
    pub valid_to: Day,
    /// Assertion day; [`Assertion::UNKNOWN`] is stored as `null`.
    #[serde(with = "assertion")]
    pub asserted_at: Assertion,
    /// When the end of validity became known (spec 01 §5.8);
    /// [`Assertion::UNKNOWN`] ("none") is stored as `null`.
    #[serde(with = "assertion")]
    pub end_asserted_at: Assertion,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Verification tier (dictionary-encoded).
    pub tier: String,
    /// Flag bits.
    pub flags: Flags,
    /// ACL set.
    pub acl_set_id: AclSetId,
    /// Note justifying a correction of time coordinates (spec 01 §5.9).
    /// Set only by K13 corrections (`op = correct` in the change log).
    pub correction: Option<String>,
    /// The batch that made the change.
    pub batch_id: String,
    /// A free-form audit note on the change, for example why an item was
    /// retracted (schema version 2; `null` in version 1 files). Never a
    /// correction.
    pub state_note: Option<String>,
}

/// A row of `mentions` (§5.11).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionRow {
    /// The mention.
    pub mention_id: MentionId,
    /// Where it occurs.
    pub span: Span,
    /// The surface text.
    pub surface: String,
    /// Expected node kind, if known.
    pub expected_kind: Option<String>,
    /// Provenance.
    #[serde(with = "FullSource")]
    pub source: Source,
    /// The commit that created the mention.
    pub created_tx: Tx,
    /// The authenticated principal that committed the mention (schema version
    /// 3); `None` in older files, where `source.producer` stands in for it.
    pub created_by: Option<String>,
}

impl MentionRow {
    /// The principal that `forbid_self_review` compares reviewers with:
    /// `created_by`, or `source.producer` for an item written before
    /// schema version 3.
    #[must_use]
    #[inline]
    pub fn author(&self) -> &str {
        self.created_by.as_deref().unwrap_or(&self.source.producer)
    }
}

/// A row of `mention_state` (§5.12).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MentionStateRow {
    /// The mention.
    pub mention_id: MentionId,
    /// The commit that set this state.
    pub tx: Tx,
    /// The node it resolves to, if resolved.
    pub node_id: Option<NodeId>,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Resolution confidence.
    pub confidence: u16,
    /// The batch that made the change.
    pub batch_id: String,
}

fn check_target(allowed: &[TargetType], name: &str) -> Result<(), String> {
    if allowed.iter().any(|t| t.as_str() == name) {
        Ok(())
    } else {
        Err(format!("unknown target_type {name:?}"))
    }
}

/// A row of `reviews` (§5.13).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewRow {
    /// The review.
    pub review_id: ReviewId,
    /// `version`, `edge` or `mention`.
    pub target_type: String,
    /// The reviewed item.
    pub target_id: u64,
    /// Reviewer.
    pub principal: String,
    /// Reviewer class.
    pub principal_class: String,
    /// `approve` or `reject`.
    pub verdict: String,
    /// Tier granted on approval.
    pub tier: Option<String>,
    /// Free-form note.
    pub note: Option<String>,
    /// The commit that recorded the review.
    pub tx: Tx,
}

impl ReviewRow {
    /// Checks that `target_type` is a reviewable item.
    pub(crate) fn check(&self) -> Result<(), String> {
        check_target(&TargetType::V1, &self.target_type)
    }
}

/// A row of `acl_sets` (§5.14). `allow` and `deny` are sorted and distinct.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclSetRow {
    /// The ACL set.
    pub acl_set_id: AclSetId,
    /// Allowed labels, sorted and distinct.
    pub allow: Vec<String>,
    /// Denied labels, sorted and distinct.
    pub deny: Vec<String>,
    /// The commit that created the set.
    pub created_tx: Tx,
}

impl AclSetRow {
    /// Checks that the labels are sorted and distinct.
    pub(crate) fn check(&self) -> Result<(), String> {
        for (what, labels) in [("allow", &self.allow), ("deny", &self.deny)] {
            if !labels.windows(2).all(|w| w[0] < w[1]) {
                return Err(format!(
                    "acl set {}: {what} labels are not sorted and distinct",
                    self.acl_set_id
                ));
            }
        }
        Ok(())
    }
}

/// A row of `erasures` (§5.15).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasureRow {
    /// `version`, `edge` or `mention`; schema version 2 adds `node` and
    /// `node_attrs`.
    pub target_type: String,
    /// The erased item.
    pub target_id: u64,
    /// The commit that erased it.
    pub tx: Tx,
    /// Why.
    pub reason: String,
    /// Who.
    pub principal: String,
}

impl ErasureRow {
    /// Checks that `target_type` is an erasable entity.
    pub(crate) fn check(&self) -> Result<(), String> {
        check_target(&TargetType::ALL, &self.target_type)
    }
}

/// A row of `withdrawals` (§5.16, spec 03 §10).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WithdrawalRow {
    /// The withdrawn batch.
    pub batch_id: String,
    /// The commit that withdrew it.
    pub tx: Tx,
    /// Who.
    pub principal: String,
    /// Why.
    pub reason: String,
    /// Whether the batch's content is purged.
    pub purge: bool,
}

/// A row of the change log `changes/<tx>.parquet` (spec 03 §9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeRow {
    /// The commit.
    pub tx: Tx,
    /// Order within the commit.
    pub seq: u32,
    /// One of the `op_*` constants of [`ChangeRow`]: `add`, `state`,
    /// `correct`, `review`, `resolve`, `redirect`, `erase` or `withdraw`.
    pub op: String,
    /// `node`, `node_attrs` (an erasure of node attributes), `version`,
    /// `edge` or `mention`.
    pub entity: String,
    /// The entity's ID.
    pub id: u64,
    /// Node URI when known.
    pub uri: Option<String>,
    /// The batch.
    pub batch_id: String,
    /// `request`, `trigger:<name>` or `rollback`.
    pub cause: String,
}

impl ChangeRow {
    /// `op` of a new entity.
    pub const OP_ADD: &'static str = "add";
    /// `op` of a state change that does not correct time coordinates.
    pub const OP_STATE: &'static str = "state";
    /// `op` of a state change carrying a `correction` note (spec 03 §9).
    pub const OP_CORRECT: &'static str = "correct";
    /// `op` of a review.
    pub const OP_REVIEW: &'static str = "review";
    /// `op` of a mention resolution.
    pub const OP_RESOLVE: &'static str = "resolve";
    /// `op` of a node redirect.
    pub const OP_REDIRECT: &'static str = "redirect";
    /// `op` of an erasure.
    pub const OP_ERASE: &'static str = "erase";
    /// `op` of a batch withdrawal.
    pub const OP_WITHDRAW: &'static str = "withdraw";
    /// Every `op` value of spec 03 §9, in spec order.
    pub const OPS: [&'static str; 8] = [
        Self::OP_ADD,
        Self::OP_STATE,
        Self::OP_CORRECT,
        Self::OP_REVIEW,
        Self::OP_RESOLVE,
        Self::OP_REDIRECT,
        Self::OP_ERASE,
        Self::OP_WITHDRAW,
    ];
}
