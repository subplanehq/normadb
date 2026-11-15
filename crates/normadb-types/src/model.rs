//! Domain model enums and structs (spec 01, spec 03 §8, spec 07 §1, spec 08 §3).

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{NormaError, Result};
use crate::id::{NodeId, Sha256};
use crate::time::TimestampUs;

/// The class of a node kind, declared by the pack (spec 01 §3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeClass {
    /// A source that carries weight by itself.
    Authority,
    /// An assertion extracted from sources; versions need evidence (K12).
    Claim,
    /// Something referred to.
    Entity,
    /// A grouping with no text of its own.
    Container,
}

/// Lifecycle state of a version, edge or mention (spec 01 §7.1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Lifecycle {
    /// Submitted, not yet accepted.
    Proposed = 0,
    /// Accepted under the pack's review rules.
    Verified = 1,
    /// Reviewed and refused; terminal.
    Rejected = 2,
    /// Was verified, then withdrawn; terminal.
    Retracted = 3,
}

impl Lifecycle {
    /// Every state, by code.
    pub const ALL: [Self; 4] = [
        Self::Proposed,
        Self::Verified,
        Self::Rejected,
        Self::Retracted,
    ];

    /// The stored code.
    #[must_use]
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// The state with the given code.
    ///
    /// # Errors
    ///
    /// `corrupt` when `code` is not a lifecycle code (0..=3).
    pub fn from_u8(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::Proposed),
            1 => Ok(Self::Verified),
            2 => Ok(Self::Rejected),
            3 => Ok(Self::Retracted),
            _ => Err(NormaError::corrupt(format!(
                "invalid lifecycle code {code}"
            ))),
        }
    }

    /// True for `rejected` and `retracted`.
    #[must_use]
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Rejected | Self::Retracted)
    }

    /// Whether the kernel allows moving from `self` to `next` (K7):
    /// `proposed → verified | rejected`, `verified → retracted`, and
    /// `verified → verified` (a tier change). The pack's review rules are
    /// checked separately.
    #[must_use]
    #[inline]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Proposed, Self::Verified)
                | (Self::Proposed, Self::Rejected)
                | (Self::Verified, Self::Retracted)
                | (Self::Verified, Self::Verified)
        )
    }

    /// The wire name, for example `"verified"`.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Proposed => "proposed",
            Self::Verified => "verified",
            Self::Rejected => "rejected",
            Self::Retracted => "retracted",
        }
    }
}

impl fmt::Display for Lifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The `flags` bit set of a state row (spec 01 §7.3).
///
/// Bit 0 is `reverify_needed`, bits 1–7 are reserved and must be zero,
/// bits 8–31 are declared by the pack. Flags never change eligibility.
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Flags(pub u32);

/// Bit 0: set by commit triggers; makes `verification_required` true.
pub const FLAG_REVERIFY_NEEDED: u32 = 1 << 0;
/// Bits 1–7: reserved, must be zero.
pub const RESERVED_MASK: u32 = 0xFE;
/// Bits 8–31: declared by the pack.
pub const PACK_FLAGS_MASK: u32 = 0xFFFF_FF00;
/// The lowest bit position available to packs.
pub const FIRST_PACK_FLAG_BIT: u8 = 8;
/// The highest bit position available to packs.
pub const LAST_PACK_FLAG_BIT: u8 = 31;

impl Flags {
    /// No flags.
    pub const EMPTY: Self = Self(0);

    /// The raw bits.
    #[must_use]
    #[inline]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// True when every bit of `mask` is set.
    #[must_use]
    #[inline]
    pub const fn contains(self, mask: u32) -> bool {
        self.0 & mask == mask
    }

    /// Sets the bits of `mask`.
    #[must_use]
    #[inline]
    pub const fn with(self, mask: u32) -> Self {
        Self(self.0 | mask)
    }

    /// Clears the bits of `mask`.
    #[must_use]
    #[inline]
    pub const fn without(self, mask: u32) -> Self {
        Self(self.0 & !mask)
    }

    /// True when `reverify_needed` is set.
    #[must_use]
    #[inline]
    pub const fn reverify_needed(self) -> bool {
        self.contains(FLAG_REVERIFY_NEEDED)
    }

    /// The pack-declared bits only.
    #[must_use]
    #[inline]
    pub const fn pack_bits(self) -> u32 {
        self.0 & PACK_FLAGS_MASK
    }

    /// Fails when a reserved bit is set.
    ///
    /// # Errors
    ///
    /// `invariant_violation` (K8) when any of bits 1–7 is set.
    pub fn validate(self) -> Result<()> {
        if self.0 & RESERVED_MASK != 0 {
            return Err(NormaError::invariant(
                "K8",
                format!("flags {:#010x} set reserved bits 1-7", self.0),
            ));
        }
        Ok(())
    }

    /// The mask of the pack flag at bit position `bit` (8..=31).
    ///
    /// # Errors
    ///
    /// `invalid_request` when `bit` is outside 8..=31.
    pub fn pack_flag_mask(bit: u8) -> Result<u32> {
        if (FIRST_PACK_FLAG_BIT..=LAST_PACK_FLAG_BIT).contains(&bit) {
            Ok(1u32 << bit)
        } else {
            Err(NormaError::invalid_request(format!(
                "pack flag bit {bit} is outside {FIRST_PACK_FLAG_BIT}..={LAST_PACK_FLAG_BIT}"
            )))
        }
    }
}

/// What a review judges (spec 01 §7.4) or an erasure removes (spec 01 §11).
///
/// Reviews and state changes target versions, edges and mentions only;
/// [`TargetType::Node`] and [`TargetType::NodeAttrs`] are erasure targets
/// (schema version 2).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetType {
    /// A version.
    Version,
    /// An edge.
    Edge,
    /// A mention.
    Mention,
    /// A node: its URIs, attributes and every version, mention and incident
    /// edge.
    Node,
    /// The attributes of a node.
    NodeAttrs,
}

impl TargetType {
    /// Every target type, in code order.
    pub const ALL: [Self; 5] = [
        Self::Version,
        Self::Edge,
        Self::Mention,
        Self::Node,
        Self::NodeAttrs,
    ];

    /// The target types of schema version 1.
    pub const V1: [Self; 3] = [Self::Version, Self::Edge, Self::Mention];

    /// The wire name, for example `"node_attrs"`.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::Edge => "edge",
            Self::Mention => "mention",
            Self::Node => "node",
            Self::NodeAttrs => "node_attrs",
        }
    }

    /// Whether this is an item that carries state, reviews and provenance
    /// (a version, edge or mention).
    #[must_use]
    #[inline]
    pub const fn is_item(self) -> bool {
        matches!(self, Self::Version | Self::Edge | Self::Mention)
    }

    /// Whether this target names a node (`node` or `node_attrs`).
    #[must_use]
    #[inline]
    pub const fn is_node(self) -> bool {
        matches!(self, Self::Node | Self::NodeAttrs)
    }
}

impl fmt::Display for TargetType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TargetType {
    type Err = NormaError;

    fn from_str(s: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.as_str() == s)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown target type {s:?}")))
    }
}

/// The prefix of the URI an erased node keeps.
pub const ERASED_URI_PREFIX: &str = "urn:normadb:erased:";

/// The URI an erased node keeps (spec 01 §11): `urn:normadb:erased:<id>`.
/// Node IDs are never reused (D21), so the URI is unique.
#[must_use]
pub fn erased_node_uri(node_id: NodeId) -> String {
    format!("{ERASED_URI_PREFIX}{}", node_id.get())
}

/// The outcome of a review (spec 01 §7.4).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The item is approved (with a tier).
    Approve,
    /// The item is refused.
    Reject,
}

/// Provenance of a version, edge or mention (spec 01 §10). Immutable.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Source {
    /// Where the content came from.
    pub uri: String,
    /// Page, paragraph or selector within the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    /// When the source was retrieved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieved_at: Option<TimestampUs>,
    /// Hash of the source artefact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<Sha256>,
    /// The extractor or person that produced the record.
    pub producer: String,
    /// Version of the producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
}

/// The label every caller holds (spec 01 §8.1).
pub const PUBLIC_LABEL: &str = "public";
/// Maximum length of a label, in bytes.
pub const MAX_LABEL_BYTES: usize = 256;
/// Maximum number of distinct labels a caller holds, `public` included, and
/// of distinct labels across the `allow` and `deny` lists of one ACL set
/// (spec 00 §6).
pub const MAX_ACL_LABELS: usize = 4096;

/// Checks a label count against [`MAX_ACL_LABELS`].
///
/// # Errors
///
/// `invalid_request` when `count` exceeds [`MAX_ACL_LABELS`].
pub fn check_label_count(what: &str, count: usize) -> Result<()> {
    if count > MAX_ACL_LABELS {
        return Err(too_many_labels(what, count));
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn too_many_labels(what: &str, count: usize) -> NormaError {
    NormaError::invalid_request(format!(
        "{what} has {count} labels; the limit is {MAX_ACL_LABELS}"
    ))
}

/// Checks a label: `public`, or `namespace:value` with both parts non-empty,
/// at most 256 bytes.
///
/// # Errors
///
/// `invalid_request` when the label is too long or not of either form.
pub fn validate_label(label: &str) -> Result<()> {
    if label.len() > MAX_LABEL_BYTES {
        return Err(NormaError::invalid_request(format!(
            "label is {} bytes; the limit is {MAX_LABEL_BYTES}",
            label.len()
        )));
    }
    if label == PUBLIC_LABEL {
        return Ok(());
    }
    match label.split_once(':') {
        Some((ns, value)) if !ns.is_empty() && !value.is_empty() => Ok(()),
        _ => Err(NormaError::invalid_request(format!(
            "label {label:?} must be \"public\" or \"namespace:value\""
        ))),
    }
}

/// An ACL set `(allow, deny)` (spec 01 §8.1), in canonical form: both lists
/// sorted by byte order and deduplicated, every label valid, `allow`
/// non-empty. Two equal sets therefore have equal bytes and hash.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawAclSet")]
pub struct AclSet {
    allow: Vec<String>,
    deny: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAclSet {
    allow: Vec<String>,
    #[serde(default)]
    deny: Vec<String>,
}

impl TryFrom<RawAclSet> for AclSet {
    type Error = NormaError;

    fn try_from(r: RawAclSet) -> Result<Self> {
        Self::new(r.allow, r.deny)
    }
}

impl AclSet {
    /// Validates and canonicalizes an ACL set.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a label is invalid (see [`validate_label`]),
    /// the allow list is empty, or the two lists hold more than
    /// [`MAX_ACL_LABELS`] labels together.
    pub fn new(
        allow: impl IntoIterator<Item = impl Into<String>>,
        deny: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        fn canon(labels: impl IntoIterator<Item = impl Into<String>>) -> Result<Vec<String>> {
            let set: BTreeSet<String> = labels.into_iter().map(Into::into).collect();
            set.iter()
                .map(String::as_str)
                .try_for_each(validate_label)?;
            Ok(set.into_iter().collect())
        }
        let allow = canon(allow)?;
        let deny = canon(deny)?;
        check_label_count("ACL set", allow.len().saturating_add(deny.len()))?;
        if allow.is_empty() {
            return Err(NormaError::invalid_request(
                "ACL set allow list must not be empty",
            ));
        }
        Ok(Self { allow, deny })
    }

    /// The ACL set `{allow: [public], deny: []}`.
    #[must_use]
    pub fn public() -> Self {
        Self {
            allow: vec![PUBLIC_LABEL.to_owned()],
            deny: Vec::new(),
        }
    }

    /// The allowed labels, sorted.
    #[must_use]
    #[inline]
    pub fn allow(&self) -> &[String] {
        &self.allow
    }

    /// The denied labels, sorted.
    #[must_use]
    #[inline]
    pub fn deny(&self) -> &[String] {
        &self.deny
    }

    /// `allow ∩ C ≠ ∅ && deny ∩ C = ∅`, where `C` is `caller_labels` plus
    /// `public` (every caller holds `public`).
    #[must_use]
    pub fn satisfies(&self, caller_labels: &BTreeSet<String>) -> bool {
        let holds = |l: &String| l == PUBLIC_LABEL || caller_labels.contains(l);
        self.allow.iter().any(holds) && !self.deny.iter().any(holds)
    }
}

/// The version key `(node_id, variant)` (spec 01 §4). Ordered by node, then
/// variant bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VersionKey {
    /// The node.
    pub node_id: NodeId,
    /// The variant; empty if unused.
    pub variant: String,
}

impl VersionKey {
    /// A version key.
    #[must_use]
    pub fn new(node_id: NodeId, variant: impl Into<String>) -> Self {
        Self {
            node_id,
            variant: variant.into(),
        }
    }
}

/// The kind of a commit (spec 03 §8).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitKind {
    /// Database creation.
    Create,
    /// New records from batches.
    Ingest,
    /// State changes only.
    State,
    /// Erasure.
    Erase,
    /// Rollback of earlier commits.
    Rollback,
    /// Domain Pack change.
    Pack,
    /// Settings change.
    Settings,
    /// Segment compaction.
    Compaction,
    /// ID reservation.
    Reserve,
    /// Committer epoch change.
    Epoch,
}

/// How permission-hidden context is reported (spec 06 §6.3).
#[derive(
    Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum HiddenContextMode {
    /// Hidden context is omitted without a trace.
    #[default]
    Silent,
    /// Hidden context is flagged.
    Flag,
}

/// How long superseded state rows are kept: `"forever"` or a number of
/// seconds (spec 07 §1).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StateHistoryPolicy {
    /// Keep every state row.
    #[default]
    Forever,
    /// Keep superseded rows for this many seconds.
    Seconds(u64),
}

impl Serialize for StateHistoryPolicy {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Forever => s.serialize_str("forever"),
            Self::Seconds(n) => s.serialize_u64(*n),
        }
    }
}

impl<'de> Deserialize<'de> for StateHistoryPolicy {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = StateHistoryPolicy;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("\"forever\" or a non-negative integer number of seconds")
            }

            fn visit_str<E: serde::de::Error>(
                self,
                v: &str,
            ) -> std::result::Result<Self::Value, E> {
                if v == "forever" {
                    Ok(StateHistoryPolicy::Forever)
                } else {
                    Err(E::invalid_value(serde::de::Unexpected::Str(v), &self))
                }
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(StateHistoryPolicy::Seconds(v))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                u64::try_from(v)
                    .map(StateHistoryPolicy::Seconds)
                    .map_err(|_| E::invalid_value(serde::de::Unexpected::Signed(v), &self))
            }
        }
        d.deserialize_any(V)
    }
}

/// Compaction settings (spec 07 §1).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct CompactionSettings {
    /// Segments of one level merged at a time.
    pub fanout: u32,
    /// Target upper size of a segment, in passages.
    pub max_segment_passages: u64,
    /// Patch-override share, in thousandths, that triggers a rewrite.
    pub max_patch_ratio_milli: u32,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            fanout: 8,
            max_segment_passages: 33_554_432,
            max_patch_ratio_milli: 100,
        }
    }
}

/// The smallest accepted [`WalSettings::flush_max_age_secs`].
pub const MIN_WAL_FLUSH_AGE_SECS: u64 = 1;
/// The largest accepted [`WalSettings::group_coalesce_ms`].
pub const MAX_WAL_GROUP_COALESCE_MS: u32 = 1_000;

/// Write-ahead log flush and back-pressure thresholds (system-of-record v2,
/// spec 07 §1). Missing fields take their defaults; unknown fields are
/// rejected.
///
/// A background flush materializes WAL entries into segments once any
/// `flush_max_*` threshold is reached; commits are refused with back-pressure
/// once any `hard_max_*` threshold is reached.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WalSettings {
    /// Unflushed WAL entries that trigger a flush.
    pub flush_max_entries: u32,
    /// Unflushed WAL bytes that trigger a flush.
    pub flush_max_bytes: u64,
    /// Unflushed passages that trigger a flush.
    pub flush_max_passages: u32,
    /// Age of the oldest unflushed entry, in seconds, that triggers a flush.
    pub flush_max_age_secs: u64,
    /// Unflushed WAL entries at which commits are refused.
    pub hard_max_entries: u32,
    /// Unflushed WAL bytes at which commits are refused.
    pub hard_max_bytes: u64,
    /// How long the group-commit leader waits for followers, in milliseconds.
    pub group_coalesce_ms: u32,
}

impl Default for WalSettings {
    fn default() -> Self {
        Self {
            flush_max_entries: 32,
            flush_max_bytes: 16 * 1024 * 1024,
            flush_max_passages: 32_768,
            flush_max_age_secs: 30,
            hard_max_entries: 64,
            hard_max_bytes: 64 * 1024 * 1024,
            group_coalesce_ms: 0,
        }
    }
}

impl WalSettings {
    /// True when every field has its default value.
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Checks the thresholds: every `flush_max_*` is positive, each
    /// `hard_max_*` is at least its `flush_max_*`, and `group_coalesce_ms` is
    /// at most [`MAX_WAL_GROUP_COALESCE_MS`].
    ///
    /// # Errors
    ///
    /// `invalid_request` naming the first threshold that breaks a rule.
    pub fn validate(&self) -> Result<()> {
        if self.flush_max_entries == 0 {
            return Err(bad_wal_setting("flush_max_entries must be positive"));
        }
        if self.flush_max_bytes == 0 {
            return Err(bad_wal_setting("flush_max_bytes must be positive"));
        }
        if self.flush_max_passages == 0 {
            return Err(bad_wal_setting("flush_max_passages must be positive"));
        }
        if self.flush_max_age_secs < MIN_WAL_FLUSH_AGE_SECS {
            return Err(bad_wal_setting("flush_max_age_secs must be positive"));
        }
        if self.hard_max_entries < self.flush_max_entries {
            return Err(bad_wal_setting(
                "hard_max_entries must be at least flush_max_entries",
            ));
        }
        if self.hard_max_bytes < self.flush_max_bytes {
            return Err(bad_wal_setting(
                "hard_max_bytes must be at least flush_max_bytes",
            ));
        }
        if self.group_coalesce_ms > MAX_WAL_GROUP_COALESCE_MS {
            return Err(bad_wal_setting(
                "group_coalesce_ms exceeds MAX_WAL_GROUP_COALESCE_MS",
            ));
        }
        Ok(())
    }
}

#[cold]
#[inline(never)]
fn bad_wal_setting(msg: &str) -> NormaError {
    NormaError::invalid_request(format!("wal settings: {msg}"))
}

/// The default [`DbSettings::draft_ttl_secs`]: 30 days.
pub const DEFAULT_DRAFT_TTL_SECS: u64 = 2_592_000;

fn is_default_draft_ttl(v: &u64) -> bool {
    *v == DEFAULT_DRAFT_TTL_SECS
}

fn is_true(v: &bool) -> bool {
    *v
}

/// Database settings (spec 07 §1). Missing fields take their defaults.
///
/// The system-of-record fields (`wal`, `draft_ttl_secs`, `changelog_uris`)
/// are omitted from the serialized form while they hold their defaults, so
/// settings that do not use them serialize exactly as before.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct DbSettings {
    /// How long every commit stays exactly replayable without a pin.
    pub retention_secs: u64,
    /// How long an unreferenced file is kept before deletion.
    pub grace_secs: u64,
    /// How long superseded state rows are kept.
    pub state_history: StateHistoryPolicy,
    /// How permission-hidden context is reported.
    pub hidden_context: HiddenContextMode,
    /// Maximum time from an erase commit to physical removal.
    pub erase_deadline_secs: u64,
    /// Compaction policy.
    pub compaction: CompactionSettings,
    /// Write-ahead log thresholds.
    #[serde(skip_serializing_if = "WalSettings::is_default")]
    pub wal: WalSettings,
    /// How long an untouched draft is kept, in seconds.
    #[serde(skip_serializing_if = "is_default_draft_ttl")]
    pub draft_ttl_secs: u64,
    /// Whether change-log rows carry node URIs.
    #[serde(skip_serializing_if = "is_true")]
    pub changelog_uris: bool,
}

impl Default for DbSettings {
    fn default() -> Self {
        Self {
            retention_secs: 2_592_000,
            grace_secs: 259_200,
            state_history: StateHistoryPolicy::Forever,
            hidden_context: HiddenContextMode::Silent,
            erase_deadline_secs: 604_800,
            compaction: CompactionSettings::default(),
            wal: WalSettings::default(),
            draft_ttl_secs: DEFAULT_DRAFT_TTL_SECS,
            changelog_uris: true,
        }
    }
}

/// A permission granted to an identity (spec 08 §3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    /// Query, lookup, text, traverse, head, changes.
    Read,
    /// Stage and commit batches of new records and proposals.
    Write,
    /// Submit reviews and lifecycle changes.
    Review,
    /// Pack, settings, compaction, pins, rollback, verify.
    Admin,
    /// Erasure.
    Erase,
    /// Replay with caller-supplied labels; read manifests and views.
    Audit,
}

/// The database pattern that matches every database.
pub const ANY_DATABASE: &str = "*";
/// The longest database name, in bytes.
pub const MAX_DATABASE_NAME_BYTES: usize = 64;

#[inline]
fn is_database_name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Checks a database name: 1 to 64 bytes of `[A-Za-z0-9_-]`.
///
/// # Errors
///
/// `invalid_request` when the name is empty, too long or holds another byte.
pub fn validate_database_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_DATABASE_NAME_BYTES {
        return Err(NormaError::invalid_request(format!(
            "database name {name:?} must be 1 to {MAX_DATABASE_NAME_BYTES} bytes"
        )));
    }
    if !name.bytes().all(is_database_name_byte) {
        return Err(NormaError::invalid_request(format!(
            "database name {name:?} may contain only letters, digits, '_' and '-'"
        )));
    }
    Ok(())
}

/// Checks a grant pattern: `"*"`, a valid database name, or a valid database
/// name prefix followed by `*`.
///
/// # Errors
///
/// `invalid_request` when the pattern is of none of these forms.
pub fn validate_database_pattern(pattern: &str) -> Result<()> {
    if pattern == ANY_DATABASE {
        return Ok(());
    }
    match pattern.strip_suffix('*') {
        Some(prefix) => {
            if prefix.len() >= MAX_DATABASE_NAME_BYTES {
                return Err(NormaError::invalid_request(format!(
                    "database pattern {pattern:?} has a prefix longer than {} bytes",
                    MAX_DATABASE_NAME_BYTES - 1
                )));
            }
            validate_database_name(prefix)
                .map_err(|_| NormaError::invalid_request(format!(
                    "database pattern {pattern:?} must be \"*\", a database name or a name prefix followed by '*'"
                )))
        }
        None => validate_database_name(pattern),
    }
}

/// A per-database scoped grant of an [`Identity`] (spec 08 §3): the
/// permissions, and optionally the ACL labels, the identity holds on every
/// database matching `pattern`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawDatabaseGrant")]
pub struct DatabaseGrant {
    pattern: String,
    permissions: BTreeSet<Permission>,
    #[serde(skip_serializing_if = "Option::is_none")]
    labels: Option<BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDatabaseGrant {
    pattern: String,
    permissions: Vec<Permission>,
    #[serde(default)]
    labels: Option<Vec<String>>,
}

impl TryFrom<RawDatabaseGrant> for DatabaseGrant {
    type Error = NormaError;

    fn try_from(r: RawDatabaseGrant) -> Result<Self> {
        let grant = Self::new(r.pattern, r.permissions)?;
        match r.labels {
            Some(labels) => grant.with_labels(labels),
            None => Ok(grant),
        }
    }
}

impl DatabaseGrant {
    /// A grant of `permissions` on the databases matching `pattern`, with no
    /// labels of its own.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `pattern` is invalid (see
    /// [`validate_database_pattern`]).
    pub fn new(
        pattern: impl Into<String>,
        permissions: impl IntoIterator<Item = Permission>,
    ) -> Result<Self> {
        let pattern = pattern.into();
        validate_database_pattern(&pattern)?;
        Ok(Self {
            pattern,
            permissions: permissions.into_iter().collect(),
            labels: None,
        })
    }

    /// The same grant with its own ACL labels.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a label is invalid (see [`validate_label`]) or
    /// the labels, `public` included, number more than [`MAX_ACL_LABELS`].
    pub fn with_labels(
        mut self,
        labels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let labels: BTreeSet<String> = labels.into_iter().map(Into::into).collect();
        labels
            .iter()
            .map(String::as_str)
            .try_for_each(validate_label)?;
        let with_public = labels.len() + usize::from(!labels.contains(PUBLIC_LABEL));
        check_label_count("database grant", with_public)?;
        self.labels = Some(labels);
        Ok(self)
    }

    /// The database pattern.
    #[must_use]
    #[inline]
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// The permissions granted on matching databases.
    #[must_use]
    #[inline]
    pub fn permissions(&self) -> &BTreeSet<Permission> {
        &self.permissions
    }

    /// The grant's own ACL labels, if it has any.
    #[must_use]
    #[inline]
    pub fn labels(&self) -> Option<&BTreeSet<String>> {
        self.labels.as_ref()
    }

    /// True when the pattern matches database `db`.
    #[must_use]
    pub fn matches(&self, db: &str) -> bool {
        if self.pattern == ANY_DATABASE {
            return true;
        }
        match self.pattern.strip_suffix('*') {
            Some(prefix) => db.starts_with(prefix),
            None => self.pattern == db,
        }
    }
}

/// An authenticated caller (spec 08 §3). Deserialization goes through
/// [`Identity::new`] and [`Identity::with_grants`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawIdentity")]
pub struct Identity {
    /// A stable string identifying the caller.
    pub principal: String,
    /// One of the pack's principal classes.
    pub principal_class: String,
    /// The caller's ACL labels; always contains `public`.
    pub labels: BTreeSet<String>,
    /// The databases the caller may use.
    pub databases: BTreeSet<String>,
    /// The permissions granted.
    pub permissions: BTreeSet<Permission>,
    /// Per-database scoped grants, in addition to the flat `databases`,
    /// `permissions` and `labels`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<DatabaseGrant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIdentity {
    principal: String,
    principal_class: String,
    labels: Vec<String>,
    databases: Vec<String>,
    permissions: Vec<Permission>,
    #[serde(default)]
    grants: Vec<DatabaseGrant>,
}

impl TryFrom<RawIdentity> for Identity {
    type Error = NormaError;

    fn try_from(r: RawIdentity) -> Result<Self> {
        Self::new(
            r.principal,
            r.principal_class,
            r.labels,
            r.databases,
            r.permissions,
        )?
        .with_grants(r.grants)
    }
}

impl Identity {
    /// An identity; `public` is added to `labels` and every label is checked.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a label is invalid (see [`validate_label`]) or
    /// the labels, `public` included, number more than [`MAX_ACL_LABELS`].
    pub fn new(
        principal: impl Into<String>,
        principal_class: impl Into<String>,
        labels: impl IntoIterator<Item = impl Into<String>>,
        databases: impl IntoIterator<Item = impl Into<String>>,
        permissions: impl IntoIterator<Item = Permission>,
    ) -> Result<Self> {
        let mut labels: BTreeSet<String> = labels.into_iter().map(Into::into).collect();
        labels
            .iter()
            .map(String::as_str)
            .try_for_each(validate_label)?;
        labels.insert(PUBLIC_LABEL.to_owned());
        check_label_count("caller", labels.len())?;
        Ok(Self {
            principal: principal.into(),
            principal_class: principal_class.into(),
            labels,
            databases: databases.into_iter().map(Into::into).collect(),
            permissions: permissions.into_iter().collect(),
            grants: Vec::new(),
        })
    }

    /// The same identity with these per-database grants, replacing any it had.
    ///
    /// # Errors
    ///
    /// `invalid_request` when two grants have the same pattern.
    pub fn with_grants(mut self, grants: Vec<DatabaseGrant>) -> Result<Self> {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        if let Some(dup) = grants.iter().find(|g| !seen.insert(g.pattern())) {
            return Err(NormaError::invalid_request(format!(
                "duplicate database grant pattern {:?}",
                dup.pattern()
            )));
        }
        self.grants = grants;
        Ok(self)
    }

    /// The per-database grants.
    #[must_use]
    #[inline]
    pub fn grants(&self) -> &[DatabaseGrant] {
        &self.grants
    }

    /// True when the identity holds `p`.
    #[must_use]
    #[inline]
    pub fn has_permission(&self, p: Permission) -> bool {
        self.permissions.contains(&p)
    }

    /// True when the identity may use database `db`.
    #[must_use]
    #[inline]
    pub fn may_use_database(&self, db: &str) -> bool {
        self.databases.contains(db)
    }

    #[inline]
    fn flat_access(&self, db: &str) -> bool {
        self.databases.contains(db) || self.databases.contains(ANY_DATABASE)
    }

    fn matching_grants<'a>(&'a self, db: &'a str) -> impl Iterator<Item = &'a DatabaseGrant> + 'a {
        self.grants.iter().filter(move |g| g.matches(db))
    }

    /// True when the identity may access database `db`: the flat
    /// `databases` list names it or holds `"*"`, or a grant matches it.
    #[must_use]
    pub fn may_access_database(&self, db: &str) -> bool {
        self.flat_access(db) || self.matching_grants(db).next().is_some()
    }

    /// The permissions held on database `db`: the flat `permissions` when the
    /// flat `databases` list gives access, plus those of every matching grant.
    /// Empty when the identity may not access `db`.
    #[must_use]
    pub fn permissions_for(&self, db: &str) -> BTreeSet<Permission> {
        let mut out = if self.flat_access(db) {
            self.permissions.clone()
        } else {
            BTreeSet::new()
        };
        for g in self.matching_grants(db) {
            out.extend(g.permissions.iter().copied());
        }
        out
    }

    /// The ACL labels held on database `db`, always including `public`: the
    /// union of the labels of every matching grant that has labels, or the
    /// flat `labels` when no matching grant has any. Only `public` when the
    /// identity may not access `db`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the union holds more than [`MAX_ACL_LABELS`]
    /// labels.
    pub fn labels_for(&self, db: &str) -> Result<BTreeSet<String>> {
        let mut scoped: Option<BTreeSet<String>> = None;
        for labels in self.matching_grants(db).filter_map(DatabaseGrant::labels) {
            scoped
                .get_or_insert_with(BTreeSet::new)
                .extend(labels.iter().cloned());
        }
        let mut out = match scoped {
            Some(s) => s,
            None if self.may_access_database(db) => self.labels.clone(),
            None => BTreeSet::new(),
        };
        out.insert(PUBLIC_LABEL.to_owned());
        check_label_count("caller", out.len())?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_codes_and_transitions() {
        for l in Lifecycle::ALL {
            assert_eq!(Lifecycle::from_u8(l.as_u8()).unwrap(), l);
        }
        assert!(Lifecycle::from_u8(4).is_err());
        use Lifecycle::*;
        let allowed = [
            (Proposed, Verified),
            (Proposed, Rejected),
            (Verified, Retracted),
            (Verified, Verified),
        ];
        for a in Lifecycle::ALL {
            for b in Lifecycle::ALL {
                assert_eq!(
                    a.can_transition_to(b),
                    allowed.contains(&(a, b)),
                    "{a}->{b}"
                );
            }
        }
        assert_eq!(serde_json::to_string(&Retracted).unwrap(), "\"retracted\"");
    }

    #[test]
    fn flags() {
        let f = Flags::EMPTY.with(FLAG_REVERIFY_NEEDED);
        assert!(f.reverify_needed());
        assert!(f.validate().is_ok());
        assert!(Flags(1 << 3).validate().is_err());
        assert_eq!(Flags::pack_flag_mask(8).unwrap(), 0x100);
        assert!(Flags::pack_flag_mask(7).is_err());
        assert!(Flags::pack_flag_mask(32).is_err());
        assert_eq!(Flags(0xFFFF_FFFF).pack_bits(), PACK_FLAGS_MASK);
        assert_eq!(f.without(FLAG_REVERIFY_NEEDED), Flags::EMPTY);
        assert_eq!(
            RESERVED_MASK | PACK_FLAGS_MASK | FLAG_REVERIFY_NEEDED,
            u32::MAX
        );
    }

    #[test]
    fn enums_serde() {
        assert_eq!(
            serde_json::to_string(&NodeClass::Container).unwrap(),
            "\"container\""
        );
        assert_eq!(
            serde_json::to_string(&CommitKind::Compaction).unwrap(),
            "\"compaction\""
        );
        assert_eq!(
            serde_json::to_string(&TargetType::Mention).unwrap(),
            "\"mention\""
        );
        for t in TargetType::ALL {
            let wire = serde_json::to_string(&t).unwrap();
            assert_eq!(wire, format!("\"{}\"", t.as_str()));
            assert_eq!(serde_json::from_str::<TargetType>(&wire).unwrap(), t);
            assert_eq!(t.as_str().parse::<TargetType>().unwrap(), t);
            assert_eq!(t.to_string(), t.as_str());
        }
        assert_eq!(
            serde_json::to_string(&TargetType::NodeAttrs).unwrap(),
            "\"node_attrs\""
        );
        assert!("bogus".parse::<TargetType>().is_err());
        assert!(serde_json::from_str::<TargetType>("\"bogus\"").is_err());
        assert!(TargetType::V1.iter().all(|t| t.is_item()));
        assert!(TargetType::Node.is_node() && !TargetType::Node.is_item());
        assert_eq!(
            erased_node_uri(NodeId::new(42).unwrap()),
            "urn:normadb:erased:42"
        );
        assert_eq!(
            serde_json::to_string(&Verdict::Approve).unwrap(),
            "\"approve\""
        );
        assert_eq!(
            serde_json::to_string(&Permission::Audit).unwrap(),
            "\"audit\""
        );
        assert_eq!(
            serde_json::to_string(&HiddenContextMode::Flag).unwrap(),
            "\"flag\""
        );
    }

    #[test]
    fn acl_sets() {
        let a = AclSet::new(["team:b", "team:a", "team:b"], ["wall:x"]).unwrap();
        assert_eq!(a.allow(), ["team:a", "team:b"]);
        assert_eq!(a, AclSet::new(["team:a", "team:b"], ["wall:x"]).unwrap());
        assert!(AclSet::new(Vec::<String>::new(), ["wall:x"]).is_err());
        assert!(AclSet::new(["bad"], Vec::<String>::new()).is_err());
        assert!(AclSet::new([":x"], Vec::<String>::new()).is_err());
        assert!(AclSet::new(["x:"], Vec::<String>::new()).is_err());
        assert!(AclSet::new([format!("a:{}", "v".repeat(255))], Vec::<String>::new()).is_err());
        assert!(AclSet::new([format!("a:{}", "v".repeat(254))], Vec::<String>::new()).is_ok());

        let c = |ls: &[&str]| ls.iter().map(|s| s.to_string()).collect::<BTreeSet<_>>();
        assert!(a.satisfies(&c(&["team:a"])));
        assert!(!a.satisfies(&c(&["team:a", "wall:x"])));
        assert!(!a.satisfies(&c(&["team:c"])));
        assert!(AclSet::public().satisfies(&BTreeSet::new()));
        let walled = AclSet::new(["public"], ["public"]).unwrap();
        assert!(!walled.satisfies(&BTreeSet::new()));

        let j = serde_json::to_string(&a).unwrap();
        assert_eq!(j, r#"{"allow":["team:a","team:b"],"deny":["wall:x"]}"#);
        let back: AclSet = serde_json::from_str(r#"{"allow":["team:b","team:a"]}"#).unwrap();
        assert_eq!(back.allow(), ["team:a", "team:b"]);
        assert!(serde_json::from_str::<AclSet>(r#"{"allow":[]}"#).is_err());
    }

    fn many_labels(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("team:{i:05}")).collect()
    }

    #[test]
    fn acl_set_label_limit() {
        assert!(AclSet::new(many_labels(MAX_ACL_LABELS), Vec::<String>::new()).is_ok());
        let e = AclSet::new(many_labels(MAX_ACL_LABELS + 1), Vec::<String>::new()).unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
        let mut all = many_labels(MAX_ACL_LABELS + 1);
        let deny = all.split_off(MAX_ACL_LABELS / 2);
        let e = AclSet::new(all.clone(), deny.clone()).unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
        assert!(AclSet::new(all, deny.into_iter().skip(1)).is_ok());
        let mut doubled = many_labels(MAX_ACL_LABELS);
        doubled.extend(many_labels(MAX_ACL_LABELS));
        assert_eq!(
            AclSet::new(doubled, Vec::<String>::new())
                .unwrap()
                .allow()
                .len(),
            MAX_ACL_LABELS
        );
        let json = |n: usize| {
            serde_json::json!({ "allow": many_labels(n), "deny": Vec::<String>::new() }).to_string()
        };
        assert!(serde_json::from_str::<AclSet>(&json(MAX_ACL_LABELS)).is_ok());
        assert!(serde_json::from_str::<AclSet>(&json(MAX_ACL_LABELS + 1)).is_err());
    }

    #[test]
    fn identity_label_limit() {
        let id = |labels: Vec<String>| Identity::new("p", "c", labels, ["db"], [Permission::Read]);
        let ok = id(many_labels(MAX_ACL_LABELS - 1)).unwrap();
        assert_eq!(ok.labels.len(), MAX_ACL_LABELS);
        let mut with_public = many_labels(MAX_ACL_LABELS - 1);
        with_public.push(PUBLIC_LABEL.to_owned());
        assert_eq!(id(with_public).unwrap().labels.len(), MAX_ACL_LABELS);
        let e = id(many_labels(MAX_ACL_LABELS)).unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
        let e = id(many_labels(MAX_ACL_LABELS + 1)).unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
        assert!(check_label_count("x", MAX_ACL_LABELS).is_ok());
        assert!(check_label_count("x", MAX_ACL_LABELS + 1).is_err());

        let json = |n: usize| {
            serde_json::json!({
                "principal": "p",
                "principal_class": "c",
                "labels": many_labels(n),
                "databases": ["db"],
                "permissions": ["read"],
            })
            .to_string()
        };
        let back: Identity = serde_json::from_str(&json(MAX_ACL_LABELS - 1)).unwrap();
        assert_eq!(back, ok);
        assert!(serde_json::from_str::<Identity>(&json(MAX_ACL_LABELS)).is_err());
        assert!(serde_json::from_str::<Identity>(&json(MAX_ACL_LABELS + 1)).is_err());
        let round: Identity = serde_json::from_str(&serde_json::to_string(&ok).unwrap()).unwrap();
        assert_eq!(round, ok);
        let bad = r#"{"principal":"p","principal_class":"c","labels":["bad"],"databases":[],"permissions":[]}"#;
        assert!(serde_json::from_str::<Identity>(bad).is_err());
    }

    #[test]
    fn version_key_order() {
        let n1 = NodeId::new(1).unwrap();
        let n2 = NodeId::new(2).unwrap();
        let mut keys = [
            VersionKey::new(n2, ""),
            VersionKey::new(n1, "en"),
            VersionKey::new(n1, ""),
        ];
        keys.sort();
        assert_eq!(
            keys,
            [
                VersionKey::new(n1, ""),
                VersionKey::new(n1, "en"),
                VersionKey::new(n2, "")
            ]
        );
    }

    #[test]
    fn settings_defaults_and_serde() {
        let s = DbSettings::default();
        assert_eq!(s.retention_secs, 2_592_000);
        assert_eq!(s.grace_secs, 259_200);
        assert_eq!(s.erase_deadline_secs, 604_800);
        assert_eq!(s.compaction.fanout, 8);
        assert_eq!(s.compaction.max_segment_passages, 33_554_432);
        assert_eq!(s.compaction.max_patch_ratio_milli, 100);
        let m: DbSettings = serde_json::from_str(
            r#"{"retention_secs": 2592000, "grace_secs": 259200,
                "state_history": "forever", "hidden_context": "silent"}"#,
        )
        .unwrap();
        assert_eq!(m, s);
        let t: DbSettings = serde_json::from_str(r#"{"state_history": 86400}"#).unwrap();
        assert_eq!(t.state_history, StateHistoryPolicy::Seconds(86400));
        assert_eq!(
            serde_json::to_value(t.state_history).unwrap(),
            serde_json::json!(86400)
        );
        assert!(serde_json::from_str::<StateHistoryPolicy>("\"never\"").is_err());
        assert!(serde_json::from_str::<StateHistoryPolicy>("-1").is_err());
        let rt: DbSettings = serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
        assert_eq!(rt, s);
    }

    #[test]
    fn identity_adds_public() {
        let id =
            Identity::new("alice", "human", ["team:a"], ["ny-law"], [Permission::Read]).unwrap();
        assert!(id.labels.contains("public"));
        assert!(id.has_permission(Permission::Read) && !id.has_permission(Permission::Admin));
        assert!(id.may_use_database("ny-law"));
        assert!(Identity::new("x", "human", ["bad"], ["d"], []).is_err());
    }

    #[test]
    fn source_serde() {
        let s = Source {
            uri: "https://example.org/a".into(),
            locator: None,
            retrieved_at: Some(TimestampUs(5)),
            sha256: Some(Sha256([0; 32])),
            producer: "extractor".into(),
            producer_version: Some("3.1".into()),
        };
        let v = serde_json::to_value(&s).unwrap();
        assert!(v.get("locator").is_none());
        assert_eq!(serde_json::from_value::<Source>(v).unwrap(), s);
    }

    #[test]
    fn wal_settings_defaults_and_validation() {
        let w = WalSettings::default();
        assert_eq!(w.flush_max_entries, 32);
        assert_eq!(w.flush_max_bytes, 16 * 1024 * 1024);
        assert_eq!(w.flush_max_passages, 32_768);
        assert_eq!(w.flush_max_age_secs, 30);
        assert_eq!(w.hard_max_entries, 64);
        assert_eq!(w.hard_max_bytes, 64 * 1024 * 1024);
        assert_eq!(w.group_coalesce_ms, 0);
        assert!(w.is_default());
        w.validate().unwrap();

        let bad = [
            WalSettings {
                flush_max_entries: 0,
                ..w
            },
            WalSettings {
                flush_max_bytes: 0,
                ..w
            },
            WalSettings {
                flush_max_passages: 0,
                ..w
            },
            WalSettings {
                flush_max_age_secs: 0,
                ..w
            },
            WalSettings {
                hard_max_entries: 31,
                ..w
            },
            WalSettings {
                hard_max_bytes: w.flush_max_bytes - 1,
                ..w
            },
            WalSettings {
                group_coalesce_ms: MAX_WAL_GROUP_COALESCE_MS + 1,
                ..w
            },
        ];
        for b in bad {
            assert_eq!(
                b.validate().unwrap_err().code(),
                crate::ErrorCode::InvalidRequest,
                "{b:?}"
            );
        }
        let edge = WalSettings {
            hard_max_entries: w.flush_max_entries,
            hard_max_bytes: w.flush_max_bytes,
            group_coalesce_ms: MAX_WAL_GROUP_COALESCE_MS,
            ..w
        };
        edge.validate().unwrap();
        assert!(!edge.is_default());

        let partial: WalSettings = serde_json::from_str(r#"{"group_coalesce_ms": 5}"#).unwrap();
        assert_eq!(
            partial,
            WalSettings {
                group_coalesce_ms: 5,
                ..w
            }
        );
        assert!(serde_json::from_str::<WalSettings>(r#"{"bogus": 1}"#).is_err());
        let rt: WalSettings = serde_json::from_value(serde_json::to_value(edge).unwrap()).unwrap();
        assert_eq!(rt, edge);
    }

    #[test]
    fn db_settings_default_serialization_is_stable() {
        let s = DbSettings::default();
        assert_eq!(s.wal, WalSettings::default());
        assert_eq!(s.draft_ttl_secs, DEFAULT_DRAFT_TTL_SECS);
        assert!(s.changelog_uris);
        let v = serde_json::to_value(&s).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "retention_secs": 2592000,
                "grace_secs": 259200,
                "state_history": "forever",
                "hidden_context": "silent",
                "erase_deadline_secs": 604800,
                "compaction": {
                    "fanout": 8,
                    "max_segment_passages": 33554432,
                    "max_patch_ratio_milli": 100
                }
            })
        );
        assert_eq!(
            crate::jcs::to_jcs_bytes(&s).unwrap(),
            br#"{"compaction":{"fanout":8,"max_patch_ratio_milli":100,"max_segment_passages":33554432},"erase_deadline_secs":604800,"grace_secs":259200,"hidden_context":"silent","retention_secs":2592000,"state_history":"forever"}"#
        );

        let custom = DbSettings {
            wal: WalSettings {
                flush_max_entries: 8,
                ..WalSettings::default()
            },
            draft_ttl_secs: 60,
            changelog_uris: false,
            ..DbSettings::default()
        };
        let cv = serde_json::to_value(&custom).unwrap();
        assert_eq!(cv["wal"]["flush_max_entries"], 8);
        assert_eq!(cv["draft_ttl_secs"], 60);
        assert_eq!(cv["changelog_uris"], false);
        let back: DbSettings = serde_json::from_value(cv).unwrap();
        assert_eq!(back, custom);

        let only_ttl = DbSettings {
            draft_ttl_secs: 7,
            ..DbSettings::default()
        };
        let ov = serde_json::to_value(&only_ttl).unwrap();
        assert!(ov.get("wal").is_none());
        assert!(ov.get("changelog_uris").is_none());
        assert_eq!(ov["draft_ttl_secs"], 7);
        assert!(serde_json::from_str::<DbSettings>(r#"{"wal": {"nope": 1}}"#).is_err());
    }

    #[test]
    fn database_patterns() {
        for ok in [
            "*",
            "law",
            "tenant-acme-*",
            "a*",
            "A_b-9",
            &"x".repeat(64),
            &format!("{}*", "x".repeat(63)),
        ] {
            validate_database_pattern(ok).unwrap();
        }
        for bad in [
            "",
            "**",
            "a**",
            "*a",
            "a*b",
            "a b",
            "a/b*",
            &"x".repeat(65),
            &format!("{}*", "x".repeat(64)),
            "é",
        ] {
            assert!(validate_database_pattern(bad).is_err(), "{bad:?}");
        }
        assert!(validate_database_name("*").is_err());
        let any = DatabaseGrant::new("*", [Permission::Read]).unwrap();
        let prefix = DatabaseGrant::new("tenant-acme-*", [Permission::Read]).unwrap();
        let exact = DatabaseGrant::new("public-law", [Permission::Read]).unwrap();
        assert!(any.matches("anything") && any.matches(""));
        assert!(prefix.matches("tenant-acme-") && prefix.matches("tenant-acme-eu"));
        assert!(!prefix.matches("tenant-acm") && !prefix.matches("tenant-globex"));
        assert!(exact.matches("public-law") && !exact.matches("public-law-2"));
        assert_eq!(exact.pattern(), "public-law");
        assert!(exact.labels().is_none());
    }

    #[test]
    fn database_grant_labels() {
        let g = DatabaseGrant::new("t-*", [Permission::Write, Permission::Read])
            .unwrap()
            .with_labels(["org:acme", "org:acme", "public"])
            .unwrap();
        assert_eq!(
            g.labels()
                .unwrap()
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["org:acme", "public"]
        );
        assert_eq!(
            g.permissions().iter().copied().collect::<Vec<_>>(),
            [Permission::Read, Permission::Write]
        );
        assert!(DatabaseGrant::new("t-*", [])
            .unwrap()
            .with_labels(["bad"])
            .is_err());
        let base = || DatabaseGrant::new("*", [Permission::Read]).unwrap();
        assert!(base().with_labels(many_labels(MAX_ACL_LABELS - 1)).is_ok());
        let mut with_public = many_labels(MAX_ACL_LABELS - 1);
        with_public.push(PUBLIC_LABEL.to_owned());
        assert!(base().with_labels(with_public).is_ok());
        let e = base().with_labels(many_labels(MAX_ACL_LABELS)).unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);

        let j = serde_json::to_string(&g).unwrap();
        assert_eq!(
            j,
            r#"{"pattern":"t-*","permissions":["read","write"],"labels":["org:acme","public"]}"#
        );
        assert_eq!(serde_json::from_str::<DatabaseGrant>(&j).unwrap(), g);
        let no_labels = serde_json::to_string(&base()).unwrap();
        assert_eq!(no_labels, r#"{"pattern":"*","permissions":["read"]}"#);
        assert_eq!(
            serde_json::from_str::<DatabaseGrant>(&no_labels).unwrap(),
            base()
        );
        assert!(
            serde_json::from_str::<DatabaseGrant>(r#"{"pattern":"a**","permissions":[]}"#).is_err()
        );
        assert!(
            serde_json::from_str::<DatabaseGrant>(r#"{"pattern":"a","permissions":[],"x":1}"#)
                .is_err()
        );
        assert!(serde_json::from_str::<DatabaseGrant>(
            r#"{"pattern":"a","permissions":[],"labels":["bad"]}"#
        )
        .is_err());
    }

    #[test]
    fn identity_without_grants_matches_flat_behaviour() {
        let id = Identity::new(
            "alice",
            "human",
            ["team:a"],
            ["ny-law"],
            [Permission::Read, Permission::Write],
        )
        .unwrap();
        assert!(id.grants().is_empty());
        assert!(id.may_access_database("ny-law"));
        assert!(!id.may_access_database("other"));
        assert_eq!(id.permissions_for("ny-law"), id.permissions);
        assert!(id.permissions_for("other").is_empty());
        assert_eq!(id.labels_for("ny-law").unwrap(), id.labels);
        assert_eq!(
            id.labels_for("other").unwrap(),
            BTreeSet::from([PUBLIC_LABEL.to_owned()])
        );
        let star = Identity::new(
            "cli",
            "automated",
            Vec::<String>::new(),
            [ANY_DATABASE],
            [Permission::Admin],
        )
        .unwrap();
        assert!(star.may_access_database("whatever"));
        assert!(!star.may_use_database("whatever"));
        assert_eq!(
            star.permissions_for("whatever"),
            BTreeSet::from([Permission::Admin])
        );
        let v = serde_json::to_value(&id).unwrap();
        assert!(v.get("grants").is_none());
    }

    #[test]
    fn identity_grants_scope_permissions_and_labels() {
        let grants = vec![
            DatabaseGrant::new("public-eu-law", [Permission::Read])
                .unwrap()
                .with_labels(["tier:pro"])
                .unwrap(),
            DatabaseGrant::new(
                "tenant-acme",
                [
                    Permission::Read,
                    Permission::Write,
                    Permission::Review,
                    Permission::Erase,
                ],
            )
            .unwrap()
            .with_labels(["org:acme", "matter:m42"])
            .unwrap(),
            DatabaseGrant::new("tenant-*", [Permission::Audit]).unwrap(),
            DatabaseGrant::new("shared-*", [Permission::Read])
                .unwrap()
                .with_labels(["team:x"])
                .unwrap(),
            DatabaseGrant::new("shared-a", [Permission::Write])
                .unwrap()
                .with_labels(["team:y"])
                .unwrap(),
        ];
        let id = Identity::new(
            "svc",
            "automated",
            ["team:flat"],
            ["flat-db"],
            [Permission::Admin],
        )
        .unwrap()
        .with_grants(grants.clone())
        .unwrap();
        assert_eq!(id.grants(), grants.as_slice());
        let set = |ls: &[&str]| ls.iter().map(|s| (*s).to_owned()).collect::<BTreeSet<_>>();

        assert!(id.may_access_database("public-eu-law"));
        assert_eq!(
            id.permissions_for("public-eu-law"),
            BTreeSet::from([Permission::Read])
        );
        assert_eq!(
            id.labels_for("public-eu-law").unwrap(),
            set(&["public", "tier:pro"])
        );

        assert_eq!(
            id.permissions_for("tenant-acme"),
            BTreeSet::from([
                Permission::Read,
                Permission::Write,
                Permission::Review,
                Permission::Erase,
                Permission::Audit
            ])
        );
        assert_eq!(
            id.labels_for("tenant-acme").unwrap(),
            set(&["matter:m42", "org:acme", "public"])
        );

        assert!(id.may_access_database("tenant-globex"));
        assert_eq!(
            id.permissions_for("tenant-globex"),
            BTreeSet::from([Permission::Audit])
        );
        assert_eq!(id.labels_for("tenant-globex").unwrap(), id.labels);

        assert_eq!(
            id.permissions_for("shared-a"),
            BTreeSet::from([Permission::Read, Permission::Write])
        );
        assert_eq!(
            id.labels_for("shared-a").unwrap(),
            set(&["public", "team:x", "team:y"])
        );

        assert!(id.may_access_database("flat-db"));
        assert_eq!(
            id.permissions_for("flat-db"),
            BTreeSet::from([Permission::Admin])
        );
        assert_eq!(
            id.labels_for("flat-db").unwrap(),
            set(&["public", "team:flat"])
        );

        assert!(!id.may_access_database("globex"));
        assert!(id.permissions_for("globex").is_empty());
        assert_eq!(id.labels_for("globex").unwrap(), set(&["public"]));

        let dup = vec![
            DatabaseGrant::new("a", [Permission::Read]).unwrap(),
            DatabaseGrant::new("a", [Permission::Write]).unwrap(),
        ];
        assert!(id.clone().with_grants(dup).is_err());

        let json = serde_json::to_string(&id).unwrap();
        let back: Identity = serde_json::from_str(&json).unwrap();
        assert_eq!(back, id);
        let dup_json = r#"{"principal":"p","principal_class":"c","labels":[],"databases":[],"permissions":[],
            "grants":[{"pattern":"a","permissions":[]},{"pattern":"a","permissions":[]}]}"#;
        assert!(serde_json::from_str::<Identity>(dup_json).is_err());
    }

    #[test]
    fn identity_grant_label_union_is_capped() {
        let half = MAX_ACL_LABELS / 2;
        let a: Vec<String> = (0..half).map(|i| format!("a:{i:05}")).collect();
        let b: Vec<String> = (0..half).map(|i| format!("b:{i:05}")).collect();
        let id = Identity::new("p", "c", Vec::<String>::new(), Vec::<String>::new(), [])
            .unwrap()
            .with_grants(vec![
                DatabaseGrant::new("x-*", [Permission::Read])
                    .unwrap()
                    .with_labels(a.clone())
                    .unwrap(),
                DatabaseGrant::new("x-1", [Permission::Read])
                    .unwrap()
                    .with_labels(b)
                    .unwrap(),
                DatabaseGrant::new("x-2", [Permission::Read])
                    .unwrap()
                    .with_labels(a.into_iter().take(half - 1))
                    .unwrap(),
            ])
            .unwrap();
        let e = id.labels_for("x-1").unwrap_err();
        assert_eq!(e.code(), crate::ErrorCode::InvalidRequest);
        assert_eq!(id.labels_for("x-2").unwrap().len(), half + 1);
        assert_eq!(id.labels_for("x-3").unwrap().len(), half + 1);
    }
}
