//! The batch input schema (spec 08 §6.2): references, input records and
//! [`StagedBatch`].

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use normadb_types::{
    Assertion, BatchId, Lifecycle, NormaError, Result, Source, TargetType, Verdict,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::build::is_false;

use super::upload::{encode_ndjson, parse_upload};

/// A reference to an item: a batch-local `ref` or an existing ID.
///
/// Written `{"ref": "v1"}` or `{"id": 220145}`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ItemRef {
    /// A batch-local reference.
    Ref(String),
    /// An existing permanent ID.
    Id(u64),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawItemRef {
    #[serde(rename = "ref", default)]
    r: Option<String>,
    #[serde(default)]
    id: Option<u64>,
}

/// The serialized shape of [`RawItemRef`], borrowing the `ref` string
/// instead of cloning it (same JSON).
#[derive(Serialize)]
struct RawItemRefOut<'a> {
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    r: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u64>,
}

impl ItemRef {
    /// The borrowed `(ref, id)` pair; exactly one is set.
    fn parts(&self) -> (Option<&str>, Option<u64>) {
        match self {
            Self::Ref(r) => (Some(r.as_str()), None),
            Self::Id(id) => (None, Some(*id)),
        }
    }
}

impl Serialize for ItemRef {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let (r, id) = self.parts();
        RawItemRefOut { r, id }.serialize(s)
    }
}

impl<'de> Deserialize<'de> for ItemRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = RawItemRef::deserialize(d)?;
        match (raw.r, raw.id) {
            (Some(r), None) => Ok(Self::Ref(r)),
            (None, Some(id)) => Ok(Self::Id(id)),
            _ => Err(serde::de::Error::custom(
                "a reference needs exactly one of \"ref\" and \"id\"",
            )),
        }
    }
}

/// A reference to a version, edge or mention: `{type, id}` or `{type, ref}`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TargetRef {
    /// The kind of item.
    pub target_type: TargetType,
    /// The item.
    pub item: ItemRef,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTargetRef {
    #[serde(rename = "type")]
    target_type: TargetType,
    #[serde(rename = "ref", default)]
    r: Option<String>,
    #[serde(default)]
    id: Option<u64>,
}

/// The serialized shape of [`RawTargetRef`], borrowing the `ref` string
/// (same JSON).
#[derive(Serialize)]
struct RawTargetRefOut<'a> {
    #[serde(rename = "type")]
    target_type: TargetType,
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    r: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u64>,
}

impl Serialize for TargetRef {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let (r, id) = self.item.parts();
        RawTargetRefOut {
            target_type: self.target_type,
            r,
            id,
        }
        .serialize(s)
    }
}

impl<'de> Deserialize<'de> for TargetRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = RawTargetRef::deserialize(d)?;
        let item = match (raw.r, raw.id) {
            (Some(r), None) => ItemRef::Ref(r),
            (None, Some(id)) => ItemRef::Id(id),
            _ => {
                return Err(serde::de::Error::custom(
                    "a target needs exactly one of \"ref\" and \"id\"",
                ))
            }
        };
        Ok(Self {
            target_type: raw.target_type,
            item,
        })
    }
}

/// A reference to an existing item by ID: `{type, id}`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetId {
    /// The kind of item.
    #[serde(rename = "type")]
    pub target_type: TargetType,
    /// Its permanent ID.
    pub id: u64,
}

/// A span over a version's text, naming the version by reference.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputSpan {
    /// The version.
    pub version: ItemRef,
    /// First byte.
    pub byte_start: u32,
    /// Length in bytes.
    pub byte_len: u32,
}

fn public_allow() -> Vec<String> {
    vec![normadb_types::model::PUBLIC_LABEL.to_owned()]
}

/// An ACL set as written by a client.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputAcl {
    /// Labels that grant access.
    pub allow: Vec<String>,
    /// Labels that deny access.
    #[serde(default)]
    pub deny: Vec<String>,
}

impl Default for InputAcl {
    fn default() -> Self {
        Self {
            allow: public_allow(),
            deny: Vec::new(),
        }
    }
}

fn proposed() -> Lifecycle {
    Lifecycle::Proposed
}

/// The state of a new version (`$defs/state` of the batch input schema).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputState {
    /// ISO start of validity; `null` or absent is `DAY_MIN`.
    #[serde(default)]
    pub valid_from: Option<String>,
    /// ISO end of validity (exclusive); `null` or absent is `DAY_MAX`.
    #[serde(default)]
    pub valid_to: Option<String>,
    /// Assertion day; `null` or absent is unknown (never derived).
    #[serde(default)]
    pub asserted_at: Assertion,
    /// Lifecycle; defaults to `proposed`.
    #[serde(default = "proposed")]
    pub lifecycle: Lifecycle,
    /// Tier name declared by the pack.
    pub tier: String,
    /// Flag names.
    #[serde(default)]
    pub flags: Vec<String>,
    /// ACL set; defaults to `{"allow": ["public"]}`.
    #[serde(default)]
    pub acl: InputAcl,
}

/// The state of a new edge (`$defs/edge_state`): the version state plus
/// `end_asserted_at`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputEdgeState {
    /// ISO start of validity; `null` or absent is `DAY_MIN`.
    #[serde(default)]
    pub valid_from: Option<String>,
    /// ISO end of validity (exclusive); `null` or absent is `DAY_MAX`.
    #[serde(default)]
    pub valid_to: Option<String>,
    /// Assertion day; `null` or absent is unknown (never derived).
    #[serde(default)]
    pub asserted_at: Assertion,
    /// Day the end became known; `null` or absent is unknown (an open edge,
    /// or an end that was part of the original assertion). K14 is checked
    /// by the committer.
    #[serde(default)]
    pub end_asserted_at: Assertion,
    /// Lifecycle; defaults to `proposed`.
    #[serde(default = "proposed")]
    pub lifecycle: Lifecycle,
    /// Tier name declared by the pack.
    pub tier: String,
    /// Flag names.
    #[serde(default)]
    pub flags: Vec<String>,
    /// ACL set; defaults to `{"allow": ["public"]}`.
    #[serde(default)]
    pub acl: InputAcl,
}

fn double_option<'de, D, T>(d: D) -> std::result::Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// A present `asserted_at`-like field: `null` is `Some(UNKNOWN)`, a date is
/// `Some(known)`; an absent field stays `None` through `#[serde(default)]`.
fn present_assertion<'de, D>(d: D) -> std::result::Result<Option<Assertion>, D::Error>
where
    D: Deserializer<'de>,
{
    Assertion::deserialize(d).map(Some)
}

/// The `set` of a state change. Absent fields keep their value.
///
/// `valid_from` and `valid_to` distinguish absent (keep) from `null`
/// (`DAY_MIN` and `DAY_MAX` respectively); `asserted_at` and
/// `end_asserted_at` distinguish absent (keep, `None`) from `null`
/// (`Some(Assertion::UNKNOWN)`) and a date (`Some(Assertion::known(d))`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputStatePatchSet {
    /// New start of validity.
    #[serde(
        default,
        deserialize_with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub valid_from: Option<Option<String>>,
    /// New end of validity.
    #[serde(
        default,
        deserialize_with = "double_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub valid_to: Option<Option<String>>,
    /// New assertion day.
    #[serde(
        default,
        deserialize_with = "present_assertion",
        skip_serializing_if = "Option::is_none"
    )]
    pub asserted_at: Option<Assertion>,
    /// New end assertion day (edges only).
    #[serde(
        default,
        deserialize_with = "present_assertion",
        skip_serializing_if = "Option::is_none"
    )]
    pub end_asserted_at: Option<Assertion>,
    /// New lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Lifecycle>,
    /// New tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    /// New ACL set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<InputAcl>,
    /// Flags to set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags_set: Vec<String>,
    /// Flags to clear.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags_clear: Vec<String>,
}

/// The resolution given with a new mention.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputMentionResolution {
    /// The resolved node URI, or `null`.
    #[serde(default)]
    pub node: Option<String>,
    /// Basis points, 0 to 10,000.
    #[serde(default)]
    pub confidence: u16,
    /// Lifecycle of the resolution; defaults to `proposed`.
    #[serde(default = "proposed")]
    pub lifecycle: Lifecycle,
}

/// Batch metadata (`POST /batches`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchMetadata {
    /// The batch ID (a ULID).
    pub batch_id: BatchId,
    /// The producing extractor or person.
    pub producer: String,
    /// The producer's version.
    #[serde(default)]
    pub producer_version: Option<String>,
    /// A free-text note.
    #[serde(default)]
    pub note: Option<String>,
    /// The principal that created the batch.
    #[serde(default)]
    pub created_by_principal: Option<String>,
    /// That principal's class.
    #[serde(default)]
    pub created_by_class: Option<String>,
    /// Whether the batch is an explicit import (K7 allows new items to
    /// start `rejected`; the committing principal needs `admin`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub import: bool,
}

impl BatchMetadata {
    /// Metadata with only the required fields.
    pub fn new(batch_id: BatchId, producer: impl Into<String>) -> Self {
        Self {
            batch_id,
            producer: producer.into(),
            producer_version: None,
            note: None,
            created_by_principal: None,
            created_by_class: None,
            import: false,
        }
    }
}

/// `nodes`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputNode {
    /// Canonical URI.
    pub uri: String,
    /// Node kind.
    pub kind: String,
    /// Scope path (`""` for global).
    #[serde(default)]
    pub scope: String,
    /// Attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Alias URIs.
    #[serde(default)]
    pub aliases: Vec<String>,
}

/// `versions`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputVersion {
    /// Batch-local reference.
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub ref_: Option<String>,
    /// The node's URI (canonical or alias).
    pub node: String,
    /// Variant, e.g. a language.
    #[serde(default)]
    pub variant: String,
    /// Heading.
    #[serde(default)]
    pub title: Option<String>,
    /// Full text; empty (or absent) for a void version (K15).
    #[serde(default)]
    pub text: String,
    /// Immutable: the version records that its key has no content over its
    /// valid interval (spec 01 §5.7).
    #[serde(default)]
    pub void: bool,
    /// Attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Supporting spans.
    #[serde(default)]
    pub evidence: Vec<InputSpan>,
    /// Provenance.
    pub source: Source,
    /// Initial state.
    pub state: InputState,
}

/// `passages`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputPassage {
    /// The version (a version of this batch).
    pub version: ItemRef,
    /// 0-based order within the version.
    pub seq: u32,
    /// First byte.
    pub byte_start: u32,
    /// Length in bytes.
    pub byte_len: u32,
    /// Vectors by space name; each a JSON array or a base64 string
    /// ([`deserialize_vectors`](crate::build::deserialize_vectors)).
    #[serde(default, deserialize_with = "crate::build::deserialize_vectors")]
    pub vectors: BTreeMap<String, Vec<f32>>,
}

/// `vectors`: a vector for a passage of an existing version, in a space
/// the passage has no vector in yet (format 3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputVector {
    /// The existing version's ID.
    pub version: u64,
    /// The passage's `seq`.
    pub seq: u32,
    /// The vector space.
    pub space: String,
    /// The vector; a JSON array or a base64 string
    /// ([`deserialize_vector`](crate::build::deserialize_vector)).
    #[serde(deserialize_with = "crate::build::deserialize_vector")]
    pub vector: Vec<f32>,
}

/// `edges`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputEdge {
    /// Batch-local reference.
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub ref_: Option<String>,
    /// Edge kind.
    pub kind: String,
    /// Source node URI.
    pub src: String,
    /// Target node URI.
    #[serde(default)]
    pub dst: Option<String>,
    /// Target mention.
    #[serde(default)]
    pub dst_mention: Option<ItemRef>,
    /// 0 to 255.
    #[serde(default)]
    pub severity: u8,
    /// Supporting excerpt.
    #[serde(default)]
    pub evidence: Option<InputSpan>,
    /// The part of the target referred to.
    #[serde(default)]
    pub target_span: Option<InputSpan>,
    /// Attributes.
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// Provenance.
    pub source: Source,
    /// Initial state.
    pub state: InputEdgeState,
}

/// `mentions`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputMention {
    /// Batch-local reference.
    #[serde(rename = "ref", default, skip_serializing_if = "Option::is_none")]
    pub ref_: Option<String>,
    /// The version whose text is referred to.
    pub version: ItemRef,
    /// First byte.
    pub byte_start: u32,
    /// Length in bytes.
    pub byte_len: u32,
    /// The text as written.
    pub surface: String,
    /// Expected node kind.
    #[serde(default)]
    pub expected_kind: Option<String>,
    /// Provenance.
    pub source: Source,
    /// Initial resolution.
    #[serde(default)]
    pub resolution: Option<InputMentionResolution>,
}

/// `state_changes`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputStateChange {
    /// The version or edge.
    pub target: TargetId,
    /// The fields to change.
    pub set: InputStatePatchSet,
    /// Correction note, stored on the state row (K13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correction: Option<String>,
    /// Audit note on the change (for example why an item is retracted),
    /// stored as `state_note`; never a correction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_note: Option<String>,
    /// The `tx` of the state row the client last saw.
    #[serde(default)]
    pub expect_tx: Option<u64>,
}

/// `reviews`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputReview {
    /// The reviewed item.
    pub target: TargetRef,
    /// `approve` or `reject`.
    pub verdict: Verdict,
    /// Tier, when approving.
    #[serde(default)]
    pub tier: Option<String>,
    /// Note.
    #[serde(default)]
    pub note: Option<String>,
}

/// `resolutions`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputResolution {
    /// The mention ID.
    pub mention: u64,
    /// The resolved node URI, or `null` to unresolve.
    #[serde(default)]
    pub node: Option<String>,
    /// New confidence; absent keeps the current one.
    #[serde(default)]
    pub confidence: Option<u16>,
    /// New lifecycle; absent keeps the current one.
    #[serde(default)]
    pub lifecycle: Option<Lifecycle>,
}

/// `redirects`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputRedirect {
    /// The redirected node URI.
    pub node: String,
    /// The surviving node URI, or `null` to split.
    #[serde(default)]
    pub to: Option<String>,
}

/// `erasures`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputErasure {
    /// The erased item.
    pub target: TargetId,
    /// Legal or privacy reason.
    pub reason: String,
    /// Remove content physically without waiting for compaction.
    #[serde(default)]
    pub immediate: bool,
}

/// The name of an input table.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InputTable {
    /// `nodes`.
    Nodes,
    /// `versions`.
    Versions,
    /// `passages`.
    Passages,
    /// `vectors`.
    Vectors,
    /// `edges`.
    Edges,
    /// `mentions`.
    Mentions,
    /// `state_changes`.
    StateChanges,
    /// `reviews`.
    Reviews,
    /// `resolutions`.
    Resolutions,
    /// `redirects`.
    Redirects,
    /// `erasures`.
    Erasures,
}

impl InputTable {
    /// Every table, in staging order.
    pub const ALL: [Self; 11] = [
        Self::Nodes,
        Self::Versions,
        Self::Passages,
        Self::Vectors,
        Self::Edges,
        Self::Mentions,
        Self::StateChanges,
        Self::Reviews,
        Self::Resolutions,
        Self::Redirects,
        Self::Erasures,
    ];

    /// The table name.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes",
            Self::Versions => "versions",
            Self::Passages => "passages",
            Self::Vectors => "vectors",
            Self::Edges => "edges",
            Self::Mentions => "mentions",
            Self::StateChanges => "state_changes",
            Self::Reviews => "reviews",
            Self::Resolutions => "resolutions",
            Self::Redirects => "redirects",
            Self::Erasures => "erasures",
        }
    }
}

impl fmt::Display for InputTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}
impl FromStr for InputTable {
    type Err = NormaError;
    fn from_str(s: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|t| t.name() == s)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown input table {s:?}")))
    }
}
/// A staged batch: metadata and every input table, in upload order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StagedBatch {
    /// Batch metadata.
    pub meta: BatchMetadata,
    /// `nodes`.
    #[serde(default)]
    pub nodes: Vec<InputNode>,
    /// `versions`.
    #[serde(default)]
    pub versions: Vec<InputVersion>,
    /// `passages`.
    #[serde(default)]
    pub passages: Vec<InputPassage>,
    /// `vectors`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vectors: Vec<InputVector>,
    /// `edges`.
    #[serde(default)]
    pub edges: Vec<InputEdge>,
    /// `mentions`.
    #[serde(default)]
    pub mentions: Vec<InputMention>,
    /// `state_changes`.
    #[serde(default)]
    pub state_changes: Vec<InputStateChange>,
    /// `reviews`.
    #[serde(default)]
    pub reviews: Vec<InputReview>,
    /// `resolutions`.
    #[serde(default)]
    pub resolutions: Vec<InputResolution>,
    /// `redirects`.
    #[serde(default)]
    pub redirects: Vec<InputRedirect>,
    /// `erasures`.
    #[serde(default)]
    pub erasures: Vec<InputErasure>,
}
impl StagedBatch {
    /// An empty batch.
    #[must_use]
    pub fn new(meta: BatchMetadata) -> Self {
        Self {
            meta,
            nodes: Vec::new(),
            versions: Vec::new(),
            passages: Vec::new(),
            vectors: Vec::new(),
            edges: Vec::new(),
            mentions: Vec::new(),
            state_changes: Vec::new(),
            reviews: Vec::new(),
            resolutions: Vec::new(),
            redirects: Vec::new(),
            erasures: Vec::new(),
        }
    }
    /// Parses an upload for `table` and appends its rows; returns the
    /// number of rows added.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an unsupported content type or rows that do
    /// not parse; nothing is appended then.
    pub fn append_upload(
        &mut self,
        table: InputTable,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<usize> {
        fn add<T: DeserializeOwned>(v: &mut Vec<T>, ct: &str, b: &[u8]) -> Result<usize> {
            let rows: Vec<T> = parse_upload(ct, b)?;
            let n = rows.len();
            v.extend(rows);
            Ok(n)
        }
        match table {
            InputTable::Nodes => add(&mut self.nodes, content_type, bytes),
            InputTable::Versions => add(&mut self.versions, content_type, bytes),
            InputTable::Passages => add(&mut self.passages, content_type, bytes),
            InputTable::Vectors => add(&mut self.vectors, content_type, bytes),
            InputTable::Edges => add(&mut self.edges, content_type, bytes),
            InputTable::Mentions => add(&mut self.mentions, content_type, bytes),
            InputTable::StateChanges => add(&mut self.state_changes, content_type, bytes),
            InputTable::Reviews => add(&mut self.reviews, content_type, bytes),
            InputTable::Resolutions => add(&mut self.resolutions, content_type, bytes),
            InputTable::Redirects => add(&mut self.redirects, content_type, bytes),
            InputTable::Erasures => add(&mut self.erasures, content_type, bytes),
        }
    }
    /// The rows of `table` as NDJSON (empty if the table is empty).
    ///
    /// # Errors
    ///
    /// `invalid_request` if a row cannot be serialized.
    pub fn table_ndjson(&self, table: InputTable) -> Result<Vec<u8>> {
        match table {
            InputTable::Nodes => encode_ndjson(&self.nodes),
            InputTable::Versions => encode_ndjson(&self.versions),
            InputTable::Passages => encode_ndjson(&self.passages),
            InputTable::Vectors => encode_ndjson(&self.vectors),
            InputTable::Edges => encode_ndjson(&self.edges),
            InputTable::Mentions => encode_ndjson(&self.mentions),
            InputTable::StateChanges => encode_ndjson(&self.state_changes),
            InputTable::Reviews => encode_ndjson(&self.reviews),
            InputTable::Resolutions => encode_ndjson(&self.resolutions),
            InputTable::Redirects => encode_ndjson(&self.redirects),
            InputTable::Erasures => encode_ndjson(&self.erasures),
        }
    }
    /// The number of rows in `table`.
    #[must_use]
    pub fn table_len(&self, table: InputTable) -> usize {
        match table {
            InputTable::Nodes => self.nodes.len(),
            InputTable::Versions => self.versions.len(),
            InputTable::Passages => self.passages.len(),
            InputTable::Vectors => self.vectors.len(),
            InputTable::Edges => self.edges.len(),
            InputTable::Mentions => self.mentions.len(),
            InputTable::StateChanges => self.state_changes.len(),
            InputTable::Reviews => self.reviews.len(),
            InputTable::Resolutions => self.resolutions.len(),
            InputTable::Redirects => self.redirects.len(),
            InputTable::Erasures => self.erasures.len(),
        }
    }
}
