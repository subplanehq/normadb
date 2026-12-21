//! Shared identifiers, enums, read context and serde helpers.

use std::borrow::Cow;

use serde::de::Deserializer;
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use url::Url;

const REDACTED: &str = "[redacted]";

/// A commit number.
pub type Tx = u64;
/// A permanent version ID.
pub type VersionId = u64;
/// A permanent edge ID.
pub type EdgeId = u64;
/// A permanent mention ID.
pub type MentionId = u64;
/// A node ID (32-bit).
pub type NodeId = u32;
/// Microseconds since the Unix epoch.
pub type TimestampUs = i64;
/// An ISO 8601 day, `YYYY-MM-DD`.
pub type Day = String;

pub(crate) fn is_false(b: &bool) -> bool {
    !*b
}

/// `url` with any password replaced, for `Debug` output.
#[must_use]
pub fn redact_url(url: &str) -> Cow<'_, str> {
    match Url::parse(url) {
        Ok(mut u) if u.password().is_some() => match u.set_password(Some("redacted")) {
            Ok(()) => Cow::Owned(u.into()),
            Err(()) => Cow::Borrowed(REDACTED),
        },
        _ => Cow::Borrowed(url),
    }
}

/// A field that distinguishes "omitted" from an explicit `null` and from a
/// value, as `state_changes.set` (spec 08 §6.2) and `closure` (spec 06 §2)
/// require.
///
/// Use it with `#[serde(default, skip_serializing_if = "PatchField::is_unset")]`:
/// `Unset` is left out of the JSON, `Null` is sent as `null`, `Set(v)` as `v`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PatchField<T> {
    /// Omitted: the field keeps its value (or takes its default).
    #[default]
    Unset,
    /// An explicit `null` (e.g. `asserted_at: null` clears it to unknown).
    Null,
    /// An explicit value.
    Set(T),
}

impl<T> PatchField<T> {
    /// Whether the field is omitted.
    pub fn is_unset(&self) -> bool {
        matches!(self, Self::Unset)
    }

    /// The value, if set.
    pub fn as_set(&self) -> Option<&T> {
        match self {
            Self::Set(v) => Some(v),
            _ => None,
        }
    }

    /// `Set(v)` for `Some(v)`, `Null` for `None`.
    pub fn from_option(v: Option<T>) -> Self {
        match v {
            Some(v) => Self::Set(v),
            None => Self::Null,
        }
    }
}

impl<T> From<T> for PatchField<T> {
    fn from(v: T) -> Self {
        Self::Set(v)
    }
}

impl From<&str> for PatchField<String> {
    fn from(v: &str) -> Self {
        Self::Set(v.to_owned())
    }
}

impl<T: Serialize> Serialize for PatchField<T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set(v) => v.serialize(s),
            Self::Null | Self::Unset => s.serialize_none(),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for PatchField<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_option(Option::<T>::deserialize(d)?))
    }
}

#[cfg(feature = "schemars")]
impl<T: schemars::JsonSchema> schemars::JsonSchema for PatchField<T> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        Option::<T>::schema_name()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        Option::<T>::json_schema(generator)
    }
}

/// Lifecycle state of a version, edge or mention (spec 01 §7).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Lifecycle {
    /// Proposed (the default for new items).
    Proposed,
    /// Verified.
    Verified,
    /// Rejected.
    Rejected,
    /// Retracted.
    Retracted,
}

/// The kind of a reviewable or stateful item.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TargetType {
    /// A version.
    Version,
    /// An edge.
    Edge,
    /// A mention.
    Mention,
}

/// The kind of an erasure target: a reviewable item, a node or a node's
/// attributes.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ErasureTargetType {
    /// A version.
    Version,
    /// An edge.
    Edge,
    /// A mention.
    Mention,
    /// A node, with its versions, incident edges and resolved mentions.
    Node,
    /// The attributes of a node.
    NodeAttrs,
}

impl From<TargetType> for ErasureTargetType {
    #[inline]
    fn from(t: TargetType) -> Self {
        match t {
            TargetType::Version => Self::Version,
            TargetType::Edge => Self::Edge,
            TargetType::Mention => Self::Mention,
        }
    }
}

/// A review outcome.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Approve.
    Approve,
    /// Reject.
    Reject,
}

/// A traverse direction.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Edges into the node.
    #[default]
    In,
    /// Edges out of the node.
    Out,
}

/// A verification check (`POST /verify`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum VerifyCheck {
    /// Manifest hash chain.
    Chain,
    /// File sizes and hashes.
    Files,
    /// Rebuild of derived files.
    Rebuild,
    /// Kernel invariants.
    Invariants,
    /// Oracle comparison.
    Oracle,
}

/// Provenance of a version, edge or mention (spec 01 §10).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Source {
    /// Where it came from.
    pub uri: String,
    /// A locator inside the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locator: Option<String>,
    /// When it was retrieved (µs since the epoch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieved_at: Option<TimestampUs>,
    /// SHA-256 of the source document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The producer.
    pub producer: String,
    /// The producer's version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_version: Option<String>,
}

impl Source {
    /// A source with just `uri` and `producer`.
    pub fn new(uri: impl Into<String>, producer: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            producer: producer.into(),
            ..Default::default()
        }
    }
}

/// A span inside one version's text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct LocalSpan {
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
}

/// A span over a version's text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct Span {
    /// The version.
    pub version_id: VersionId,
    /// Start, in UTF-8 bytes.
    pub byte_start: u32,
    /// Length, in UTF-8 bytes.
    pub byte_len: u32,
}

impl Span {
    /// A span.
    #[must_use]
    pub fn new(version_id: VersionId, byte_start: u32, byte_len: u32) -> Self {
        Self {
            version_id,
            byte_start,
            byte_len,
        }
    }
}

/// The pack in force.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct PackEcho {
    /// Pack ID, e.g. `legal`.
    pub id: String,
    /// Pack version.
    pub version: String,
    /// SHA-256 of the pack.
    pub sha256: String,
}

/// The read-context fields every read request accepts.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct ReadParams {
    /// The commit to read; default the head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<Tx>,
    /// The valid-time day; default the server's current UTC date.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<Day>,
    /// The assertion-time cutoff (`YYYY-MM-DD`). `None` (absent) and `null`
    /// both mean unbounded and hash the same (spec 08 §5.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertion_cutoff: Option<Day>,
    /// A transaction-time timestamp to resolve to a commit instead of `tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx_time: Option<TimestampUs>,
    /// The lifecycle filter; default `["verified"]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<Vec<Lifecycle>>,
    /// The minimum tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_tier: Option<String>,
    /// A subset of the caller's labels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<Vec<String>>,
    /// A built, uncommitted batch to read on top of `tx` (spec 08 §7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<String>,
}

/// Builder methods for the read context, on every read request.
macro_rules! read_builders {
    ($t:ty) => {
        impl $t {
            /// Sets `tx`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn tx(mut self, tx: Tx) -> Self {
                self.read.tx = Some(tx);
                self
            }
            /// Sets `as_of`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn as_of(mut self, day: impl Into<String>) -> Self {
                self.read.as_of = Some(day.into());
                self
            }
            /// Sets `assertion_cutoff` (`None`: unbounded).
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn assertion_cutoff<S: Into<String>>(mut self, day: Option<S>) -> Self {
                self.read.assertion_cutoff = day.map(Into::into);
                self
            }
            /// Sets the lifecycle filter.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn lifecycle(mut self, l: impl IntoIterator<Item = Lifecycle>) -> Self {
                self.read.lifecycle = Some(l.into_iter().collect());
                self
            }
            /// Sets `min_tier`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn min_tier(mut self, tier: impl Into<String>) -> Self {
                self.read.min_tier = Some(tier.into());
                self
            }
            /// Narrows the caller's labels.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn labels<S: Into<String>>(mut self, l: impl IntoIterator<Item = S>) -> Self {
                self.read.labels = Some(l.into_iter().map(Into::into).collect());
                self
            }
            /// Reads on top of a built batch.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn overlay(mut self, batch_id: impl Into<String>) -> Self {
                self.read.overlay = Some(batch_id.into());
                self
            }
        }
    };
}

/// Builder methods for the version metadata projection, on every read
/// request that supports it.
macro_rules! projection_builders {
    (edges $t:ty) => {
        impl $t {
            /// Sets `include_attrs` to every key (`true`) or none.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_attrs(mut self, on: bool) -> Self {
                self.projection.include_attrs = on.into();
                self
            }
            /// Sets `include_attrs` to the listed keys.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_attr_keys<S: Into<String>>(
                mut self,
                keys: impl IntoIterator<Item = S>,
            ) -> Self {
                self.projection.include_attrs = $crate::projection::AttrSelection::keys(keys);
                self
            }
            /// Sets `include_reviews`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_reviews(mut self, on: bool) -> Self {
                self.projection.include_reviews = on;
                self
            }
            /// Sets `include_created_by`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_created_by(mut self, on: bool) -> Self {
                self.projection.include_created_by = on;
                self
            }
            /// Sets `include_created_tx`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_created_tx(mut self, on: bool) -> Self {
                self.projection.include_created_tx = on;
                self
            }
            /// Sets `include_committed_at`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_committed_at(mut self, on: bool) -> Self {
                self.projection.include_committed_at = on;
                self
            }
            /// Sets `include_batch_id`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_batch_id(mut self, on: bool) -> Self {
                self.projection.include_batch_id = on;
                self
            }
        }
    };
    ($t:ty) => {
        projection_builders!(edges $t);
        impl $t {
            /// Sets `include_facets`.
            #[must_use = "builder methods return the modified value; chain or assign it"]
            pub fn include_facets(mut self, on: bool) -> Self {
                self.projection.include_facets = on;
                self
            }
        }
    };
}
