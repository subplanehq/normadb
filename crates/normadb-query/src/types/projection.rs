//! Opt-in version metadata projections shared by the read requests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use normadb_types::{BatchId, ReviewId, TimestampUs, Tx, Verdict};
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};

fn is_false(b: &bool) -> bool {
    !*b
}

/// The most keys an `include_attrs` key list names.
pub const MAX_INCLUDE_ATTR_KEYS: usize = 100;

/// Which attributes a read returns, as `include_attrs` takes it: `false`
/// (the default) for none, `true` for every key, or a list of at most
/// [`MAX_INCLUDE_ATTR_KEYS`] keys for those of them that are set.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum AttrSelection {
    /// No attributes (`false`).
    #[default]
    None,
    /// Every attribute (`true`).
    All,
    /// The listed keys (a list; order and repeats do not matter).
    Keys(BTreeSet<String>),
}

impl AttrSelection {
    /// Whether no attribute is requested.
    #[must_use]
    #[inline]
    pub const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// The selected part of `attrs`: `None` when no attribute is
    /// requested, else the requested keys that `attrs` sets.
    #[must_use]
    pub fn select(&self, attrs: &BTreeMap<String, String>) -> Option<BTreeMap<String, String>> {
        match self {
            Self::None => None,
            Self::All => Some(attrs.clone()),
            Self::Keys(keys) => Some(
                keys.iter()
                    .filter_map(|k| attrs.get_key_value(k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            ),
        }
    }
}

impl From<bool> for AttrSelection {
    #[inline]
    fn from(on: bool) -> Self {
        if on {
            Self::All
        } else {
            Self::None
        }
    }
}

impl Serialize for AttrSelection {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::None => s.serialize_bool(false),
            Self::All => s.serialize_bool(true),
            Self::Keys(keys) => keys.serialize(s),
        }
    }
}

struct AttrSelectionVisitor;

impl<'de> Visitor<'de> for AttrSelectionVisitor {
    type Value = AttrSelection;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "true, false or a list of at most {MAX_INCLUDE_ATTR_KEYS} attribute keys"
        )
    }

    fn visit_bool<E: de::Error>(self, on: bool) -> Result<AttrSelection, E> {
        Ok(on.into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<AttrSelection, A::Error> {
        let mut keys = BTreeSet::new();
        let mut n = 0usize;
        while let Some(key) = seq.next_element::<String>()? {
            n += 1;
            if n > MAX_INCLUDE_ATTR_KEYS {
                return Err(de::Error::invalid_length(n, &self));
            }
            keys.insert(key);
        }
        Ok(AttrSelection::Keys(keys))
    }
}

impl<'de> Deserialize<'de> for AttrSelection {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(AttrSelectionVisitor)
    }
}

/// The opt-in version metadata fields a read request asks for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionProjection {
    /// Return each version's `attrs`: all of them or the listed keys.
    #[serde(default, skip_serializing_if = "AttrSelection::is_none")]
    pub include_attrs: AttrSelection,
    /// Return each version's pack facet values.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_facets: bool,
    /// Return each version's `reviews`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_reviews: bool,
    /// Return each version's `created_by`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_created_by: bool,
    /// Return each version's `created_tx`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_created_tx: bool,
    /// Return the commit time of each version's `created_tx` and of each
    /// returned review's `tx`, as `committed_at`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_committed_at: bool,
    /// Return the batch that created each version, as `batch_id`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_batch_id: bool,
}

impl VersionProjection {
    /// Whether no metadata field is requested.
    #[must_use]
    #[inline]
    pub const fn is_default(&self) -> bool {
        !(!self.include_attrs.is_none()
            || self.include_facets
            || self.include_reviews
            || self.include_created_by
            || self.include_created_tx
            || self.include_committed_at
            || self.include_batch_id)
    }

    /// The name of the first requested field, in declaration order.
    #[must_use]
    pub const fn first_requested(&self) -> Option<&'static str> {
        if !self.include_attrs.is_none() {
            Some("include_attrs")
        } else if self.include_facets {
            Some("include_facets")
        } else if self.include_reviews {
            Some("include_reviews")
        } else if self.include_created_by {
            Some("include_created_by")
        } else if self.include_created_tx {
            Some("include_created_tx")
        } else if self.include_committed_at {
            Some("include_committed_at")
        } else if self.include_batch_id {
            Some("include_batch_id")
        } else {
            None
        }
    }
}

/// The projected version metadata fields, flattened into version responses.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionDetails {
    /// Present with `include_attrs`: every attribute, or those of the
    /// listed keys that are set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attrs: Option<BTreeMap<String, String>>,
    /// Present with `include_facets`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facets: Option<BTreeMap<String, String>>,
    /// Present with `include_reviews`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviews: Option<Vec<VersionReviewOut>>,
    /// Present with `include_created_by`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    /// Present with `include_created_tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_tx: Option<Tx>,
    /// The commit time of `created_tx`, present with `include_committed_at`
    /// (absent for a version of an uncommitted overlay batch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<TimestampUs>,
    /// The batch that created the version, present with `include_batch_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<BatchId>,
}

/// The projected metadata of an edge, flattened into edge scan rows and
/// traverse entries. An edge row always carries `attrs` (scan) and
/// `created_tx`, so only the remaining version projections add fields.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeDetails {
    /// Present with `include_reviews`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviews: Option<Vec<VersionReviewOut>>,
    /// Present with `include_created_by`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    /// The commit time of `created_tx`, present with `include_committed_at`
    /// (absent for an edge of an uncommitted overlay batch).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<TimestampUs>,
    /// The batch that created the edge, present with `include_batch_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<BatchId>,
}

/// One canonical `reviews` row of a version or edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionReviewOut {
    /// The review's ID.
    pub review_id: ReviewId,
    /// The reviewer principal.
    pub principal: String,
    /// The reviewer class.
    pub principal_class: String,
    /// The verdict.
    pub verdict: Verdict,
    /// The tier granted, if any.
    #[serde(default)]
    pub tier: Option<String>,
    /// The review's note, if any.
    #[serde(default)]
    pub note: Option<String>,
    /// The commit that recorded the review.
    pub tx: Tx,
    /// The commit time of `tx`, present with `include_committed_at`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<TimestampUs>,
}
