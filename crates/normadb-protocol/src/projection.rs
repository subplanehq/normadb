//! Opt-in version metadata projections shared by the read requests.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};

use crate::common::{is_false, TimestampUs, Tx, Verdict};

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

    /// The selection of the listed keys.
    #[must_use]
    pub fn keys<S: Into<String>>(keys: impl IntoIterator<Item = S>) -> Self {
        Self::Keys(keys.into_iter().map(Into::into).collect())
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

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for AttrSelection {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AttrSelection".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "oneOf": [
                {"type": "boolean"},
                {"type": "array", "items": {"type": "string"}, "maxItems": MAX_INCLUDE_ATTR_KEYS}
            ]
        })
    }
}

/// The opt-in version metadata fields a read request asks for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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

    /// Sets `include_attrs` to every key (`true`) or none.
    #[must_use]
    pub fn include_attrs(mut self, on: bool) -> Self {
        self.include_attrs = on.into();
        self
    }

    /// Sets `include_attrs` to the listed keys.
    #[must_use]
    pub fn include_attr_keys<S: Into<String>>(mut self, keys: impl IntoIterator<Item = S>) -> Self {
        self.include_attrs = AttrSelection::keys(keys);
        self
    }

    /// Sets `include_facets`.
    #[must_use]
    pub const fn include_facets(mut self, on: bool) -> Self {
        self.include_facets = on;
        self
    }

    /// Sets `include_reviews`.
    #[must_use]
    pub const fn include_reviews(mut self, on: bool) -> Self {
        self.include_reviews = on;
        self
    }

    /// Sets `include_created_by`.
    #[must_use]
    pub const fn include_created_by(mut self, on: bool) -> Self {
        self.include_created_by = on;
        self
    }

    /// Sets `include_created_tx`.
    #[must_use]
    pub const fn include_created_tx(mut self, on: bool) -> Self {
        self.include_created_tx = on;
        self
    }

    /// Sets `include_committed_at`.
    #[must_use]
    pub const fn include_committed_at(mut self, on: bool) -> Self {
        self.include_committed_at = on;
        self
    }

    /// Sets `include_batch_id`.
    #[must_use]
    pub const fn include_batch_id(mut self, on: bool) -> Self {
        self.include_batch_id = on;
        self
    }
}

/// The opt-in edge metadata fields a traverse asks for: a
/// [`VersionProjection`] without `include_facets`, since edges have no
/// facets.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EdgeProjection {
    /// Return each edge's `attrs`: all of them or the listed keys.
    #[serde(default, skip_serializing_if = "AttrSelection::is_none")]
    pub include_attrs: AttrSelection,
    /// Return each edge's `reviews`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_reviews: bool,
    /// Return each edge's `created_by`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_created_by: bool,
    /// Accepted for symmetry with versions; every entry carries
    /// `created_tx`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_created_tx: bool,
    /// Return the commit time of each edge's `created_tx` and of each
    /// returned review's `tx`, as `committed_at`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_committed_at: bool,
    /// Return the batch that created each edge, as `batch_id`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_batch_id: bool,
}

/// The projected version metadata fields, flattened into version responses.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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
    /// The commit time of `created_tx` in microseconds since the Unix epoch,
    /// present with `include_committed_at` (absent for an uncommitted
    /// overlay version).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<TimestampUs>,
    /// The batch that created the version, present with `include_batch_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
}

/// The projected metadata of an edge, flattened into edge scan rows and
/// traverse entries.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct EdgeDetails {
    /// Present with `include_reviews`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviews: Option<Vec<VersionReviewOut>>,
    /// Present with `include_created_by`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    /// The commit time of `created_tx` in microseconds since the Unix epoch,
    /// present with `include_committed_at` (absent for an uncommitted
    /// overlay edge).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<TimestampUs>,
    /// The batch that created the edge, present with `include_batch_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
}

/// One canonical `reviews` row of a version or edge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct VersionReviewOut {
    /// The review's ID.
    pub review_id: u64,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn include_attrs_takes_a_flag_or_a_key_list() {
        let parse = |v: serde_json::Value| serde_json::from_value::<VersionProjection>(v);
        assert_eq!(
            parse(serde_json::json!({})).unwrap().include_attrs,
            AttrSelection::None
        );
        assert_eq!(
            parse(serde_json::json!({"include_attrs": false}))
                .unwrap()
                .include_attrs,
            AttrSelection::None
        );
        assert_eq!(
            parse(serde_json::json!({"include_attrs": true}))
                .unwrap()
                .include_attrs,
            AttrSelection::All
        );
        let keys = parse(serde_json::json!({"include_attrs": ["b", "a", "b"]})).unwrap();
        assert_eq!(keys.include_attrs, AttrSelection::keys(["a", "b"]));
        assert_eq!(
            serde_json::to_value(&keys).unwrap(),
            serde_json::json!({"include_attrs": ["a", "b"]})
        );
        let none = parse(serde_json::json!({"include_attrs": []})).unwrap();
        assert!(!none.is_default());
        assert_eq!(
            serde_json::to_value(&none).unwrap(),
            serde_json::json!({"include_attrs": []})
        );
        assert_eq!(
            serde_json::to_value(VersionProjection::default().include_attrs(true)).unwrap(),
            serde_json::json!({"include_attrs": true})
        );
        assert!(
            serde_json::to_value(VersionProjection::default().include_attrs(false))
                .unwrap()
                .as_object()
                .unwrap()
                .is_empty()
        );
        let max: Vec<String> = (0..MAX_INCLUDE_ATTR_KEYS)
            .map(|i| format!("k{i}"))
            .collect();
        assert!(parse(serde_json::json!({ "include_attrs": max })).is_ok());
        let over: Vec<String> = (0..=MAX_INCLUDE_ATTR_KEYS)
            .map(|i| format!("k{i}"))
            .collect();
        assert!(parse(serde_json::json!({ "include_attrs": over })).is_err());
        assert!(parse(serde_json::json!({"include_attrs": "a"})).is_err());
        assert!(parse(serde_json::json!({"include_attrs": [1]})).is_err());
        assert!(parse(serde_json::json!({"include_attrs": null})).is_err());
    }
}
