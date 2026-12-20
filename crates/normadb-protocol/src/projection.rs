//! Opt-in version metadata projections shared by the read requests.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{is_false, TimestampUs, Tx, Verdict};

/// The opt-in version metadata fields a read request asks for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionProjection {
    /// Return each version's `attrs`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub include_attrs: bool,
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
        !(self.include_attrs
            || self.include_facets
            || self.include_reviews
            || self.include_created_by
            || self.include_created_tx
            || self.include_committed_at
            || self.include_batch_id)
    }

    /// Sets `include_attrs`.
    #[must_use]
    pub const fn include_attrs(mut self, on: bool) -> Self {
        self.include_attrs = on;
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

/// The projected version metadata fields, flattened into version responses.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionDetails {
    /// Present with `include_attrs`.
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
