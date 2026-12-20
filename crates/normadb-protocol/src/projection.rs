//! Opt-in version metadata projections shared by the read requests.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::{is_false, Tx, Verdict};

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
            || self.include_created_tx)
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
}

/// One canonical `reviews` row of a version.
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
}
