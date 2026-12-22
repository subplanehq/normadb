//! `[[lexical_field]]` and `[bm25]` (spec 05 §10.3).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// What a lexical field indexes.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LexicalSource {
    /// Passage text.
    Passage,
    /// Version title.
    Title,
}

fn default_boost() -> u32 {
    100
}

/// `[[lexical_field]]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LexicalFieldDef {
    /// Field name.
    pub name: String,
    /// Indexed source.
    pub source: LexicalSource,
    /// Default analyzer.
    pub analyzer: String,
    /// Analyzer per version variant / query `lang`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub analyzer_by_variant: BTreeMap<String, String>,
    /// Field boost, at most 1000; default 100. Applied when a query is
    /// scored: changing it rebuilds no sidecar.
    #[serde(default = "default_boost")]
    pub boost: u32,
    /// Store token positions so phrase queries can match the field;
    /// default false. Turning it on or off rebuilds the field's sidecars.
    #[serde(default, skip_serializing_if = "is_false")]
    pub positions: bool,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes the field by reference"
)]
fn is_false(b: &bool) -> bool {
    !*b
}

impl LexicalFieldDef {
    /// Every analyzer this field uses: the default first, then the variant
    /// analyzers in variant order.
    pub fn analyzers(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.analyzer.as_str())
            .chain(self.analyzer_by_variant.values().map(String::as_str))
    }

    /// The analyzer for a variant (or query language).
    #[must_use]
    #[inline]
    pub fn analyzer_for(&self, variant: &str) -> &str {
        self.analyzer_by_variant
            .get(variant)
            .map_or(self.analyzer.as_str(), String::as_str)
    }
}

/// `[bm25]`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bm25Config {
    /// `k1 × 1000`; at most 10,000; default 1200.
    #[serde(default = "default_k1_milli")]
    pub k1_milli: u32,
    /// `b × 1000`; at most 1,000; default 750.
    #[serde(default = "default_b_milli")]
    pub b_milli: u32,
}

fn default_k1_milli() -> u32 {
    1200
}

fn default_b_milli() -> u32 {
    750
}

impl Default for Bm25Config {
    fn default() -> Self {
        Self {
            k1_milli: default_k1_milli(),
            b_milli: default_b_milli(),
        }
    }
}
