use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::error::{NormaError, Result};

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
