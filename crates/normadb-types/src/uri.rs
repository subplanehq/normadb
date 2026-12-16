//! Node URIs (spec 01 §2.3) and scope paths (spec 01 §3).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::{NormaError, Result};

/// Maximum length of a URI, in bytes.
pub const MAX_URI_BYTES: usize = crate::limits::MAX_URI_BYTES;
/// Maximum length of a scope path, in bytes.
pub const MAX_SCOPE_BYTES: usize = crate::limits::MAX_SCOPE_BYTES;

#[inline]
const fn is_forbidden_byte(b: u8) -> bool {
    b <= 0x20 || b == 0x7F
}

/// Checks a URI: non-empty, at most 1024 bytes, and free of ASCII control
/// characters (`0x00..=0x1F`, `0x7F`) and the ASCII space. URIs are compared
/// byte for byte and never normalised.
///
/// # Errors
///
/// `invalid_request` when the URI is empty, too long, or holds a forbidden
/// byte.
pub fn validate_uri(uri: &str) -> Result<()> {
    if uri.is_empty() {
        return Err(NormaError::invalid_request("URI must not be empty"));
    }
    if uri.len() > MAX_URI_BYTES {
        return Err(NormaError::invalid_request(format!(
            "URI is {} bytes; the limit is {MAX_URI_BYTES}",
            uri.len()
        )));
    }
    if let Some(pos) = uri.bytes().position(is_forbidden_byte) {
        return Err(NormaError::invalid_request(format!(
            "URI contains a control character or space at byte {pos}"
        )));
    }
    Ok(())
}

/// A validated node URI. Ordered and compared byte for byte.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Uri(String);

impl Uri {
    /// Validates and wraps a URI.
    ///
    /// # Errors
    ///
    /// As [`validate_uri`].
    pub fn new(uri: impl Into<String>) -> Result<Self> {
        let uri = uri.into();
        validate_uri(&uri)?;
        Ok(Self(uri))
    }

    /// The URI text.
    #[must_use]
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The URI bytes.
    #[must_use]
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// Unwraps the string.
    #[must_use]
    #[inline]
    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for Uri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Uri {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for Uri {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Self::new(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// Checks a scope path: empty (global), or `/`-separated non-empty segments
/// with no leading or trailing `/`, at most 1024 bytes, and no ASCII control
/// characters or spaces.
///
/// # Errors
///
/// `invalid_request` when the scope is too long, holds a forbidden byte, or
/// has an empty segment.
pub fn validate_scope(scope: &str) -> Result<()> {
    if scope.is_empty() {
        return Ok(());
    }
    if scope.len() > MAX_SCOPE_BYTES {
        return Err(NormaError::invalid_request(format!(
            "scope is {} bytes; the limit is {MAX_SCOPE_BYTES}",
            scope.len()
        )));
    }
    if scope.bytes().any(is_forbidden_byte) {
        return Err(NormaError::invalid_request(
            "scope contains a control character or space",
        ));
    }
    if scope.starts_with('/') || scope.ends_with('/') || scope.contains("//") {
        return Err(NormaError::invalid_request(format!(
            "scope {scope:?} has an empty segment or a leading/trailing '/'"
        )));
    }
    Ok(())
}

/// Every prefix of a scope path, shortest first, starting with the global
/// scope `""` and ending with the scope itself.
///
/// `scope_prefixes("us/ny/nyc") == ["", "us", "us/ny", "us/ny/nyc"]`.
#[must_use]
pub fn scope_prefixes(scope: &str) -> Vec<&str> {
    if scope.is_empty() {
        return vec![""];
    }
    let separators = scope.bytes().filter(|&b| b == b'/').count();
    let mut out = Vec::with_capacity(separators + 2);
    out.push("");
    out.extend(scope.match_indices('/').map(|(i, _)| &scope[..i]));
    out.push(scope);
    out
}

/// True when `scope` equals `parent` or lies under it: the matching rule of a
/// query restricted to `parent` (spec 01 §3). Every scope is within the global
/// scope `""`. Comparison is by whole segments: `us/nyc` is not within `us/ny`.
#[must_use]
pub fn scope_is_within(scope: &str, parent: &str) -> bool {
    parent.is_empty()
        || scope
            .strip_prefix(parent)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// A validated scope path; empty means global.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Scope(String);

impl Scope {
    /// The global scope `""`.
    pub const GLOBAL: Self = Self(String::new());

    /// Validates and wraps a scope path.
    ///
    /// # Errors
    ///
    /// As [`validate_scope`].
    pub fn new(scope: impl Into<String>) -> Result<Self> {
        let scope = scope.into();
        validate_scope(&scope)?;
        Ok(Self(scope))
    }

    /// The scope text.
    #[must_use]
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// True for the global scope.
    #[must_use]
    #[inline]
    pub fn is_global(&self) -> bool {
        self.0.is_empty()
    }

    /// See [`scope_prefixes`].
    #[must_use]
    pub fn prefixes(&self) -> Vec<&str> {
        scope_prefixes(&self.0)
    }

    /// True when this scope equals `parent` or lies under it; see
    /// [`scope_is_within`].
    #[must_use]
    #[inline]
    pub fn is_under(&self, parent: &Self) -> bool {
        scope_is_within(&self.0, &parent.0)
    }

    /// True when this scope lies strictly under `parent` (`a/b` under `a`).
    #[must_use]
    #[inline]
    pub fn is_strictly_under(&self, parent: &Self) -> bool {
        self.0 != parent.0 && self.is_under(parent)
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Scope {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Self::new(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uri_rules() {
        assert!(validate_uri("/us/ny/lab/s201").is_ok());
        assert!(validate_uri("urn:é:ü").is_ok());
        assert!(validate_uri(&"a".repeat(1024)).is_ok());
        assert!(validate_uri(&"a".repeat(1025)).is_err());
        assert!(validate_uri("").is_err());
        for bad in ["a b", "a\tb", "a\u{0}b", "a\u{1f}", "\u{7f}"] {
            assert!(validate_uri(bad).is_err(), "{bad:?}");
        }
        assert!(validate_uri("a\u{a0}b\u{85}").is_ok());
        assert!(serde_json::from_str::<Uri>("\"a b\"").is_err());
        assert_eq!(
            serde_json::from_str::<Uri>("\"/x\"").unwrap().as_str(),
            "/x"
        );
    }

    #[test]
    fn scope_rules() {
        for ok in ["", "us", "us/ny", "us/ny/nyc"] {
            assert!(validate_scope(ok).is_ok(), "{ok}");
        }
        for bad in ["/us", "us/", "us//ny", "/", "u s"] {
            assert!(validate_scope(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn prefixes_and_containment() {
        assert_eq!(
            scope_prefixes("us/ny/nyc"),
            vec!["", "us", "us/ny", "us/ny/nyc"]
        );
        assert_eq!(scope_prefixes("us"), vec!["", "us"]);
        assert_eq!(scope_prefixes(""), vec![""]);
        let s = |x: &str| Scope::new(x).unwrap();
        assert!(s("us/ny").is_under(&s("us")));
        assert!(s("us/ny").is_under(&s("us/ny")));
        assert!(s("us/ny").is_under(&Scope::GLOBAL));
        assert!(!s("us/nyc").is_under(&s("us/ny")));
        assert!(!s("us").is_under(&s("us/ny")));
        assert!(s("us/ny").is_strictly_under(&s("us")));
        assert!(!s("us").is_strictly_under(&s("us")));
        for p in s("a/b/c").prefixes() {
            assert!(scope_is_within("a/b/c", p));
        }
        assert!(scope_is_within("us", ""));
        assert!(scope_is_within("", ""));
        assert!(!scope_is_within("", "us"));
        assert!(!scope_is_within("usa", "us"));
        assert!(scope_is_within("us/a", "us"));
    }
}
