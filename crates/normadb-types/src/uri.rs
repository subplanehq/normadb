//! Node URIs (spec 01 §2.3) and scope paths (spec 01 §3).

use crate::error::{NormaError, Result};
use crate::limits::{MAX_SCOPE_BYTES, MAX_URI_BYTES};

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
    fn prefixes() {
        assert_eq!(
            scope_prefixes("us/ny/nyc"),
            vec!["", "us", "us/ny", "us/ny/nyc"]
        );
        assert_eq!(scope_prefixes("us"), vec!["", "us"]);
        assert_eq!(scope_prefixes(""), vec![""]);
    }
}
