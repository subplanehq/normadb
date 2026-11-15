//! Spans over the UTF-8 bytes of a version's text (spec 01 §6.1).

use serde::{Deserialize, Serialize};

use crate::error::{NormaError, Result};
use crate::id::VersionId;

/// A byte range within one text, without naming the version.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LocalSpan {
    /// First byte of the range.
    pub byte_start: u32,
    /// Length of the range in bytes.
    pub byte_len: u32,
}

impl LocalSpan {
    /// A span.
    #[must_use]
    #[inline]
    pub const fn new(byte_start: u32, byte_len: u32) -> Self {
        Self {
            byte_start,
            byte_len,
        }
    }

    /// The exclusive end offset; `None` if it overflows `u32`.
    #[must_use]
    #[inline]
    pub const fn checked_end(&self) -> Option<u32> {
        self.byte_start.checked_add(self.byte_len)
    }

    /// The byte range as `usize` offsets.
    ///
    /// # Errors
    ///
    /// `invariant_violation` (K4) when the end overflows `u32`.
    pub fn range(&self) -> Result<std::ops::Range<usize>> {
        let end = self
            .checked_end()
            .ok_or_else(|| NormaError::invariant("K4", "span end overflows u32"))?;
        let start = usize::try_from(self.byte_start)
            .map_err(|_| NormaError::invariant("K4", "span start exceeds usize"))?;
        let end = usize::try_from(end)
            .map_err(|_| NormaError::invariant("K4", "span end exceeds usize"))?;
        Ok(start..end)
    }

    /// Checks K4: the span lies within `text` and both ends fall on UTF-8
    /// character boundaries.
    ///
    /// # Errors
    ///
    /// `invariant_violation` (K4) when the span overflows, ends past the
    /// text, or splits a UTF-8 character.
    pub fn validate_against_text(&self, text: &str) -> Result<()> {
        self.checked_range(text).map(drop)
    }

    /// The K4-checked range of the span within `text`.
    fn checked_range(&self, text: &str) -> Result<std::ops::Range<usize>> {
        let r = self.range()?;
        if r.end > text.len() {
            return Err(NormaError::invariant(
                "K4",
                format!(
                    "span {}+{} ends past the text ({} bytes)",
                    self.byte_start,
                    self.byte_len,
                    text.len()
                ),
            ));
        }
        if !text.is_char_boundary(r.start) || !text.is_char_boundary(r.end) {
            return Err(NormaError::invariant(
                "K4",
                format!(
                    "span {}+{} does not fall on UTF-8 character boundaries",
                    self.byte_start, self.byte_len
                ),
            ));
        }
        Ok(r)
    }

    /// The text the span covers, after checking K4.
    ///
    /// # Errors
    ///
    /// As [`LocalSpan::validate_against_text`].
    pub fn slice<'a>(&self, text: &'a str) -> Result<&'a str> {
        let r = self.checked_range(text)?;
        text.get(r)
            .ok_or_else(|| NormaError::invariant("K4", "span is not a valid slice of the text"))
    }
}

/// A span `(version_id, byte_start, byte_len)`: a permanent, exact citation.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Span {
    /// The version whose text the span covers.
    pub version_id: VersionId,
    /// First byte of the range.
    pub byte_start: u32,
    /// Length of the range in bytes.
    pub byte_len: u32,
}

impl Span {
    /// A span.
    #[must_use]
    #[inline]
    pub const fn new(version_id: VersionId, byte_start: u32, byte_len: u32) -> Self {
        Self {
            version_id,
            byte_start,
            byte_len,
        }
    }

    /// The byte range without the version.
    #[must_use]
    #[inline]
    pub const fn local(&self) -> LocalSpan {
        LocalSpan {
            byte_start: self.byte_start,
            byte_len: self.byte_len,
        }
    }

    /// Checks K4 against the text of `version_id`.
    ///
    /// # Errors
    ///
    /// As [`LocalSpan::validate_against_text`].
    pub fn validate_against_text(&self, text: &str) -> Result<()> {
        self.local().validate_against_text(text)
    }

    /// The text the span covers, after checking K4.
    ///
    /// # Errors
    ///
    /// As [`LocalSpan::validate_against_text`].
    pub fn slice<'a>(&self, text: &'a str) -> Result<&'a str> {
        self.local().slice(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn k4_bounds_and_boundaries() {
        let text = "aé€😀";
        let v = VersionId::new(1).unwrap();
        assert_eq!(Span::new(v, 0, 10).slice(text).unwrap(), text);
        assert_eq!(Span::new(v, 1, 2).slice(text).unwrap(), "é");
        assert_eq!(Span::new(v, 10, 0).slice(text).unwrap(), "");
        assert!(Span::new(v, 2, 1).validate_against_text(text).is_err());
        assert!(Span::new(v, 0, 2).validate_against_text(text).is_err());
        assert!(Span::new(v, 0, 11).validate_against_text(text).is_err());
        assert!(Span::new(v, 11, 0).validate_against_text(text).is_err());
        let e = Span::new(v, u32::MAX, 1)
            .validate_against_text(text)
            .unwrap_err();
        assert_eq!(e.details()[0].rule.as_deref(), Some("K4"));
        assert_eq!(LocalSpan::new(3, 3).slice(text).unwrap(), "€");
    }

    #[test]
    fn serde_shape() {
        let s = Span::new(VersionId::new(7).unwrap(), 1, 2);
        let j = serde_json::to_string(&s).unwrap();
        assert_eq!(j, r#"{"version_id":7,"byte_start":1,"byte_len":2}"#);
        assert_eq!(serde_json::from_str::<Span>(&j).unwrap(), s);
    }
}
