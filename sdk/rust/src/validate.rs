//! Local checks shared by the write builders and the reads: days, spans,
//! correction notes (K13) and edge end bounds (K14).

use normadb_protocol::{ErrorDetail, PatchField, ReadParams, StatePatchSet};

use crate::error::{problem, NormaError, Result};
use crate::spans::validate_span_bytes;

/// Whether `s` is a `YYYY-MM-DD` day.
#[must_use]
pub(crate) fn is_day(s: &str) -> bool {
    let Ok([y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1]) = <[u8; 10]>::try_from(s.as_bytes())
    else {
        return false;
    };
    if ![y0, y1, y2, y3, m0, m1, d0, d1]
        .iter()
        .all(u8::is_ascii_digit)
    {
        return false;
    }
    let two_ascii_digits = |hi: u8, lo: u8| (hi - b'0') * 10 + (lo - b'0');
    (1..=12).contains(&two_ascii_digits(m0, m1)) && (1..=31).contains(&two_ascii_digits(d0, d1))
}

/// Checks a read's `assertion_cutoff` locally (spec 08 §5).
pub(crate) fn check_read(read: &ReadParams) -> Result<()> {
    match read.assertion_cutoff.as_deref() {
        Some(d) if !is_day(d) => Err(NormaError::invalid(format!(
            "assertion_cutoff {d:?} must be a YYYY-MM-DD day"
        ))),
        _ => Ok(()),
    }
}

/// The problems found by one check, each naming its rule.
#[derive(Default)]
pub(crate) struct Problems(Vec<ErrorDetail>);

impl Problems {
    pub(crate) fn push(&mut self, rule: &str, message: String) {
        self.0.push(problem(rule, message));
    }

    pub(crate) fn require(&mut self, ok: bool, at: &str, what: &str) {
        if !ok {
            self.push("required", format!("{at}: {what} is required"));
        }
    }

    pub(crate) fn day(&mut self, at: &str, key: &str, v: Option<&str>) {
        if let Some(d) = v {
            if !is_day(d) {
                self.push("day", format!("{at}.{key} {d:?} must be a YYYY-MM-DD day"));
            }
        }
    }

    /// K4: the span lies inside `text` on UTF-8 character boundaries.
    pub(crate) fn span(&mut self, at: &str, text: &[u8], byte_start: u32, byte_len: u32) {
        if let Err(e) = validate_span_bytes(text, byte_start, byte_len) {
            self.push("K4", format!("{at}: {e}"));
        }
    }

    /// K13 and K14 on a state patch of a version or (`is_edge`) an edge.
    pub(crate) fn patch(
        &mut self,
        at: &str,
        set: &StatePatchSet,
        correction: Option<&str>,
        is_edge: bool,
    ) {
        self.day(
            at,
            "set.valid_from",
            set.valid_from.as_set().map(String::as_str),
        );
        self.day(
            at,
            "set.valid_to",
            set.valid_to.as_set().map(String::as_str),
        );
        self.day(
            at,
            "set.asserted_at",
            set.asserted_at.as_set().map(String::as_str),
        );
        let end = set.end_asserted_at.as_set().map(String::as_str);
        self.day(at, "set.end_asserted_at", end);
        if !set.end_asserted_at.is_unset() && !is_edge {
            self.push(
                "K14",
                format!("{at}.set: end_asserted_at is for edges only"),
            );
        }
        if end.is_some() && matches!(set.valid_to, PatchField::Null) {
            self.push(
                "K14",
                format!("{at}.set: end_asserted_at needs a finite valid_to"),
            );
        }
        if let (Some(end), Some(a)) = (end, set.asserted_at.as_set()) {
            if is_day(end) && is_day(a) && end < a.as_str() {
                self.push(
                    "K14",
                    format!("{at}.set: end_asserted_at is before asserted_at"),
                );
            }
        }
        if correction.is_some_and(|c| c.trim().is_empty()) {
            self.push("K13", format!("{at}: correction must be a non-empty note"));
        }
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    pub(crate) fn finish(self, what: &str) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(NormaError::local(what, self.0))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days() {
        assert!(is_day("2024-02-29"));
        for bad in [
            "2024-13-01",
            "2024-00-10",
            "2024-01-32",
            "24-01-01",
            "2024/01/01",
            "",
        ] {
            assert!(!is_day(bad), "{bad}");
        }
    }
}
