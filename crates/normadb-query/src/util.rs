//! Small helpers.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use normadb_types::jcs::to_jcs_bytes;
use normadb_types::{ErrorCode, NormaError, Result};
use serde::Serialize;
use tokio::runtime::Handle;

/// Cuts `s` to at most `max` bytes, ending on a character boundary.
/// Returns whether anything was cut.
pub(crate) fn cut_to_char_boundary(s: &mut String, max: usize) -> bool {
    if s.len() <= max {
        return false;
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    true
}

/// Runs blocking or CPU-heavy `f` on Tokio's blocking pool, off the async
/// workers (inline when there is no runtime).
///
/// # Errors
///
/// The error of `f`, or `unavailable` when the task is cancelled (runtime
/// shutdown); a panic in `f` resumes on the caller.
pub(crate) async fn off_worker<T: Send + 'static>(
    what: &'static str,
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    if Handle::try_current().is_err() {
        return f();
    }
    match tokio::task::spawn_blocking(f).await {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(NormaError::new(
            ErrorCode::Unavailable,
            format!("{what} was cancelled: {e}"),
        )),
    }
}

/// The byte budget of one page of rows, counted in canonical row JSON.
pub(crate) struct PageBudget {
    max: u64,
    used: u64,
}

impl PageBudget {
    pub(crate) fn new(max_bytes: u32) -> Self {
        Self {
            max: u64::from(max_bytes),
            used: 0,
        }
    }

    /// Whether `row` fits after the rows admitted before it, and counts it
    /// if so. The first row always fits.
    pub(crate) fn admit(&mut self, row: &impl Serialize) -> Result<bool> {
        let size = to_jcs_bytes(row)?.len() as u64;
        let used = self.used.saturating_add(size);
        if self.used > 0 && used > self.max {
            return Ok(false);
        }
        self.used = used;
        Ok(true)
    }

    /// The bytes of the admitted rows.
    pub(crate) fn used(&self) -> u32 {
        u32::try_from(self.used).unwrap_or(u32::MAX)
    }
}

/// base64url without padding.
pub(crate) fn b64url(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Decodes base64url without padding.
pub(crate) fn b64url_decode(s: &str, what: &str) -> Result<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(s.as_bytes())
        .map_err(|e| NormaError::invalid_request(format!("{what} is not base64url: {e}")))
}

/// Converts a length to `u32`, saturating.
#[inline]
pub(crate) fn len32(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_on_char_boundaries() {
        let mut s = "aé€".to_owned();
        assert!(cut_to_char_boundary(&mut s, 4));
        assert_eq!(s, "aé");
        let mut s = "aé€".to_owned();
        assert!(cut_to_char_boundary(&mut s, 2));
        assert_eq!(s, "a");
        let mut s = "abc".to_owned();
        assert!(!cut_to_char_boundary(&mut s, 3));
        assert_eq!(
            b64url_decode(&b64url(b"\xff\x00ab"), "x").unwrap(),
            b"\xff\x00ab"
        );
    }
}
