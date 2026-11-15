//! UTF-8 byte spans (K4). Spans are byte ranges over a version's UTF-8
//! text and must start and end on character boundaries.

/// Checks the span `byte_start .. byte_start + byte_len` against `text`.
///
/// Returns a description of the problem, or `Ok(())` when the span lies
/// inside the text and starts and ends on UTF-8 character boundaries.
///
/// ```
/// use normadb_client::validate_span;
/// let t = "قانون العمل"; // two-byte Arabic letters
/// assert!(validate_span(t, 0, 10).is_ok());
/// assert!(validate_span(t, 1, 2).is_err());
/// ```
///
/// # Errors
///
/// A message naming the out-of-range end or the misaligned offset.
pub fn validate_span(text: &str, byte_start: u32, byte_len: u32) -> Result<(), String> {
    validate_span_bytes(text.as_bytes(), byte_start, byte_len)
}

/// [`validate_span`] over raw UTF-8 bytes.
///
/// # Errors
///
/// As [`validate_span`].
pub fn validate_span_bytes(bytes: &[u8], byte_start: u32, byte_len: u32) -> Result<(), String> {
    let end_computed_in_u64 = u64::from(byte_start) + u64::from(byte_len);
    let (Ok(start), Ok(end)) = (
        usize::try_from(byte_start),
        usize::try_from(end_computed_in_u64),
    ) else {
        return Err(past_end(bytes, byte_start, byte_len));
    };
    if end > bytes.len() {
        return Err(past_end(bytes, byte_start, byte_len));
    }
    if !is_char_boundary(bytes, start) {
        return Err(format!(
            "byte_start {byte_start} is not on a UTF-8 character boundary"
        ));
    }
    if !is_char_boundary(bytes, end) {
        return Err(format!(
            "span end {end} is not on a UTF-8 character boundary"
        ));
    }
    Ok(())
}

#[cold]
fn past_end(bytes: &[u8], byte_start: u32, byte_len: u32) -> String {
    format!(
        "span {byte_start}+{byte_len} ends past the text ({} bytes)",
        bytes.len()
    )
}

/// Whether `offset` is a character boundary of the UTF-8 `bytes`.
///
/// ```
/// use normadb_client::is_char_boundary;
/// let t = "é".as_bytes(); // two bytes
/// assert!(is_char_boundary(t, 0));
/// assert!(!is_char_boundary(t, 1));
/// assert!(is_char_boundary(t, 2));
/// ```
#[must_use]
#[inline]
pub fn is_char_boundary(bytes: &[u8], offset: usize) -> bool {
    match bytes.get(offset) {
        None => offset == bytes.len(),
        Some(b) => (b & 0xc0) != 0x80,
    }
}

/// The byte span `(byte_start, byte_len)` of the substring of `text` that
/// starts at char index `start_char` and has `len_chars` chars.
///
/// Returns `None` when the range runs past the text or the span does not
/// fit in `u32`.
#[must_use]
pub fn char_span(text: &str, start_char: usize, len_chars: usize) -> Option<(u32, u32)> {
    let mut idx = text.char_indices().map(|(i, _)| i).chain([text.len()]);
    let start = idx.nth(start_char)?;
    let end = if len_chars == 0 {
        start
    } else {
        idx.nth(len_chars - 1)?
    };
    Some((u32::try_from(start).ok()?, u32::try_from(end - start).ok()?))
}

/// The byte span of the first occurrence of `needle` in `text`.
#[must_use]
pub fn find_span(text: &str, needle: &str) -> Option<(u32, u32)> {
    let at = text.find(needle)?;
    Some((u32::try_from(at).ok()?, u32::try_from(needle.len()).ok()?))
}

/// The UTF-8 byte length of `text`, as a span length.
///
/// # Panics
///
/// When the text is 4 GiB or longer (no span can cover it).
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "documented `# Panics` API: no span can cover 4 GiB"
)]
pub fn byte_len(text: &str) -> u32 {
    u32::try_from(text.len()).expect("text longer than u32::MAX bytes")
}
