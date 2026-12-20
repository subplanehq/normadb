//! UTF-8 byte spans (K4) and client-side chunking into passages. Spans
//! are byte ranges over a version's UTF-8 text and must start and end on
//! character boundaries.

use normadb_protocol::InlinePassage;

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

/// The paragraphs of `text` as inline passages with exact UTF-8 spans.
/// Paragraphs are separated by one or more blank lines (lines of only
/// whitespace); the leading and trailing whitespace of each paragraph is
/// left out of its span.
///
/// ```
/// use normadb_client::chunk_paragraphs;
/// let p = chunk_paragraphs("  First line\nsecond line \n\n\n Next.\n");
/// let spans: Vec<_> = p.iter().map(|x| (x.byte_start, x.byte_len)).collect();
/// assert_eq!(spans, [(Some(2), Some(22)), (Some(29), Some(5))]);
/// ```
#[must_use]
pub fn chunk_paragraphs(text: &str) -> Vec<InlinePassage> {
    paragraphs(text)
        .filter_map(|(start, end)| passage(start, end))
        .collect()
}

/// As [`chunk_paragraphs`], with a vector for `space` computed by `embed`
/// from each paragraph's text.
pub fn chunk_paragraphs_with(
    text: &str,
    space: &str,
    mut embed: impl FnMut(&str) -> Vec<f32>,
) -> Vec<InlinePassage> {
    paragraphs(text)
        .filter_map(|(start, end)| {
            let p = passage(start, end)?;
            Some(p.vector(space, embed(text.get(start..end)?)))
        })
        .collect()
}

/// `text` cut into consecutive inline passages of at most `max_bytes`
/// UTF-8 bytes each, cut on character boundaries; together they cover the
/// whole text. A character longer than `max_bytes` gets a passage of its
/// own.
///
/// ```
/// use normadb_client::chunk_text;
/// let p = chunk_text("héllo", 3);
/// let spans: Vec<_> = p.iter().map(|x| (x.byte_start, x.byte_len)).collect();
/// assert_eq!(spans, [(Some(0), Some(3)), (Some(3), Some(3))]);
/// ```
#[must_use]
pub fn chunk_text(text: &str, max_bytes: usize) -> Vec<InlinePassage> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(text.len() / max_bytes.max(1) + 1);
    let mut start = 0usize;
    while start < bytes.len() {
        let mut end = start.saturating_add(max_bytes).min(bytes.len());
        while end > start && !is_char_boundary(bytes, end) {
            end -= 1;
        }
        if end == start {
            end = start + 1;
            while !is_char_boundary(bytes, end) {
                end += 1;
            }
        }
        if let Some(p) = passage(start, end) {
            out.push(p);
        }
        start = end;
    }
    out
}

/// The byte ranges `(start, end)` of the paragraphs of `text`, trimmed.
fn paragraphs(text: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
    let mut lines = Vec::new();
    let mut offset = 0usize;
    for line in text.split('\n') {
        lines.push((offset, line));
        offset += line.len() + 1;
    }
    let mut out = Vec::new();
    let mut current: Option<(usize, usize)> = None;
    for (at, line) in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            out.extend(current.take());
            continue;
        }
        let lead = line.len() - line.trim_start().len();
        let start = at + lead;
        let end = start + trimmed.len();
        current = Some(match current {
            Some((s, _)) => (s, end),
            None => (start, end),
        });
    }
    out.extend(current);
    out.into_iter()
}

fn passage(start: usize, end: usize) -> Option<InlinePassage> {
    let byte_start = u32::try_from(start).ok()?;
    let byte_len = u32::try_from(end - start).ok()?;
    Some(InlinePassage::span(byte_start, byte_len))
}
