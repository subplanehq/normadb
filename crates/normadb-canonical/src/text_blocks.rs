//! Splitting a version's text into `text_blocks` rows and back (spec 02 §5.5).
//!
//! * A version's text is the concatenation of its blocks in `block_no` order.
//! * A block is at most [`MAX_TEXT_BLOCK_BYTES`] bytes and ends on a character
//!   boundary. Every block except the last holds as many whole characters as
//!   fit, so the split is a pure function of the text.
//! * A version with empty text has no blocks.

use std::borrow::Borrow;

use normadb_types::VersionId;

use crate::error::{CanonicalError, Result};
use crate::rows::TextBlockRow;

/// The largest text block, in UTF-8 bytes.
pub const MAX_TEXT_BLOCK_BYTES: usize = normadb_types::limits::MAX_TEXT_BLOCK_BYTES;

/// Splits `text` into blocks.
///
/// # Panics
///
/// If `text` is longer than `u32::MAX` bytes, which spec 02 §5.4
/// (`text_len: uint32`) forbids; use [`try_chunk_text`] to get an error
/// instead.
#[must_use]
#[expect(
    clippy::panic,
    reason = "documented `# Panics` API; `try_chunk_text` is the fallible form"
)]
pub fn chunk_text(version_id: VersionId, text: &str) -> Vec<TextBlockRow> {
    match try_chunk_text(version_id, text) {
        Ok(blocks) => blocks,
        Err(e) => panic!("chunk_text: {e}"),
    }
}

/// Splits `text` into blocks, failing if it exceeds `u32::MAX` bytes.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if `text` is longer than `u32::MAX` bytes.
pub fn try_chunk_text(version_id: VersionId, text: &str) -> Result<Vec<TextBlockRow>> {
    if u32::try_from(text.len()).is_err() {
        return Err(CanonicalError::invalid(format!(
            "text of {} bytes exceeds u32::MAX",
            text.len()
        )));
    }
    let mut blocks = Vec::with_capacity(text.len().div_ceil(MAX_TEXT_BLOCK_BYTES));
    let mut start = 0usize;
    while start < text.len() {
        let mut end = start.saturating_add(MAX_TEXT_BLOCK_BYTES).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        blocks.push(TextBlockRow {
            version_id,
            block_no: to_u32(blocks.len())?,
            byte_offset: to_u32(start)?,
            text: text[start..end].to_owned(),
        });
        start = end;
    }
    Ok(blocks)
}

#[inline]
fn to_u32(v: usize) -> Result<u32> {
    u32::try_from(v).map_err(|_| CanonicalError::invalid("offset exceeds u32"))
}

/// Byte length of the first character of `s`, or 0 if `s` is empty.
fn first_char_len(s: &str) -> usize {
    s.chars().next().map_or(0, char::len_utf8)
}

/// Reassembles the full text of one version from all of its blocks.
///
/// The blocks must be in `block_no` order starting at 0, belong to the same
/// version, have contiguous `byte_offset`s and obey the size and fill rules
/// of §5.5; anything else is [`CanonicalError::Corrupt`].
///
/// # Errors
///
/// [`CanonicalError::Corrupt`] if the blocks break any of the rules above.
pub fn reassemble_text(blocks: &[TextBlockRow]) -> Result<String> {
    let Some(first) = blocks.first() else {
        return Ok(String::new());
    };
    let total: usize = blocks.iter().map(|b| b.text.len()).sum();
    let mut out = String::with_capacity(total);
    for (i, b) in blocks.iter().enumerate() {
        if b.version_id != first.version_id {
            return Err(CanonicalError::corrupt(format!(
                "text blocks mix versions {} and {}",
                first.version_id, b.version_id
            )));
        }
        if usize::try_from(b.block_no).ok() != Some(i) {
            return Err(CanonicalError::corrupt(format!(
                "version {}: expected block_no {i}, found {}",
                b.version_id, b.block_no
            )));
        }
        if usize::try_from(b.byte_offset).ok() != Some(out.len()) {
            return Err(CanonicalError::corrupt(format!(
                "version {} block {}: byte_offset {} but {} bytes precede it",
                b.version_id,
                b.block_no,
                b.byte_offset,
                out.len()
            )));
        }
        if b.text.is_empty() || b.text.len() > MAX_TEXT_BLOCK_BYTES {
            return Err(CanonicalError::corrupt(format!(
                "version {} block {}: {} bytes",
                b.version_id,
                b.block_no,
                b.text.len()
            )));
        }
        if let Some(next) = blocks.get(i + 1) {
            if b.text.len() + first_char_len(&next.text) <= MAX_TEXT_BLOCK_BYTES {
                return Err(CanonicalError::corrupt(format!(
                    "version {} block {} is not full",
                    b.version_id, b.block_no
                )));
            }
        }
        out.push_str(&b.text);
    }
    Ok(out)
}

/// The block indices `start..end` (exclusive) that cover the byte span
/// `[byte_start, byte_start + byte_len)`.
///
/// `block_offsets` are the `byte_offset`s of a version's blocks in order and
/// `text_len` its text length. The span is clamped to the text; an empty span
/// yields an empty range positioned at the block holding `byte_start`.
#[must_use]
pub fn blocks_for_span(
    block_offsets: &[u32],
    text_len: u32,
    byte_start: u32,
    byte_len: u32,
) -> (usize, usize) {
    let n = block_offsets.len();
    if n == 0 || byte_start >= text_len {
        return (n, n);
    }
    let end_byte = byte_start.saturating_add(byte_len).min(text_len);
    let start = block_offsets
        .partition_point(|&o| o <= byte_start)
        .saturating_sub(1);
    if end_byte <= byte_start {
        return (start, start);
    }
    let end = block_offsets.partition_point(|&o| o < end_byte);
    (start, end.max(start))
}

/// Extracts the span `[byte_start, byte_start + byte_len)` of a version's text
/// from a contiguous run of its blocks (for example the one or two blocks a
/// point read fetched).
///
/// The blocks must be in `block_no` order, contiguous and of one version, must
/// cover the span, and the span must start and end on character boundaries.
///
/// # Errors
///
/// [`CanonicalError::InvalidInput`] if the blocks are not contiguous, do not
/// cover the span, or the span splits a character.
pub fn extract_span_from_blocks<B: Borrow<TextBlockRow>>(
    blocks: &[B],
    byte_start: u32,
    byte_len: u32,
) -> Result<String> {
    let start = u64::from(byte_start);
    let end = start + u64::from(byte_len);
    let Some(first) = blocks.first().map(Borrow::borrow) else {
        return if byte_len == 0 {
            Ok(String::new())
        } else {
            Err(CanonicalError::invalid("no blocks to extract a span from"))
        };
    };
    for w in blocks.windows(2) {
        let [a, b] = w else { continue };
        let (a, b) = (a.borrow(), b.borrow());
        let contiguous = a.version_id == b.version_id
            && a.block_no.checked_add(1) == Some(b.block_no)
            && u64::from(a.byte_offset).saturating_add(len64(&a.text)) == u64::from(b.byte_offset);
        if !contiguous {
            return Err(CanonicalError::invalid(format!(
                "blocks {} and {} of version {} are not contiguous",
                a.block_no, b.block_no, a.version_id
            )));
        }
    }
    let covered_start = u64::from(first.byte_offset);
    let last = blocks.last().map_or(first, Borrow::borrow);
    let covered_end = u64::from(last.byte_offset).saturating_add(len64(&last.text));
    if start < covered_start || end > covered_end {
        return Err(CanonicalError::invalid(format!(
            "span [{start}, {end}) is outside the blocks' range [{covered_start}, {covered_end})"
        )));
    }
    let mut out = String::with_capacity(usize::try_from(byte_len).unwrap_or(0));
    for b in blocks.iter().map(Borrow::borrow) {
        let b_start = u64::from(b.byte_offset);
        let b_end = b_start.saturating_add(len64(&b.text));
        let lo = start.max(b_start);
        let hi = end.min(b_end);
        if lo > hi || (lo == hi && byte_len != 0) {
            continue;
        }
        let rel = |x: u64| usize::try_from(x - b_start).unwrap_or(usize::MAX);
        let piece = b.text.get(rel(lo)..rel(hi)).ok_or_else(|| {
            CanonicalError::invalid(format!(
                "span [{start}, {end}) does not fall on character boundaries"
            ))
        })?;
        out.push_str(piece);
    }
    Ok(out)
}

#[inline]
fn len64(s: &str) -> u64 {
    u64::try_from(s.len()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "test texts are far below u32::MAX bytes"
)]
mod tests {
    use super::*;

    fn vid() -> VersionId {
        VersionId::new(7).unwrap()
    }

    fn check_rules(text: &str, blocks: &[TextBlockRow]) {
        assert_eq!(reassemble_text(blocks).unwrap(), text);
        for (i, b) in blocks.iter().enumerate() {
            assert!(b.text.len() <= MAX_TEXT_BLOCK_BYTES);
            assert!(!b.text.is_empty());
            assert_eq!(b.block_no as usize, i);
            assert!(text.is_char_boundary(b.byte_offset as usize));
            if let Some(next) = blocks.get(i + 1) {
                let c = next.text.chars().next().unwrap().len_utf8();
                assert!(
                    b.text.len() + c > MAX_TEXT_BLOCK_BYTES,
                    "block {i} not full"
                );
            }
        }
    }

    #[test]
    fn empty_text_has_no_blocks() {
        assert!(chunk_text(vid(), "").is_empty());
        assert_eq!(reassemble_text(&[]).unwrap(), "");
    }

    #[test]
    fn exact_boundary_ascii() {
        let text = "a".repeat(MAX_TEXT_BLOCK_BYTES);
        let blocks = chunk_text(vid(), &text);
        assert_eq!(blocks.len(), 1);
        check_rules(&text, &blocks);

        let text = "a".repeat(MAX_TEXT_BLOCK_BYTES + 1);
        let blocks = chunk_text(vid(), &text);
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[1].byte_offset as usize, MAX_TEXT_BLOCK_BYTES);
        assert_eq!(blocks[1].text, "a");
        check_rules(&text, &blocks);
    }

    #[test]
    fn multibyte_characters_are_never_split() {
        for ch in ['م', '中', '😀'] {
            let w = ch.len_utf8();
            for pad in 0..w {
                let mut text = "x".repeat(MAX_TEXT_BLOCK_BYTES - w + 1 + pad);
                for _ in 0..3 {
                    text.push(ch);
                }
                text.push_str(&"y".repeat(10));
                let blocks = chunk_text(vid(), &text);
                check_rules(&text, &blocks);
                assert!(blocks[0].text.len() > MAX_TEXT_BLOCK_BYTES - w);
            }
        }
        let mixed: String = "سلام عليكم 你好世界 😀🎉 hello "
            .chars()
            .cycle()
            .take(200_000)
            .collect();
        let blocks = chunk_text(vid(), &mixed);
        assert!(blocks.len() > 3);
        check_rules(&mixed, &blocks);
    }

    #[test]
    fn reassemble_rejects_bad_runs() {
        let text = "é".repeat(MAX_TEXT_BLOCK_BYTES);
        let blocks = chunk_text(vid(), &text);
        let mut gap = blocks.clone();
        gap.remove(0);
        assert!(reassemble_text(&gap).is_err());
        let mut off = blocks.clone();
        off[1].byte_offset += 1;
        assert!(reassemble_text(&off).is_err());
        let mut short = blocks;
        short[0].text.pop();
        short[1].byte_offset -= 2;
        assert!(reassemble_text(&short).is_err());
    }

    #[test]
    fn span_lookup_and_extraction() {
        let text: String = "ab中😀".chars().cycle().take(100_000).collect();
        let blocks = chunk_text(vid(), &text);
        let offsets: Vec<u32> = blocks.iter().map(|b| b.byte_offset).collect();
        let len = u32::try_from(text.len()).unwrap();
        assert_eq!(blocks_for_span(&offsets, len, 0, 1), (0, 1));
        assert_eq!(blocks_for_span(&offsets, len, 0, 0), (0, 0));
        assert_eq!(
            blocks_for_span(&offsets, len, len, 5),
            (blocks.len(), blocks.len())
        );
        assert_eq!(blocks_for_span(&[], 0, 0, 0), (0, 0));

        let b1 = offsets[1] as usize;
        let s = (0..=b1 - 20)
            .rev()
            .find(|i| text.is_char_boundary(*i))
            .unwrap();
        let e = (b1 + 20..).find(|i| text.is_char_boundary(*i)).unwrap();
        let (bs, be) = blocks_for_span(&offsets, len, s as u32, (e - s) as u32);
        assert_eq!((bs, be), (0, 2));
        let got = extract_span_from_blocks(&blocks[bs..be], s as u32, (e - s) as u32).unwrap();
        assert_eq!(got, &text[s..e]);

        let s2 = b1 + 4 * 7;
        let s2 = (s2..).find(|i| text.is_char_boundary(*i)).unwrap();
        let (bs, be) = blocks_for_span(&offsets, len, s2 as u32, 8);
        assert_eq!((bs, be), (1, 2));
        let e2 = (s2 + 8..).find(|i| text.is_char_boundary(*i)).unwrap();
        let got = extract_span_from_blocks(&blocks[1..2], s2 as u32, (e2 - s2) as u32).unwrap();
        assert_eq!(got, &text[s2..e2]);

        assert!(extract_span_from_blocks(&blocks[1..2], 0, 4).is_err());
        let mid = (b1..).find(|i| !text.is_char_boundary(*i)).unwrap();
        assert!(extract_span_from_blocks(&blocks, mid as u32, 1).is_err());
        assert!(extract_span_from_blocks(&[blocks[0].clone(), blocks[2].clone()], 0, 1).is_err());
    }
}
