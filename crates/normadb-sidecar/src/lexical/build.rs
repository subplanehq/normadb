use std::collections::BTreeMap;

use normadb_types::Result;

use crate::container::{ContainerParams, NrmxWriter, SidecarKind};
use crate::le::{bit_width, invalid, pack_bits, to_u32, to_u64, u32s, u64_to_usize};

use super::positions::put_positions;
use super::types::{LexicalFormat, MAX_TERM_BYTES, POSTING_BLOCK, TERM_BLOCK};

fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// Encodes one posting list (`postings` ascending by passage, `tf ≥ 1`).
fn encode_postings(postings: &[(u32, u32)], out: &mut Vec<u8>) -> Result<()> {
    let mut prev: i64 = -1;
    let mut deltas = Vec::with_capacity(POSTING_BLOCK);
    let mut tfs = Vec::with_capacity(POSTING_BLOCK);
    for block in postings.chunks(POSTING_BLOCK) {
        deltas.clear();
        tfs.clear();
        for &(doc, tf) in block {
            let d = i64::from(doc) - prev;
            deltas.push(u32::try_from(d).map_err(|_| invalid("doc delta exceeds u32"))?);
            tfs.push(
                tf.checked_sub(1)
                    .ok_or_else(|| invalid("term frequency 0"))?,
            );
            prev = i64::from(doc);
        }
        let last = block[block.len() - 1].0;
        let doc_bits = bit_width(deltas.iter().copied().max().unwrap_or(0));
        let tf_bits = bit_width(tfs.iter().copied().max().unwrap_or(0));
        out.extend_from_slice(&last.to_le_bytes());
        out.push(u8::try_from(block.len() - 1).unwrap_or(u8::MAX));
        out.push(doc_bits);
        out.push(tf_bits);
        out.push(0);
        pack_bits(out, &deltas, doc_bits);
        pack_bits(out, &tfs, tf_bits);
    }
    Ok(())
}

/// Builds a lexical sidecar from the analyzed tokens of every passage, by
/// `PassageOrd` (the slice length is `P`). Tokens longer than 255 bytes are
/// discarded and not counted in `dlen`. A token's position is its index
/// among the passage's kept tokens; [`LexicalFormat::Positions`] stores
/// them, at the positions kind version.
///
/// # Errors
///
/// `invalid_request` when the passage count, a passage's token count, the term count or a posting list length exceeds `u32`.
pub fn build_lexical<T: AsRef<[u8]>>(
    params: ContainerParams,
    passages: &[Vec<T>],
    format: LexicalFormat,
) -> Result<Vec<u8>> {
    let docs = to_u32(passages.len(), "passage count")?;
    let mut dlen = Vec::with_capacity(passages.len());
    let mut index: BTreeMap<&[u8], Vec<(u32, u32)>> = BTreeMap::new();
    let mut positions: BTreeMap<&[u8], Vec<u8>> = BTreeMap::new();
    let mut total_len = 0u64;
    for (p, tokens) in passages.iter().enumerate() {
        let p = to_u32(p, "passage ordinal")?;
        let mut occurrences: BTreeMap<&[u8], Vec<u32>> = BTreeMap::new();
        let mut len = 0u32;
        for t in tokens {
            let t = t.as_ref();
            if t.len() > MAX_TERM_BYTES {
                continue;
            }
            occurrences.entry(t).or_default().push(len);
            len = len
                .checked_add(1)
                .ok_or_else(|| invalid("passage token count exceeds u32"))?;
        }
        for (t, at) in occurrences {
            index
                .entry(t)
                .or_default()
                .push((p, to_u32(at.len(), "term frequency")?));
            if format == LexicalFormat::Positions {
                put_positions(positions.entry(t).or_default(), &at);
            }
        }
        dlen.push(len);
        total_len += u64::from(len);
    }
    let terms = to_u32(index.len(), "term count")?;
    let mut tidx = Vec::new();
    let mut tdir = Vec::new();
    let mut post = Vec::new();
    let mut prev: &[u8] = &[];
    for (i, (term, postings)) in index.iter().enumerate() {
        let shared = if i % TERM_BLOCK == 0 {
            tidx.extend_from_slice(&to_u64(tdir.len()).to_le_bytes());
            0
        } else {
            common_prefix(prev, term)
        };
        let suffix = &term[shared..];
        let off = to_u64(post.len());
        encode_postings(postings, &mut post)?;
        let post_len = to_u32(post.len() - u64_to_usize(off)?, "posting list length")?;
        tdir.push(u8::try_from(shared).unwrap_or(u8::MAX));
        tdir.push(u8::try_from(suffix.len()).unwrap_or(u8::MAX));
        tdir.extend_from_slice(suffix);
        tdir.extend_from_slice(&to_u32(postings.len(), "df")?.to_le_bytes());
        tdir.extend_from_slice(&off.to_le_bytes());
        tdir.extend_from_slice(&post_len.to_le_bytes());
        prev = term;
    }
    let mut meta = Vec::with_capacity(32);
    meta.extend_from_slice(&docs.to_le_bytes());
    meta.extend_from_slice(&terms.to_le_bytes());
    meta.extend_from_slice(&total_len.to_le_bytes());
    meta.resize(32, 0);

    let mut w = NrmxWriter::new(SidecarKind::Lexical, params);
    w.section("meta", meta)?;
    w.section("dlen", u32s(&dlen))?;
    w.section("tidx", tidx)?;
    w.section("tdir", tdir)?;
    w.section("post", post)?;
    if format == LexicalFormat::Positions {
        let mut pidx = Vec::with_capacity(positions.len() * 8);
        let mut pos = Vec::with_capacity(positions.values().map(Vec::len).sum());
        for bytes in positions.values() {
            pidx.extend_from_slice(&to_u64(pos.len()).to_le_bytes());
            pos.extend_from_slice(bytes);
        }
        w.section("pidx", pidx)?;
        w.section("pos", pos)?;
    }
    w.finish()
}
