use normadb_types::{PassageOrd, Result};

use crate::le::{corrupt, packed_len, unpack_bits};

use super::dict::block_truncated;
use super::types::{TermInfo, BLOCK_HEADER_LEN, POSTING_BLOCK};

/// A forward cursor over one posting list, able to skip whole blocks by
/// their `last_doc`.
#[derive(Debug)]
pub struct PostingsCursor<'a> {
    pub(super) data: &'a [u8],
    pub(super) pos: usize,
    pub(super) prev: i64,
    pub(super) docs: Vec<u32>,
    pub(super) tfs: Vec<u32>,
    pub(super) idx: usize,
    pub(super) remaining: u32,
}

impl<'a> PostingsCursor<'a> {
    /// A cursor over the posting bytes `data` of a term.
    pub(super) fn over(data: &'a [u8], info: &TermInfo) -> Self {
        Self {
            data,
            pos: 0,
            prev: -1,
            docs: Vec::with_capacity(POSTING_BLOCK),
            tfs: Vec::with_capacity(POSTING_BLOCK),
            idx: 0,
            remaining: info.df,
        }
    }

    /// Parses the header of the block at `pos`: one length check, then
    /// fixed-offset reads from an 8-byte array.
    #[inline]
    fn header(&self) -> Result<(u32, usize, u8, u8, usize)> {
        let at = self.pos;
        let Some(h) = self
            .data
            .get(at..)
            .and_then(<[u8]>::first_chunk::<BLOCK_HEADER_LEN>)
        else {
            return Err(block_truncated());
        };
        let &[l0, l1, l2, l3, count, db, tb, reserved] = h;
        let last = u32::from_le_bytes([l0, l1, l2, l3]);
        let count = usize::from(count) + 1;
        if db > 32 || tb > 32 || reserved != 0 {
            return Err(corrupt("bad posting block header"));
        }
        let size = BLOCK_HEADER_LEN + packed_len(count, db) + packed_len(count, tb);
        if at + size > self.data.len() {
            return Err(block_truncated());
        }
        Ok((last, count, db, tb, size))
    }

    /// Decodes the block at `pos`. Returns false at the end of the list.
    fn load_block(&mut self) -> Result<bool> {
        self.docs.clear();
        self.tfs.clear();
        self.idx = 0;
        if self.pos >= self.data.len() {
            return Ok(false);
        }
        let (last, count, db, tb, size) = self.header()?;
        if let Err(e) = self.decode_block(last, count, db, tb, size) {
            self.docs.clear();
            self.tfs.clear();
            return Err(e);
        }
        self.prev = i64::from(last);
        self.pos += size;
        Ok(true)
    }

    /// Decodes the body of a block whose header was validated by
    /// [`Self::header`] into `docs` and `tfs`, reusing both buffers: the
    /// doc deltas are unpacked straight into `docs` and prefix-summed in
    /// place, so decoding a block allocates nothing.
    fn decode_block(&mut self, last: u32, count: usize, db: u8, tb: u8, size: usize) -> Result<()> {
        let body = self
            .data
            .get(self.pos + BLOCK_HEADER_LEN..self.pos + size)
            .ok_or_else(block_truncated)?;
        let (doc_bytes, tf_bytes) = body
            .split_at_checked(packed_len(count, db))
            .ok_or_else(block_truncated)?;
        unpack_bits(doc_bytes, count, db, &mut self.docs);
        unpack_bits(tf_bytes, count, tb, &mut self.tfs);
        let mut d = self.prev;
        for doc in &mut self.docs {
            let delta = *doc;
            if delta == 0 {
                return Err(corrupt("zero doc delta"));
            }
            d += i64::from(delta);
            *doc = u32::try_from(d).map_err(|_| corrupt("doc past u32"))?;
        }
        for tf in &mut self.tfs {
            *tf = tf
                .checked_add(1)
                .ok_or_else(|| corrupt("term frequency overflow"))?;
        }
        if self.docs.last().copied() != Some(last) {
            return Err(corrupt("posting block last_doc mismatch"));
        }
        Ok(())
    }

    /// The posting under the cursor, if any.
    #[inline]
    fn current(&self) -> Option<(PassageOrd, u32)> {
        let (&doc, &tf) = self.docs.get(self.idx).zip(self.tfs.get(self.idx))?;
        Some((PassageOrd::new(doc), tf))
    }

    /// The next posting.
    ///
    /// # Errors
    ///
    /// `corrupt` when the next posting block is malformed.
    pub fn next_posting(&mut self) -> Result<Option<(PassageOrd, u32)>> {
        if self.idx >= self.docs.len() && !self.load_block()? {
            return Ok(None);
        }
        let Some(p) = self.current() else {
            return Ok(None);
        };
        self.idx += 1;
        self.remaining = self.remaining.saturating_sub(1);
        Ok(Some(p))
    }

    /// Moves to the first remaining posting with `PassageOrd ≥ target` and
    /// returns it without consuming it (the next [`Self::next_posting`]
    /// returns it again); postings before it are consumed. Blocks whose
    /// `last_doc < target` are skipped without decoding.
    ///
    /// # Errors
    ///
    /// `corrupt` when a posting block is malformed.
    pub fn advance_to(&mut self, target: PassageOrd) -> Result<Option<(PassageOrd, u32)>> {
        let t = target.get();
        loop {
            if let (true, Some(&last)) = (self.idx < self.docs.len(), self.docs.last()) {
                if last >= t {
                    let rest = self.docs.get(self.idx..).unwrap_or_default();
                    self.idx += rest.partition_point(|&d| d < t);
                    return Ok(self.current());
                }
                self.idx = self.docs.len();
            }
            if self.pos >= self.data.len() {
                return Ok(None);
            }
            let (last, _, _, _, size) = self.header()?;
            if last < t {
                self.prev = i64::from(last);
                self.pos += size;
                self.docs.clear();
                self.tfs.clear();
                self.idx = 0;
                continue;
            }
            self.load_block()?;
        }
    }
}

impl Iterator for PostingsCursor<'_> {
    type Item = Result<(PassageOrd, u32)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_posting().transpose()
    }
}
