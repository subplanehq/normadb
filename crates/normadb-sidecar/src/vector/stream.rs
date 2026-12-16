use normadb_types::{PassageOrd, Result};
use rayon::prelude::*;

use crate::container::{ContainerParams, SectionSpool, SidecarKind, StreamingNrmxWriter};
use crate::le::{corrupt, invalid, rd_u32, to_u32, to_u64, u32s, ux};
use crate::spool::{read_whole, SpillBuckets, StreamedFile, TempLocation};

use super::build::{check_space, i8_bytes, vector_meta};
use super::ivf::{best_centroid, ivf_k, ivf_sample_len, ivf_sample_position, train_ivf_on_sample};
use super::types::{VectorCodeSource, VectorSpaceParams, IVF_PAR_CHUNK, IVF_THRESHOLD, NO_SLOT};

pub(super) const SPILL_BUCKET_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPILL_BUCKETS: usize = 256;
const ASSIGN_BATCH: usize = 16_384;
const RECORD_HEAD: usize = 8;

/// Builds the vector sidecar [`build_vector`](crate::vector::build_vector) builds, byte for byte, without
/// holding the vectors in memory.
///
/// Flat sidecars take one pass over `source`. IVF sidecars take two: the
/// first validates the codes and keeps only the positional training sample
/// of spec 04 §8.2 (at most [`IVF_SAMPLE_MAX`](crate::vector::IVF_SAMPLE_MAX) vectors) to train the
/// centroids exactly as [`train_ivf`](crate::vector::train_ivf) does; the second assigns every vector
/// to its best centroid and spills it to temporary files bucketed by list,
/// from which the `pord`, `codes` and `slot` sections are written in list
/// order. Temporary files live under `location`.
///
/// # Errors
///
/// As [`build_vector_streaming_with_ivf_threshold`].
pub fn build_vector_streaming<S: VectorCodeSource + ?Sized>(
    params: ContainerParams,
    space: VectorSpaceParams,
    passage_count: u32,
    source: &S,
    location: &TempLocation,
) -> Result<StreamedFile> {
    build_vector_streaming_with_ivf_threshold(
        params,
        space,
        passage_count,
        source,
        location,
        IVF_THRESHOLD,
    )
}

/// [`build_vector_streaming`] with a different IVF threshold. Only for
/// tests: a conforming sidecar uses [`IVF_THRESHOLD`].
///
/// # Errors
///
/// `invalid_request` as [`build_vector_with_ivf_threshold`](crate::vector::build_vector_with_ivf_threshold), and when
/// `source` yields codes out of `PassageOrd` order or another number of
/// codes than it reports; `unavailable` when a temporary file fails.
pub fn build_vector_streaming_with_ivf_threshold<S: VectorCodeSource + ?Sized>(
    params: ContainerParams,
    space: VectorSpaceParams,
    passage_count: u32,
    source: &S,
    location: &TempLocation,
    ivf_threshold: usize,
) -> Result<StreamedFile> {
    stream_vector(
        params,
        space,
        passage_count,
        source,
        location,
        ivf_threshold,
        SPILL_BUCKET_BYTES,
    )
}

pub(super) fn stream_vector<S: VectorCodeSource + ?Sized>(
    params: ContainerParams,
    space: VectorSpaceParams,
    passage_count: u32,
    source: &S,
    location: &TempLocation,
    ivf_threshold: usize,
    bucket_bytes: usize,
) -> Result<StreamedFile> {
    let dim = check_space(&space)?;
    let n = source.len();
    let n32 = to_u32(n, "vector count")?;
    let ivf = n >= ivf_threshold && n > 0;
    let k = if ivf { ivf_k(n) } else { 0 };
    let mut w = StreamingNrmxWriter::new(SidecarKind::Vector, params, location.clone());
    w.section("meta", vector_meta(&space, n32, k)?)?;
    let mut check = CodeCheck::new(dim, passage_count, n);
    if ivf {
        let sample = collect_ivf_sample(source, &mut check)?;
        let cent = train_ivf_on_sample(&sample, dim, k)?;
        drop(sample);
        let loff = stream_ivf_lists(&mut w, source, &mut check, &cent, bucket_bytes)?;
        w.section("cent", i8_bytes(&cent))?;
        w.section("loff", loff)?;
    } else {
        stream_flat(&mut w, source, &mut check)?;
        w.section("cent", Vec::new())?;
        w.section("loff", Vec::new())?;
    }
    w.finish()
}

pub(super) struct CodeCheck {
    dim: usize,
    passage_count: u32,
    expected: usize,
    prev: Option<PassageOrd>,
    seen: usize,
}

impl CodeCheck {
    pub(super) fn new(dim: usize, passage_count: u32, expected: usize) -> Self {
        Self {
            dim,
            passage_count,
            expected,
            prev: None,
            seen: 0,
        }
    }

    fn visit(&mut self, p: PassageOrd, code: &[i8]) -> Result<()> {
        if let Some(q) = self.prev {
            if p == q {
                return Err(invalid("two vectors for one passage"));
            }
            if p < q {
                return Err(invalid(
                    "streamed vector codes are not in ascending PassageOrd order",
                ));
            }
        }
        if self.seen >= self.expected {
            return Err(invalid(format!(
                "vector source yields more than the {} codes it reports",
                self.expected
            )));
        }
        if p.get() >= self.passage_count {
            return Err(invalid("vector for a passage past P"));
        }
        if code.len() != self.dim {
            return Err(invalid("vector code length does not match dim"));
        }
        if code.contains(&i8::MIN) {
            return Err(invalid("SQ8 codes lie in [-127, 127]"));
        }
        self.prev = Some(p);
        self.seen += 1;
        Ok(())
    }

    fn finish_scan(&mut self) -> Result<()> {
        let seen = self.seen;
        self.prev = None;
        self.seen = 0;
        if seen != self.expected {
            return Err(invalid(format!(
                "vector source yielded {seen} codes; it reports {}",
                self.expected
            )));
        }
        Ok(())
    }
}

fn write_no_slots(slot: &mut SectionSpool, from: u32, to: u32) -> Result<()> {
    for _ in from..to {
        slot.write_bytes(&NO_SLOT.to_le_bytes())?;
    }
    Ok(())
}

fn stream_flat<S: VectorCodeSource + ?Sized>(
    w: &mut StreamingNrmxWriter,
    source: &S,
    check: &mut CodeCheck,
) -> Result<()> {
    let mut pord = w.spool()?;
    let mut codes = w.spool()?;
    let mut slot = w.spool()?;
    let mut next_passage = 0u32;
    let mut next_slot = 0u32;
    let mut code_buf = Vec::with_capacity(check.dim);
    source.scan(&mut |p, code| {
        check.visit(p, code)?;
        write_no_slots(&mut slot, next_passage, p.get())?;
        slot.write_bytes(&next_slot.to_le_bytes())?;
        next_passage = p.get() + 1;
        pord.write_bytes(&p.get().to_le_bytes())?;
        code_buf.clear();
        code_buf.extend(code.iter().map(|&x| x.to_le_bytes()[0]));
        codes.write_bytes(&code_buf)?;
        next_slot += 1;
        Ok(())
    })?;
    check.finish_scan()?;
    write_no_slots(&mut slot, next_passage, check.passage_count)?;
    w.section_spool("pord", pord)?;
    w.section_spool("codes", codes)?;
    w.section_spool("slot", slot)?;
    Ok(())
}

pub(super) fn collect_ivf_sample<S: VectorCodeSource + ?Sized>(
    source: &S,
    check: &mut CodeCheck,
) -> Result<Vec<i8>> {
    let n = check.expected;
    let s = ivf_sample_len(n);
    let mut sample = Vec::with_capacity(s.saturating_mul(check.dim));
    let mut next_sample = 0usize;
    let mut index = 0usize;
    source.scan(&mut |p, code| {
        check.visit(p, code)?;
        while next_sample < s && ivf_sample_position(next_sample, n) == index {
            sample.extend_from_slice(code);
            next_sample += 1;
        }
        index += 1;
        Ok(())
    })?;
    check.finish_scan()?;
    if next_sample != s {
        return Err(invalid(format!(
            "IVF training sample has {next_sample} vectors; expected {s}"
        )));
    }
    Ok(sample)
}

struct AssignBatch {
    dim: usize,
    pords: Vec<u32>,
    codes: Vec<i8>,
    record: Vec<u8>,
}

impl AssignBatch {
    fn new(dim: usize) -> Self {
        Self {
            dim,
            pords: Vec::with_capacity(ASSIGN_BATCH),
            codes: Vec::with_capacity(ASSIGN_BATCH.saturating_mul(dim)),
            record: Vec::with_capacity(RECORD_HEAD + dim),
        }
    }

    fn push(&mut self, p: PassageOrd, code: &[i8]) {
        self.pords.push(p.get());
        self.codes.extend_from_slice(code);
    }

    fn is_full(&self) -> bool {
        self.pords.len() >= ASSIGN_BATCH
    }

    fn flush(
        &mut self,
        cent: &[i8],
        lists_per_bucket: usize,
        counts: &mut [u64],
        spill: &mut SpillBuckets,
    ) -> Result<()> {
        if self.pords.is_empty() {
            return Ok(());
        }
        let dim = self.dim;
        let best: Vec<usize> = self
            .codes
            .par_chunks(dim)
            .with_min_len(IVF_PAR_CHUNK)
            .map(|v| best_centroid(v, cent, dim))
            .collect();
        for ((&p, code), &j) in self
            .pords
            .iter()
            .zip(self.codes.chunks_exact(dim))
            .zip(&best)
        {
            let list = u32::try_from(j).map_err(|_| invalid("IVF list exceeds u32"))?;
            self.record.clear();
            self.record.extend_from_slice(&list.to_le_bytes());
            self.record.extend_from_slice(&p.to_le_bytes());
            self.record.extend(code.iter().map(|&x| x.to_le_bytes()[0]));
            spill.push(j / lists_per_bucket, &self.record)?;
            let count = counts
                .get_mut(j)
                .ok_or_else(|| invalid("IVF list out of range"))?;
            *count += 1;
        }
        self.pords.clear();
        self.codes.clear();
        Ok(())
    }
}

fn lists_per_bucket(n: usize, record: usize, k: usize, bucket_bytes: usize) -> usize {
    let buckets = n
        .saturating_mul(record)
        .div_ceil(bucket_bytes.max(1))
        .clamp(1, MAX_SPILL_BUCKETS.min(k.max(1)));
    k.div_ceil(buckets).max(1)
}

fn passages_per_slot_bucket(n: usize, passage_count: u32, bucket_bytes: usize) -> usize {
    let buckets = n
        .saturating_mul(8)
        .div_ceil(bucket_bytes.max(1))
        .clamp(1, MAX_SPILL_BUCKETS);
    ux(passage_count).div_ceil(buckets).max(1)
}

fn stream_ivf_lists<S: VectorCodeSource + ?Sized>(
    w: &mut StreamingNrmxWriter,
    source: &S,
    check: &mut CodeCheck,
    cent: &[i8],
    bucket_bytes: usize,
) -> Result<Vec<u8>> {
    let dim = check.dim;
    let n = check.expected;
    let k = cent.len() / dim;
    let record = RECORD_HEAD + dim;
    let per_bucket = lists_per_bucket(n, record, k, bucket_bytes);
    let mut spill = SpillBuckets::new(w.location(), k.div_ceil(per_bucket))?;
    let mut counts = vec![0u64; k];
    let mut batch = AssignBatch::new(dim);
    source.scan(&mut |p, code| {
        check.visit(p, code)?;
        batch.push(p, code);
        if batch.is_full() {
            batch.flush(cent, per_bucket, &mut counts, &mut spill)?;
        }
        Ok(())
    })?;
    check.finish_scan()?;
    batch.flush(cent, per_bucket, &mut counts, &mut spill)?;
    let lists = spill.finish()?;

    let mut loff = Vec::with_capacity(k + 1);
    let mut first = 0u64;
    for &c in &counts {
        loff.push(u32::try_from(first).map_err(|_| invalid("slot exceeds u32"))?);
        first += c;
    }
    if first != to_u64(n) {
        return Err(invalid(format!(
            "IVF lists hold {first} vectors; expected {n}"
        )));
    }
    loff.push(to_u32(n, "vector count")?);

    let passage_count = check.passage_count;
    let span = passages_per_slot_bucket(n, passage_count, bucket_bytes);
    let mut slots = SpillBuckets::new(w.location(), ux(passage_count).div_ceil(span).max(1))?;
    let mut pord = w.spool()?;
    let mut codes = w.spool()?;
    let mut next_slot = 0u32;
    for mut file in lists {
        let bytes = read_whole(&mut file)?;
        drop(file);
        if bytes.len() % record != 0 {
            return Err(corrupt("IVF spill file is not a whole number of records"));
        }
        let mut records: Vec<&[u8]> = bytes.chunks_exact(record).collect();
        records.sort_by_key(|r| rd_u32(r, 0));
        for r in records {
            let (head, code) = r.split_at(RECORD_HEAD);
            let p = rd_u32(head, 4);
            pord.write_bytes(&p.to_le_bytes())?;
            codes.write_bytes(code)?;
            let mut pair = [0u8; 8];
            pair[..4].copy_from_slice(&p.to_le_bytes());
            pair[4..].copy_from_slice(&next_slot.to_le_bytes());
            slots.push(ux(p) / span, &pair)?;
            next_slot = next_slot
                .checked_add(1)
                .ok_or_else(|| invalid("slot exceeds u32"))?;
        }
    }

    let mut slot = w.spool()?;
    let mut next_passage = 0u32;
    for mut file in slots.finish()? {
        let bytes = read_whole(&mut file)?;
        drop(file);
        let mut pairs: Vec<(u32, u32)> = bytes
            .chunks_exact(8)
            .map(|c| (rd_u32(c, 0), rd_u32(c, 4)))
            .collect();
        pairs.sort_unstable();
        for (p, s) in pairs {
            write_no_slots(&mut slot, next_passage, p)?;
            slot.write_bytes(&s.to_le_bytes())?;
            next_passage = p + 1;
        }
    }
    write_no_slots(&mut slot, next_passage, passage_count)?;

    w.section_spool("pord", pord)?;
    w.section_spool("codes", codes)?;
    w.section_spool("slot", slot)?;
    Ok(u32s(&loff))
}
