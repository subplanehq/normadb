//! The vector sidecar (spec 04 §8, kind 6): one file per vector space.
//!
//! | Section | Content |
//! |---|---|
//! | `meta` | `dim: u32, n: u32, k: u32, clip: f32, metric: u8`, padded to 32 bytes |
//! | `pord` | `u32[n]`: `PassageOrd` of each slot, in storage order |
//! | `codes` | `i8[n × dim]`: quantized vectors, in storage order |
//! | `slot` | `u32[P]`: slot of each `PassageOrd`, `0xFFFFFFFF` if it has no vector |
//! | `cent` | `i8[k × dim]`: centroids (empty if `k = 0`) |
//! | `loff` | `u32[k+1]`: first slot of each list (empty if `k = 0`) |
//!
//! Flat mode (`k = 0`) is used when `n < 65,536`; otherwise the codes are
//! clustered by the integer IVF training of spec 04 §8.2. Scores are `i32`
//! dot products of SQ8 codes (spec 09 §5).

use bytes::Bytes;
use normadb_arith::int::{div_round_i64, isqrt_u64};
use normadb_arith::vector::{bytes_as_i8, dot_i8, dot_i8_bytes, quantize_sq8, MAX_DIM};
use normadb_types::{PassageOrd, Result, VersionId};
use rayon::prelude::*;
use roaring::RoaringBitmap;

use crate::container::{
    ContainerParams, NrmxReader, NrmxWriter, SectionSpool, SidecarKind, StreamingNrmxWriter,
};
use crate::lazy::{FetchedRanges, NrmxSections, Section};
use crate::le::{
    check_sorted, corrupt, expect_len, invalid, rd_u32, to_u32, to_u64, u32_at, u32s, ux,
};
use crate::spool::{read_whole, SpillBuckets, StreamedFile, TempLocation};

/// `n` from which IVF is used (spec 04 §8).
pub const IVF_THRESHOLD: usize = 65_536;
/// Largest IVF training sample.
pub const IVF_SAMPLE_MAX: usize = 262_144;
/// IVF training iterations.
pub const IVF_ITERATIONS: usize = 10;
/// Smallest number of IVF lists.
pub const IVF_MIN_K: usize = 64;
/// Largest number of IVF lists.
pub const IVF_MAX_K: usize = 65_536;
/// Vectors per parallel work item in IVF training and assignment.
const IVF_PAR_CHUNK: usize = 256;
const SQ8_CODE_NEVER_WRITTEN: u8 = 0x80;
/// Default `exact_threshold` (spec 04 §8.3).
pub const DEFAULT_EXACT_THRESHOLD: usize = 8_192;
/// `slot` value of a passage with no vector.
pub const NO_SLOT: u32 = u32::MAX;

/// The metric of a vector space.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum VectorMetric {
    /// Cosine (unit-norm vectors).
    Cosine = 0,
    /// Dot product.
    Dot = 1,
}

impl VectorMetric {
    fn from_code(c: u8) -> Result<Self> {
        match c {
            0 => Ok(Self::Cosine),
            1 => Ok(Self::Dot),
            _ => Err(corrupt(format!("unknown vector metric {c}"))),
        }
    }
}

/// The parameters of a vector space.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct VectorSpaceParams {
    /// Dimensions.
    pub dim: u32,
    /// The quantization clip.
    pub clip: f32,
    /// The metric.
    pub metric: VectorMetric,
}

impl VectorSpaceParams {
    /// Quantizes a canonical vector for this space (spec 04 §8.1).
    ///
    /// # Errors
    ///
    /// `invalid_request` when `v` does not have `dim` components, or as `quantize_sq8`.
    pub fn quantize(&self, v: &[f32]) -> Result<Vec<i8>> {
        if v.len() != ux(self.dim) {
            return Err(invalid("vector length does not match the space"));
        }
        quantize_sq8(v, self.clip)
    }
}

/// `k` for `n` vectors: the smallest power of two not less than
/// `isqrt(n)`, clamped to `[64, 65536]`.
#[must_use]
pub fn ivf_k(n: usize) -> usize {
    let r = usize::try_from(isqrt_u64(to_u64(n))).unwrap_or(usize::MAX);
    r.checked_next_power_of_two()
        .unwrap_or(IVF_MAX_K)
        .clamp(IVF_MIN_K, IVF_MAX_K)
}

fn best_centroid(v: &[i8], cent: &[i8], dim: usize) -> usize {
    let mut best = 0usize;
    let mut best_score = i32::MIN;
    for (j, c) in cent.chunks_exact(dim).enumerate() {
        let s = dot_i8(v, c);
        if s > best_score {
            best = j;
            best_score = s;
        }
    }
    best
}

/// The position, among `n` vectors in `PassageOrd` order, of the `i`-th
/// IVF training sample (spec 04 §8.2): every vector when
/// `n <= IVF_SAMPLE_MAX`, else `i * n / IVF_SAMPLE_MAX`.
#[must_use]
pub fn ivf_sample_position(i: usize, n: usize) -> usize {
    if n <= IVF_SAMPLE_MAX {
        return i;
    }
    let p = (to_u64(i) * to_u64(n)) / to_u64(IVF_SAMPLE_MAX);
    usize::try_from(p).unwrap_or(usize::MAX)
}

/// The number of IVF training samples among `n` vectors.
#[must_use]
pub fn ivf_sample_len(n: usize) -> usize {
    n.min(IVF_SAMPLE_MAX)
}

/// Trains IVF centroids (spec 04 §8.2) over `codes` (`n × dim`, in
/// `PassageOrd` order). Returns `k × dim` centroid codes.
///
/// # Errors
///
/// `invalid_request` when `dim` is 0, `codes` is empty or not a whole number of vectors, or a centroid overflows.
pub fn train_ivf(codes: &[i8], dim: usize) -> Result<Vec<i8>> {
    if dim == 0 || !codes.len().is_multiple_of(dim) {
        return Err(invalid("codes are not a whole number of vectors"));
    }
    let n = codes.len() / dim;
    if n == 0 {
        return Err(invalid("IVF training needs at least one vector"));
    }
    let k = ivf_k(n);
    if n <= IVF_SAMPLE_MAX {
        return train_ivf_on_sample(codes, dim, k);
    }
    train_ivf_on_sample(&gather_ivf_sample(codes, dim)?, dim, k)
}

fn gather_ivf_sample(codes: &[i8], dim: usize) -> Result<Vec<i8>> {
    let n = codes.len() / dim.max(1);
    let s = ivf_sample_len(n);
    let mut sample = Vec::with_capacity(s * dim);
    for i in 0..s {
        let p = ivf_sample_position(i, n);
        let v = codes
            .get(p * dim..(p + 1) * dim)
            .ok_or_else(|| invalid("IVF sample position past the codes"))?;
        sample.extend_from_slice(v);
    }
    Ok(sample)
}

fn train_ivf_on_sample(codes: &[i8], dim: usize, k: usize) -> Result<Vec<i8>> {
    if dim == 0 || !codes.len().is_multiple_of(dim) || codes.is_empty() {
        return Err(invalid("IVF training needs at least one whole vector"));
    }
    let vec_at = |i: usize| &codes[i * dim..(i + 1) * dim];
    let sample: Vec<usize> = (0..codes.len() / dim).collect();
    let s = sample.len();
    let mut cent = Vec::with_capacity(k * dim);
    for j in 0..k {
        cent.extend_from_slice(vec_at(sample[(j * s) / k]));
    }
    let mut sums = vec![0i64; k * dim];
    let mut counts = vec![0usize; k];
    let mut assign = vec![0u32; s];
    let mut members = vec![0usize; s];
    let mut start = vec![0usize; k + 1];
    for _ in 0..IVF_ITERATIONS {
        assign
            .par_chunks_mut(IVF_PAR_CHUNK)
            .zip(sample.par_chunks(IVF_PAR_CHUNK))
            .for_each(|(out, idx)| {
                for (a, &i) in out.iter_mut().zip(idx) {
                    *a = u32::try_from(best_centroid(vec_at(i), &cent, dim)).unwrap_or(u32::MAX);
                }
            });
        counts.iter_mut().for_each(|x| *x = 0);
        for &a in &assign {
            counts[ux(a)] += 1;
        }
        start[0] = 0;
        for j in 0..k {
            start[j + 1] = start[j] + counts[j];
        }
        let mut fill = start.clone();
        for (pos, &a) in assign.iter().enumerate() {
            members[fill[ux(a)]] = sample[pos];
            fill[ux(a)] += 1;
        }
        sums.par_chunks_mut(dim).enumerate().for_each(|(j, acc)| {
            acc.iter_mut().for_each(|x| *x = 0);
            for &i in &members[start[j]..start[j + 1]] {
                for (a, &x) in acc.iter_mut().zip(vec_at(i)) {
                    *a += i64::from(x);
                }
            }
        });
        for j in 0..k {
            if counts[j] == 0 {
                continue;
            }
            let sum = &sums[j * dim..(j + 1) * dim];
            let m = sum.iter().map(|x| x.unsigned_abs()).max().unwrap_or(0);
            if m == 0 {
                continue;
            }
            let m = i64::try_from(m).map_err(|_| invalid("centroid sum overflow"))?;
            for (c, &x) in cent[j * dim..(j + 1) * dim].iter_mut().zip(sum) {
                let q = div_round_i64(
                    x.checked_mul(127)
                        .ok_or_else(|| invalid("centroid sum overflow"))?,
                    m,
                )?;
                *c = i8::try_from(q).map_err(|_| invalid("centroid component overflow"))?;
            }
        }
    }
    Ok(cent)
}

/// Builds a vector sidecar with the spec threshold (IVF from `n ≥ 65,536`).
///
/// `vectors` are `(PassageOrd, code)` pairs in any order; `passage_count` is
/// `P`, the number of passages in the segment.
///
/// # Errors
///
/// As [`build_vector_with_ivf_threshold`].
pub fn build_vector(
    params: ContainerParams,
    space: VectorSpaceParams,
    passage_count: u32,
    vectors: &[(PassageOrd, Vec<i8>)],
) -> Result<Vec<u8>> {
    build_vector_with_ivf_threshold(params, space, passage_count, vectors, IVF_THRESHOLD)
}

/// [`build_vector`] with a different IVF threshold. Only for tests: a
/// conforming sidecar uses [`IVF_THRESHOLD`].
///
/// # Errors
///
/// `invalid_request` when `dim` or `clip` is out of range, a passage has two vectors or is past `passage_count`, a code has the wrong length or holds -128, or a count exceeds `u32`.
pub fn build_vector_with_ivf_threshold(
    params: ContainerParams,
    space: VectorSpaceParams,
    passage_count: u32,
    vectors: &[(PassageOrd, Vec<i8>)],
    ivf_threshold: usize,
) -> Result<Vec<u8>> {
    let dim = check_space(&space)?;
    let mut sorted: Vec<&(PassageOrd, Vec<i8>)> = vectors.iter().collect();
    sorted.sort_unstable_by_key(|x| x.0);
    for w in sorted.windows(2) {
        if w[0].0 == w[1].0 {
            return Err(invalid("two vectors for one passage"));
        }
    }
    for (p, c) in &sorted {
        if p.get() >= passage_count {
            return Err(invalid("vector for a passage past P"));
        }
        if c.len() != dim {
            return Err(invalid("vector code length does not match dim"));
        }
        if c.contains(&i8::MIN) {
            return Err(invalid("SQ8 codes lie in [-127, 127]"));
        }
    }
    let n = sorted.len();
    let n32 = to_u32(n, "vector count")?;
    let codes_pord: Vec<i8> = sorted.iter().flat_map(|x| x.1.iter().copied()).collect();

    let (k, order, cent, loff): (usize, Vec<usize>, Vec<i8>, Vec<u32>) =
        if n < ivf_threshold || n == 0 {
            (0, (0..n).collect(), Vec::new(), Vec::new())
        } else {
            let cent = train_ivf(&codes_pord, dim)?;
            let k = cent.len() / dim;
            let best: Vec<usize> = codes_pord
                .par_chunks(dim)
                .with_min_len(IVF_PAR_CHUNK)
                .map(|v| best_centroid(v, &cent, dim))
                .collect();
            let mut lists: Vec<Vec<usize>> = vec![Vec::new(); k];
            for (i, &j) in best.iter().enumerate() {
                lists[j].push(i);
            }
            let mut loff = Vec::with_capacity(k + 1);
            let mut order = Vec::with_capacity(n);
            for l in &lists {
                loff.push(to_u32(order.len(), "slot")?);
                order.extend_from_slice(l);
            }
            loff.push(n32);
            (k, order, cent, loff)
        };

    let mut pord = Vec::with_capacity(n);
    let mut codes = Vec::with_capacity(n * dim);
    let mut slot = vec![NO_SLOT; ux(passage_count)];
    for (s, &i) in order.iter().enumerate() {
        let p = sorted[i].0;
        pord.push(p.get());
        codes.extend(sorted[i].1.iter().map(|&x| x.to_le_bytes()[0]));
        slot[p.index()] = to_u32(s, "slot")?;
    }

    let mut w = NrmxWriter::new(SidecarKind::Vector, params);
    w.section("meta", vector_meta(&space, n32, k)?)?;
    w.section("pord", u32s(&pord))?;
    w.section("codes", codes)?;
    w.section("slot", u32s(&slot))?;
    w.section("cent", i8_bytes(&cent))?;
    w.section("loff", u32s(&loff))?;
    w.finish()
}

fn check_space(space: &VectorSpaceParams) -> Result<usize> {
    let dim = ux(space.dim);
    if dim == 0 || dim > MAX_DIM {
        return Err(invalid(format!("vector dim {dim} out of range")));
    }
    if !(space.clip.is_finite() && space.clip > 0.0) {
        return Err(invalid("vector clip must be finite and positive"));
    }
    Ok(dim)
}

fn vector_meta(space: &VectorSpaceParams, n: u32, k: usize) -> Result<Vec<u8>> {
    let mut meta = Vec::with_capacity(32);
    meta.extend_from_slice(&space.dim.to_le_bytes());
    meta.extend_from_slice(&n.to_le_bytes());
    meta.extend_from_slice(&to_u32(k, "k")?.to_le_bytes());
    meta.extend_from_slice(&space.clip.to_bits().to_le_bytes());
    meta.push(space.metric as u8);
    meta.resize(32, 0);
    Ok(meta)
}

#[inline]
fn i8_bytes(codes: &[i8]) -> Vec<u8> {
    codes.iter().map(|&x| x.to_le_bytes()[0]).collect()
}

/// SQ8 codes in strictly ascending `PassageOrd` order that can be scanned
/// more than once with the same result: the input of
/// [`build_vector_streaming`].
pub trait VectorCodeSource {
    /// The number of codes one scan yields.
    fn len(&self) -> usize;

    /// Whether a scan yields no code.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Calls `visit` on every code, in strictly ascending `PassageOrd`
    /// order.
    ///
    /// # Errors
    ///
    /// The first error of `visit` or of producing a code.
    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()>;
}

impl VectorCodeSource for [(PassageOrd, Vec<i8>)] {
    fn len(&self) -> usize {
        <[(PassageOrd, Vec<i8>)]>::len(self)
    }

    fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
        for (p, code) in self {
            visit(*p, code.as_slice())?;
        }
        Ok(())
    }
}

const SPILL_BUCKET_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPILL_BUCKETS: usize = 256;
const ASSIGN_BATCH: usize = 16_384;
const RECORD_HEAD: usize = 8;

/// Builds the vector sidecar [`build_vector`] builds, byte for byte, without
/// holding the vectors in memory.
///
/// Flat sidecars take one pass over `source`. IVF sidecars take two: the
/// first validates the codes and keeps only the positional training sample
/// of spec 04 §8.2 (at most [`IVF_SAMPLE_MAX`] vectors) to train the
/// centroids exactly as [`train_ivf`] does; the second assigns every vector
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
/// `invalid_request` as [`build_vector_with_ivf_threshold`], and when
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

fn stream_vector<S: VectorCodeSource + ?Sized>(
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

struct CodeCheck {
    dim: usize,
    passage_count: u32,
    expected: usize,
    prev: Option<PassageOrd>,
    seen: usize,
}

impl CodeCheck {
    fn new(dim: usize, passage_count: u32, expected: usize) -> Self {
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

fn collect_ivf_sample<S: VectorCodeSource + ?Sized>(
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

/// One search result.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct VectorHit {
    /// The passage.
    pub passage: PassageOrd,
    /// The passage's version.
    pub version_id: VersionId,
    /// The passage's `seq` within its version.
    pub seq: u32,
    /// The `i32` dot product.
    pub score: i32,
}

/// Options of a one-segment search (spec 04 §8.3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct VectorSearchOptions {
    /// `vector_mode = "exact"`: always score every eligible passage.
    pub exact_mode: bool,
    /// Score exactly when at most this many eligible passages have a vector.
    pub exact_threshold: usize,
    /// Lists to probe; `None` for `clamp(k div 16, 8, 256)`.
    pub nprobe: Option<usize>,
}

impl Default for VectorSearchOptions {
    fn default() -> Self {
        Self {
            exact_mode: false,
            exact_threshold: DEFAULT_EXACT_THRESHOLD,
            nprobe: None,
        }
    }
}

/// The resident part of a vector sidecar: every section but `codes`,
/// validated. Shared by [`VectorSidecar`] (whole file) and
/// [`LazyVectorSidecar`] (`codes` range-read), so both plan and score a
/// search with the same code.
#[derive(Clone, Debug)]
struct VectorHead {
    space: VectorSpaceParams,
    n: usize,
    k: usize,
    p: usize,
    pord: Bytes,
    slot: Bytes,
    cent: Bytes,
    loff: Bytes,
}

/// Which slots a search scores.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SearchPlan {
    /// Nothing (no candidates requested, or no vectors).
    Empty,
    /// Every eligible passage with a vector.
    Exact,
    /// The eligible slots of these IVF lists, in probe order.
    Lists(Vec<usize>),
}

/// How one search of one [`LazyVectorSidecar`] scores (spec 04 §8.3): an
/// exact scan of the eligible slots, or the eligible slots of the best
/// `nprobe` IVF lists, with the number of candidates to keep.
///
/// Made once by [`LazyVectorSidecar::plan`] from resident sections only, it
/// fixes both the file ranges a caller fetches
/// ([`LazyVectorSidecar::plan_fetch_ranges`]) and the slots the search
/// scores ([`LazyVectorSidecar::search_planned`]): the two can never
/// disagree, and the centroid scoring is not repeated. A plan belongs to
/// the sidecar, query code and eligible set it was made for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSearchPlan {
    slots: SearchPlan,
    candidate_count: usize,
}

impl VectorSearchPlan {
    /// IVF lists the search probes: 0 for a flat sidecar or an exact scan.
    #[must_use]
    #[inline]
    pub fn lists_probed(&self) -> u64 {
        match &self.slots {
            SearchPlan::Lists(l) => to_u64(l.len()),
            SearchPlan::Empty | SearchPlan::Exact => 0,
        }
    }
}

impl VectorHead {
    /// Validates every section but `codes`, of which only the length (and,
    /// when given, the bytes) is checked.
    fn validate(
        meta: &[u8],
        pord: Bytes,
        codes_len: usize,
        codes: Option<&[u8]>,
        slot: Bytes,
        cent: Bytes,
        loff: Bytes,
    ) -> Result<Self> {
        if meta.len() != 32 || meta[17..].iter().any(|&b| b != 0) {
            return Err(corrupt("bad vector meta"));
        }
        let dim = rd_u32(meta, 0);
        let (n, k) = (ux(rd_u32(meta, 4)), ux(rd_u32(meta, 8)));
        let clip = f32::from_bits(rd_u32(meta, 12));
        let metric = VectorMetric::from_code(meta[16])?;
        let d = ux(dim);
        if d == 0 || d > MAX_DIM {
            return Err(corrupt("vector dim out of range"));
        }
        if !(clip.is_finite() && clip > 0.0) {
            return Err(corrupt("vector clip is not a finite positive number"));
        }
        expect_len(&pord, 4, n, "pord")?;
        if n.checked_mul(d) != Some(codes_len) {
            return Err(corrupt(format!(
                "section `codes` has {codes_len} bytes; expected {n} × {d}"
            )));
        }
        let p = crate::le::element_count(&slot, 4, "slot")?;
        expect_len(&cent, d, k, "cent")?;
        if codes.is_some_and(|c| c.contains(&SQ8_CODE_NEVER_WRITTEN))
            || cent.contains(&SQ8_CODE_NEVER_WRITTEN)
        {
            return Err(corrupt("vector code -128 is outside the SQ8 range"));
        }
        expect_len(&loff, 4, if k == 0 { 0 } else { k + 1 }, "loff")?;
        if k > 0 {
            check_sorted(k + 1, false, |i| u32_at(&loff, i), "loff")?;
            if u32_at(&loff, 0) != 0 || ux(u32_at(&loff, k)) != n {
                return Err(corrupt("loff does not cover the slots"));
            }
            for j in 0..k {
                let (a, b) = (ux(u32_at(&loff, j)), ux(u32_at(&loff, j + 1)));
                check_sorted(b - a, true, |i| u32_at(&pord, a + i), "pord")?;
            }
        } else {
            check_sorted(n, true, |i| u32_at(&pord, i), "pord")?;
        }
        let mut with_vec = 0usize;
        for i in 0..p {
            let s = u32_at(&slot, i);
            if s != NO_SLOT {
                if ux(s) >= n || ux(u32_at(&pord, ux(s))) != i {
                    return Err(corrupt("slot and pord disagree"));
                }
                with_vec += 1;
            }
        }
        if with_vec != n {
            return Err(corrupt("slot does not map every vector"));
        }
        Ok(Self {
            space: VectorSpaceParams { dim, clip, metric },
            n,
            k,
            p,
            pord,
            slot,
            cent,
            loff,
        })
    }

    #[inline]
    fn dim(&self) -> usize {
        ux(self.space.dim)
    }

    /// The byte range of a slot's code within `codes`.
    #[inline]
    fn code_range(&self, slot: usize) -> std::ops::Range<usize> {
        let d = self.dim();
        let a = slot.saturating_mul(d);
        a..a.saturating_add(d)
    }

    fn slot_of(&self, p: PassageOrd) -> Option<usize> {
        let i = p.index();
        if i >= self.p {
            return None;
        }
        let s = u32_at(&self.slot, i);
        (s != NO_SLOT).then(|| ux(s))
    }

    fn passage_at(&self, slot: usize) -> Option<PassageOrd> {
        (slot < self.n).then(|| PassageOrd::new(u32_at(&self.pord, slot)))
    }

    fn list_slots(&self, j: usize) -> std::ops::Range<usize> {
        if j >= self.k {
            return 0..0;
        }
        ux(u32_at(&self.loff, j))..ux(u32_at(&self.loff, j + 1))
    }

    fn check_query(&self, query_code: &[i8]) -> Result<()> {
        if query_code.len() != self.dim() {
            return Err(invalid("query code length does not match the space"));
        }
        Ok(())
    }

    /// Decides how a search scores (spec 04 §8.3): exactly when flat, when
    /// asked, or when at most `exact_threshold` eligible passages have a
    /// vector; else over the best `nprobe` lists. Reads resident sections
    /// only.
    fn plan(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> SearchPlan {
        if candidate_count == 0 || self.n == 0 {
            return SearchPlan::Empty;
        }
        let exact = self.k == 0
            || options.exact_mode
            || eligible.len() <= to_u64(options.exact_threshold)
            || self
                .eligible_slots(eligible)
                .nth(options.exact_threshold)
                .is_none();
        if exact {
            return SearchPlan::Exact;
        }
        let d = self.dim();
        let nprobe = options
            .nprobe
            .unwrap_or_else(|| (self.k / 16).clamp(8, 256))
            .clamp(1, self.k);
        let mut lists: Vec<(i32, usize)> = self
            .cent
            .chunks_exact(d)
            .enumerate()
            .map(|(j, c)| (dot_i8(query_code, bytes_as_i8(c)), j))
            .collect();
        top_k_sorted(&mut lists, nprobe, |a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        SearchPlan::Lists(lists.into_iter().map(|(_, j)| j).collect())
    }

    fn eligible_slots<'a>(
        &'a self,
        eligible: &'a RoaringBitmap,
    ) -> impl Iterator<Item = usize> + 'a {
        eligible
            .iter()
            .take_while(|&p| ux(p) < self.p)
            .filter_map(|p| self.slot_of(PassageOrd::new(p)))
    }

    /// Calls `f` on every slot `plan` scores, in scoring order.
    fn for_each_slot(
        &self,
        plan: &SearchPlan,
        eligible: &RoaringBitmap,
        mut f: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        match plan {
            SearchPlan::Empty => {}
            SearchPlan::Exact => {
                for s in self.eligible_slots(eligible) {
                    f(s)?;
                }
            }
            SearchPlan::Lists(lists) => {
                for &j in lists {
                    for s in self.list_slots(j) {
                        if eligible.contains(u32_at(&self.pord, s)) {
                            f(s)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Scores the slots of `plan`, reading each code through `code`, and
    /// keeps the best `candidate_count` (see [`VectorSidecar::search`]).
    fn search<'c>(
        &self,
        plan: &SearchPlan,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
        code: impl Fn(usize) -> Result<&'c [u8]>,
    ) -> Result<VectorSearchResult> {
        let mut res = VectorSearchResult {
            hits: Vec::new(),
            lists_probed: match plan {
                SearchPlan::Lists(l) => to_u64(l.len()),
                SearchPlan::Empty | SearchPlan::Exact => 0,
            },
        };
        let hits = &mut res.hits;
        self.for_each_slot(plan, eligible, |slot| {
            let passage = PassageOrd::new(u32_at(&self.pord, slot));
            let score = dot_i8_bytes(query_code, code(slot)?);
            let (version_id, seq) = passage_ids(passage);
            hits.push(VectorHit {
                passage,
                version_id,
                seq,
                score,
            });
            Ok(())
        })?;
        top_k_sorted(&mut res.hits, candidate_count, hit_order);
        Ok(res)
    }
}

/// A validated vector sidecar.
#[derive(Clone, Debug)]
pub struct VectorSidecar {
    head: VectorHead,
    codes: Bytes,
}

fn as_i8(b: &[u8]) -> Vec<i8> {
    bytes_as_i8(b).to_vec()
}

impl VectorSidecar {
    /// Opens and validates a whole file.
    ///
    /// # Errors
    ///
    /// `corrupt` when `bytes` is not a valid container of this kind or any section fails validation.
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_reader(&NrmxReader::open(bytes)?)
    }

    /// Validates the sections of an opened container.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind or any section fails validation.
    pub fn from_reader(reader: &NrmxReader) -> Result<Self> {
        reader.expect_kind(SidecarKind::Vector)?;
        let meta = reader.section("meta")?;
        let codes = reader.section("codes")?;
        let head = VectorHead::validate(
            &meta,
            reader.section("pord")?,
            codes.len(),
            Some(&codes),
            reader.section("slot")?,
            reader.section("cent")?,
            reader.section("loff")?,
        )?;
        Ok(Self { head, codes })
    }

    /// The space parameters stored in `meta`.
    #[must_use]
    #[inline]
    pub fn space(&self) -> VectorSpaceParams {
        self.head.space
    }

    /// `n`: passages with a vector.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.head.n
    }

    /// True if no passage has a vector.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.head.n == 0
    }

    /// `k`: the number of IVF lists (0 for flat).
    #[must_use]
    #[inline]
    pub fn list_count(&self) -> usize {
        self.head.k
    }

    /// `P`: passages in the segment.
    #[must_use]
    #[inline]
    pub fn passage_count(&self) -> usize {
        self.head.p
    }

    /// The stored code bytes of a slot, in place (`slot < n`, validated by
    /// every caller; `get` keeps a logic error from panicking).
    #[inline]
    fn code_bytes(&self, slot: usize) -> &[u8] {
        self.codes
            .get(self.head.code_range(slot))
            .unwrap_or_default()
    }

    fn code_at(&self, slot: usize) -> Vec<i8> {
        as_i8(self.code_bytes(slot))
    }

    /// The slot of a passage, if it has a vector.
    #[must_use]
    pub fn slot_of(&self, p: PassageOrd) -> Option<usize> {
        self.head.slot_of(p)
    }

    /// The code of a passage, if it has a vector.
    #[must_use]
    #[inline]
    pub fn code(&self, p: PassageOrd) -> Option<Vec<i8>> {
        self.slot_of(p).map(|s| self.code_at(s))
    }

    /// The passage of a slot.
    #[must_use]
    #[inline]
    pub fn passage_at(&self, slot: usize) -> Option<PassageOrd> {
        self.head.passage_at(slot)
    }

    /// The centroid codes (empty when flat).
    #[must_use]
    #[inline]
    pub fn centroids(&self) -> Vec<i8> {
        as_i8(&self.head.cent)
    }

    /// The slots of list `j`.
    #[must_use]
    #[inline]
    pub fn list_slots(&self, j: usize) -> std::ops::Range<usize> {
        self.head.list_slots(j)
    }

    /// Searches one segment (spec 04 §8.3) and returns the best
    /// `candidate_count` eligible passages by `(score desc, version_id asc,
    /// seq asc)`. `passage_ids` maps a passage to its `(version_id, seq)`.
    ///
    /// [`Self::search_with_stats`] without the statistics.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn search(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<Vec<VectorHit>> {
        let res =
            self.search_with_stats(query_code, eligible, candidate_count, options, passage_ids)?;
        Ok(res.hits)
    }

    /// [`Self::search`], also reporting how many IVF lists were probed: 0
    /// for a flat sidecar or an exact scan, else the effective `nprobe`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn search_with_stats(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        self.head.check_query(query_code)?;
        let plan = self
            .head
            .plan(query_code, eligible, candidate_count, options);
        self.head.search(
            &plan,
            query_code,
            eligible,
            candidate_count,
            passage_ids,
            |slot| Ok(self.code_bytes(slot)),
        )
    }
}

/// A vector sidecar whose `codes` section may stay in the file
/// ([`crate::lazy`]): `meta`, `pord`, `slot`, `cent` and `loff` are
/// resident, and a search range-reads the codes of the slots it scores (the
/// eligible slots of the probed IVF lists, or of the exact scan).
///
/// A search is three calls: [`Self::plan`] decides which slots it scores,
/// [`Self::plan_fetch_ranges`] names the file ranges holding their codes,
/// and, once the caller has fetched them, [`Self::search_planned`] scores
/// over those bytes. One plan drives both the fetch and the scoring, and
/// the scoring is [`VectorSidecar`]'s, so results are identical to a
/// whole-file search. [`Self::search_fetch_ranges`] and
/// [`Self::search_with_stats`] do the same, each making its own plan.
///
/// Opening validates the resident sections fully, but of a remote `codes`
/// only its length: a malformed code (the value -128) is detected when a
/// search scores it, and codes no search reads are never examined. That is
/// safe, as every byte a caller fetches has already been checked against
/// the file's manifest SHA-256 (through per-block digests), so a code that
/// is never read cannot affect any result.
#[derive(Clone, Debug)]
pub struct LazyVectorSidecar {
    head: VectorHead,
    codes: Section,
}

impl LazyVectorSidecar {
    /// A reader over a partially resident container. Every section but
    /// `codes` must be resident; `codes` may be.
    ///
    /// # Errors
    ///
    /// `corrupt` when the container is of another kind, a needed section
    /// is not resident, or any section fails validation.
    pub fn from_sections(s: &NrmxSections) -> Result<Self> {
        s.expect_kind(SidecarKind::Vector)?;
        let codes = s.section("codes")?;
        let resident_codes = match &codes {
            Section::Resident(b) => Some(&b[..]),
            Section::Remote { .. } => None,
        };
        let head = VectorHead::validate(
            &s.resident("meta")?,
            s.resident("pord")?,
            codes.len(),
            resident_codes,
            s.resident("slot")?,
            s.resident("cent")?,
            s.resident("loff")?,
        )?;
        Ok(Self { head, codes })
    }

    /// Opens and validates a whole file, every section resident.
    ///
    /// # Errors
    ///
    /// As [`VectorSidecar::open`].
    pub fn open(bytes: impl Into<Bytes>) -> Result<Self> {
        Self::from_sections(&NrmxSections::open(bytes)?)
    }

    /// The space parameters stored in `meta`.
    #[must_use]
    #[inline]
    pub fn space(&self) -> VectorSpaceParams {
        self.head.space
    }

    /// `n`: passages with a vector.
    #[must_use]
    #[inline]
    pub fn len(&self) -> usize {
        self.head.n
    }

    /// True if no passage has a vector.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.head.n == 0
    }

    /// `k`: the number of IVF lists (0 for flat).
    #[must_use]
    #[inline]
    pub fn list_count(&self) -> usize {
        self.head.k
    }

    /// `P`: passages in the segment.
    #[must_use]
    #[inline]
    pub fn passage_count(&self) -> usize {
        self.head.p
    }

    /// The bytes held in memory.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        let h = &self.head;
        [&h.pord, &h.slot, &h.cent, &h.loff]
            .iter()
            .map(|b| to_u64(b.len()))
            .sum::<u64>()
            + 32
            + self.codes.resident_len()
    }

    /// Plans one search (spec 04 §8.3) from resident sections only: an
    /// exact scan when the sidecar is flat, when asked, or when at most
    /// `options.exact_threshold` eligible passages have a vector; else the
    /// best `nprobe` IVF lists by centroid score. This is the CPU-heavy part
    /// of a search that needs no fetched byte.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components.
    pub fn plan(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> Result<VectorSearchPlan> {
        self.head.check_query(query_code)?;
        Ok(VectorSearchPlan {
            slots: self
                .head
                .plan(query_code, eligible, candidate_count, options),
            candidate_count,
        })
    }

    /// The file ranges [`Self::search_planned`] reads for `plan`: the codes
    /// of every slot it scores, adjacent slots merged. Empty when `codes` is
    /// resident.
    ///
    /// # Errors
    ///
    /// `corrupt` when a slot's code lies outside `codes`.
    pub fn plan_fetch_ranges(
        &self,
        plan: &VectorSearchPlan,
        eligible: &RoaringBitmap,
    ) -> Result<Vec<std::ops::Range<u64>>> {
        if matches!(self.codes, Section::Resident(_)) {
            return Ok(Vec::new());
        }
        let mut out: Vec<std::ops::Range<u64>> = Vec::new();
        self.head.for_each_slot(&plan.slots, eligible, |slot| {
            if let Some(r) = self.codes.fetch_range(self.head.code_range(slot))? {
                match out.last_mut() {
                    Some(last) if last.end == r.start => last.end = r.end,
                    _ => out.push(r),
                }
            }
            Ok(())
        })?;
        Ok(out)
    }

    /// Runs a planned search: scores the slots of `plan`, reading a remote
    /// `codes` section from `fetched` (the ranges of
    /// [`Self::plan_fetch_ranges`], verified by the caller), and keeps the
    /// best `candidate_count` hits as [`VectorSidecar::search`] does.
    /// `query_code` and `eligible` must be those the plan was made with.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components;
    /// `corrupt` when a needed code was not fetched, or a scored code is
    /// outside the SQ8 range.
    pub fn search_planned(
        &self,
        plan: &VectorSearchPlan,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        fetched: &FetchedRanges,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        self.head.check_query(query_code)?;
        let remote = matches!(self.codes, Section::Remote { .. });
        self.head.search(
            &plan.slots,
            query_code,
            eligible,
            plan.candidate_count,
            passage_ids,
            |slot| {
                let code = self.codes.get(self.head.code_range(slot), fetched)?;
                if remote && code.contains(&SQ8_CODE_NEVER_WRITTEN) {
                    return Err(corrupt("vector code -128 is outside the SQ8 range"));
                }
                Ok(code)
            },
        )
    }

    /// The file ranges [`Self::search_with_stats`] reads for the same
    /// arguments ([`Self::plan`], then [`Self::plan_fetch_ranges`]). Empty
    /// when `codes` is resident, or when the arguments are invalid (the
    /// search reports the error).
    ///
    /// # Errors
    ///
    /// `corrupt` when a slot's code lies outside `codes`.
    pub fn search_fetch_ranges(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
    ) -> Result<Vec<std::ops::Range<u64>>> {
        if matches!(self.codes, Section::Resident(_)) {
            return Ok(Vec::new());
        }
        let Ok(plan) = self.plan(query_code, eligible, candidate_count, options) else {
            return Ok(Vec::new());
        };
        self.plan_fetch_ranges(&plan, eligible)
    }

    /// [`VectorSidecar::search_with_stats`], reading the codes of a remote
    /// `codes` section from `fetched` (the ranges of
    /// [`Self::search_fetch_ranges`], verified by the caller):
    /// [`Self::plan`], then [`Self::search_planned`].
    ///
    /// # Errors
    ///
    /// `invalid_request` when `query_code` does not have `dim` components;
    /// `corrupt` when a needed code was not fetched, or a scored code is
    /// outside the SQ8 range.
    pub fn search_with_stats(
        &self,
        query_code: &[i8],
        eligible: &RoaringBitmap,
        candidate_count: usize,
        options: VectorSearchOptions,
        fetched: &FetchedRanges,
        passage_ids: impl Fn(PassageOrd) -> (VersionId, u32),
    ) -> Result<VectorSearchResult> {
        let plan = self.plan(query_code, eligible, candidate_count, options)?;
        self.search_planned(&plan, query_code, eligible, fetched, passage_ids)
    }
}

/// The result order of a search: `(score desc, version_id asc, seq asc,
/// passage asc)`.
#[inline]
fn hit_order(a: &VectorHit, b: &VectorHit) -> std::cmp::Ordering {
    b.score
        .cmp(&a.score)
        .then(a.version_id.cmp(&b.version_id))
        .then(a.seq.cmp(&b.seq))
        .then(a.passage.cmp(&b.passage))
}

/// Keeps the `k` smallest elements of `v` under `cmp`, sorted. For a total
/// order this equals `v.sort_unstable_by(cmp); v.truncate(k)`, in
/// `O(n + k log k)` instead of `O(n log n)`.
fn top_k_sorted<T>(v: &mut Vec<T>, k: usize, mut cmp: impl FnMut(&T, &T) -> std::cmp::Ordering) {
    if k == 0 {
        v.clear();
        return;
    }
    if v.len() > k {
        v.select_nth_unstable_by(k - 1, &mut cmp);
        v.truncate(k);
    }
    v.sort_unstable_by(cmp);
}

/// The result of [`VectorSidecar::search_with_stats`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSearchResult {
    /// The best hits, as [`VectorSidecar::search`] returns them.
    pub hits: Vec<VectorHit>,
    /// IVF lists probed: 0 for a flat sidecar or an exact scan.
    pub lists_probed: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_arith::hash::sha256;
    use normadb_arith::vector::auto_clip;

    fn space(dim: u32) -> VectorSpaceParams {
        VectorSpaceParams {
            dim,
            clip: auto_clip(dim),
            metric: VectorMetric::Cosine,
        }
    }

    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    /// `n` random codes over `p` passages (every 5th passage has none).
    fn data(n_passages: u32, dim: usize, seed: u64) -> Vec<(PassageOrd, Vec<i8>)> {
        let mut s = seed;
        (0..n_passages)
            .filter(|p| p % 5 != 3)
            .map(|p| {
                let c = (0..dim)
                    .map(|_| i8::try_from(i64::try_from(lcg(&mut s) % 255).unwrap() - 127).unwrap())
                    .collect();
                (PassageOrd::new(p), c)
            })
            .collect()
    }

    /// `version_id` = p / 3 + 1, seq = p % 3: ties exercise both keys.
    fn ids(p: PassageOrd) -> (VersionId, u32) {
        (
            VersionId::new(u64::from(p.get() / 3) + 1).unwrap(),
            p.get() % 3,
        )
    }

    fn brute(v: &[(PassageOrd, Vec<i8>)], q: &[i8], g: &RoaringBitmap, c: usize) -> Vec<VectorHit> {
        let mut hits: Vec<VectorHit> = v
            .iter()
            .filter(|(p, _)| g.contains(p.get()))
            .map(|(p, code)| {
                let (version_id, seq) = ids(*p);
                VectorHit {
                    passage: *p,
                    version_id,
                    seq,
                    score: dot_i8(q, code),
                }
            })
            .collect();
        hits.sort_by(|a, b| {
            b.score
                .cmp(&a.score)
                .then(a.version_id.cmp(&b.version_id))
                .then(a.seq.cmp(&b.seq))
        });
        hits.truncate(c);
        hits
    }

    #[test]
    fn k_rule() {
        assert_eq!(ivf_k(0), 64);
        assert_eq!(ivf_k(512), 64);
        assert_eq!(ivf_k(65_536), 256);
        assert_eq!(ivf_k(65_537), 256);
        assert_eq!(ivf_k(70_000), 512);
        assert_eq!(ivf_k(usize::MAX), 65_536);
    }

    #[test]
    fn meta_layout_and_flat_mode() {
        let v = data(100, 16, 1);
        let f = build_vector(ContainerParams::default(), space(16), 100, &v).unwrap();
        let r = NrmxReader::open(f.clone()).unwrap();
        let meta = r.section("meta").unwrap();
        assert_eq!(meta.len(), 32);
        assert_eq!(rd_u32(&meta, 0), 16);
        assert_eq!(rd_u32(&meta, 4), 80);
        assert_eq!(rd_u32(&meta, 8), 0);
        assert_eq!(&meta[12..16], &auto_clip(16).to_le_bytes());
        assert_eq!(meta[16], 0);
        assert!(r.section("cent").unwrap().is_empty());
        assert!(r.section("loff").unwrap().is_empty());
        let s = VectorSidecar::open(f).unwrap();
        assert_eq!(s.list_count(), 0);
        assert_eq!(s.slot_of(PassageOrd::new(3)), None);
        assert_eq!(s.slot_of(PassageOrd::new(4)), Some(3));
        assert_eq!(s.code(PassageOrd::new(4)).unwrap(), v[3].1);
        assert!((1..s.len()).all(|i| s.passage_at(i - 1) < s.passage_at(i)));
    }

    #[test]
    fn flat_search_matches_brute_force_and_breaks_ties() {
        let mut v = data(300, 8, 2);
        for item in v.iter_mut().take(12) {
            item.1 = vec![127; 8];
        }
        let f = build_vector(ContainerParams::default(), space(8), 300, &v).unwrap();
        let s = VectorSidecar::open(f).unwrap();
        let q = vec![127i8; 8];
        let mut g = RoaringBitmap::new();
        g.insert_range(0..300);
        let got = s
            .search(&q, &g, 40, VectorSearchOptions::default(), ids)
            .unwrap();
        assert_eq!(got, brute(&v, &q, &g, 40));
        let ties: Vec<VectorHit> = got.iter().filter(|h| h.score == 129_032).copied().collect();
        assert_eq!(ties.len(), 12);
        assert!(ties
            .windows(2)
            .all(|w| (w[0].version_id, w[0].seq) < (w[1].version_id, w[1].seq)));
        let g2: RoaringBitmap = (0..300).filter(|p| p % 2 == 0).collect();
        let got2 = s
            .search(&q, &g2, 1000, VectorSearchOptions::default(), ids)
            .unwrap();
        assert_eq!(got2, brute(&v, &q, &g2, 1000));
        assert!(got2.iter().all(|h| h.passage.get() % 2 == 0));
        assert!(s
            .search(&q[..3], &g, 1, VectorSearchOptions::default(), ids)
            .is_err());
    }

    #[test]
    fn ivf_training_is_deterministic() {
        let v = data(640, 8, 3);
        assert_eq!(v.len(), 512);
        let build = |v: &[(PassageOrd, Vec<i8>)]| {
            build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, v, 256)
                .unwrap()
        };
        let a = build(&v);
        let mut shuffled = v.clone();
        shuffled.reverse();
        shuffled.swap(3, 100);
        assert_eq!(sha256(&a), sha256(&build(&shuffled)));
        let s = VectorSidecar::open(a).unwrap();
        assert_eq!(s.list_count(), 64);
        let cent = s.centroids();
        assert_eq!(
            cent,
            train_ivf(&v.iter().flat_map(|x| x.1.clone()).collect::<Vec<_>>(), 8).unwrap()
        );
        let mut total = 0;
        for j in 0..64 {
            let slots = s.list_slots(j);
            total += slots.len();
            let mut prev = None;
            for sl in slots {
                let p = s.passage_at(sl).unwrap();
                assert!(prev < Some(p));
                prev = Some(p);
                assert_eq!(best_centroid(&s.code(p).unwrap(), &cent, 8), j);
            }
        }
        assert_eq!(total, 512);
        let flat = VectorSidecar::open(
            build_vector(ContainerParams::default(), space(8), 640, &v).unwrap(),
        )
        .unwrap();
        assert_eq!(flat.list_count(), 0);
    }

    #[test]
    fn ivf_search() {
        let v = data(640, 8, 4);
        let f = build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 1)
            .unwrap();
        let s = VectorSidecar::open(f).unwrap();
        let mut g = RoaringBitmap::new();
        g.insert_range(0..640);
        let q: Vec<i8> = v[17].1.clone();
        let want = brute(&v, &q, &g, 25);
        let exact = VectorSearchOptions {
            exact_mode: true,
            exact_threshold: 0,
            nprobe: None,
        };
        assert_eq!(s.search(&q, &g, 25, exact, ids).unwrap(), want);
        assert_eq!(
            s.search(&q, &g, 25, VectorSearchOptions::default(), ids)
                .unwrap(),
            want
        );
        let all = VectorSearchOptions {
            exact_mode: false,
            exact_threshold: 0,
            nprobe: Some(64),
        };
        assert_eq!(s.search(&q, &g, 25, all, ids).unwrap(), want);
        let approx = VectorSearchOptions {
            exact_mode: false,
            exact_threshold: 0,
            nprobe: None,
        };
        let a1 = s.search(&q, &g, 25, approx, ids).unwrap();
        let a2 = s.search(&q, &g, 25, approx, ids).unwrap();
        assert_eq!(a1, a2);
        assert!(a1.windows(2).all(|w| w[0].score >= w[1].score));
        let probed: usize = {
            let cent = s.centroids();
            let mut l: Vec<(i32, usize)> = cent
                .chunks_exact(8)
                .enumerate()
                .map(|(j, c)| (dot_i8(&q, c), j))
                .collect();
            l.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            l.iter().take(8).map(|&(_, j)| s.list_slots(j).len()).sum()
        };
        assert_eq!(a1.len(), probed.min(25));
        let g2: RoaringBitmap = (0..640).filter(|p| p % 3 == 0).collect();
        let a3 = s.search(&q, &g2, 1000, approx, ids).unwrap();
        assert!(a3.iter().all(|h| h.passage.get() % 3 == 0));
    }

    /// A lazy search (codes range-read) returns exactly the whole-file
    /// search, flat and IVF, for every option, eligibility and candidate
    /// count; it reads only the codes it scores, and rejects a missing or
    /// out-of-range fetched code as `corrupt`.
    #[test]
    fn lazy_search_equals_whole_file_search() {
        use crate::lazy::testing::{assert_unfetched, fetch, lazy_sections};
        let v = data(900, 12, 7);
        for threshold in [1usize, IVF_THRESHOLD] {
            let f = build_vector_with_ivf_threshold(
                ContainerParams::default(),
                space(12),
                900,
                &v,
                threshold,
            )
            .unwrap();
            let whole = VectorSidecar::open(f.clone()).unwrap();
            let lazy = LazyVectorSidecar::from_sections(&lazy_sections(&f)).unwrap();
            let resident = LazyVectorSidecar::open(f.clone()).unwrap();
            assert_eq!(lazy.list_count(), whole.list_count());
            assert!(lazy.resident_bytes() < to_u64(f.len()));
            let codes_len = to_u64(whole.len() * 12);
            let mut seed = 11u64;
            let mut gap_bytes_checked = 0usize;
            for round in 0..40usize {
                let q: Vec<i8> = v[(lcg(&mut seed) as usize) % v.len()].1.clone();
                let g: RoaringBitmap = (0..900u32)
                    .filter(|p| {
                        (u64::from(*p) + lcg(&mut seed)).is_multiple_of(to_u64(round) % 4 + 1)
                    })
                    .collect();
                let options = VectorSearchOptions {
                    exact_mode: round % 5 == 0,
                    exact_threshold: [0, 50, 8192][round % 3],
                    nprobe: [None, Some(1), Some(3), Some(1000)][round % 4],
                };
                let cand = [0usize, 1, 10, 2000][round % 4];
                let want = whole.search_with_stats(&q, &g, cand, options, ids).unwrap();
                let ranges = lazy.search_fetch_ranges(&q, &g, cand, options).unwrap();
                let fetched_bytes: u64 = ranges.iter().map(|r| r.end - r.start).sum();
                assert!(fetched_bytes <= codes_len);
                if want.lists_probed > 0 && options.nprobe == Some(1) {
                    assert!(fetched_bytes < codes_len, "round {round}");
                }
                let fetched = fetch(&f, ranges.clone());
                let got = lazy
                    .search_with_stats(&q, &g, cand, options, &fetched, ids)
                    .unwrap();
                assert_eq!(got, want, "threshold {threshold}, round {round}");
                let plan = lazy.plan(&q, &g, cand, options).unwrap();
                assert_eq!(plan.lists_probed(), want.lists_probed);
                assert_eq!(lazy.plan_fetch_ranges(&plan, &g).unwrap(), ranges);
                assert_eq!(
                    lazy.search_planned(&plan, &q, &g, &fetched, ids).unwrap(),
                    want
                );
                assert!(resident
                    .search_fetch_ranges(&q, &g, cand, options)
                    .unwrap()
                    .is_empty());
                assert_eq!(
                    resident
                        .search_with_stats(&q, &g, cand, options, &FetchedRanges::new(), ids)
                        .unwrap(),
                    want
                );
                if !want.hits.is_empty() {
                    assert_unfetched(|| {
                        lazy.search_with_stats(&q, &g, cand, options, &FetchedRanges::new(), ids)
                    });
                    let pieces: Vec<_> = fetched
                        .pieces()
                        .enumerate()
                        .map(|(i, (s, b))| {
                            let mut b = b.to_vec();
                            if i == 0 {
                                b[0] = 0x80;
                            }
                            (s..s + to_u64(b.len()), Bytes::from(b))
                        })
                        .collect();
                    let bad = FetchedRanges::from_pieces(pieces).unwrap();
                    let err = lazy
                        .search_with_stats(&q, &g, cand, options, &bad, ids)
                        .unwrap_err();
                    assert_eq!(err.code(), normadb_types::ErrorCode::Corrupt);
                    let filler = fetched.pieces().find_map(|(s, b)| {
                        (s..s + to_u64(b.len())).find(|x| !ranges.iter().any(|r| r.contains(x)))
                    });
                    if let Some(at) = filler {
                        let pieces: Vec<_> = fetched
                            .pieces()
                            .map(|(s, b)| {
                                let mut b = b.to_vec();
                                let r = s..s + to_u64(b.len());
                                if r.contains(&at) {
                                    b[(at - s) as usize] = 0x80;
                                }
                                (r, Bytes::from(b))
                            })
                            .collect();
                        let gap = FetchedRanges::from_pieces(pieces).unwrap();
                        let got = lazy
                            .search_with_stats(&q, &g, cand, options, &gap, ids)
                            .unwrap();
                        assert_eq!(got, want, "threshold {threshold}, round {round}");
                        gap_bytes_checked += 1;
                    }
                }
            }
            assert!(gap_bytes_checked > 0, "no coalescing gap exercised");
            let g: RoaringBitmap = (0..900).collect();
            let opts = VectorSearchOptions::default();
            assert!(lazy
                .search_fetch_ranges(&[1; 3], &g, 5, opts)
                .unwrap()
                .is_empty());
            assert_eq!(
                lazy.search_with_stats(&[1; 3], &g, 5, opts, &FetchedRanges::new(), ids)
                    .unwrap_err()
                    .code(),
                normadb_types::ErrorCode::InvalidRequest
            );
        }
    }

    #[test]
    fn rejects_bad_input() {
        let v = vec![
            (PassageOrd::new(0), vec![1i8; 4]),
            (PassageOrd::new(0), vec![2i8; 4]),
        ];
        assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
        let v = vec![(PassageOrd::new(5), vec![1i8; 4])];
        assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
        let v = vec![(PassageOrd::new(0), vec![1i8; 3])];
        assert!(build_vector(ContainerParams::default(), space(4), 2, &v).is_err());
    }

    #[test]
    fn empty_space() {
        let f = build_vector(ContainerParams::default(), space(4), 3, &[]).unwrap();
        let s = VectorSidecar::open(f).unwrap();
        assert!(s.is_empty());
        let g: RoaringBitmap = (0..3).collect();
        assert!(s
            .search(&[0; 4], &g, 5, VectorSearchOptions::default(), ids)
            .unwrap()
            .is_empty());
    }

    fn pool(threads: usize) -> rayon::ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap()
    }

    #[test]
    fn ivf_is_identical_across_thread_counts() {
        let v = data(2560, 24, 11);
        let codes: Vec<i8> = v.iter().flat_map(|x| x.1.clone()).collect();
        let run = |threads: usize| {
            pool(threads).install(|| {
                let cent = train_ivf(&codes, 24).unwrap();
                let file = build_vector_with_ivf_threshold(
                    ContainerParams::default(),
                    space(24),
                    2560,
                    &v,
                    1,
                )
                .unwrap();
                (cent, file)
            })
        };
        let (c1, f1) = run(1);
        for threads in [2, 3, 8] {
            let (c, f) = run(threads);
            assert_eq!(c, c1, "{threads} threads");
            assert_eq!(f, f1, "{threads} threads");
        }
        assert_eq!(VectorSidecar::open(f1).unwrap().centroids(), c1);
    }

    #[test]
    fn search_reports_lists_probed() {
        let v = data(640, 8, 4);
        let ivf = VectorSidecar::open(
            build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 1)
                .unwrap(),
        )
        .unwrap();
        let flat = VectorSidecar::open(
            build_vector(ContainerParams::default(), space(8), 640, &v).unwrap(),
        )
        .unwrap();
        let q = v[17].1.clone();
        let all: RoaringBitmap = (0..640).collect();
        let few: RoaringBitmap = (0..10).collect();
        let opts = |exact_mode, exact_threshold, nprobe| VectorSearchOptions {
            exact_mode,
            exact_threshold,
            nprobe,
        };
        let probed = |s: &VectorSidecar, g: &RoaringBitmap, o: VectorSearchOptions| {
            let r = s.search_with_stats(&q, g, 25, o, ids).unwrap();
            assert_eq!(r.hits, s.search(&q, g, 25, o, ids).unwrap());
            r.lists_probed
        };
        assert_eq!(probed(&flat, &all, opts(false, 0, None)), 0);
        assert_eq!(probed(&ivf, &all, opts(true, 0, None)), 0);
        assert_eq!(probed(&ivf, &all, VectorSearchOptions::default()), 0);
        assert_eq!(probed(&ivf, &few, opts(false, 10, None)), 0);
        assert_eq!(probed(&ivf, &few, opts(false, 8, None)), 0);
        assert_eq!(probed(&ivf, &few, opts(false, 7, None)), 8);
        assert_eq!(probed(&ivf, &all, opts(false, 0, None)), 8);
        assert_eq!(probed(&ivf, &all, opts(false, 0, Some(3))), 3);
        assert_eq!(probed(&ivf, &all, opts(false, 0, Some(0))), 1);
        assert_eq!(probed(&ivf, &all, opts(false, 0, Some(1000))), 64);
        let r = ivf
            .search_with_stats(&q, &all, 0, opts(false, 0, None), ids)
            .unwrap();
        assert_eq!((r.hits.len(), r.lists_probed), (0, 0));
    }

    #[test]
    fn top_k_selection_equals_full_sort_and_truncate() {
        let mut st = 7u64;
        for n in [0usize, 1, 2, 5, 64, 300] {
            let hits: Vec<VectorHit> = (0..n)
                .map(|i| {
                    let p = PassageOrd::new(i as u32);
                    let (version_id, seq) = ids(p);
                    VectorHit {
                        passage: p,
                        version_id,
                        seq,
                        score: (lcg(&mut st) % 7) as i32 - 3,
                    }
                })
                .collect();
            for k in [0usize, 1, 2, 3, n / 2, n, n + 5] {
                let mut want = hits.clone();
                want.sort_unstable_by(hit_order);
                want.truncate(k);
                let mut got = hits.clone();
                top_k_sorted(&mut got, k, hit_order);
                assert_eq!(got, want, "n = {n}, k = {k}");
            }
        }
    }

    fn assert_same_file(got: &StreamedFile, want: &[u8]) {
        assert_eq!(got.size(), want.len() as u64);
        assert_eq!(got.sha256(), sha256(want));
        assert_eq!(got.read_to_vec().unwrap(), want);
    }

    fn try_stream<S: VectorCodeSource + ?Sized>(
        source: &S,
        dim: u32,
        passages: u32,
        threshold: usize,
        bucket_bytes: usize,
    ) -> Result<StreamedFile> {
        stream_vector(
            ContainerParams::default(),
            space(dim),
            passages,
            source,
            &TempLocation::system(),
            threshold,
            bucket_bytes,
        )
    }

    #[test]
    fn streaming_flat_build_is_byte_identical() {
        for (passages, dim, seed) in [(640u32, 8usize, 3u64), (1, 3, 5), (97, 17, 9)] {
            let mut v = data(passages, dim, seed);
            for trim in [0usize, 3] {
                v.truncate(v.len() - trim.min(v.len()));
                let want =
                    build_vector(ContainerParams::default(), space(dim as u32), passages, &v)
                        .unwrap();
                let got = build_vector_streaming(
                    ContainerParams::default(),
                    space(dim as u32),
                    passages,
                    v.as_slice(),
                    &TempLocation::system(),
                )
                .unwrap();
                assert_same_file(&got, &want);
            }
        }
        let none: Vec<(PassageOrd, Vec<i8>)> = Vec::new();
        for passages in [0u32, 5] {
            let want = build_vector(ContainerParams::default(), space(4), passages, &none).unwrap();
            let got = try_stream(
                none.as_slice(),
                4,
                passages,
                IVF_THRESHOLD,
                SPILL_BUCKET_BYTES,
            )
            .unwrap();
            assert_same_file(&got, &want);
        }
    }

    #[test]
    fn streaming_ivf_build_is_byte_identical_across_threads_and_buckets() {
        let v = data(2560, 24, 11);
        let want =
            build_vector_with_ivf_threshold(ContainerParams::default(), space(24), 2560, &v, 1)
                .unwrap();
        for threads in [1, 8] {
            for bucket_bytes in [SPILL_BUCKET_BYTES, 4096, 1] {
                let got = pool(threads)
                    .install(|| try_stream(v.as_slice(), 24, 2560, 1, bucket_bytes))
                    .unwrap();
                assert_same_file(&got, &want);
            }
        }
        let mut tail = v;
        tail.truncate(tail.len() - 7);
        let want =
            build_vector_with_ivf_threshold(ContainerParams::default(), space(24), 2560, &tail, 1)
                .unwrap();
        let got = try_stream(tail.as_slice(), 24, 2560, 1, 512).unwrap();
        assert_same_file(&got, &want);
        let s = VectorSidecar::open(got.read_to_vec().unwrap()).unwrap();
        assert_eq!(s.list_count(), 64);
        assert_eq!(s.len(), tail.len());

        let v = data(640, 8, 3);
        let want =
            build_vector_with_ivf_threshold(ContainerParams::default(), space(8), 640, &v, 256)
                .unwrap();
        let got = try_stream(v.as_slice(), 8, 640, 256, 2048).unwrap();
        assert_same_file(&got, &want);
    }

    #[test]
    fn positional_ivf_sample_matches_the_spec_formula() {
        assert_eq!(ivf_sample_len(10), 10);
        assert_eq!(ivf_sample_len(IVF_SAMPLE_MAX), IVF_SAMPLE_MAX);
        assert_eq!(ivf_sample_len(IVF_SAMPLE_MAX + 1), IVF_SAMPLE_MAX);
        assert_eq!(ivf_sample_position(7, 100), 7);
        assert_eq!(ivf_sample_position(7, IVF_SAMPLE_MAX), 7);
        for n in [IVF_SAMPLE_MAX + 1, 1_000_003, 50_000_000] {
            let mut prev = None;
            for i in 0..IVF_SAMPLE_MAX {
                let p = ivf_sample_position(i, n);
                assert_eq!(
                    p as u128,
                    i as u128 * n as u128 / IVF_SAMPLE_MAX as u128,
                    "i = {i}, n = {n}"
                );
                assert!(p < n);
                assert!(prev < Some(p));
                prev = Some(p);
            }
        }

        let n = IVF_SAMPLE_MAX + 12_345;
        let dim = 2;
        let v: Vec<(PassageOrd, Vec<i8>)> = (0..n)
            .map(|i| {
                let a = i8::try_from((i % 250) as i64 - 125).unwrap();
                let b = i8::try_from((i % 13) as i64).unwrap();
                (PassageOrd::new(i as u32), vec![a, b])
            })
            .collect();
        let codes: Vec<i8> = v.iter().flat_map(|x| x.1.clone()).collect();
        let want = gather_ivf_sample(&codes, dim).unwrap();
        assert_eq!(want.len(), IVF_SAMPLE_MAX * dim);
        let mut check = CodeCheck::new(dim, n as u32, n);
        let got = collect_ivf_sample(v.as_slice(), &mut check).unwrap();
        assert_eq!(got, want);
        for i in [0usize, 1, 77, 131_072, IVF_SAMPLE_MAX - 1] {
            let p = i * n / IVF_SAMPLE_MAX;
            assert_eq!(
                &got[i * dim..(i + 1) * dim],
                v[p].1.as_slice(),
                "sample {i}"
            );
        }
        let small: Vec<i8> = codes[..1000 * dim].to_vec();
        assert_eq!(gather_ivf_sample(&small, dim).unwrap(), small);
    }

    struct Lying<'a> {
        codes: &'a [(PassageOrd, Vec<i8>)],
        len: usize,
    }

    impl VectorCodeSource for Lying<'_> {
        fn len(&self) -> usize {
            self.len
        }

        fn scan(&self, visit: &mut dyn FnMut(PassageOrd, &[i8]) -> Result<()>) -> Result<()> {
            self.codes.scan(visit)
        }
    }

    #[test]
    fn streaming_build_rejects_bad_sources() {
        let ok = data(64, 4, 1);
        for threshold in [1usize, IVF_THRESHOLD] {
            assert!(try_stream(ok.as_slice(), 4, 64, threshold, SPILL_BUCKET_BYTES).is_ok());
            let mut unsorted = ok.clone();
            unsorted.swap(0, 1);
            let mut duplicate = ok.clone();
            duplicate[1].0 = duplicate[0].0;
            let mut long = ok.clone();
            long[3].1.push(0);
            let mut min = ok.clone();
            min[2].1[0] = i8::MIN;
            for bad in [&unsorted, &duplicate, &long, &min] {
                assert!(try_stream(bad.as_slice(), 4, 64, threshold, SPILL_BUCKET_BYTES).is_err());
            }
            assert!(try_stream(ok.as_slice(), 4, 10, threshold, SPILL_BUCKET_BYTES).is_err());
            for len in [ok.len() - 1, ok.len() + 1] {
                let lying = Lying {
                    codes: ok.as_slice(),
                    len,
                };
                assert!(lying.len() != ok.len() && !lying.is_empty());
                assert!(try_stream(&lying, 4, 64, threshold, SPILL_BUCKET_BYTES).is_err());
            }
        }
        assert!(try_stream(ok.as_slice(), 0, 64, 1, SPILL_BUCKET_BYTES).is_err());
    }
}
