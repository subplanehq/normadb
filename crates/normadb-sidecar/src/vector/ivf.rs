use normadb_arith::int::{div_round_i64, isqrt_u64};
use normadb_arith::vector::dot_i8;
use normadb_types::Result;
use rayon::prelude::*;

use crate::le::{invalid, to_u64, ux};

use super::types::{IVF_ITERATIONS, IVF_MAX_K, IVF_MIN_K, IVF_PAR_CHUNK, IVF_SAMPLE_MAX};

/// `k` for `n` vectors: the smallest power of two not less than
/// `isqrt(n)`, clamped to `[64, 65536]`.
#[must_use]
pub(crate) fn ivf_k(n: usize) -> usize {
    let r = usize::try_from(isqrt_u64(to_u64(n))).unwrap_or(usize::MAX);
    r.checked_next_power_of_two()
        .unwrap_or(IVF_MAX_K)
        .clamp(IVF_MIN_K, IVF_MAX_K)
}

pub(super) fn best_centroid(v: &[i8], cent: &[i8], dim: usize) -> usize {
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
pub(crate) fn ivf_sample_position(i: usize, n: usize) -> usize {
    if n <= IVF_SAMPLE_MAX {
        return i;
    }
    let p = (to_u64(i) * to_u64(n)) / to_u64(IVF_SAMPLE_MAX);
    usize::try_from(p).unwrap_or(usize::MAX)
}

/// The number of IVF training samples among `n` vectors.
#[must_use]
pub(crate) fn ivf_sample_len(n: usize) -> usize {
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

pub(super) fn gather_ivf_sample(codes: &[i8], dim: usize) -> Result<Vec<i8>> {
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

pub(super) fn train_ivf_on_sample(codes: &[i8], dim: usize, k: usize) -> Result<Vec<i8>> {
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
