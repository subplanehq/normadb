use normadb_arith::vector::MAX_DIM;
use normadb_types::{PassageOrd, Result};
use rayon::prelude::*;

use crate::container::{ContainerParams, NrmxWriter, SidecarKind};
use crate::le::{invalid, to_u32, u32s, ux};

use super::ivf::{best_centroid, train_ivf};
use super::types::{VectorSpaceParams, IVF_PAR_CHUNK, IVF_THRESHOLD, NO_SLOT};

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

pub(super) fn check_space(space: &VectorSpaceParams) -> Result<usize> {
    let dim = ux(space.dim);
    if dim == 0 || dim > MAX_DIM {
        return Err(invalid(format!("vector dim {dim} out of range")));
    }
    if !(space.clip.is_finite() && space.clip > 0.0) {
        return Err(invalid("vector clip must be finite and positive"));
    }
    Ok(dim)
}

pub(super) fn vector_meta(space: &VectorSpaceParams, n: u32, k: usize) -> Result<Vec<u8>> {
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
pub(super) fn i8_bytes(codes: &[i8]) -> Vec<u8> {
    codes.iter().map(|&x| x.to_le_bytes()[0]).collect()
}
