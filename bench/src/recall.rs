use std::io::{ErrorKind, Read};
use std::path::Path;

use normadb_arith::vector::{auto_clip, dot_i8, quantize_sq8};
use normadb_sidecar::vector::train_ivf;
use serde::Serialize;

use crate::generator::{normal, normalize};
use crate::{BenchResult, Mix};

const TOP_K: usize = 10;
const VECTORS_PER_CLUSTER: usize = 40;
const CLUSTER_SPREAD: f64 = 1.0;
const MIN_NPROBE: usize = 8;
const MAX_NPROBE: usize = 256;
const NPROBE_DIVISOR: usize = 16;
const MAX_FILE_DIM: usize = 8_192;
const F32_BYTES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RecallSource {
    Seeded,
    File,
}

#[derive(Debug)]
pub(crate) struct RecallInput {
    pub(crate) source: RecallSource,
    pub(crate) dim: usize,
    pub(crate) data: Vec<Vec<f32>>,
    pub(crate) queries: Vec<Vec<f32>>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct RecallReport {
    pub(crate) source: RecallSource,
    pub(crate) dim: usize,
    pub(crate) vectors: usize,
    pub(crate) queries: usize,
    pub(crate) exact_recall_at_10: f64,
    pub(crate) ivf_recall_at_10: f64,
    pub(crate) ivf_lists: usize,
    pub(crate) nprobe: usize,
    pub(crate) full_scale_eligible: bool,
}

const FULL_SCALE_VECTORS: usize = 1_000_000;

#[must_use]
pub(crate) fn clustered(n: usize, queries: usize, dim: usize, seed: u64) -> RecallInput {
    let mut r = Mix(seed ^ 0x6245_C0A1_0000_0002);
    let clusters = (n / VECTORS_PER_CLUSTER).max(1);
    let centres: Vec<Vec<f64>> = (0..clusters)
        .map(|_| (0..dim).map(|_| normal(&mut r)).collect())
        .collect();
    let point = |r: &mut Mix, i: usize| {
        let v: Vec<f64> = centres
            .get(i % clusters)
            .map(|c| c.iter().map(|x| x + CLUSTER_SPREAD * normal(r)).collect())
            .unwrap_or_default();
        normalize(&v)
    };
    let data = (0..n).map(|i| point(&mut r, i)).collect();
    let queries = (0..queries).map(|i| point(&mut r, i * 7)).collect();
    RecallInput {
        source: RecallSource::Seeded,
        dim,
        data,
        queries,
    }
}

pub(crate) fn from_file(
    path: &Path,
    dim: usize,
    n: usize,
    queries: usize,
) -> BenchResult<RecallInput> {
    if dim == 0 || dim > MAX_FILE_DIM {
        return Err(format!("G2 embedding dimension {dim} is out of range").into());
    }
    let want = n.checked_add(queries).ok_or("G2 vector count overflow")?;
    let row_bytes = dim.checked_mul(F32_BYTES).ok_or("G2 row size overflow")?;
    let mut file = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut buf = vec![0u8; row_bytes];
    let mut rows = Vec::with_capacity(want);
    while rows.len() < want {
        match file.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let v = buf
            .chunks_exact(F32_BYTES)
            .map(|c| <[u8; F32_BYTES]>::try_from(c).map(|b| f64::from(f32::from_le_bytes(b))))
            .collect::<Result<Vec<f64>, _>>()?;
        rows.push(normalize(&v));
    }
    if rows.len() <= queries {
        return Err(format!(
            "{} holds {} vectors of dimension {dim}; G2 needs more than {queries}",
            path.display(),
            rows.len()
        )
        .into());
    }
    let data = rows.split_off(queries);
    Ok(RecallInput {
        source: RecallSource::File,
        dim,
        data,
        queries: rows,
    })
}

fn top_f64(scores: &[f64]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..scores.len()).collect();
    idx.sort_by(|&a, &b| {
        let sa = scores.get(a).copied().unwrap_or(f64::NEG_INFINITY);
        let sb = scores.get(b).copied().unwrap_or(f64::NEG_INFINITY);
        sb.total_cmp(&sa).then(a.cmp(&b))
    });
    idx.truncate(TOP_K);
    idx
}

fn top_scored(mut scored: Vec<(usize, i32)>, k: usize) -> Vec<usize> {
    scored.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    scored.truncate(k);
    scored.into_iter().map(|(i, _)| i).collect()
}

fn overlap(got: &[usize], want: &[usize]) -> usize {
    got.iter().filter(|g| want.contains(g)).count()
}

fn dot_f64(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum()
}

fn best_list(code: &[i8], centroids: &[i8], dim: usize) -> usize {
    let mut best = 0usize;
    let mut best_score = i32::MIN;
    for (j, c) in centroids.chunks_exact(dim).enumerate() {
        let s = dot_i8(code, c);
        if s > best_score {
            best = j;
            best_score = s;
        }
    }
    best
}

pub(crate) fn measure(input: &RecallInput) -> BenchResult<RecallReport> {
    let dim = input.dim;
    if dim == 0 || input.data.is_empty() || input.queries.is_empty() {
        return Err("G2 needs a positive dimension, data and queries".into());
    }
    let clip = auto_clip(u32::try_from(dim)?);
    let codes = input
        .data
        .iter()
        .map(|v| quantize_sq8(v, clip))
        .collect::<Result<Vec<Vec<i8>>, _>>()?;
    let centroids = train_ivf(&codes.concat(), dim)?;
    let lists_count = centroids.len() / dim;
    let mut lists: Vec<Vec<usize>> = vec![Vec::new(); lists_count];
    for (i, c) in codes.iter().enumerate() {
        if let Some(list) = lists.get_mut(best_list(c, &centroids, dim)) {
            list.push(i);
        }
    }
    let nprobe = (lists_count / NPROBE_DIVISOR)
        .clamp(MIN_NPROBE, MAX_NPROBE)
        .min(lists_count);
    let (mut exact_hits, mut ivf_hits) = (0usize, 0usize);
    for q in &input.queries {
        let truth: Vec<f64> = input.data.iter().map(|v| dot_f64(v, q)).collect();
        let want = top_f64(&truth);
        let qc = quantize_sq8(q, clip)?;
        let sq8: Vec<(usize, i32)> = codes
            .iter()
            .enumerate()
            .map(|(i, c)| (i, dot_i8(c, &qc)))
            .collect();
        exact_hits += overlap(&top_scored(sq8, TOP_K), &want);
        let list_scores: Vec<(usize, i32)> = centroids
            .chunks_exact(dim)
            .enumerate()
            .map(|(j, c)| (j, dot_i8(c, &qc)))
            .collect();
        let probed = top_scored(list_scores, nprobe);
        let candidates: Vec<(usize, i32)> = probed
            .iter()
            .filter_map(|&j| lists.get(j))
            .flatten()
            .filter_map(|&i| codes.get(i).map(|c| (i, dot_i8(c, &qc))))
            .collect();
        ivf_hits += overlap(&top_scored(candidates, TOP_K), &want);
    }
    let denominator = (input.queries.len() * TOP_K.min(input.data.len())) as f64;
    Ok(RecallReport {
        source: input.source,
        dim,
        vectors: input.data.len(),
        queries: input.queries.len(),
        exact_recall_at_10: exact_hits as f64 / denominator,
        ivf_recall_at_10: ivf_hits as f64 / denominator,
        ivf_lists: lists_count,
        nprobe,
        full_scale_eligible: input.source == RecallSource::File
            && input.data.len() >= FULL_SCALE_VECTORS,
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::{clustered, from_file, measure, BenchResult, RecallSource};

    #[test]
    fn seeded_sq8_recall_is_high() -> BenchResult<()> {
        let r = measure(&clustered(800, 20, 128, 11))?;
        assert_eq!(r.source, RecallSource::Seeded);
        assert!(r.exact_recall_at_10 >= 0.9, "{r:?}");
        assert!(r.ivf_recall_at_10 > 0.0, "{r:?}");
        assert!((1..=r.ivf_lists).contains(&r.nprobe));
        assert!(!r.full_scale_eligible);
        Ok(())
    }

    #[test]
    fn embeddings_file_round_trips() -> BenchResult<()> {
        let src = clustered(120, 10, 16, 3);
        let path =
            std::env::temp_dir().join(format!("normadb-bench-g2-{}.f32", std::process::id()));
        {
            let mut f = std::fs::File::create(&path)?;
            for v in src.queries.iter().chain(&src.data) {
                for x in v {
                    f.write_all(&x.to_le_bytes())?;
                }
            }
        }
        let read = from_file(&path, 16, 1_000, 10)?;
        std::fs::remove_file(&path)?;
        assert_eq!(read.source, RecallSource::File);
        assert_eq!(read.data.len(), 120);
        assert_eq!(read.queries.len(), 10);
        assert!(measure(&read)?.exact_recall_at_10 > 0.5);
        Ok(())
    }
}
