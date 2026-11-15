//! Arithmetic vectors (spec 09 §9 part 4): the tables of spec 09 §5, §6.3
//! and §7, and several thousand generated vectors pinned in
//! `vectors/arithmetic.json`.
//!
//! Every generated output is computed twice: by `normadb-arith` and by an
//! independent reference written here from the spec text (log2 by repeated
//! squaring, BM25 in `u128`, SQ8 per component, xxHash64 from its
//! definition, …). The two must agree, and both must equal the published
//! value.
#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "arithmetic vectors deliberately exercise narrowing casts on bounded values"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;

use normadb_arith::bloom::{bloom_bits_for, bloom_probes, BloomFilter, NUM_HASHES};
use normadb_arith::bm25::{bm25_idf_q, bm25_term_q, bm25_tfn_q, ln_q, log2_q, ONE_Q};
use normadb_arith::hash::{crc32c, sha256, xxhash64_seed0};
use normadb_arith::int::{div_floor_i64, div_round_i64, isqrt_u64};
use normadb_arith::roaring_canon::{deserialize_canonical_roaring, serialize_canonical_roaring};
use normadb_arith::rrf::rrf_channel_score;
use normadb_arith::vector::{auto_clip, dot_i8, quantize_sq8};
use normadb_conformance::vectors::check_vector_file;
use roaring::RoaringBitmap;
use serde_json::{json, Value};

const FILE: &str = "arithmetic.json";

/// `SplitMix64`: the suite's only source of "random" inputs.
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }
    fn i64_range(&mut self, lo: i64, hi: i64) -> i64 {
        let span = u128::try_from(i128::from(hi) - i128::from(lo) + 1).unwrap();
        let off = i128::try_from(u128::from(self.next()) % span).unwrap();
        i64::try_from(i128::from(lo) + off).unwrap()
    }
}

/// Spec 09 §6.1, literally.
fn ref_log2_q(x: u64) -> u64 {
    assert!(x >= ONE_Q);
    let n = 63 - u64::from(x.leading_zeros());
    let mut m = u128::from(x << (63 - n));
    let mut frac = 0u64;
    for i in 1..=32u64 {
        m = (m * m) >> 63;
        if m >= 1u128 << 64 {
            frac |= 1 << (32 - i);
            m >>= 1;
        }
    }
    ((n - 32) << 32) + frac
}

fn ref_ln_q(x: u64) -> u64 {
    ((u128::from(ref_log2_q(x)) * 2_977_044_472u128) >> 32) as u64
}

fn ref_idf_q(n: u64, df: u64) -> u64 {
    let ratio = ((u128::from(2 * n - 2 * df + 1)) << 32) / u128::from(2 * df + 1);
    ref_ln_q((u128::from(ONE_Q) + ratio) as u64)
}

fn ref_tfn_q(tf: u64, dl: u64, n: u64, l: u64, k1m: u64, bm: u64) -> u64 {
    let (tf, dl, n, l, k1m, bm) = (
        u128::from(tf),
        u128::from(dl),
        u128::from(n),
        u128::from(l),
        u128::from(k1m),
        u128::from(bm),
    );
    let mut d = tf << 32;
    d += ((k1m * (1000 - bm)) << 32) / 1_000_000;
    if l != 0 {
        d += ((k1m * bm * dl * n) << 32) / (1_000_000 * l);
    }
    (((tf * (k1m + 1000)) << 64) / (1000 * d)) as u64
}

fn ref_term_q(idf: u64, tfn: u64) -> u64 {
    ((u128::from(idf) * u128::from(tfn)) >> 32) as u64
}

fn ref_clip(dim: u32) -> f32 {
    4.0f32 / (dim as f32).sqrt()
}

fn ref_quantize(v: &[f32], clip: f32) -> Vec<i8> {
    let m = 127.0f32 / clip;
    v.iter()
        .map(|&x| {
            let p = x * m;
            let f = p.floor();
            let r = p - f;
            #[expect(clippy::float_cmp, reason = "`f` is integer-valued: exact parity test")]
            let odd = (f / 2.0).floor() * 2.0 != f;
            let mut q = if r > 0.5 || (r >= 0.5 && odd) {
                f + 1.0
            } else {
                f
            };
            q = q.clamp(-127.0, 127.0);
            q as i8
        })
        .collect()
}

fn ref_div_floor(a: i64, b: i64) -> i64 {
    let (a, b) = (i128::from(a), i128::from(b));
    let q = a / b;
    (if (a % b != 0) && ((a < 0) != (b < 0)) {
        q - 1
    } else {
        q
    }) as i64
}

fn ref_div_round(a: i64, b: i64) -> i64 {
    let (a, b) = (i128::from(a), i128::from(b));
    let s = a.signum();
    let q = (2 * a.abs() + b).div_euclid(2 * b);
    (s * q) as i64
}

fn ref_isqrt(n: u64) -> u64 {
    let mut x = n;
    let mut r = 0u64;
    let mut bit = 1u64 << 62;
    while bit > n {
        bit >>= 2;
    }
    while bit != 0 {
        if x >= r + bit {
            x -= r + bit;
            r = (r >> 1) + bit;
        } else {
            r >>= 1;
        }
        bit >>= 2;
    }
    r
}

/// xxHash64 with seed 0, from the reference algorithm description.
fn ref_xxh64(data: &[u8]) -> u64 {
    const P1: u64 = 0x9E37_79B1_85EB_CA87;
    const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
    const P3: u64 = 0x1656_67B1_9E37_79F9;
    const P4: u64 = 0x85EB_CA77_C2B2_AE63;
    const P5: u64 = 0x27D4_EB2F_1656_67C5;
    fn round(acc: u64, lane: u64) -> u64 {
        acc.wrapping_add(lane.wrapping_mul(P2))
            .rotate_left(31)
            .wrapping_mul(P1)
    }
    fn merge(acc: u64, v: u64) -> u64 {
        (acc ^ round(0, v)).wrapping_mul(P1).wrapping_add(P4)
    }
    let le64 = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
    let le32 = |b: &[u8]| u64::from(u32::from_le_bytes(b[..4].try_into().unwrap()));
    let len = data.len() as u64;
    let mut p = data;
    let mut h = if data.len() >= 32 {
        let mut v = [P1.wrapping_add(P2), P2, 0, 0u64.wrapping_sub(P1)];
        while p.len() >= 32 {
            for (i, lane) in v.iter_mut().enumerate() {
                *lane = round(*lane, le64(&p[i * 8..]));
            }
            p = &p[32..];
        }
        let mut h = v[0]
            .rotate_left(1)
            .wrapping_add(v[1].rotate_left(7))
            .wrapping_add(v[2].rotate_left(12))
            .wrapping_add(v[3].rotate_left(18));
        for lane in v {
            h = merge(h, lane);
        }
        h
    } else {
        P5
    };
    h = h.wrapping_add(len);
    while p.len() >= 8 {
        h ^= round(0, le64(p));
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        p = &p[8..];
    }
    if p.len() >= 4 {
        h ^= le32(p).wrapping_mul(P1);
        h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        p = &p[4..];
    }
    for &b in p {
        h ^= u64::from(b).wrapping_mul(P5);
        h = h.rotate_left(11).wrapping_mul(P1);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
}

fn ref_bloom_bits(n: u64) -> u64 {
    (n * 10).next_power_of_two().max(64)
}

fn ref_probes(key: &[u8], m: u64) -> Vec<u64> {
    let h = ref_xxh64(key);
    let (h1, h2) = (h & 0xFFFF_FFFF, h >> 32);
    (0..u64::from(NUM_HASHES))
        .map(|i| (h1 + i * h2) % m)
        .collect()
}

#[test]
fn spec_09_section_5_clip_table() {
    for (dim, value, bytes) in [
        (
            384u32,
            0.204_124_137_759_208_68f64,
            [0xeb, 0x05, 0x51, 0x3e],
        ),
        (768, 0.144_337_564_706_802_37, [0x3a, 0xcd, 0x13, 0x3e]),
        (1024, 0.125, [0x00, 0x00, 0x00, 0x3e]),
        (1536, 0.102_062_068_879_604_34, [0xeb, 0x05, 0xd1, 0x3d]),
    ] {
        let c = auto_clip(dim);
        assert_eq!(c.to_le_bytes(), bytes, "dim {dim}");
        assert_eq!(f64::from(c).to_bits(), value.to_bits(), "dim {dim}");
        assert_eq!(ref_clip(dim).to_le_bytes(), bytes);
    }
}

#[test]
fn spec_09_section_6_3_ln_table() {
    let one = ONE_Q;
    for (x, want) in [
        (one, 0u64),
        (2 * one, 2_977_044_472),
        (3 * one, 4_718_503_850),
        (10 * one, 9_889_527_671),
        (one + one / 2, 1_741_459_378),
        (1_000_001 * one, 59_337_170_322),
    ] {
        assert_eq!(ln_q(x).unwrap(), want, "ln_q({x})");
        assert_eq!(ref_ln_q(x), want, "reference ln_q({x})");
    }
}

#[test]
fn spec_09_section_6_3_bm25_table() {
    let (n, l, k1m, bm) = (1_000_000u64, 80_000_000u64, 1200u32, 750u32);
    for (df, tf, dl, idf, tfn, term) in [
        (
            1000u64,
            3u32,
            120u32,
            29_666_440_361u64,
            6_096_082_614u64,
            42_107_205_675u64,
        ),
        (1, 1, 80, 57_595_710_943, 4_294_967_296, 57_595_710_943),
        (500_000, 2, 40, 2_977_044_472, 6_871_947_674, 4_763_271_155),
    ] {
        assert_eq!(bm25_idf_q(n, df).unwrap(), idf, "idf df={df}");
        assert_eq!(
            bm25_tfn_q(tf, dl, n, l, k1m, bm).unwrap(),
            tfn,
            "tfn df={df}"
        );
        assert_eq!(bm25_term_q(idf, tfn).unwrap(), term, "term df={df}");
        assert_eq!(ref_idf_q(n, df), idf);
        assert_eq!(
            ref_tfn_q(
                u64::from(tf),
                u64::from(dl),
                n,
                l,
                u64::from(k1m),
                u64::from(bm)
            ),
            tfn
        );
        assert_eq!(ref_term_q(idf, tfn), term);
    }
}

#[test]
fn spec_09_section_7_rrf_table() {
    for (rank, want) in [
        (1u32, 70_409_299i64),
        (2, 69_273_666),
        (3, 68_174_084),
        (10, 61_356_675),
        (200, 16_519_104),
    ] {
        assert_eq!(rrf_channel_score(1, 60, rank).unwrap(), want);
        assert_eq!((1i64 << 32) / (60 + i64::from(rank)), want);
    }
}

#[test]
fn spec_09_section_2_hash_functions() {
    assert_eq!(
        sha256(b"abc").to_hex(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(xxhash64_seed0(b""), 0xEF46_DB37_51D8_E999);
    assert_eq!(xxhash64_seed0(b"abc"), 0x44BC_2CF5_AD77_0999);
    assert_eq!(ref_xxh64(b""), 0xEF46_DB37_51D8_E999);
    assert_eq!(ref_xxh64(b"abc"), 0x44BC_2CF5_AD77_0999);
}

#[test]
fn spec_09_section_4_integer_rules() {
    assert_eq!(div_floor_i64(-7, 2).unwrap(), -4);
    assert_eq!(div_floor_i64(7, -2).unwrap(), -4);
    assert_eq!(div_round_i64(5, 2).unwrap(), 3);
    assert_eq!(div_round_i64(-5, 2).unwrap(), -3);
    assert_eq!(div_round_i64(7, 3).unwrap(), 2);
    assert!(div_floor_i64(1, 0).is_err());
    assert!(div_floor_i64(i64::MIN, -1).is_err());
    assert_eq!(isqrt_u64(u64::MAX), 4_294_967_295);
    assert_eq!(isqrt_u64(24), 4);
    assert_eq!(isqrt_u64(25), 5);
    assert!(rrf_channel_score(i64::MAX, 60, 1).is_err());
}

fn bitmaps(g: &mut Mix) -> Vec<(String, RoaringBitmap)> {
    let mut out: Vec<(String, RoaringBitmap)> = vec![
        ("empty".into(), RoaringBitmap::new()),
        ("single_0".into(), RoaringBitmap::from_iter([0u32])),
        ("single_max".into(), RoaringBitmap::from_iter([u32::MAX])),
        ("run_0_9999".into(), (0u32..10_000).collect()),
        ("array_4096".into(), (0u32..4096).map(|i| i * 3).collect()),
        ("bitmap_4097".into(), (0u32..4097).map(|i| i * 3).collect()),
        ("evens_100000".into(), (0u32..100_000).step_by(2).collect()),
        (
            "two_runs".into(),
            (100u32..200).chain(70_000..70_500).collect(),
        ),
        (
            "keys_spread".into(),
            (0u32..64).map(|k| (k << 16) | (k * 7)).collect(),
        ),
    ];
    for i in 0..23 {
        let n = g.range(1, 9000);
        let hi = g.range(1, 1 << 20) as u32;
        let bm: RoaringBitmap = (0..n).map(|_| (g.next() as u32) % hi).collect();
        out.push((format!("random_{i}"), bm));
    }
    out
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one scenario per function keeps the published sequence readable"
)]
fn generated_vectors_match_reference_models_and_published_file() {
    let mut g = Mix(u64::from_be_bytes(*b"NORMADB1"));
    let mut gen: BTreeMap<&str, Vec<Value>> = BTreeMap::new();

    for i in 0..400u64 {
        let x = match i % 4 {
            0 => ONE_Q + g.below(ONE_Q),
            1 => ONE_Q.saturating_mul(g.range(1, 1 << 20)) + g.below(ONE_Q),
            2 => (1u64 << g.range(32, 63)) + g.below(1 << 20),
            _ => g.range(ONE_Q, u64::MAX),
        };
        let l = log2_q(x).unwrap();
        assert_eq!(l, ref_log2_q(x), "log2_q({x})");
        gen.entry("log2_q").or_default().push(json!([x, l]));
        let n = ln_q(x).unwrap();
        assert_eq!(n, ref_ln_q(x), "ln_q({x})");
        gen.entry("ln_q").or_default().push(json!([x, n]));
    }

    for _ in 0..300 {
        let n = g.range(1, (1 << 31) - 1);
        let df = g.range(0, n);
        let idf = bm25_idf_q(n, df).unwrap();
        assert_eq!(idf, ref_idf_q(n, df), "idf({n},{df})");
        gen.entry("bm25_idf_q")
            .or_default()
            .push(json!([n, df, idf]));

        let tf = g.range(1, 1000) as u32;
        let dl = g.range(u64::from(tf), 20_000) as u32;
        let l = n.saturating_mul(g.range(1, 500));
        let k1m = g.range(0, 10_000) as u32;
        let bm = g.range(0, 1000) as u32;
        let tfn = bm25_tfn_q(tf, dl, n, l, k1m, bm).unwrap();
        assert_eq!(
            tfn,
            ref_tfn_q(
                u64::from(tf),
                u64::from(dl),
                n,
                l,
                u64::from(k1m),
                u64::from(bm)
            )
        );
        gen.entry("bm25_tfn_q")
            .or_default()
            .push(json!([tf, dl, n, l, k1m, bm, tfn]));
        let term = bm25_term_q(idf, tfn).unwrap();
        assert_eq!(term, ref_term_q(idf, tfn));
        gen.entry("bm25_term_q")
            .or_default()
            .push(json!([idf, tfn, term]));
    }
    let tfn = bm25_tfn_q(3, 10, 0, 0, 1200, 750).unwrap();
    assert_eq!(tfn, ref_tfn_q(3, 10, 0, 0, 1200, 750));
    gen.entry("bm25_tfn_q")
        .or_default()
        .push(json!([3, 10, 0, 0, 1200, 750, tfn]));

    let mut dims: Vec<u32> = (1..=64).collect();
    dims.extend([
        96, 128, 256, 300, 384, 512, 768, 1000, 1024, 1536, 2048, 3072, 4096, 8192,
    ]);
    for _ in 0..150 {
        dims.push(g.range(65, 8192) as u32);
    }
    for d in dims {
        let c = auto_clip(d);
        assert_eq!(c.to_bits(), ref_clip(d).to_bits(), "dim {d}");
        gen.entry("auto_clip")
            .or_default()
            .push(json!([d, hex::encode(c.to_le_bytes())]));
    }

    let mut codes: Vec<Vec<i8>> = Vec::new();
    for i in 0..150u32 {
        let dim = [8u32, 16, 32][(i % 3) as usize];
        let clip = auto_clip(dim);
        let v: Vec<f32> = (0..dim)
            .map(|_| {
                let k = g.range(0, 8000) as i32 - 4000;
                if g.below(10) == 0 {
                    (k as f32 + 0.5) / (127.0 / clip)
                } else {
                    k as f32 / 4000.0 * 1.5 * clip
                }
            })
            .collect();
        let q = quantize_sq8(&v, clip).unwrap();
        assert_eq!(q, ref_quantize(&v, clip), "vector {i}");
        gen.entry("quantize_sq8").or_default().push(json!({
            "dim": dim,
            "clip_le": hex::encode(clip.to_le_bytes()),
            "x_bits": v.iter().map(|x| format!("{:08x}", x.to_bits())).collect::<Vec<_>>(),
            "q": q,
        }));
        codes.push(q);
    }
    for _ in 0..250 {
        let dim = [16usize, 64, 768, 8192][g.below(4) as usize];
        let a: Vec<i8> = (0..dim)
            .map(|_| (g.range(0, 254) as i32 - 127) as i8)
            .collect();
        let b: Vec<i8> = (0..dim)
            .map(|_| (g.range(0, 254) as i32 - 127) as i8)
            .collect();
        let d = dot_i8(&a, &b);
        let r: i64 = a
            .iter()
            .zip(&b)
            .map(|(x, y)| i64::from(*x) * i64::from(*y))
            .sum();
        assert_eq!(i64::from(d), r);
        let mut bytes: Vec<u8> = a.iter().map(|x| *x as u8).collect();
        bytes.extend(b.iter().map(|x| *x as u8));
        gen.entry("dot_i8")
            .or_default()
            .push(json!([dim, sha256(&bytes).to_hex(), d]));
    }
    let a = vec![127i8; 8192];
    let b = vec![-127i8; 8192];
    assert_eq!(dot_i8(&a, &b), -8192 * 127 * 127);
    assert_eq!(dot_i8(&a, &a), 8192 * 127 * 127);

    for _ in 0..250 {
        let w = g.i64_range(-1000, 1000);
        let k = g.range(0, 1000) as u32;
        let r = g.range(1, 100_000) as u32;
        let s = rrf_channel_score(w, k, r).unwrap();
        assert_eq!(s, w * ((1i64 << 32) / (i64::from(k) + i64::from(r))));
        gen.entry("rrf_channel_score")
            .or_default()
            .push(json!([w, k, r, s]));
    }

    for i in 0..250 {
        let a = if i % 5 == 0 {
            g.i64_range(-20, 20)
        } else {
            g.i64_range(i64::MIN / 4, i64::MAX / 4)
        };
        let mut b = if i % 3 == 0 {
            g.i64_range(-9, 9)
        } else {
            g.i64_range(-1_000_000_000, 1_000_000_000)
        };
        if b == 0 {
            b = 7;
        }
        let f = div_floor_i64(a, b).unwrap();
        assert_eq!(f, ref_div_floor(a, b), "{a} div {b}");
        gen.entry("div_floor").or_default().push(json!([a, b, f]));
        let bp = b.unsigned_abs() as i64;
        let r = div_round_i64(a, bp).unwrap();
        assert_eq!(r, ref_div_round(a, bp), "div_round({a}, {bp})");
        gen.entry("div_round").or_default().push(json!([a, bp, r]));
    }
    for i in 0..250u64 {
        let n = match i % 4 {
            0 => g.below(1000),
            1 => {
                let r = g.below(1 << 32);
                (r * r).wrapping_add(g.below(3))
            }
            2 => g.next(),
            _ => {
                let r = g.range(1, (1 << 32) - 1);
                r * r - 1
            }
        };
        let s = isqrt_u64(n);
        assert_eq!(s, ref_isqrt(n), "isqrt({n})");
        assert!(u128::from(s) * u128::from(s) <= u128::from(n));
        assert!(u128::from(s + 1) * u128::from(s + 1) > u128::from(n));
        gen.entry("isqrt").or_default().push(json!([n, s]));
    }

    for i in 0..150u64 {
        let n = match i % 3 {
            0 => g.range(0, 10),
            1 => g.range(10, 5000),
            _ => g.range(5000, 1 << 24),
        };
        let m = bloom_bits_for(n).unwrap();
        assert_eq!(m, ref_bloom_bits(n), "bits for {n}");
        let key = format!("key-{i}-{}", g.next());
        let probes = bloom_probes(key.as_bytes(), m);
        assert_eq!(probes.to_vec(), ref_probes(key.as_bytes(), m), "{key}");
        assert_eq!(xxhash64_seed0(key.as_bytes()), ref_xxh64(key.as_bytes()));
        gen.entry("bloom").or_default().push(json!({
            "n": n, "bits": m, "key": key, "xxh64": format!("{:016x}", ref_xxh64(key.as_bytes())),
            "probes": probes,
        }));
    }
    for set in 0..12u64 {
        let keys: Vec<String> = (0..g.range(1, 400))
            .map(|k| format!("uri:/set/{set}/node/{k}/{}", g.below(1000)))
            .collect();
        let f = BloomFilter::from_keys(&keys).unwrap();
        let m = ref_bloom_bits(keys.len() as u64);
        let mut bits = vec![0u8; (m / 8) as usize];
        for k in &keys {
            for p in ref_probes(k.as_bytes(), m) {
                bits[(p / 8) as usize] |= 1 << (p % 8);
            }
        }
        assert_eq!(f.as_bytes(), &bits[..], "filter {set}");
        assert!(keys.iter().all(|k| f.may_contain_bytes(k.as_bytes())));
        gen.entry("bloom_filter").or_default().push(json!({
            "keys": keys.len(), "first_key": keys[0], "bits": m,
            "sha256": sha256(&bits).to_hex(),
        }));
    }

    for (name, bm) in bitmaps(&mut g) {
        let bytes = serialize_canonical_roaring(&bm);
        let back = deserialize_canonical_roaring(&bytes).unwrap();
        assert_eq!(back, bm, "{name} round-trips");
        assert_eq!(
            serialize_canonical_roaring(&back),
            bytes,
            "{name} is canonical"
        );
        let mut v = json!({
            "name": name, "cardinality": bm.len(), "len": bytes.len(),
            "sha256": sha256(&bytes).to_hex(),
        });
        if bytes.len() <= 64 {
            v["hex"] = json!(hex::encode(&bytes));
        }
        gen.entry("roaring").or_default().push(v);
    }

    let total: usize = gen.values().map(Vec::len).sum();
    assert!(total >= 2000, "only {total} generated vectors");
    let counts: BTreeMap<&str, usize> = gen.iter().map(|(k, v)| (*k, v.len())).collect();
    let doc = json!({
        "normadb": "0.1",
        "spec": "spec/09-determinism.md §4–§7, spec/04-indexes.md §2",
        "tables": {
            "clip": [[384, "eb05513e"], [768, "3acd133e"], [1024, "0000003e"], [1536, "eb05d13d"]],
            "ln_q": [[4_294_967_296u64, 0], [8_589_934_592u64, 2_977_044_472u64],
                     [12_884_901_888u64, 4_718_503_850u64], [42_949_672_960u64, 9_889_527_671u64],
                     [6_442_450_944u64, 1_741_459_378u64], [4_294_971_590_967_296u64, 59_337_170_322u64]],
            "bm25": {"N": 1_000_000, "L": 80_000_000, "k1_milli": 1200, "b_milli": 750,
                     "rows": [[1000, 3, 120, 29_666_440_361u64, 6_096_082_614u64, 42_107_205_675u64],
                              [1, 1, 80, 57_595_710_943u64, 4_294_967_296u64, 57_595_710_943u64],
                              [500_000, 2, 40, 2_977_044_472u64, 6_871_947_674u64, 4_763_271_155u64]]},
            "rrf_k60": [[1, 70_409_299], [2, 69_273_666], [3, 68_174_084], [10, 61_356_675], [200, 16_519_104]],
        },
        "counts": counts,
        "total": total,
        "generated": gen,
    });
    for row in doc["tables"]["ln_q"].as_array().unwrap() {
        let x = row[0].as_u64().unwrap();
        assert_eq!(ln_q(x).unwrap(), row[1].as_u64().unwrap());
    }
    check_vector_file(FILE, &doc).unwrap();
}

#[test]
fn published_vectors_replay_through_the_implementation() {
    let Ok(doc) = normadb_conformance::vectors::read_vector_file(FILE) else {
        return;
    };
    let g = &doc["generated"];
    let u = |v: &Value| v.as_u64().unwrap();
    let i = |v: &Value| v.as_i64().unwrap();
    for r in g["log2_q"].as_array().unwrap() {
        assert_eq!(log2_q(u(&r[0])).unwrap(), u(&r[1]));
    }
    for r in g["ln_q"].as_array().unwrap() {
        assert_eq!(ln_q(u(&r[0])).unwrap(), u(&r[1]));
    }
    for r in g["bm25_idf_q"].as_array().unwrap() {
        assert_eq!(bm25_idf_q(u(&r[0]), u(&r[1])).unwrap(), u(&r[2]));
    }
    for r in g["bm25_tfn_q"].as_array().unwrap() {
        let t = bm25_tfn_q(
            u(&r[0]) as u32,
            u(&r[1]) as u32,
            u(&r[2]),
            u(&r[3]),
            u(&r[4]) as u32,
            u(&r[5]) as u32,
        )
        .unwrap();
        assert_eq!(t, u(&r[6]));
    }
    for r in g["bm25_term_q"].as_array().unwrap() {
        assert_eq!(bm25_term_q(u(&r[0]), u(&r[1])).unwrap(), u(&r[2]));
    }
    for r in g["auto_clip"].as_array().unwrap() {
        let c = auto_clip(u(&r[0]) as u32);
        assert_eq!(hex::encode(c.to_le_bytes()), r[1].as_str().unwrap());
    }
    for r in g["quantize_sq8"].as_array().unwrap() {
        let clip = f32::from_le_bytes(
            hex::decode(r["clip_le"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let x: Vec<f32> = r["x_bits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| f32::from_bits(u32::from_str_radix(b.as_str().unwrap(), 16).unwrap()))
            .collect();
        let q: Vec<i8> = r["q"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap() as i8)
            .collect();
        assert_eq!(quantize_sq8(&x, clip).unwrap(), q);
    }
    for r in g["rrf_channel_score"].as_array().unwrap() {
        let s = rrf_channel_score(i(&r[0]), u(&r[1]) as u32, u(&r[2]) as u32).unwrap();
        assert_eq!(s, i(&r[3]));
    }
    for r in g["div_floor"].as_array().unwrap() {
        assert_eq!(div_floor_i64(i(&r[0]), i(&r[1])).unwrap(), i(&r[2]));
    }
    for r in g["div_round"].as_array().unwrap() {
        assert_eq!(div_round_i64(i(&r[0]), i(&r[1])).unwrap(), i(&r[2]));
    }
    for r in g["isqrt"].as_array().unwrap() {
        assert_eq!(isqrt_u64(u(&r[0])), u(&r[1]));
    }
    for r in g["bloom"].as_array().unwrap() {
        let m = bloom_bits_for(u(&r["n"])).unwrap();
        assert_eq!(m, u(&r["bits"]));
        let p = bloom_probes(r["key"].as_str().unwrap().as_bytes(), m);
        let want: Vec<u64> = r["probes"].as_array().unwrap().iter().map(u).collect();
        assert_eq!(p.to_vec(), want);
    }
}
