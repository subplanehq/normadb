//! SQ8 vector quantization and integer scoring (spec 09 §5, K10).
//!
//! Floating point is used here and nowhere else. Every operation acts on one
//! component at a time with IEEE 754 single-precision semantics, so the
//! result is the same on every conforming platform.

use normadb_types::{NormaError, Result};

/// Maximum number of dimensions of a vector space.
pub const MAX_DIM: usize = normadb_types::limits::MAX_VECTOR_DIM;

/// Allowed deviation of a cosine-space vector's norm from 1 (K10).
pub const COSINE_NORM_TOLERANCE: f64 = 1e-3;

/// `clip = "auto"`: `4.0f32 / sqrt(dim as f32)` in single precision.
///
/// `dim` must be positive (a zero dimension gives `+inf`, which
/// [`quantize_sq8`] rejects).
#[inline]
#[must_use]
pub fn auto_clip(dim: u32) -> f32 {
    let d = dim as f32;
    4.0f32 / d.sqrt()
}

#[cold]
#[inline(never)]
fn non_finite_component(i: usize) -> NormaError {
    NormaError::invariant("K10", format!("vector component {i} is not finite"))
}

/// Checks K10: `vec` has exactly `dim` components, all finite, and for a
/// cosine space its Euclidean norm is within 10⁻³ of 1.
///
/// The norm is accumulated in `f64` in index order; each `f32 → f64`
/// conversion and product is exact or correctly rounded, so the decision is
/// deterministic.
///
/// # Errors
///
/// [`NormaError::invariant`] (rule `K10`) if the length differs from `dim`,
/// a component is not finite, or a cosine-space norm is out of tolerance.
pub fn validate_vector(vec: &[f32], dim: usize, cosine: bool) -> Result<()> {
    if vec.len() != dim {
        return Err(wrong_dimension(vec.len(), dim));
    }
    if let Some(i) = vec.iter().position(|x| !x.is_finite()) {
        return Err(non_finite_component(i));
    }
    if cosine {
        let sum: f64 = vec.iter().map(|&x| f64::from(x) * f64::from(x)).sum();
        let norm = sum.sqrt();
        if (norm - 1.0).abs() > COSINE_NORM_TOLERANCE {
            return Err(bad_cosine_norm(norm));
        }
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn wrong_dimension(len: usize, dim: usize) -> NormaError {
    NormaError::invariant(
        "K10",
        format!("vector has {len} components; the space declares {dim}"),
    )
}

#[cold]
#[inline(never)]
fn bad_cosine_norm(norm: f64) -> NormaError {
    NormaError::invariant(
        "K10",
        format!("cosine-space vector has norm {norm}, not 1 within 1e-3"),
    )
}

/// Quantizes a vector to SQ8 codes: `m = 127 / clip` (one division), then for
/// each component `clamp(round_ties_even(x × m), −127, 127)` as `i8`.
///
/// # Errors
///
/// [`NormaError::invalid_request`] if `clip` is not finite and positive (or
/// so small that `127 / clip` overflows); [`NormaError::invariant`] (rule
/// `K10`) if a component is not finite.
pub fn quantize_sq8(vec: &[f32], clip: f32) -> Result<Vec<i8>> {
    if !(clip.is_finite() && clip > 0.0) {
        return Err(bad_clip(clip));
    }
    let m = 127.0f32 / clip;
    if !m.is_finite() {
        return Err(clip_too_small(clip));
    }
    if let Some(i) = vec.iter().position(|x| !x.is_finite()) {
        return Err(non_finite_component(i));
    }
    Ok(vec.iter().map(|&x| quantize_component(x, m)).collect())
}

/// One SQ8 code: `clamp(round_ties_even(x × m), −127, 127)` as `i8`.
///
/// Each step is a single IEEE 754 single-precision operation (one correctly
/// rounded multiply, an exact `roundeven`, an exact clamp), so the code is
/// bit-identical on every platform and with any vectorization.
#[inline]
#[expect(
    clippy::cast_possible_truncation,
    reason = "q is an integer in [-127, 127] after the clamp, so the cast is exact"
)]
fn quantize_component(x: f32, m: f32) -> i8 {
    let q = (x * m).round_ties_even().clamp(-127.0, 127.0);
    q as i8
}

#[cold]
#[inline(never)]
fn bad_clip(clip: f32) -> NormaError {
    NormaError::invalid_request(format!("SQ8 clip must be finite and positive, got {clip}"))
}

#[cold]
#[inline(never)]
fn clip_too_small(clip: f32) -> NormaError {
    NormaError::invalid_request(format!("SQ8 clip {clip} is too small"))
}

/// The dot product of two SQ8 codes, summed exactly in `i32`.
///
/// On `x86_64` CPUs with AVX2 this runs a SIMD kernel selected at runtime;
/// elsewhere it runs [`dot_i8_scalar`]. Both are exact integer sums, so the
/// result is bit-identical on every platform.
///
/// # Panics
///
/// Panics if the lengths differ or exceed [`MAX_DIM`]; both are programming
/// errors (codes come from validated vectors of one space).
#[inline]
#[must_use]
pub fn dot_i8(a: &[i8], b: &[i8]) -> i32 {
    assert_eq!(a.len(), b.len(), "dot_i8: length mismatch");
    assert!(a.len() <= MAX_DIM, "dot_i8: more than {MAX_DIM} dimensions");
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: the CPU supports AVX2 (checked just above), and the
            // lengths are equal (asserted above).
            #[expect(unsafe_code, reason = "runtime-dispatched AVX2 kernel")]
            return unsafe { dot_i8_avx2(a, b) };
        }
    }
    dot_i8_scalar(a, b)
}

/// [`dot_i8`] with the second operand given as raw bytes, each read as a
/// two's-complement `i8` (the storage form of SQ8 codes in a sidecar).
///
/// # Panics
///
/// As [`dot_i8`].
#[inline]
#[must_use]
pub fn dot_i8_bytes(a: &[i8], b: &[u8]) -> i32 {
    dot_i8(a, bytes_as_i8(b))
}

/// Reinterprets bytes as `i8` two's-complement values, without copying.
#[inline]
#[must_use]
pub const fn bytes_as_i8(b: &[u8]) -> &[i8] {
    // SAFETY: `u8` and `i8` have the same size (1) and alignment (1), and
    // every bit pattern is a valid value of both, so the same memory is a
    // valid `[i8]` of the same length and lifetime.
    #[expect(unsafe_code, reason = "zero-copy u8 -> i8 slice reinterpretation")]
    unsafe {
        std::slice::from_raw_parts(b.as_ptr().cast::<i8>(), b.len())
    }
}

/// The portable dot product: exact `i32` accumulation in eight independent
/// lanes, which compilers auto-vectorize on any SIMD target.
///
/// |sum| ≤ 8192 × 128² = 2^27 < 2^31, and each lane holds a part of it, so
/// no lane overflows for `len ≤ MAX_DIM`.
///
/// # Panics
///
/// Panics if the lengths differ.
#[must_use]
pub fn dot_i8_scalar(a: &[i8], b: &[i8]) -> i32 {
    assert_eq!(a.len(), b.len(), "dot_i8: length mismatch");
    const LANES: usize = 8;
    let mut acc = [0i32; LANES];
    let ca = a.chunks_exact(LANES);
    let cb = b.chunks_exact(LANES);
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for ((lane, &xi), &yi) in acc.iter_mut().zip(x).zip(y) {
            *lane += i32::from(xi) * i32::from(yi);
        }
    }
    let tail: i32 = ra
        .iter()
        .zip(rb)
        .map(|(&x, &y)| i32::from(x) * i32::from(y))
        .sum();
    acc.iter().sum::<i32>() + tail
}

/// The AVX2 dot product: 32 code pairs per loop iteration.
///
/// Each 16-byte load is sign-extended to sixteen `i16` (`vpmovsxbw`);
/// `vpmaddwd` multiplies pairs and adds adjacent products into eight `i32`
/// lanes. One `vpmaddwd` output is at most `2 × 128² = 32768`, and after
/// `MAX_DIM` pairs a lane holds at most `8192 / 8 × 128² = 2^24`, so neither
/// `i16` nor `i32` can overflow and the sum is exact.
///
/// # Safety
///
/// The CPU must support AVX2 and `a.len() == b.len()` must hold.
///
/// Every load inside reads the 16 bytes at `p.add(i)..p.add(i + 16)`, and the
/// loop conditions guarantee `i + 16 ≤ len` (or `i + 32 ≤ len` for the second
/// load of the unrolled body), so each read lies inside both slices.
/// `_mm_loadu_si128` has no alignment requirement, and `__m128i` accepts any
/// bit pattern.
#[cfg(target_arch = "x86_64")]
#[expect(
    unsafe_code,
    reason = "AVX2 intrinsics require an unsafe target_feature fn"
)]
#[target_feature(enable = "avx2")]
unsafe fn dot_i8_avx2(a: &[i8], b: &[i8]) -> i32 {
    use std::arch::x86_64::{
        __m128i, __m256i, _mm256_add_epi32, _mm256_castsi256_si128, _mm256_cvtepi8_epi16,
        _mm256_extracti128_si256, _mm256_madd_epi16, _mm256_setzero_si256, _mm_add_epi32,
        _mm_cvtsi128_si32, _mm_loadu_si128, _mm_shuffle_epi32,
    };
    debug_assert_eq!(a.len(), b.len());
    let len = a.len().min(b.len());
    let (pa, pb) = (a.as_ptr(), b.as_ptr());
    let mut acc0: __m256i = _mm256_setzero_si256();
    let mut acc1: __m256i = _mm256_setzero_si256();
    let mut i = 0usize;
    while i + 32 <= len {
        let x0 = _mm_loadu_si128(pa.add(i).cast::<__m128i>());
        let y0 = _mm_loadu_si128(pb.add(i).cast::<__m128i>());
        let x1 = _mm_loadu_si128(pa.add(i + 16).cast::<__m128i>());
        let y1 = _mm_loadu_si128(pb.add(i + 16).cast::<__m128i>());
        let p0 = _mm256_madd_epi16(_mm256_cvtepi8_epi16(x0), _mm256_cvtepi8_epi16(y0));
        let p1 = _mm256_madd_epi16(_mm256_cvtepi8_epi16(x1), _mm256_cvtepi8_epi16(y1));
        acc0 = _mm256_add_epi32(acc0, p0);
        acc1 = _mm256_add_epi32(acc1, p1);
        i += 32;
    }
    if i + 16 <= len {
        let x0 = _mm_loadu_si128(pa.add(i).cast::<__m128i>());
        let y0 = _mm_loadu_si128(pb.add(i).cast::<__m128i>());
        let p0 = _mm256_madd_epi16(_mm256_cvtepi8_epi16(x0), _mm256_cvtepi8_epi16(y0));
        acc0 = _mm256_add_epi32(acc0, p0);
        i += 16;
    }
    let acc = _mm256_add_epi32(acc0, acc1);
    let s = _mm_add_epi32(
        _mm256_castsi256_si128(acc),
        _mm256_extracti128_si256::<1>(acc),
    );
    let s = _mm_add_epi32(s, _mm_shuffle_epi32::<0b01_00_11_10>(s));
    let s = _mm_add_epi32(s, _mm_shuffle_epi32::<0b10_11_00_01>(s));
    let mut sum = _mm_cvtsi128_si32(s);
    for (&x, &y) in a[i..len].iter().zip(&b[i..len]) {
        sum += i32::from(x) * i32::from(y);
    }
    sum
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_clip_bytes() {
        let cases: [(u32, [u8; 4], f64); 4] = [
            (384, [0xeb, 0x05, 0x51, 0x3e], 0.204_124_137_759_208_68),
            (768, [0x3a, 0xcd, 0x13, 0x3e], 0.144_337_564_706_802_37),
            (1024, [0x00, 0x00, 0x00, 0x3e], 0.125),
            (1536, [0xeb, 0x05, 0xd1, 0x3d], 0.102_062_068_879_604_34),
        ];
        for (dim, bytes, value) in cases {
            let c = auto_clip(dim);
            assert_eq!(c.to_le_bytes(), bytes, "dim {dim}");
            assert_eq!(f64::from(c).to_bits(), value.to_bits(), "dim {dim}");
        }
    }

    #[test]
    fn quantization_with_unit_clip_scales_by_127_and_ties_to_even() {
        let q = quantize_sq8(&[0.0, 1.0, -1.0, 2.0, -5.0, 0.5 / 127.0, 1.5 / 127.0], 1.0).unwrap();
        assert_eq!(q, vec![0, 127, -127, 127, -127, 0, 2]);
        assert_eq!(
            quantize_sq8(&[-0.5 / 127.0, -2.5 / 127.0], 1.0).unwrap(),
            vec![0, -2]
        );
        assert!(quantize_sq8(&[f32::NAN], 1.0).is_err());
        assert!(quantize_sq8(&[1.0], 0.0).is_err());
        assert!(quantize_sq8(&[1.0], f32::INFINITY).is_err());
        assert!(quantize_sq8(&[1.0], f32::from_bits(1)).is_err());
        assert_eq!(
            quantize_sq8(&[f32::MAX, -f32::MAX], 1.0).unwrap(),
            vec![127, -127]
        );
        let clip_0_125_scales_by_1016 = auto_clip(1024);
        assert_eq!(
            quantize_sq8(&[0.1, -0.05], clip_0_125_scales_by_1016).unwrap(),
            vec![102, -51]
        );
    }

    /// Bit-level goldens for the per-component rounding: any change to the
    /// multiply/round/clamp sequence (or a fused or reassociated variant)
    /// would change at least one of these.
    #[test]
    fn quantization_goldens() {
        let m = 127.0f32 / 0.3;
        let xs: Vec<f32> = (-40..=40).map(|i| i as f32 * 0.0123).collect();
        let got = quantize_sq8(&xs, 0.3).unwrap();
        assert_eq!(got.len(), xs.len());
        for (&x, &code) in xs.iter().zip(&got) {
            let q = (x * m).round_ties_even().clamp(-127.0, 127.0);
            assert_eq!(f32::from(code).to_bits(), q.to_bits(), "x = {x}");
        }
        let golden_codes_ties_to_even_clamped_to_127 = [-127, -127, -127, -127, -127, -127];
        assert_eq!(&got[..6], &golden_codes_ties_to_even_clamped_to_127);
        assert_eq!(&got[38..43], &[-10, -5, 0, 5, 10]);
        assert_eq!(quantize_sq8(&[], 1.0).unwrap(), Vec::<i8>::new());
    }

    #[test]
    fn quantization_reports_first_non_finite_index() {
        let e = quantize_sq8(&[0.0, f32::NAN, f32::INFINITY], 1.0).unwrap_err();
        assert!(format!("{e:?}").contains("component 1"), "{e:?}");
    }

    #[test]
    fn quantization_clip_errors_take_precedence_over_component_errors() {
        let e = quantize_sq8(&[f32::NAN], -1.0).unwrap_err();
        assert!(format!("{e:?}").contains("clip"), "{e:?}");
    }

    #[test]
    fn bytes_as_i8_is_const() {
        const B: &[i8] = bytes_as_i8(&[0x80, 0x7f, 0xff]);
        assert_eq!(B, &[-128, 127, -1]);
    }

    #[test]
    fn validation() {
        assert!(validate_vector(&[0.6, 0.8], 2, true).is_ok());
        assert!(validate_vector(&[0.6, 0.8005], 2, true).is_ok());
        assert!(validate_vector(&[0.6, 0.81], 2, true).is_err());
        assert!(validate_vector(&[3.0, 4.0], 2, false).is_ok());
        assert!(validate_vector(&[1.0], 2, false).is_err());
        let e = validate_vector(&[f32::INFINITY, 0.0], 2, false).unwrap_err();
        assert_eq!(e.details()[0].rule.as_deref(), Some("K10"));
    }

    #[test]
    fn dot() {
        assert_eq!(dot_i8(&[1, -2, 3], &[4, 5, -6]), 4 - 10 - 18);
        let a = vec![-127i8; MAX_DIM];
        assert_eq!(dot_i8(&a, &a), 8192 * 127 * 127);
        let b = vec![127i8; MAX_DIM];
        assert_eq!(dot_i8(&a, &b), -(8192 * 127 * 127));
    }

    /// The obvious reference sum.
    fn dot_ref(a: &[i8], b: &[i8]) -> i32 {
        a.iter()
            .zip(b)
            .map(|(&x, &y)| i32::from(x) * i32::from(y))
            .sum()
    }

    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    fn random_codes(state: &mut u64, len: usize) -> Vec<i8> {
        (0..len)
            .map(|_| i8::from_le_bytes([lcg(state).to_le_bytes()[0]]))
            .collect()
    }

    /// Every kernel available on this CPU agrees with the reference.
    fn check_all(a: &[i8], b: &[i8]) {
        let want = dot_ref(a, b);
        assert_eq!(dot_i8_scalar(a, b), want, "scalar, len {}", a.len());
        assert_eq!(dot_i8(a, b), want, "dispatch, len {}", a.len());
        let bytes: Vec<u8> = b.iter().map(|x| x.to_le_bytes()[0]).collect();
        assert_eq!(dot_i8_bytes(a, &bytes), want, "bytes, len {}", a.len());
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 is supported and the lengths are equal.
            #[expect(unsafe_code, reason = "exercises the AVX2 kernel directly")]
            let got = unsafe { dot_i8_avx2(a, b) };
            assert_eq!(got, want, "avx2, len {}", a.len());
        }
    }

    fn lengths() -> Vec<usize> {
        let mut v: Vec<usize> = (0..=129).collect();
        v.extend([
            255, 256, 257, 384, 768, 1000, 1024, 1536, 4096, 8191, MAX_DIM,
        ]);
        v
    }

    #[test]
    fn simd_matches_scalar_on_extremes() {
        let patterns: [fn(usize) -> i8; 8] = [
            |_| -128,
            |_| -127,
            |_| 127,
            |_| 0,
            |i| if i % 2 == 0 { 127 } else { -128 },
            |i| if i % 2 == 0 { -128 } else { 127 },
            |i| if i % 3 == 0 { -128 } else { -127 },
            |i| i8::from_le_bytes([i.to_le_bytes()[0]]),
        ];
        for len in lengths() {
            for pa in &patterns {
                for pb in &patterns {
                    let a: Vec<i8> = (0..len).map(pa).collect();
                    let b: Vec<i8> = (0..len).map(pb).collect();
                    check_all(&a, &b);
                }
            }
        }
    }

    #[test]
    fn extreme_sum_8192_times_minus_128_squared_is_2_pow_27() {
        let m = vec![i8::MIN; MAX_DIM];
        assert_eq!(dot_i8(&m, &m), 1 << 27);
        let p = vec![i8::MAX; MAX_DIM];
        assert_eq!(dot_i8(&m, &p), -(8192 * 128 * 127));
    }

    #[test]
    fn simd_matches_scalar_on_random_vectors() {
        let mut s = 0x5eed_u64;
        for len in lengths() {
            for _ in 0..4 {
                let a = random_codes(&mut s, len);
                let b = random_codes(&mut s, len);
                check_all(&a, &b);
            }
        }
        for _ in 0..500 {
            let len = usize::try_from(lcg(&mut s) % (MAX_DIM as u64 + 1)).unwrap();
            let a = random_codes(&mut s, len);
            let b = random_codes(&mut s, len);
            check_all(&a, &b);
        }
    }

    #[test]
    fn simd_matches_scalar_on_unaligned_sub_slices() {
        let mut s = 0x5eed_u64;
        let a = random_codes(&mut s, 1100);
        let b = random_codes(&mut s, 1100);
        for off in 0..40 {
            check_all(&a[off..off + 1024], &b[40 - off..1064 - off]);
        }
    }

    #[test]
    #[should_panic(expected = "length mismatch")]
    fn dot_length_mismatch() {
        let _ = dot_i8(&[1], &[1, 2]);
    }
}
