//! Fixed-point BM25 (spec 09 §6).
//!
//! Values with suffix `_q` are unsigned Q32.32: the real value times 2^32.
//! Every product is computed in `u128`; overflow is an error, never a wrap.

use normadb_types::{NormaError, Result};

use crate::int::{checked_add_u128, checked_mul_u128, checked_shl_u128, div_u128, u128_to_u64};

/// 1.0 in Q32.32.
pub const ONE_Q: u64 = 1u64 << 32;

/// `ln 2 × 2^32` rounded to nearest (`0xB172_17F8`).
pub const LN2_Q: u64 = 2_977_044_472;

/// `log2(x)` in Q32.32 for `x ≥ ONE_Q`, by the exact bit-by-bit algorithm of
/// spec 09 §6.1 (32 fraction bits, each found by squaring the mantissa).
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `x < ONE_Q` (the logarithm would be
/// negative).
pub fn log2_q(x: u64) -> Result<u64> {
    if x < ONE_Q {
        return Err(log2_domain_error(x));
    }
    let highest_set_bit = 63 - x.leading_zeros();
    let mut mantissa_q63 = u128::from(x << (63 - highest_set_bit));
    let mut frac: u64 = 0;
    for i in 1..=32u32 {
        mantissa_q63 = (mantissa_q63 * mantissa_q63) >> 63;
        if mantissa_q63 >= 1u128 << 64 {
            frac |= 1u64 << (32 - i);
            mantissa_q63 >>= 1;
        }
    }
    Ok((u64::from(highest_set_bit - 32) << 32) | frac)
}

#[cold]
#[inline(never)]
fn log2_domain_error(x: u64) -> NormaError {
    NormaError::arithmetic(format!("log2_q requires x >= 2^32, got {x}"))
}

/// `ln(x)` in Q32.32 for `x ≥ ONE_Q`: `(log2_q(x) × LN2_Q) >> 32`, with a
/// 128-bit product.
///
/// # Errors
///
/// As [`log2_q`]; additionally if the result exceeds `u64` (it cannot for
/// any `u64` input, since `ln_q(u64::MAX) < 23 × 2^32`).
#[inline]
pub fn ln_q(x: u64) -> Result<u64> {
    let l = u128::from(log2_q(x)?);
    u128_to_u64((l * u128::from(LN2_Q)) >> 32)
}

/// `idf_q = ln_q(ONE + ratio_q)` with
/// `ratio_q = ((2N − 2df + 1) << 32) div (2df + 1)`: BM25's
/// `ln(1 + (N − df + 0.5) / (df + 0.5))`.
///
/// `n` is the number of passages of the field, `df` the term's document
/// frequency; `df ≤ n` is required.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `df > n` or an intermediate overflows.
pub fn bm25_idf_q(n: u64, df: u64) -> Result<u64> {
    if df > n {
        return Err(df_exceeds_n(n, df));
    }
    let (n, df) = (u128::from(n), u128::from(df));
    let num = checked_shl_u128(2 * (n - df) + 1, 32)?;
    let ratio_q = div_u128(num, 2 * df + 1)?;
    let arg = u128_to_u64(checked_add_u128(u128::from(ONE_Q), ratio_q)?)?;
    ln_q(arg)
}

#[cold]
#[inline(never)]
fn df_exceeds_n(n: u64, df: u64) -> NormaError {
    NormaError::arithmetic(format!(
        "bm25: document frequency {df} exceeds passage count {n}"
    ))
}

#[cold]
#[inline(never)]
fn b_milli_out_of_range(b_milli: u32) -> NormaError {
    NormaError::arithmetic(format!("bm25: b_milli {b_milli} exceeds 1000"))
}

/// The per-field invariants of the BM25 term-frequency factor
/// (spec 09 §6.2), computed once per `(N, L, k1m, bm)` so that scoring a
/// posting costs only the parts that depend on `tf` and `dl`.
///
/// Every intermediate is the same `u128` value the spec formula produces,
/// so [`Bm25FieldConstants::tfn_q`] is bit-identical to the unhoisted form.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Bm25FieldConstants {
    /// `k1m + 1000`.
    k1_plus_1000: u128,
    /// `((k1m × (1000 − bm)) << 32) div 1000000`.
    base_d_q: u128,
    /// `1000000 × L`; `None` when `L = 0` (the length term is then dropped).
    denom_l: Option<u128>,
    /// `k1m × bm × N`.
    k1_b_n: u128,
}

impl Bm25FieldConstants {
    /// Precomputes the invariants for a field with `n` passages and total
    /// token length `total_len`. `b_milli ≤ 1000` is required.
    ///
    /// # Errors
    ///
    /// [`NormaError::arithmetic`] if `b_milli > 1000` or an intermediate
    /// overflows `u128`.
    pub fn new(n: u64, total_len: u64, k1_milli: u32, b_milli: u32) -> Result<Self> {
        if b_milli > 1000 {
            return Err(b_milli_out_of_range(b_milli));
        }
        let k1m = u128::from(k1_milli);
        let bm = u128::from(b_milli);
        let base_d_q = checked_shl_u128(k1m * (1000 - bm), 32)? / 1_000_000;
        let (denom_l, k1_b_n) = if total_len == 0 {
            (None, 0)
        } else {
            (
                Some(checked_mul_u128(1_000_000, u128::from(total_len))?),
                checked_mul_u128(k1m * bm, u128::from(n))?,
            )
        };
        Ok(Self {
            k1_plus_1000: k1m + 1000,
            base_d_q,
            denom_l,
            k1_b_n,
        })
    }

    /// `tfn_q` for one posting: the formula of [`bm25_tfn_q`] with the
    /// field invariants substituted.
    ///
    /// The length term multiplies `(k1m × bm × N) × dl` where the spec writes
    /// `(k1m × bm × dl) × N`. Integer multiplication is exact and
    /// commutative, and the first factor of either order is below 2^106, so
    /// both orders give the same product and fail exactly when it exceeds
    /// `u128`.
    ///
    /// # Errors
    ///
    /// [`NormaError::arithmetic`] if an intermediate overflows or the
    /// denominator is zero (`tf = 0` with `k1_milli = 0`).
    #[inline]
    pub fn tfn_q(&self, tf: u32, dl: u32) -> Result<u64> {
        let tf = u128::from(tf);
        let mut d_q = (tf << 32) + self.base_d_q;
        if let Some(denom_l) = self.denom_l {
            let p = checked_mul_u128(self.k1_b_n, u128::from(dl))?;
            d_q = checked_add_u128(d_q, checked_shl_u128(p, 32)? / denom_l)?;
        }
        let num = checked_shl_u128(checked_mul_u128(tf, self.k1_plus_1000)?, 64)?;
        let den = checked_mul_u128(1000, d_q)?;
        u128_to_u64(div_u128(num, den)?)
    }

    /// `term_q` for one posting given the term's `idf_q`.
    ///
    /// # Errors
    ///
    /// As [`Self::tfn_q`] and [`bm25_term_q`].
    #[inline]
    pub fn term_from_idf(&self, idf_q: u64, tf: u32, dl: u32) -> Result<u64> {
        bm25_term_q(idf_q, self.tfn_q(tf, dl)?)
    }
}

/// Most slots of a [`Bm25TermMemo`].
const MEMO_MAX_SLOTS: usize = 1 << 10;

/// Fewest slots of a [`Bm25TermMemo`].
const MEMO_MIN_SLOTS: usize = 1 << 4;

/// The term scores of one term, memoised by `(tf, dl)`: postings of a term
/// repeat few distinct `(tf, dl)` pairs, so most postings skip the two
/// 128-bit divisions of [`Bm25FieldConstants::tfn_q`].
///
/// A direct-mapped table of `(key, score)` slots: a lookup either finds the
/// exact key or computes the score as [`Bm25FieldConstants::term_from_idf`]
/// does and stores it, so every score is bit-identical to the unmemoised
/// one. Errors are returned, never stored.
#[derive(Clone, Debug)]
pub struct Bm25TermMemo {
    idf_q: u64,
    field: Bm25FieldConstants,
    slots: Vec<Option<(u64, u64)>>,
}

impl Bm25TermMemo {
    /// A memo for a term with `idf_q` over a field with constants `field`,
    /// sized for about `postings` postings.
    #[must_use]
    pub fn new(idf_q: u64, field: Bm25FieldConstants, postings: u32) -> Self {
        let want = usize::try_from(postings).unwrap_or(MEMO_MAX_SLOTS);
        let len = want
            .clamp(MEMO_MIN_SLOTS, MEMO_MAX_SLOTS)
            .next_power_of_two();
        Self {
            idf_q,
            field,
            slots: vec![None; len],
        }
    }

    /// `term_q` for one posting, as [`Bm25FieldConstants::term_from_idf`].
    ///
    /// # Errors
    ///
    /// As [`Bm25FieldConstants::term_from_idf`].
    #[inline]
    pub fn score(&mut self, tf: u32, dl: u32) -> Result<u64> {
        let key = (u64::from(tf) << 32) | u64::from(dl);
        let mixed = key.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        let at = usize::try_from(mixed).unwrap_or(0) & (self.slots.len() - 1);
        let slot = self.slots.get_mut(at);
        if let Some(Some((k, v))) = slot.as_deref() {
            if *k == key {
                return Ok(*v);
            }
        }
        let v = self.field.term_from_idf(self.idf_q, tf, dl)?;
        if let Some(s) = slot {
            *s = Some((key, v));
        }
        Ok(v)
    }
}

/// The BM25 term-frequency factor in Q32.32 (spec 09 §6.2):
///
/// ```text
/// D_q   = (tf << 32)
///       + ((k1m × (1000 − bm)) << 32) div 1000000
///       + ((k1m × bm × dl × N) << 32) div (1000000 × L)     (0 if L = 0)
/// tfn_q = ((tf × (k1m + 1000)) << 64) div (1000 × D_q)
/// ```
///
/// `tf` and `dl` are the passage's term frequency and length, `n` and
/// `total_len` the field's passage count `N` and total token length `L`.
/// `b_milli ≤ 1000` is required. To score many postings of one field, build
/// [`Bm25FieldConstants`] once instead.
///
/// # Errors
///
/// As [`Bm25FieldConstants::new`] and [`Bm25FieldConstants::tfn_q`].
pub fn bm25_tfn_q(
    tf: u32,
    dl: u32,
    n: u64,
    total_len: u64,
    k1_milli: u32,
    b_milli: u32,
) -> Result<u64> {
    Bm25FieldConstants::new(n, total_len, k1_milli, b_milli)?.tfn_q(tf, dl)
}

/// `term_q = (idf_q × tfn_q) >> 32`, with a 128-bit product.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if the result exceeds `u64`.
#[inline]
pub fn bm25_term_q(idf_q: u64, tfn_q: u64) -> Result<u64> {
    u128_to_u64((u128::from(idf_q) * u128::from(tfn_q)) >> 32)
}

/// The BM25 score of one term in one passage given a precomputed
/// `idf_q` (from [`bm25_idf_q`]): `(idf_q × tfn_q) >> 32`. No logarithm is
/// evaluated, so the IDF can be hoisted out of a posting loop.
///
/// # Errors
///
/// As [`bm25_tfn_q`] and [`bm25_term_q`].
pub fn bm25_term_from_idf(
    idf_q: u64,
    tf: u32,
    dl: u32,
    n: u64,
    total_len: u64,
    k1_milli: u32,
    b_milli: u32,
) -> Result<u64> {
    bm25_term_q(idf_q, bm25_tfn_q(tf, dl, n, total_len, k1_milli, b_milli)?)
}

/// The BM25 score of one term in one passage, in Q32.32: [`bm25_idf_q`]
/// composed with [`bm25_term_from_idf`].
///
/// # Errors
///
/// As [`bm25_idf_q`] and [`bm25_term_from_idf`].
pub fn bm25_score_q(
    n: u64,
    total_len: u64,
    df: u64,
    tf: u32,
    dl: u32,
    k1_milli: u32,
    b_milli: u32,
) -> Result<u64> {
    let idf = bm25_idf_q(n, df)?;
    bm25_term_from_idf(idf, tf, dl, n, total_len, k1_milli, b_milli)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: u64 = ONE_Q;

    /// Spec 09 §6.3, logarithm.
    #[test]
    fn ln_q_vectors() {
        assert_eq!(ln_q(ONE).unwrap(), 0);
        assert_eq!(ln_q(2 * ONE).unwrap(), 2_977_044_472);
        assert_eq!(ln_q(3 * ONE).unwrap(), 4_718_503_850);
        assert_eq!(ln_q(10 * ONE).unwrap(), 9_889_527_671);
        assert_eq!(ln_q(ONE + ONE / 2).unwrap(), 1_741_459_378);
        assert_eq!(ln_q(1_000_001 * ONE).unwrap(), 59_337_170_322);
    }

    /// Spec 09 §6.3, term scores with N = 1e6, L = 8e7, k1m = 1200, bm = 750.
    #[test]
    fn bm25_vectors() {
        let (n, l, k1m, bm) = (1_000_000u64, 80_000_000u64, 1200u32, 750u32);
        let cases: [(u64, u32, u32, u64, u64, u64); 3] = [
            (1_000, 3, 120, 29_666_440_361, 6_096_082_614, 42_107_205_675),
            (1, 1, 80, 57_595_710_943, 4_294_967_296, 57_595_710_943),
            (500_000, 2, 40, 2_977_044_472, 6_871_947_674, 4_763_271_155),
        ];
        for (df, tf, dl, idf_q, tfn_q, term_q) in cases {
            let idf = bm25_idf_q(n, df).unwrap();
            let tfn = bm25_tfn_q(tf, dl, n, l, k1m, bm).unwrap();
            assert_eq!(idf, idf_q, "idf df={df}");
            assert_eq!(tfn, tfn_q, "tfn df={df}");
            assert_eq!(bm25_term_q(idf, tfn).unwrap(), term_q, "term df={df}");
            assert_eq!(bm25_score_q(n, l, df, tf, dl, k1m, bm).unwrap(), term_q);
        }
    }

    #[test]
    fn log2_q_basics() {
        assert!(log2_q(ONE - 1).is_err());
        assert!(log2_q(0).is_err());
        assert_eq!(log2_q(ONE).unwrap(), 0);
        assert_eq!(log2_q(2 * ONE).unwrap(), ONE);
        assert_eq!(log2_q(1 << 63).unwrap(), 31 * ONE);
    }

    #[test]
    fn log2_q_of_1_5_lands_one_below_floor_because_squares_truncate() {
        let floor_of_exact_log2_1_5_q = 2_512_394_810;
        assert_eq!(
            log2_q(ONE + ONE / 2).unwrap(),
            floor_of_exact_log2_1_5_q - 1
        );
    }

    #[test]
    fn log2_q_stays_within_a_few_units_of_exact_across_range() {
        for k in 0..2000u64 {
            let x = ONE + k * 98_765_431_237;
            #[expect(
                clippy::cast_precision_loss,
                reason = "f64 reference value for a tolerance check"
            )]
            let exact = (x as f64 / ONE as f64).log2() * ONE as f64;
            #[expect(
                clippy::cast_precision_loss,
                reason = "f64 reference value for a tolerance check"
            )]
            let got = log2_q(x).unwrap() as f64;
            assert!((got - exact).abs() < 64.0, "x={x}: {got} vs {exact}");
        }
    }

    #[test]
    fn log2_q_is_monotone_and_below_32_at_largest_input() {
        assert!(log2_q(u64::MAX).unwrap() < 32 * ONE);
        assert!(log2_q(u64::MAX).unwrap() > log2_q(u64::MAX - 1).unwrap() - 2);
    }

    #[test]
    fn bm25_rejects_df_above_n_and_b_above_1000() {
        assert!(bm25_idf_q(10, 11).is_err());
        assert!(bm25_tfn_q(1, 1, 1, 1, 1200, 1001).is_err());
    }

    #[test]
    fn bm25_zero_total_length_drops_length_term() {
        assert_eq!(
            bm25_tfn_q(1, 0, 0, 0, 1200, 750).unwrap(),
            bm25_tfn_q(1, 999, 7, 0, 1200, 750).unwrap()
        );
    }

    #[test]
    fn bm25_zero_tf_with_zero_k1_has_zero_denominator() {
        assert!(bm25_tfn_q(0, 1, 1, 1, 0, 750).is_err());
        assert_eq!(bm25_tfn_q(0, 1, 1, 1, 1200, 750).unwrap(), 0);
    }

    #[test]
    fn bm25_spec_limits_never_overflow() {
        let n = (1u64 << 31) - 1;
        assert!(bm25_score_q(
            n,
            u64::from(u32::MAX) * n,
            1,
            u32::MAX,
            u32::MAX,
            10_000,
            1000
        )
        .is_ok());
        assert!(bm25_score_q(n, 1, 1, u32::MAX, u32::MAX, 10_000, 1000).is_ok());
        assert_eq!(
            bm25_idf_q(n, n).unwrap(),
            ln_q(ONE + (ONE / (2 * n + 1))).unwrap()
        );
    }

    /// The spec 09 §6.2 formula exactly as written, unhoisted: the oracle
    /// for [`Bm25FieldConstants`].
    fn tfn_reference(
        tf: u32,
        dl: u32,
        n: u64,
        total_len: u64,
        k1_milli: u32,
        b_milli: u32,
    ) -> Result<u64> {
        if b_milli > 1000 {
            return Err(NormaError::arithmetic("b"));
        }
        let tf = u128::from(tf);
        let k1m = u128::from(k1_milli);
        let bm = u128::from(b_milli);
        let mut d_q = tf << 32;
        d_q += checked_shl_u128(k1m * (1000 - bm), 32)? / 1_000_000;
        if total_len != 0 {
            let p = checked_mul_u128(k1m * bm, u128::from(dl))?;
            let p = checked_mul_u128(p, u128::from(n))?;
            let len = checked_mul_u128(1_000_000, u128::from(total_len))?;
            d_q = checked_add_u128(d_q, checked_shl_u128(p, 32)? / len)?;
        }
        let num = checked_shl_u128(checked_mul_u128(tf, k1m + 1000)?, 64)?;
        let den = checked_mul_u128(1000, d_q)?;
        u128_to_u64(div_u128(num, den)?)
    }

    fn reference_score(n: u64, l: u64, df: u64, tf: u32, dl: u32, k1: u32, b: u32) -> Result<u64> {
        let idf = bm25_idf_q(n, df)?;
        bm25_term_q(idf, tfn_reference(tf, dl, n, l, k1, b)?)
    }

    #[test]
    fn hoisted_constants_match_spec_vectors() {
        let (n, l, k1m, bm) = (1_000_000u64, 80_000_000u64, 1200u32, 750u32);
        let c = Bm25FieldConstants::new(n, l, k1m, bm).unwrap();
        for (df, tf, dl, term_q) in [
            (1_000u64, 3u32, 120u32, 42_107_205_675u64),
            (1, 1, 80, 57_595_710_943),
            (500_000, 2, 40, 4_763_271_155),
        ] {
            let idf = bm25_idf_q(n, df).unwrap();
            assert_eq!(c.term_from_idf(idf, tf, dl).unwrap(), term_q);
            assert_eq!(
                bm25_term_from_idf(idf, tf, dl, n, l, k1m, bm).unwrap(),
                term_q
            );
            assert_eq!(
                c.tfn_q(tf, dl).unwrap(),
                tfn_reference(tf, dl, n, l, k1m, bm).unwrap()
            );
        }
    }

    #[test]
    fn hoisted_constants_match_reference_on_random_inputs() {
        let mut s = 0xb225_u64;
        let mut next = || {
            s = s
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            s >> 11
        };
        let mut compared = 0;
        for i in 0..1_200u64 {
            let n = match i % 4 {
                0 => next() % 2_000_000 + 1,
                1 => next() % ((1u64 << 31) - 1) + 1,
                2 => next() % 50 + 1,
                _ => (1u64 << 31) - 1,
            };
            let df = next() % n + 1;
            let l = match i % 5 {
                0 => 0,
                1 => next() % (u64::from(u32::MAX) * n) + 1,
                _ => n * (next() % 500 + 1),
            };
            let tf = if i % 7 == 0 {
                u32::MAX
            } else {
                u32::try_from(next() % 50).unwrap()
            };
            let dl = if i % 11 == 0 {
                u32::MAX
            } else {
                u32::try_from(next() % 5_000).unwrap()
            };
            let k1 = u32::try_from(next() % 10_001).unwrap();
            let b = if i % 13 == 0 {
                1001
            } else {
                u32::try_from(next() % 1_001).unwrap()
            };
            let want = reference_score(n, l, df, tf, dl, k1, b);
            assert_eq!(
                bm25_score_q(n, l, df, tf, dl, k1, b).ok(),
                want.as_ref().ok().copied()
            );
            assert_eq!(
                bm25_tfn_q(tf, dl, n, l, k1, b).ok(),
                tfn_reference(tf, dl, n, l, k1, b).ok()
            );
            if let Ok(c) = Bm25FieldConstants::new(n, l, k1, b) {
                let idf = bm25_idf_q(n, df).unwrap();
                assert_eq!(c.term_from_idf(idf, tf, dl).ok(), want.ok());
                compared += 1;
            } else {
                assert!(b > 1000);
            }
        }
        assert!(compared > 1_000);
    }

    fn memo_agrees(c: Bm25FieldConstants, idf: u64, memo: &mut Bm25TermMemo, tf: u32, dl: u32) {
        assert_eq!(
            memo.score(tf, dl).ok(),
            c.term_from_idf(idf, tf, dl).ok(),
            "tf={tf} dl={dl}"
        );
    }

    #[test]
    fn memo_equals_unmemoised_scores_exhaustively_on_a_small_grid() {
        let (n, l) = (1_000_000u64, 80_000_000u64);
        for (k1, b) in [(1200u32, 750u32), (0, 750), (1200, 0), (10_000, 1000)] {
            let c = Bm25FieldConstants::new(n, l, k1, b).unwrap();
            let idf = bm25_idf_q(n, 17).unwrap();
            for postings in [1u32, 40, 5_000] {
                let mut memo = Bm25TermMemo::new(idf, c, postings);
                for round in 0..2 {
                    for tf in 0..24u32 {
                        for dl in 0..600u32 {
                            let dl = if round == 0 { dl } else { 599 - dl };
                            memo_agrees(c, idf, &mut memo, tf, dl);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn memo_equals_unmemoised_scores_on_random_inputs() {
        let mut s = 0x6d65_6d6f_u64;
        let mut next = || {
            s = s
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            s >> 11
        };
        for i in 0..200u64 {
            let n = next() % ((1u64 << 31) - 1) + 1;
            let l = if i % 5 == 0 {
                0
            } else {
                next() % (u64::from(u32::MAX) * n) + 1
            };
            let k1 = u32::try_from(next() % 10_001).unwrap();
            let b = u32::try_from(next() % 1_001).unwrap();
            let c = Bm25FieldConstants::new(n, l, k1, b).unwrap();
            let idf = bm25_idf_q(n, next() % n + 1).unwrap();
            let mut memo = Bm25TermMemo::new(idf, c, u32::try_from(next() % 4_000).unwrap());
            for _ in 0..2_000 {
                let wide = next() % 9 == 0;
                let tf = if wide {
                    u32::try_from(next() >> 21).unwrap()
                } else {
                    u32::try_from(next() % 8).unwrap()
                };
                let dl = if wide {
                    u32::try_from(next() >> 21).unwrap()
                } else {
                    u32::try_from(next() % 300).unwrap()
                };
                memo_agrees(c, idf, &mut memo, tf, dl);
            }
        }
    }
}
