//! Checked integer arithmetic (spec 09 §4).
//!
//! Overflow is a fatal error, never a wrap: every function here returns a
//! [`NormaError`] (see [`NormaError::arithmetic`]) instead.

use normadb_types::{NormaError, Result};

#[cold]
#[inline(never)]
fn overflow(op: &str) -> NormaError {
    NormaError::arithmetic(format!("integer overflow in {op}"))
}

#[cold]
#[inline(never)]
fn div_by_zero(op: &str) -> NormaError {
    NormaError::arithmetic(format!("division by zero in {op}"))
}

macro_rules! checked_ops {
    ($($t:ty: $add:ident, $sub:ident, $mul:ident;)*) => {$(
        #[doc = concat!("`a + b` in `", stringify!($t), "`, failing on overflow.")]
        ///
        /// # Errors
        ///
        /// [`NormaError::arithmetic`] if the result does not fit.
        #[inline]
        pub fn $add(a: $t, b: $t) -> Result<$t> {
            a.checked_add(b).ok_or_else(|| overflow(stringify!($add)))
        }

        #[doc = concat!("`a - b` in `", stringify!($t), "`, failing on overflow.")]
        ///
        /// # Errors
        ///
        /// [`NormaError::arithmetic`] if the result does not fit.
        #[inline]
        pub fn $sub(a: $t, b: $t) -> Result<$t> {
            a.checked_sub(b).ok_or_else(|| overflow(stringify!($sub)))
        }

        #[doc = concat!("`a × b` in `", stringify!($t), "`, failing on overflow.")]
        ///
        /// # Errors
        ///
        /// [`NormaError::arithmetic`] if the result does not fit.
        #[inline]
        pub fn $mul(a: $t, b: $t) -> Result<$t> {
            a.checked_mul(b).ok_or_else(|| overflow(stringify!($mul)))
        }
    )*};
}

checked_ops! {
    i32: checked_add_i32, checked_sub_i32, checked_mul_i32;
    i64: checked_add_i64, checked_sub_i64, checked_mul_i64;
    i128: checked_add_i128, checked_sub_i128, checked_mul_i128;
    u32: checked_add_u32, checked_sub_u32, checked_mul_u32;
    u64: checked_add_u64, checked_sub_u64, checked_mul_u64;
    u128: checked_add_u128, checked_sub_u128, checked_mul_u128;
}

/// `a << s` in `u128`, failing if any set bit would be shifted out.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `s ≥ 128` or a set bit would be lost.
#[inline]
pub fn checked_shl_u128(a: u128, s: u32) -> Result<u128> {
    if s >= 128 || (s > 0 && a >> (128 - s) != 0) {
        return Err(overflow("checked_shl_u128"));
    }
    Ok(a << s)
}

/// `a div b` for unsigned operands (division rounds toward zero, which for
/// non-negative operands is toward negative infinity), failing on `b = 0`.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `b = 0`.
#[inline]
pub fn div_u128(a: u128, b: u128) -> Result<u128> {
    a.checked_div(b).ok_or_else(|| div_by_zero("div_u128"))
}

/// Narrows a `u128` to `u64`, failing if it does not fit.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `v > u64::MAX`.
#[inline]
pub fn u128_to_u64(v: u128) -> Result<u64> {
    u64::try_from(v).map_err(|_| overflow("u128 -> u64"))
}

/// Narrows an `i128` to `i64`, failing if it does not fit.
///
/// # Errors
///
/// [`NormaError::arithmetic`] if `v` is outside the `i64` range.
#[inline]
pub fn i128_to_i64(v: i128) -> Result<i64> {
    i64::try_from(v).map_err(|_| overflow("i128 -> i64"))
}

macro_rules! div_floor {
    ($(#[$m:meta])* $name:ident, $t:ty) => {
        $(#[$m])*
        ///
        /// # Errors
        ///
        /// [`NormaError::arithmetic`] on division by zero or overflow.
        #[inline]
        pub fn $name(a: $t, b: $t) -> Result<$t> {
            if b == 0 {
                return Err(div_by_zero(stringify!($name)));
            }
            let q = a.checked_div(b).ok_or_else(|| overflow(stringify!($name)))?;
            let r = a.checked_rem(b).ok_or_else(|| overflow(stringify!($name)))?;
            if r != 0 && ((r < 0) != (b < 0)) {
                q.checked_sub(1).ok_or_else(|| overflow(stringify!($name)))
            } else {
                Ok(q)
            }
        }
    };
}

div_floor!(
    /// `a div b`: integer division rounded toward negative infinity. Fails on
    /// `b = 0` and on `i64::MIN div −1`.
    div_floor_i64,
    i64
);
div_floor!(
    /// `a div b`: integer division rounded toward negative infinity. Fails on
    /// `b = 0` and on `i128::MIN div −1`.
    div_floor_i128,
    i128
);

#[cold]
#[inline(never)]
fn non_positive_divisor(msg: &'static str) -> NormaError {
    NormaError::arithmetic(msg)
}

macro_rules! div_round {
    ($(#[$m:meta])* $name:ident, $t:ty) => {
        $(#[$m])*
        ///
        /// # Errors
        ///
        /// [`NormaError::arithmetic`] if `b ≤ 0` or the quotient overflows.
        #[inline]
        pub fn $name(a: $t, b: $t) -> Result<$t> {
            if b <= 0 {
                return Err(non_positive_divisor(concat!(
                    stringify!($name),
                    " requires b > 0"
                )));
            }
            let mag = a.unsigned_abs();
            let ub = b.unsigned_abs();
            let (q, r) = (mag / ub, mag % ub);
            let twice_remainder_reaches_divisor = r >= ub - r;
            let q = if twice_remainder_reaches_divisor { q + 1 } else { q };
            if a < 0 {
                <$t>::try_from(q).map(|v| -v).or_else(|_| {
                    if q == <$t>::MIN.unsigned_abs() {
                        Ok(<$t>::MIN)
                    } else {
                        Err(overflow(stringify!($name)))
                    }
                })
            } else {
                <$t>::try_from(q).map_err(|_| overflow(stringify!($name)))
            }
        }
    };
}

div_round!(
    /// `div_round(a, b)` for `b > 0`: rounds to nearest with halves away from
    /// zero, exactly `sign(a) × ((2 × |a| + b) div (2 × b))`.
    div_round_i64,
    i64
);
div_round!(
    /// `div_round(a, b)` for `b > 0`: rounds to nearest with halves away from
    /// zero, exactly `sign(a) × ((2 × |a| + b) div (2 × b))`.
    div_round_i128,
    i128
);

/// The greatest integer whose square is at most `n`.
#[inline]
#[must_use]
pub const fn isqrt_u64(n: u64) -> u64 {
    n.isqrt()
}

/// The greatest integer whose square is at most `n`.
#[inline]
#[must_use]
pub const fn isqrt_u32(n: u32) -> u32 {
    n.isqrt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn floor_division() {
        assert_eq!(div_floor_i64(7, 2).unwrap(), 3);
        assert_eq!(div_floor_i64(-7, 2).unwrap(), -4);
        assert_eq!(div_floor_i64(7, -2).unwrap(), -4);
        assert_eq!(div_floor_i64(-7, -2).unwrap(), 3);
        assert_eq!(div_floor_i64(-6, 2).unwrap(), -3);
        assert_eq!(div_floor_i64(i64::MIN, 1).unwrap(), i64::MIN);
        assert!(div_floor_i64(1, 0).is_err());
        assert!(div_floor_i64(i64::MIN, -1).is_err());
        assert!(div_floor_i128(i128::MIN, -1).is_err());
        assert_eq!(div_floor_i128(-1, i128::MAX).unwrap(), -1);
    }

    #[test]
    fn round_division() {
        assert_eq!(div_round_i64(5, 2).unwrap(), 3);
        assert_eq!(div_round_i64(-5, 2).unwrap(), -3);
        assert_eq!(div_round_i64(4, 3).unwrap(), 1);
        assert_eq!(div_round_i64(5, 3).unwrap(), 2);
        assert_eq!(div_round_i64(-5, 3).unwrap(), -2);
        assert_eq!(div_round_i64(0, 7).unwrap(), 0);
        assert_eq!(div_round_i64(i64::MIN, 1).unwrap(), i64::MIN);
        assert_eq!(div_round_i64(i64::MAX, 1).unwrap(), i64::MAX);
        assert_eq!(div_round_i64(i64::MIN, 2).unwrap(), i64::MIN / 2);
        assert_eq!(div_round_i128(i128::MIN, 1).unwrap(), i128::MIN);
        assert_eq!(div_round_i128(i128::MAX, i128::MAX).unwrap(), 1);
        assert!(div_round_i64(1, 0).is_err());
        assert!(div_round_i64(1, -1).is_err());
    }

    #[test]
    fn checked() {
        assert!(checked_add_i64(i64::MAX, 1).is_err());
        assert!(checked_mul_u64(u64::MAX, 2).is_err());
        assert!(checked_sub_u32(0, 1).is_err());
        assert_eq!(checked_add_u64(1, 2).unwrap(), 3);
        assert_eq!(checked_shl_u128(1, 127).unwrap(), 1 << 127);
        assert!(checked_shl_u128(2, 127).is_err());
        assert!(checked_shl_u128(1, 128).is_err());
        assert_eq!(checked_shl_u128(0, 0).unwrap(), 0);
        assert!(u128_to_u64(1 << 64).is_err());
        assert!(i128_to_i64(i128::from(i64::MIN) - 1).is_err());
        assert!(div_u128(1, 0).is_err());
    }

    #[test]
    fn isqrt_is_const() {
        const R: u64 = isqrt_u64(1 << 62);
        assert_eq!(R, 1 << 31);
    }

    #[test]
    fn isqrt_edges() {
        assert_eq!(isqrt_u64(0), 0);
        assert_eq!(isqrt_u64(15), 3);
        assert_eq!(isqrt_u64(16), 4);
        assert_eq!(isqrt_u64(u64::MAX), u64::from(u32::MAX));
        assert_eq!(isqrt_u32(u32::MAX), 65535);
    }

    proptest! {
        #[test]
        fn div_round_matches_definition(a in any::<i64>(), b in 1i64..=i64::MAX) {
            let (a1, b1) = (i128::from(a), i128::from(b));
            let expected = a1.signum() * ((2 * a1.abs() + b1) / (2 * b1));
            prop_assert_eq!(i128::from(div_round_i64(a, b).unwrap()), expected);
        }

        #[test]
        fn div_floor_matches_euclid_model(a in any::<i64>(), b in any::<i64>()) {
            prop_assume!(b != 0 && !(a == i64::MIN && b == -1));
            let q = div_floor_i64(a, b).unwrap();
            let (a1, b1, q1) = (i128::from(a), i128::from(b), i128::from(q));
            let r = a1 - q1 * b1;
            prop_assert!(r == 0 || (r < 0) == (b1 < 0));
            prop_assert!(r.abs() < b1.abs());
        }

        #[test]
        fn isqrt_is_floor_sqrt(n in any::<u64>()) {
            let r = u128::from(isqrt_u64(n));
            prop_assert!(r * r <= u128::from(n));
            prop_assert!((r + 1) * (r + 1) > u128::from(n));
        }
    }
}
