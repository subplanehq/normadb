use normadb_arith::int::{
    checked_shl_u128, div_floor_i64, div_round_i128, div_round_i64, isqrt_u32,
};
use normadb_arith::vector::dot_i8_scalar;

fn settled<T: Copy, E>(r: Result<T, E>) -> Option<T> {
    crate::without_drop(r, |r| r.ok().copied())
}

fn any_i32_range_i64() -> i64 {
    i64::from(kani::any::<i32>())
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn div_floor_i64_is_floor_division_on_i32_range_operands() {
    let (a, b) = (any_i32_range_i64(), any_i32_range_i64());
    match settled(div_floor_i64(a, b)) {
        Some(q) => {
            let r = a - q * b;
            assert!(r == 0 || (r < 0) == (b < 0));
            assert!(r.abs() < b.abs());
        }
        None => {
            assert!(b == 0);
        }
    }
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn div_floor_i64_fails_on_min_over_minus_one() {
    assert!(settled(div_floor_i64(i64::MIN, -1)).is_none());
}

fn rounds_half_away_from_zero(a: i64, b: i64, q: i64) -> bool {
    let twice_error = 2 * (a - q * b);
    (-b..=b).contains(&twice_error) && (twice_error != b || a < 0) && (twice_error != -b || a > 0)
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn div_round_i64_rounds_half_away_from_zero_on_i32_range_operands() {
    let a = any_i32_range_i64();
    let b = any_i32_range_i64();
    kani::assume(b > 0);
    let q = settled(div_round_i64(a, b));
    assert!(matches!(q, Some(q) if rounds_half_away_from_zero(a, b, q)));
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn div_round_i64_rejects_non_positive_divisors() {
    let a: i64 = kani::any();
    let b: i64 = kani::any_where(|&b: &i64| b <= 0);
    assert!(settled(div_round_i64(a, b)).is_none());
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn div_round_extremes_do_not_overflow() {
    assert_eq!(settled(div_round_i64(i64::MIN, 1)), Some(i64::MIN));
    assert_eq!(settled(div_round_i64(i64::MIN, 2)), Some(i64::MIN / 2));
    assert_eq!(settled(div_round_i64(i64::MAX, 2)), Some(i64::MAX / 2 + 1));
    assert_eq!(settled(div_round_i128(i128::MIN, 1)), Some(i128::MIN));
    assert_eq!(
        settled(div_round_i128(i128::MIN, 3)),
        Some(i128::MIN / 3 - 1)
    );
}

#[kani::proof]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn checked_shl_u128_fails_exactly_when_a_bit_is_lost() {
    let a: u128 = kani::any();
    let s: u32 = kani::any();
    let keeps_every_bit = s < 128 && (a == 0 || a.leading_zeros() >= s);
    match settled(checked_shl_u128(a, s)) {
        Some(v) => {
            assert!(keeps_every_bit);
            assert_eq!(v >> s, a);
        }
        None => {
            assert!(!keeps_every_bit);
        }
    }
}

#[kani::proof]
fn isqrt_u32_is_floor_square_root() {
    let n: u32 = kani::any();
    let r = u64::from(isqrt_u32(n));
    assert!(r * r <= u64::from(n));
    assert!((r + 1) * (r + 1) > u64::from(n));
}

const DOT_LEN: usize = 9;

#[kani::proof]
#[kani::unwind(11)]
fn dot_i8_scalar_equals_the_exact_sum() {
    let a: [i8; DOT_LEN] = kani::any();
    let b: [i8; DOT_LEN] = kani::any();
    let mut exact = 0i64;
    for i in 0..DOT_LEN {
        exact += i64::from(a[i]) * i64::from(b[i]);
    }
    assert_eq!(i64::from(dot_i8_scalar(&a, &b)), exact);
}
