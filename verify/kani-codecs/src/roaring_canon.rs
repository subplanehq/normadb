use normadb_arith::roaring_canon::{
    deserialize_canonical_roaring, deserialize_portable_roaring, serialize_canonical_roaring,
};
use roaring::RoaringBitmap;

const MAX_VALUES: usize = 2;
const RUN_LEN: u32 = 4;
const INPUT_BYTES: usize = 12;

fn round_trips(set: &RoaringBitmap) {
    let bytes = serialize_canonical_roaring(set);
    let back_equal = crate::without_drop(deserialize_canonical_roaring(&bytes), |r| {
        r.is_ok_and(|back| back.iter().eq(set.iter()))
    });
    assert!(
        back_equal,
        "canonical bytes rejected or decoded to another set"
    );
}

#[kani::proof]
#[kani::unwind(5)]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn canonical_encoding_round_trips_sets_of_at_most_two_values() {
    let values: [u32; MAX_VALUES] = kani::any();
    let len: usize = kani::any_where(|&n: &usize| n <= MAX_VALUES);
    round_trips(&values[..len].iter().copied().collect());
}

#[kani::proof]
#[kani::unwind(6)]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn canonical_encoding_round_trips_four_consecutive_values() {
    let start: u32 = kani::any_where(|&s: &u32| s <= u32::MAX - (RUN_LEN - 1));
    round_trips(&(start..start + RUN_LEN).collect());
}

#[kani::proof]
#[kani::unwind(16)]
#[kani::stub(std::fmt::format, crate::format_without_text)]
fn decoders_never_panic_and_canonical_decode_accepts_only_canonical_bytes() {
    let bytes: [u8; INPUT_BYTES] = kani::any();
    let input = &bytes[..];
    crate::without_drop(deserialize_portable_roaring(input), |_| ());
    crate::without_drop(deserialize_canonical_roaring(input), |r| {
        if let Ok(set) = r {
            assert_eq!(serialize_canonical_roaring(set).as_slice(), input);
        }
    });
}
