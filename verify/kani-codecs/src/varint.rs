use normadb_write::build::compact::codec::{get_var, put_var};

fn encode(v: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(11);
    put_var(&mut out, v);
    out
}

#[kani::proof]
#[kani::unwind(12)]
fn put_var_then_get_var_round_trips_and_leaves_the_tail() {
    let v: u64 = kani::any();
    let tail: u8 = kani::any();
    let mut out = encode(v);
    let len = out.len();
    assert!((1..=10).contains(&len));
    out.push(tail);
    let mut buf = out.as_slice();
    assert_eq!(get_var(&mut buf), Some(v));
    assert_eq!(buf, &[tail]);
}

#[kani::proof]
#[kani::unwind(12)]
fn get_var_accepts_only_put_var_bytes() {
    let bytes: [u8; 11] = kani::any();
    let len: usize = kani::any_where(|&n: &usize| n <= bytes.len());
    let input = &bytes[..len];
    let mut buf = input;
    if let Some(v) = get_var(&mut buf) {
        let consumed = &input[..len - buf.len()];
        assert_eq!(consumed, encode(v).as_slice());
    }
}
