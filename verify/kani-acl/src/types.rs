use normadb_types::model::validate_label;

use crate::spec::{label_is_valid, MAX_LABEL_BYTES};

fn no_message(_: std::fmt::Arguments<'_>) -> String {
    String::new()
}

const ALPHABET: [char; 5] = ['p', 'u', ':', 'é', 'c'];

fn any_label(max_chars: usize) -> String {
    let len: usize = kani::any_where(|l: &usize| *l <= max_chars);
    let mut out = String::with_capacity(max_chars * 2);
    for i in 0..max_chars {
        if i < len {
            let pick: usize = kani::any_where(|p: &usize| *p < ALPHABET.len());
            out.push(ALPHABET[pick]);
        }
    }
    out
}

#[kani::proof]
#[kani::stub(std::fmt::format, no_message)]
#[kani::stub(std::fmt::format, no_message)]
#[kani::stub(std::fmt::format, no_message)]
#[kani::unwind(7)]
fn validate_label_matches_spec_short() {
    let label = any_label(5);
    let accepted = validate_label(&label).is_ok();
    kani::cover!(accepted && label.len() == 3);
    kani::cover!(!accepted && label.contains(':'));
    kani::cover!(accepted && label.matches(':').count() > 1);
    kani::cover!(accepted && label.contains('é'));
    assert_eq!(accepted, label_is_valid(&label));
}

#[kani::proof]
#[kani::unwind(8)]
fn validate_label_public_exactly() {
    let mut label = String::from("public");
    let tweak: u8 = kani::any_where(|t: &u8| *t < 4);
    match tweak {
        0 => {}
        1 => {
            label.pop();
        }
        2 => label.push(':'),
        _ => label.insert(0, 'P'),
    }
    assert_eq!(validate_label(&label).is_ok(), label_is_valid(&label));
    assert_eq!(validate_label(&label).is_ok(), tweak == 0);
}

const LONG: usize = MAX_LABEL_BYTES + 2;

#[kani::proof]
#[kani::unwind(260)]
fn validate_label_length_bound() {
    let mut bytes = [b'v'; LONG];
    bytes[0] = b'n';
    bytes[1] = b':';
    let len: usize = kani::any_where(|l: &usize| (MAX_LABEL_BYTES - 1..=LONG).contains(l));
    let Ok(label) = std::str::from_utf8(&bytes[..len]) else {
        return;
    };
    assert_eq!(validate_label(label).is_ok(), len <= MAX_LABEL_BYTES);
}
