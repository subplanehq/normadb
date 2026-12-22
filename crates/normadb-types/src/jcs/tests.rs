use proptest::prelude::*;

use super::*;
use serde_json::json;

fn num(bits: u64) -> String {
    let mut s = String::new();
    write_f64(&mut s, f64::from_bits(bits)).unwrap();
    s
}

/// RFC 8785 Appendix B.
#[test]
fn rfc8785_number_vectors() {
    let vectors: &[(u64, &str)] = &[
        (0x0000000000000000, "0"),
        (0x8000000000000000, "0"),
        (0x0000000000000001, "5e-324"),
        (0x8000000000000001, "-5e-324"),
        (0x7fefffffffffffff, "1.7976931348623157e+308"),
        (0xffefffffffffffff, "-1.7976931348623157e+308"),
        (0x4340000000000000, "9007199254740992"),
        (0xc340000000000000, "-9007199254740992"),
        (0x4430000000000000, "295147905179352830000"),
        (0x44b52d02c7e14af5, "9.999999999999997e+22"),
        (0x44b52d02c7e14af6, "1e+23"),
        (0x44b52d02c7e14af7, "1.0000000000000001e+23"),
        (0x444b1ae4d6e2ef4e, "999999999999999700000"),
        (0x444b1ae4d6e2ef4f, "999999999999999900000"),
        (0x444b1ae4d6e2ef50, "1e+21"),
        (0x3eb0c6f7a0b5ed8c, "9.999999999999997e-7"),
        (0x3eb0c6f7a0b5ed8d, "0.000001"),
        (0x41b3de4355555553, "333333333.3333332"),
        (0x41b3de4355555554, "333333333.33333325"),
        (0x41b3de4355555555, "333333333.3333333"),
        (0x41b3de4355555556, "333333333.3333334"),
        (0x41b3de4355555557, "333333333.33333343"),
        (0xbecbf647612f3696, "-0.0000033333333333333333"),
        (0x43143ff3c1cb0959, "1424953923781206.2"),
    ];
    for &(bits, expected) in vectors {
        assert_eq!(num(bits), expected, "{bits:#018x}");
    }
    for bits in [
        0x7fffffffffffffff_u64,
        0x7ff0000000000000,
        0xfff0000000000000,
    ] {
        assert!(write_f64(&mut String::new(), f64::from_bits(bits)).is_err());
    }
}

#[test]
fn more_numbers() {
    assert_eq!(num(1.0f64.to_bits()), "1");
    assert_eq!(num(1.5f64.to_bits()), "1.5");
    assert_eq!(num(0.1f64.to_bits()), "0.1");
    assert_eq!(num(1e21f64.to_bits()), "1e+21");
    assert_eq!(num(1e-7f64.to_bits()), "1e-7");
    assert_eq!(num(123e-20f64.to_bits()), "1.23e-18");
    assert_eq!(
        to_jcs_string(&json!([-0.0, 4.50, 2e-3, 1e30, 56])).unwrap(),
        "[0,4.5,0.002,1e+30,56]"
    );
    assert_eq!(
        to_jcs_string(&json!(9007199254740992u64)).unwrap(),
        "9007199254740992"
    );
    assert_eq!(
        to_jcs_string(&json!(-9007199254740992i64)).unwrap(),
        "-9007199254740992"
    );
    assert_eq!(
        to_jcs_string(&json!(9007199254740993u64)).unwrap(),
        "9007199254740993"
    );
    assert_eq!(
        to_jcs_string(&json!(i64::MIN)).unwrap(),
        "-9223372036854775808"
    );
}

#[test]
fn non_finite_rejected_through_serialize() {
    assert!(to_jcs_bytes(&f64::NAN).is_err());
    assert!(to_jcs_bytes(&vec![1.0f32, f32::INFINITY]).is_err());
    #[derive(Serialize)]
    struct S {
        x: Option<f64>,
    }
    assert!(to_jcs_bytes(&S {
        x: Some(f64::NEG_INFINITY)
    })
    .is_err());
    assert_eq!(to_jcs_bytes(&S { x: Some(2.0) }).unwrap(), br#"{"x":2}"#);
}

/// RFC 8785 §3.2.3 sorting example.
#[test]
fn utf16_key_order() {
    let v = json!({
        "\u{20ac}": "Euro Sign",
        "\r": "Carriage Return",
        "\u{fb33}": "Hebrew Letter Dalet With Dagesh",
        "1": "One",
        "\u{1f600}": "Emoji: Grinning Face",
        "\u{80}": "Control",
        "\u{f6}": "Latin Small Letter O With Diaeresis"
    });
    let s = to_jcs_string(&v).unwrap();
    let expected = "{\"\\r\":\"Carriage Return\",\"1\":\"One\",\"\u{80}\":\"Control\",\
                    \"\u{f6}\":\"Latin Small Letter O With Diaeresis\",\
                    \"\u{20ac}\":\"Euro Sign\",\"\u{1f600}\":\"Emoji: Grinning Face\",\
                    \"\u{fb33}\":\"Hebrew Letter Dalet With Dagesh\"}";
    assert_eq!(s, expected);
    assert_eq!(cmp_utf16("\u{1f600}", "\u{fb33}"), Ordering::Less);
    assert!("\u{1f600}".as_bytes() > "\u{fb33}".as_bytes());
    assert_eq!(cmp_utf16("a", "ab"), Ordering::Less);
}

/// RFC 8785 §3.2.2 / Appendix example "structures".
#[test]
fn rfc8785_main_example() {
    let v: Value = serde_json::from_str(
        r#"{
          "numbers": [333333333.33333329, 1E30, 4.50, 2e-3, 0.000000000000000000000000001],
          "string": "\u20ac$\u000F\u000aA'\u0042\u0022\u005c\\\"\/",
          "literals": [null, true, false]
        }"#,
    )
    .unwrap();
    let expected = "{\"literals\":[null,true,false],\
        \"numbers\":[333333333.3333333,1e+30,4.5,0.002,1e-27],\
        \"string\":\"\u{20ac}$\\u000f\\nA'B\\\"\\\\\\\\\\\"/\"}";
    assert_eq!(to_jcs_string(&v).unwrap(), expected);
}

#[test]
fn string_escapes() {
    let v = json!("\u{0}\u{1f}\u{7f}\u{8}\u{c}\t\n\r\"\\/\u{2028}é");
    assert_eq!(
        to_jcs_string(&v).unwrap(),
        "\"\\u0000\\u001f\u{7f}\\b\\f\\t\\n\\r\\\"\\\\/\u{2028}é\""
    );
}

/// A tiny deterministic generator, so the equivalence tests below need no
/// extra dependency and are reproducible.
fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// The original definitions, kept as references for the optimized ones.
mod reference {
    use std::cmp::Ordering;
    use std::fmt::Write as _;

    pub(super) fn cmp_utf16(a: &str, b: &str) -> Ordering {
        a.encode_utf16().cmp(b.encode_utf16())
    }

    pub(super) fn write_string(out: &mut String, s: &str) {
        out.push('"');
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\u{08}' => out.push_str("\\b"),
                '\u{0C}' => out.push_str("\\f"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                c if u32::from(c) < 0x20 => {
                    let _ = write!(out, "\\u{:04x}", u32::from(c));
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }

    /// The former `write_f64`: Rust's `{:e}` digits, re-resolved to
    /// the even digit string on an exact tie, then reshaped.
    pub(super) fn write_f64(out: &mut String, f: f64) {
        if f == 0.0 {
            out.push('0');
            return;
        }
        if f < 0.0 {
            out.push('-');
        }
        let (digits, exp) = shortest_digits(f.abs());
        let digit_count = i64::try_from(digits.len()).unwrap();
        let point = exp + 1;
        let zeros = |n: i64| "0".repeat(usize::try_from(n).unwrap());
        if digit_count <= point && point <= 21 {
            out.push_str(&digits);
            out.push_str(&zeros(point - digit_count));
        } else if 0 < point && point <= 21 {
            let split = usize::try_from(point).unwrap();
            out.push_str(&digits[..split]);
            out.push('.');
            out.push_str(&digits[split..]);
        } else if -6 < point && point <= 0 {
            out.push_str("0.");
            out.push_str(&zeros(-point));
            out.push_str(&digits);
        } else {
            let e = point - 1;
            out.push_str(&digits[..1]);
            if digit_count > 1 {
                out.push('.');
                out.push_str(&digits[1..]);
            }
            let _ = write!(
                out,
                "e{}{}",
                if e < 0 { '-' } else { '+' },
                e.unsigned_abs()
            );
        }
    }

    fn split_sci(sci: &str) -> (String, i64) {
        let (mantissa, exp) = sci.split_once('e').unwrap_or((sci, "0"));
        let digits = mantissa.chars().filter(char::is_ascii_digit).collect();
        (digits, exp.parse().unwrap_or(0))
    }

    fn shortest_digits(a: f64) -> (String, i64) {
        let (digits, exp) = split_sci(&format!("{a:e}"));
        let (exact, exact_exp) = split_sci(&format!("{a:.800e}"));
        let exact = exact.trim_end_matches('0');
        let k = digits.len();
        if exact_exp != exp || exact.len() != k + 1 || !exact.ends_with('5') {
            return (digits, exp);
        }
        let low = &exact[..k];
        let mut high = low.as_bytes().to_vec();
        let mut i = k;
        while i > 0 {
            i -= 1;
            if high[i] == b'9' {
                high[i] = b'0';
            } else {
                high[i] += 1;
                break;
            }
        }
        if high.first() == Some(&b'0') {
            return (digits, exp);
        }
        let high = String::from_utf8(high).unwrap();
        let even = if low.as_bytes()[k - 1] % 2 == 0 {
            low.to_owned()
        } else {
            high
        };
        if even == digits {
            return (digits, exp);
        }
        let k_exp = i64::try_from(k).unwrap() - 1;
        let candidate = format!("{even}e{}", exp - k_exp);
        if candidate.parse::<f64>() == Ok(a) {
            (even, exp)
        } else {
            (digits, exp)
        }
    }
}

#[test]
fn cmp_utf16_matches_reference() {
    let alphabet = [
        "",
        "a",
        "b",
        "z",
        "\u{7f}",
        "é",
        "\u{7ff}",
        "\u{800}",
        "\u{d7ff}",
        "\u{e000}",
        "\u{ffff}",
        "\u{10000}",
        "\u{1f600}",
        "\u{10ffff}",
        "ab",
        "a\u{e000}",
        "a\u{10000}",
    ];
    for x in alphabet {
        for y in alphabet {
            for z in ["", "a", "\u{fffd}", "\u{1f600}"] {
                let (a, b) = (format!("{x}{z}"), format!("{y}{z}"));
                assert_eq!(
                    cmp_utf16(&a, &b),
                    reference::cmp_utf16(&a, &b),
                    "{a:?} {b:?}"
                );
                let (a, b) = (format!("{z}{x}"), format!("{z}{y}"));
                assert_eq!(
                    cmp_utf16(&a, &b),
                    reference::cmp_utf16(&a, &b),
                    "{a:?} {b:?}"
                );
            }
        }
    }
    assert_eq!(cmp_utf16("\u{10000}", "\u{e000}"), Ordering::Less);
}

#[test]
fn write_string_matches_reference() {
    let mut state = 0x9e37_79b9_7f4a_7c15;
    let pieces = [
        'a',
        '"',
        '\\',
        '\u{0}',
        '\u{8}',
        '\u{c}',
        '\n',
        '\r',
        '\t',
        '\u{1f}',
        '\u{7f}',
        'é',
        '\u{2028}',
        '\u{1f600}',
        '/',
    ];
    for len in 0..40 {
        let s: String = (0..len)
            .map(|_| pieces[usize::try_from(xorshift(&mut state) % 15).unwrap()])
            .collect();
        let (mut fast, mut slow) = (String::new(), String::new());
        write_string(&mut fast, &s);
        reference::write_string(&mut slow, &s);
        assert_eq!(fast, slow, "{s:?}");
    }
}

fn assert_same_number(a: f64) {
    if !a.is_finite() {
        return;
    }
    let (mut fast, mut slow) = (String::new(), String::new());
    write_f64(&mut fast, a).unwrap();
    reference::write_f64(&mut slow, a);
    assert_eq!(fast, slow, "{:#018x}", a.to_bits());
}

#[test]
fn write_f64_matches_reference() {
    let mut state = 0x2545_f491_4f6c_dd1d;
    for _ in 0..20_000 {
        let bits = xorshift(&mut state);
        assert_same_number(f64::from_bits(bits));
        assert_same_number(f64::from(f32::from_bits(
            u32::try_from(bits >> 32).unwrap(),
        )));
        assert_same_number(f64::from_bits(bits & 0x000f_ffff_ffff_ffff));
        assert_same_number(f64::from(f32::from_bits(
            u32::try_from(bits & 0x807f_ffff).unwrap(),
        )));
    }
    for e in -330..=310 {
        let p = 10f64.powi(e);
        for x in [
            p,
            -p,
            f64::from_bits(p.to_bits() + 1),
            f64::from_bits(p.to_bits().saturating_sub(1)),
        ] {
            assert_same_number(x);
        }
        assert_same_number(format!("1e{e}").parse().unwrap());
        assert_same_number(format!("123456789e{e}").parse().unwrap());
    }
    for (b, b32) in [
        (1e21f64, 1e21f32),
        (1e-7, 1e-7),
        (1e-6, 1e-6),
        (1e20, 1e20),
        (9.999_999_999_999_999e20, 9.999_999e20),
        (1e-5, 1e-5),
    ] {
        for step in 0..64u64 {
            assert_same_number(f64::from_bits(b.to_bits() + step));
            assert_same_number(f64::from_bits(b.to_bits().saturating_sub(step)));
            assert_same_number(f64::from(f32::from_bits(
                b32.to_bits().wrapping_add(u32::try_from(step).unwrap()),
            )));
        }
    }
    for bits in 0..4096u64 {
        assert_same_number(f64::from_bits(bits));
        assert_same_number(f64::from_bits(0x000f_ffff_ffff_ffff - bits));
        assert_same_number(f64::from_bits(0x0010_0000_0000_0000 + bits));
        assert_same_number(f64::from_bits(0x7fef_ffff_ffff_ffff - bits));
        assert_same_number(f64::from(f32::from_bits(u32::try_from(bits).unwrap())));
    }
    assert_same_number(-0.0);
    assert_same_number(f64::from(f32::MIN_POSITIVE));
    assert_same_number(f64::from(f32::MAX));
    for n in 0..20_000u64 {
        let x = n * 1_234_567;
        for v in [x, (1u64 << 53) - n, (1u64 << 53) + 2 * n, n] {
            #[expect(clippy::cast_precision_loss, reason = "integers up to and past 2^53")]
            let f = v as f64;
            assert_same_number(f);
            assert_same_number(-f);
        }
    }
    for n in 1..2000u32 {
        assert_same_number(f64::from(n) / 1000.0);
        assert_same_number(f64::from(n) * 0.5f64.powi(i32::try_from(n % 60).unwrap()));
        assert_same_number(f64::from(n) * 2f64.powi(i32::try_from(n % 80).unwrap() + 40));
        assert_same_number(f64::from(n as f32 / 1000.0));
        assert_same_number(f64::from((n as f32).sqrt() - 20.0));
    }
}

/// Run with `NORMADB_JCS_FLOATS=<count>` in release for a longer
/// randomized comparison.
#[test]
fn write_f64_matches_reference_long() {
    let count: u64 = std::env::var("NORMADB_JCS_FLOATS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut state = 0x9e37_79b9_7f4a_7c15;
    for _ in 0..count {
        let bits = xorshift(&mut state);
        assert_same_number(f64::from_bits(bits));
        assert_same_number(f64::from(f32::from_bits(
            u32::try_from(bits >> 32).unwrap(),
        )));
    }
}

#[test]
fn canonical_object_matches_whole_serialisation() {
    let v = json!({"\u{1f600}": 1, "b": [1.5, {"z": null}], "a": "x", "\u{fb33}": true});
    let map = v.as_object().unwrap();
    let mut obj = CanonicalObject::new(map).unwrap();
    assert_eq!(obj.to_jcs_bytes(), to_jcs_string(&v).unwrap().into_bytes());
    assert_eq!(obj.sha256(), jcs_sha256(&v).unwrap());
    let mut whole = map.clone();
    for (k, val) in [("c", json!(2e-7)), ("a", json!({"q": 1})), ("", json!([]))] {
        obj.insert(k, &val).unwrap();
        whole.insert(k.to_owned(), val);
        let w = Value::Object(whole.clone());
        assert_eq!(obj.to_jcs_bytes(), to_jcs_string(&w).unwrap().into_bytes());
        assert_eq!(obj.sha256(), jcs_sha256(&w).unwrap());
    }
    assert_eq!(CanonicalObject::default().to_jcs_bytes(), b"{}");
}

#[test]
fn nested_and_hash() {
    let v = json!({"b": [1, {"z": null, "a": true}], "a": {}, "c": []});
    assert_eq!(
        to_jcs_string(&v).unwrap(),
        r#"{"a":{},"b":[1,{"a":true,"z":null}],"c":[]}"#
    );
    let h1 = jcs_sha256(&v).unwrap();
    let reordered: Value =
        serde_json::from_str(r#"{ "c": [], "a": {}, "b": [1, {"a": true, "z": null}] }"#).unwrap();
    assert_eq!(jcs_sha256(&reordered).unwrap(), h1);
    assert_eq!(
        h1,
        Sha256::digest(br#"{"a":{},"b":[1,{"a":true,"z":null}],"c":[]}"#)
    );
    assert_eq!(prefixed_jcs_sha256(b"", &v).unwrap(), h1);
    let odd = json!({"s": "tab\t\u{1}\"é", "n": [-0.0, 1e21, 1.5e-7, 123_456_789_012_u64, -3]});
    let mut prefixed = b"tag\n".to_vec();
    prefixed.extend_from_slice(to_jcs_string(&odd).unwrap().as_bytes());
    assert_eq!(
        prefixed_jcs_sha256(b"tag\n", &odd).unwrap(),
        Sha256::digest(&prefixed)
    );
}

proptest::proptest! {
    #[test]
    fn cmp_utf16_orders_by_utf16_code_units(a in any::<String>(), b in any::<String>(), common in any::<String>()) {
        for (x, y) in [(a.clone(), b.clone()), (format!("{common}{a}"), format!("{common}{b}")), (format!("{a}{common}"), format!("{b}{common}"))] {
            prop_assert_eq!(cmp_utf16(&x, &y), x.encode_utf16().cmp(y.encode_utf16()));
            prop_assert_eq!(cmp_utf16(&y, &x), cmp_utf16(&x, &y).reverse());
        }
        prop_assert_eq!(cmp_utf16(&a, &a), Ordering::Equal);
    }
}
