use std::cmp::Ordering;

use normadb_types::jcs::{cmp_utf16, write_jcs_string};

const MAX_CHARS: usize = 2;

fn any_string() -> String {
    let chars: [char; MAX_CHARS] = kani::any();
    let len: usize = kani::any_where(|&n: &usize| n <= MAX_CHARS);
    chars[..len].iter().collect()
}

fn rfc8785_reference(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{9}' => out.push_str("\\t"),
            '\u{a}' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\u{d}' => out.push_str("\\r"),
            c if u32::from(c) < 0x20 => {
                let hex = b"0123456789abcdef";
                let n = u32::from(c) as usize;
                out.push_str("\\u00");
                out.push(char::from(hex[n >> 4]));
                out.push(char::from(hex[n & 0xf]));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn hex_digit(c: char) -> Option<u32> {
    match c {
        '0'..='9' => Some(u32::from(c) - u32::from('0')),
        'a'..='f' => Some(u32::from(c) - u32::from('a') + 10),
        'A'..='F' => Some(u32::from(c) - u32::from('A') + 10),
        _ => None,
    }
}

fn parse_json_string(json: &str) -> Option<String> {
    let inner = json.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::new();
    let mut it = inner.chars();
    while let Some(c) = it.next() {
        match c {
            '"' => return None,
            c if u32::from(c) < 0x20 => return None,
            '\\' => out.push(match it.next()? {
                '"' => '"',
                '\\' => '\\',
                '/' => '/',
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' => {
                    let mut n = 0u32;
                    for _ in 0..4 {
                        n = n * 16 + hex_digit(it.next()?)?;
                    }
                    char::from_u32(n)?
                }
                _ => return None,
            }),
            c => out.push(c),
        }
    }
    Some(out)
}

#[kani::proof]
#[kani::unwind(10)]
fn write_jcs_string_escapes_exactly_what_rfc8785_requires() {
    let s = any_string();
    let mut out = String::new();
    write_jcs_string(&mut out, &s);
    assert_eq!(out, rfc8785_reference(&s));
}

#[kani::proof]
#[kani::unwind(16)]
fn write_jcs_string_parses_back_to_the_same_string() {
    let s = any_string();
    let mut out = String::new();
    write_jcs_string(&mut out, &s);
    assert_eq!(parse_json_string(&out).as_deref(), Some(s.as_str()));
}

#[kani::proof]
#[kani::unwind(10)]
fn cmp_utf16_equals_utf16_code_unit_order() {
    let a = any_string();
    let b = any_string();
    let expected: Ordering = a.encode_utf16().cmp(b.encode_utf16());
    assert_eq!(cmp_utf16(&a, &b), expected);
}
