//! Property tests of the canonical encodings: JCS numbers against
//! ECMAScript `String(x)`, JCS idempotence, UTF-16 key order, ISO day
//! round-trips and scope prefixes.

use std::cmp::Ordering;

use normadb_types::jcs::{cmp_utf16, to_jcs_string, write_f64};
use normadb_types::uri::scope_is_within;
use normadb_types::{scope_prefixes, validate_scope, Day};
use proptest::prelude::*;
use serde_json::{Map, Value};

/// `ecmascript_numbers.json` was written once by `ecmascript_numbers.mjs`
/// under Node: every vector is `[f64 bits, String(x)]`.
#[test]
fn write_f64_matches_ecmascript_string() {
    let text = include_str!("vectors/ecmascript_numbers.json");
    let file: Value = serde_json::from_str(text).unwrap();
    let vectors = file["vectors"].as_array().unwrap();
    assert!(vectors.len() > 4000, "{}", vectors.len());
    for v in vectors {
        let hex = v[0].as_str().unwrap();
        let bits = u64::from_str_radix(hex.trim_start_matches("0x"), 16).unwrap();
        let mut out = String::new();
        write_f64(&mut out, f64::from_bits(bits)).unwrap();
        assert_eq!(out, v[1].as_str().unwrap(), "{hex}");
    }
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        any::<u64>()
            .prop_map(f64::from_bits)
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(Value::from),
        any::<String>().prop_map(Value::String),
    ];
    leaf.prop_recursive(4, 48, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(Value::Array),
            prop::collection::vec((any::<String>(), inner), 0..6)
                .prop_map(|kv| Value::Object(kv.into_iter().collect::<Map<_, _>>())),
        ]
    })
}

fn scope() -> impl Strategy<Value = String> {
    prop::collection::vec("[a-c]{1,3}", 0..5).prop_map(|segments| segments.join("/"))
}

proptest! {
    #[test]
    fn write_f64_round_trips_every_finite_double(bits in any::<u64>()) {
        let f = f64::from_bits(bits);
        prop_assume!(f.is_finite());
        let mut out = String::new();
        write_f64(&mut out, f).unwrap();
        let back: f64 = out.parse().unwrap();
        prop_assert_eq!(back.to_bits(), if f == 0.0 { 0 } else { bits }, "{}", out);
    }

    #[test]
    fn jcs_is_idempotent(v in json_value()) {
        let once = to_jcs_string(&v).unwrap();
        let reparsed: Value = serde_json::from_str(&once).unwrap();
        prop_assert_eq!(to_jcs_string(&reparsed).unwrap(), once);
    }

    #[test]
    fn cmp_utf16_orders_by_utf16_code_units(a in any::<String>(), b in any::<String>(), common in any::<String>()) {
        for (x, y) in [(a.clone(), b.clone()), (format!("{common}{a}"), format!("{common}{b}")), (format!("{a}{common}"), format!("{b}{common}"))] {
            prop_assert_eq!(cmp_utf16(&x, &y), x.encode_utf16().cmp(y.encode_utf16()));
            prop_assert_eq!(cmp_utf16(&y, &x), cmp_utf16(&x, &y).reverse());
        }
        prop_assert_eq!(cmp_utf16(&a, &a), Ordering::Equal);
    }

    #[test]
    fn days_round_trip_through_iso(raw in (i32::MIN + 1)..i32::MAX) {
        let day = Day(raw);
        let iso = day.to_iso_string().unwrap();
        prop_assert_eq!(Day::parse_iso(&iso).unwrap(), day, "{}", iso);
        let (y, m, d) = day.to_ymd();
        prop_assert_eq!(Day::from_ymd(y, m, d).unwrap(), day);
    }

    #[test]
    fn scope_prefixes_are_exactly_the_scopes_it_lies_within(s in scope(), other in scope()) {
        let prefixes = scope_prefixes(&s);
        prop_assert_eq!(prefixes.first().copied(), Some(""));
        prop_assert_eq!(prefixes.last().copied(), Some(s.as_str()));
        prop_assert_eq!(prefixes.len(), if s.is_empty() { 1 } else { s.split('/').count() + 1 });
        for pair in prefixes.windows(2) {
            prop_assert!(scope_is_within(pair[1], pair[0]));
            prop_assert!(validate_scope(pair[1]).is_ok());
        }
        prop_assert_eq!(scope_is_within(&s, &other), prefixes.contains(&other.as_str()));
    }
}
