//! Property tests of the canonical encodings: JCS numbers against
//! ECMAScript `String(x)`, JCS idempotence, ISO day round-trips and scope
//! prefixes.

use normadb_types::jcs::to_jcs_string;
use normadb_types::{scope_prefixes, validate_scope, Day};
use proptest::prelude::*;
use serde_json::{Map, Value};

/// `ecmascript_numbers.json` was written once by `ecmascript_numbers.mjs`
/// under Node: every vector is `[f64 bits, String(x)]`.
#[test]
fn numbers_match_ecmascript_string() {
    let text = include_str!("vectors/ecmascript_numbers.json");
    let file: Value = serde_json::from_str(text).unwrap();
    let vectors = file["vectors"].as_array().unwrap();
    assert!(vectors.len() > 4000, "{}", vectors.len());
    for v in vectors {
        let hex = v[0].as_str().unwrap();
        let bits = u64::from_str_radix(hex.trim_start_matches("0x"), 16).unwrap();
        let out = to_jcs_string(&Value::from(f64::from_bits(bits))).unwrap();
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
    fn every_finite_double_round_trips(bits in any::<u64>()) {
        let f = f64::from_bits(bits);
        prop_assume!(f.is_finite());
        let out = to_jcs_string(&Value::from(f)).unwrap();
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
    fn days_round_trip_through_iso(raw in (i32::MIN + 1)..i32::MAX) {
        let day = Day(raw);
        let iso = day.to_iso_string().unwrap();
        prop_assert_eq!(Day::parse_iso(&iso).unwrap(), day, "{}", iso);
        let (y, m, d) = day.to_ymd();
        prop_assert_eq!(Day::from_ymd(y, m, d).unwrap(), day);
    }

    #[test]
    fn scope_prefixes_grow_by_one_segment(s in scope()) {
        let prefixes = scope_prefixes(&s);
        prop_assert_eq!(prefixes.first().copied(), Some(""));
        prop_assert_eq!(prefixes.last().copied(), Some(s.as_str()));
        prop_assert_eq!(prefixes.len(), if s.is_empty() { 1 } else { s.split('/').count() + 1 });
        for pair in prefixes.windows(2) {
            let rest = pair[1].strip_prefix(pair[0]).unwrap();
            let segment = if pair[0].is_empty() { rest } else { rest.strip_prefix('/').unwrap() };
            prop_assert!(!segment.is_empty() && !segment.contains('/'));
            prop_assert!(validate_scope(pair[1]).is_ok());
        }
    }
}
