//! A small JSON Schema (draft 2020-12) validator covering the keywords the
//! published schemas in `schemas/` use: `type`, `enum`, `const`,
//! `properties`, `required`, `additionalProperties`, `items`, `oneOf`,
//! `anyOf`, `allOf`, `$ref` (local and cross-schema by `$id`), `pattern`
//! (the fixed set the schemas use), `format`, `minimum`, `maximum`,
//! `minLength`, `maxLength` and `minItems`. Annotation keywords are
//! ignored. An unknown assertion keyword fails loudly so the validator
//! never silently accepts what it does not check.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::collections::BTreeMap;

use serde_json::Value;

/// The published schemas, by name and `$id`.
pub struct Schemas {
    by_id: BTreeMap<String, Value>,
}

pub const SCHEMA_NAMES: [&str; 8] = [
    "query-request",
    "evidence-pack",
    "manifest",
    "batch-input",
    "error",
    "mutate-request",
    "draft",
    "sync-request",
];

const ANNOTATIONS: [&str; 9] = [
    "$schema",
    "$id",
    "$defs",
    "title",
    "description",
    "default",
    "examples",
    "$comment",
    "contentEncoding",
];

impl Schemas {
    /// Loads every schema in `schemas/`.
    pub fn load() -> Self {
        let mut by_id = BTreeMap::new();
        for n in SCHEMA_NAMES {
            let s = load_schema(n);
            let id = s["$id"].as_str().expect("$id").to_owned();
            by_id.insert(id, s);
        }
        Self { by_id }
    }

    fn root(&self, name: &str) -> &Value {
        &self.by_id[&format!("urn:normadb:schema:v1:{name}")]
    }

    /// Validates `value` against the root of schema `name`.
    #[track_caller]
    pub fn check(&self, name: &str, value: &Value) {
        self.check_ptr(name, "", value);
    }

    /// Validates `value` against `#<pointer>` of schema `name`, e.g.
    /// `/$defs/versions`.
    #[track_caller]
    pub fn check_ptr(&self, name: &str, pointer: &str, value: &Value) {
        let id = format!("urn:normadb:schema:v1:{name}");
        let schema = self
            .root(name)
            .pointer(pointer)
            .unwrap_or_else(|| panic!("{name}#{pointer} does not exist"));
        let mut errors = Vec::new();
        self.validate(&id, schema, value, "$", &mut errors);
        assert!(
            errors.is_empty(),
            "{name}#{pointer} rejects the value:\n  {}\nvalue: {}",
            errors.join("\n  "),
            serde_json::to_string_pretty(value).unwrap()
        );
    }

    /// Whether `value` is valid against `#<pointer>` of schema `name`.
    pub fn is_valid(&self, name: &str, pointer: &str, value: &Value) -> bool {
        let id = format!("urn:normadb:schema:v1:{name}");
        let schema = self.root(name).pointer(pointer).expect("pointer");
        let mut errors = Vec::new();
        self.validate(&id, schema, value, "$", &mut errors);
        errors.is_empty()
    }

    fn resolve<'a>(&'a self, base: &str, r: &str) -> (String, &'a Value) {
        let (doc, frag) = match r.split_once('#') {
            Some(("", f)) => (base.to_owned(), f),
            Some((d, f)) => (d.to_owned(), f),
            None => (r.to_owned(), ""),
        };
        let root = self
            .by_id
            .get(&doc)
            .unwrap_or_else(|| panic!("unresolvable $ref {r:?} from {base}"));
        let target = root
            .pointer(frag)
            .unwrap_or_else(|| panic!("unresolvable $ref {r:?} from {base}"));
        (doc, target)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end scenario reads best as one linear script"
    )]
    fn validate(&self, base: &str, s: &Value, v: &Value, at: &str, errs: &mut Vec<String>) {
        let Some(obj) = s.as_object() else {
            if s == &Value::Bool(false) {
                errs.push(format!("{at}: not allowed"));
            }
            return;
        };
        for (k, kw) in obj {
            match k.as_str() {
                "$ref" => {
                    let (doc, target) = self.resolve(base, kw.as_str().unwrap());
                    self.validate(&doc, target, v, at, errs);
                }
                "type" => {
                    let types: Vec<&str> = match kw {
                        Value::String(t) => vec![t.as_str()],
                        Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
                        _ => panic!("bad type keyword"),
                    };
                    if !types.iter().any(|t| type_matches(t, v)) {
                        errs.push(format!("{at}: expected type {types:?}, got {v}"));
                    }
                }
                "enum" => {
                    if !kw.as_array().unwrap().contains(v) {
                        errs.push(format!("{at}: {v} not in enum {kw}"));
                    }
                }
                "const" => {
                    if kw != v {
                        errs.push(format!("{at}: {v} is not const {kw}"));
                    }
                }
                "properties" => {
                    if let Value::Object(o) = v {
                        for (name, sub) in kw.as_object().unwrap() {
                            if let Some(x) = o.get(name) {
                                self.validate(base, sub, x, &format!("{at}.{name}"), errs);
                            }
                        }
                    }
                }
                "required" => {
                    if let Value::Object(o) = v {
                        for r in kw.as_array().unwrap() {
                            let r = r.as_str().unwrap();
                            if !o.contains_key(r) {
                                errs.push(format!("{at}: missing required member {r:?}"));
                            }
                        }
                    }
                }
                "additionalProperties" => {
                    if let Value::Object(o) = v {
                        let known = obj.get("properties").and_then(Value::as_object);
                        for (name, x) in o {
                            if known.is_some_and(|p| p.contains_key(name)) {
                                continue;
                            }
                            match kw {
                                Value::Bool(true) => {}
                                Value::Bool(false) => {
                                    errs.push(format!("{at}: unexpected member {name:?}"));
                                }
                                sub => {
                                    self.validate(base, sub, x, &format!("{at}.{name}"), errs);
                                }
                            }
                        }
                    }
                }
                "items" => {
                    if let Value::Array(a) = v {
                        for (i, x) in a.iter().enumerate() {
                            self.validate(base, kw, x, &format!("{at}[{i}]"), errs);
                        }
                    }
                }
                "oneOf" | "anyOf" => {
                    let n = kw
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|sub| {
                            let mut e = Vec::new();
                            self.validate(base, sub, v, at, &mut e);
                            e.is_empty()
                        })
                        .count();
                    let ok = if k == "oneOf" { n == 1 } else { n >= 1 };
                    if !ok {
                        errs.push(format!("{at}: {n} branches of {k} match {v}"));
                    }
                }
                "allOf" => {
                    for sub in kw.as_array().unwrap() {
                        self.validate(base, sub, v, at, errs);
                    }
                }
                "pattern" => {
                    if let Value::String(x) = v {
                        if !pattern_matches(kw.as_str().unwrap(), x) {
                            errs.push(format!("{at}: {x:?} does not match {kw}"));
                        }
                    }
                }
                "format" => {
                    if let Value::String(x) = v {
                        if kw == "date" && !pattern_matches("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", x) {
                            errs.push(format!("{at}: {x:?} is not a date"));
                        }
                    }
                }
                "minimum" | "maximum" => {
                    if let Some(x) = v.as_f64() {
                        let bound = kw.as_f64().unwrap();
                        let bad = if k == "minimum" { x < bound } else { x > bound };
                        if bad {
                            errs.push(format!("{at}: {x} violates {k} {bound}"));
                        }
                    }
                }
                "minLength" | "maxLength" => {
                    if let Value::String(x) = v {
                        let n = x.chars().count() as u64;
                        let bound = kw.as_u64().unwrap();
                        let bad = if k == "minLength" {
                            n < bound
                        } else {
                            n > bound
                        };
                        if bad {
                            errs.push(format!("{at}: length {n} violates {k} {bound}"));
                        }
                    }
                }
                "minItems" => {
                    if let Value::Array(a) = v {
                        if (a.len() as u64) < kw.as_u64().unwrap() {
                            errs.push(format!("{at}: fewer than {kw} items"));
                        }
                    }
                }
                "maxItems" => {
                    if let Value::Array(a) = v {
                        if (a.len() as u64) > kw.as_u64().unwrap() {
                            errs.push(format!("{at}: more than {kw} items"));
                        }
                    }
                }
                other if ANNOTATIONS.contains(&other) => {}
                other => panic!("unsupported schema keyword {other:?} at {base}"),
            }
        }
    }
}

fn type_matches(t: &str, v: &Value) -> bool {
    match t {
        "null" => v.is_null(),
        "boolean" => v.is_boolean(),
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "number" => v.is_number(),
        "integer" => v.is_i64() || v.is_u64(),
        other => panic!("unknown type {other:?}"),
    }
}

const VECTOR_BASE64_PATTERN: &str = r"^(?:[A-Za-z0-9+/]{16})*(?:[A-Za-z0-9+/]{5}[AQgw](?:==)?|[A-Za-z0-9+/]{10}[AEIMQUYcgkosw048]=?)?$";

/// The fixed set of patterns the published schemas use.
fn pattern_matches(p: &str, x: &str) -> bool {
    let all = |n: usize, f: fn(u8) -> bool| x.len() == n && x.bytes().all(f);
    match p {
        "^[0-9]{4}-[0-9]{2}-[0-9]{2}$" => {
            let b = x.as_bytes();
            b.len() == 10
                && b.iter().enumerate().all(|(i, c)| {
                    if i == 4 || i == 7 {
                        *c == b'-'
                    } else {
                        c.is_ascii_digit()
                    }
                })
        }
        "^[0-9a-f]{16}$" => all(16, |c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
        "^[0-9a-f]{64}$" => all(64, |c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
        "^[0-9A-HJKMNP-TV-Z]{26}$" => all(26, |c| {
            c.is_ascii_digit()
                || (c.is_ascii_uppercase() && !matches!(c, b'I' | b'L' | b'O' | b'U'))
        }),
        VECTOR_BASE64_PATTERN => {
            use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
            use base64::Engine as _;
            GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                GeneralPurposeConfig::new()
                    .with_decode_padding_mode(DecodePaddingMode::Indifferent),
            )
            .decode(x)
            .is_ok_and(|b| b.len() % 4 == 0)
        }
        other => panic!("unsupported schema pattern {other:?}; extend pattern_matches"),
    }
}

/// Reads `schemas/<name>.schema.json`.
pub fn load_schema(name: &str) -> Value {
    let path = format!(
        "{}/../../schemas/{name}.schema.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{path}: {e}"))
}
