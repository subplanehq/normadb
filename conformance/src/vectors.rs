//! Reading, comparing and (re)generating the published vector files under
//! `conformance/vectors/`.
//!
//! Every vector file is produced deterministically by the suite itself and
//! checked on every run. Set `NORMADB_BLESS=1` to rewrite the files from
//! the current implementation (for example after an intentional format
//! change); without it a missing or different file fails the run.

use std::fmt::Write as _;
use std::path::PathBuf;

use serde_json::Value;

/// The environment variable that rewrites the vector files.
pub const BLESS_ENV: &str = "NORMADB_BLESS";

/// The directory holding the published vector files.
#[must_use]
pub fn vectors_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("vectors")
}

/// The path of the vector file `name` (for example `arithmetic.json`).
#[must_use]
pub fn vector_path(name: &str) -> PathBuf {
    vectors_dir().join(name)
}

/// Whether the run rewrites vector files instead of checking them.
#[must_use]
pub fn bless_enabled() -> bool {
    std::env::var(BLESS_ENV).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// Pretty JSON with a trailing newline: the on-disk form of a vector file.
#[must_use]
pub fn to_file_text(v: &Value) -> String {
    let mut s = serde_json::to_string_pretty(v).unwrap_or_default();
    s.push('\n');
    s
}

/// Reads and parses a vector file.
///
/// # Errors
///
/// The file cannot be read or is not JSON.
pub fn read_vector_file(name: &str) -> Result<Value, String> {
    let path = vector_path(name);
    let text = std::fs::read_to_string(&path).map_err(|e| {
        format!(
            "cannot read {}: {e}; run with {BLESS_ENV}=1 to generate it",
            path.display()
        )
    })?;
    serde_json::from_str(&text).map_err(|e| format!("{} is not JSON: {e}", path.display()))
}

/// Writes a vector file.
///
/// # Errors
///
/// The vectors directory cannot be created or the file written.
pub fn write_vector_file(name: &str, v: &Value) -> Result<(), String> {
    let dir = vectors_dir();
    std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let path = vector_path(name);
    std::fs::write(&path, to_file_text(v))
        .map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// The first JSON path at which `a` and `b` differ, if any.
#[must_use]
pub fn first_difference(a: &Value, b: &Value) -> Option<String> {
    fn walk(a: &Value, b: &Value, path: &mut String) -> Option<String> {
        match (a, b) {
            (Value::Object(x), Value::Object(y)) => {
                for k in x.keys().chain(y.keys()) {
                    let len = path.len();
                    path.push('.');
                    path.push_str(k);
                    let r = match (x.get(k), y.get(k)) {
                        (Some(p), Some(q)) => walk(p, q, path),
                        (p, q) => Some(format!("{path}: {p:?} vs {q:?}")),
                    };
                    if r.is_some() {
                        return r;
                    }
                    path.truncate(len);
                }
                None
            }
            (Value::Array(x), Value::Array(y)) => {
                for i in 0..x.len().max(y.len()) {
                    let len = path.len();
                    let _ = write!(path, "[{i}]");
                    let r = match (x.get(i), y.get(i)) {
                        (Some(p), Some(q)) => walk(p, q, path),
                        (p, q) => Some(format!("{path}: {p:?} vs {q:?}")),
                    };
                    if r.is_some() {
                        return r;
                    }
                    path.truncate(len);
                }
                None
            }
            _ if a == b => None,
            _ => Some(format!("{path}: expected {a} got {b}")),
        }
    }
    walk(a, b, &mut String::from("$"))
}

/// Checks `actual` against the published file `name`, or rewrites the file
/// when blessing.
///
/// # Errors
///
/// A description of the first difference, or of the I/O failure.
pub fn check_vector_file(name: &str, actual: &Value) -> Result<(), String> {
    if bless_enabled() {
        return write_vector_file(name, actual);
    }
    let expected = read_vector_file(name)?;
    match first_difference(&expected, actual) {
        None => Ok(()),
        Some(d) => Err(format!(
            "{name} differs from the published vectors at {d} \
             (run with {BLESS_ENV}=1 only for an intentional change)"
        )),
    }
}
