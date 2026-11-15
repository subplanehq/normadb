//! The canonical pack hash (spec 05 §1).
//!
//! "The pack hash is the SHA-256 of the RFC 8785 canonical JSON of the
//! parsed document. Comments and formatting do not affect it."
//!
//! The TOML document is parsed into a [`toml::Table`], mapped one-to-one to
//! a JSON value (tables to objects, arrays to arrays, strings, integers,
//! floats and booleans to themselves, date-times to their RFC 3339 string)
//! and hashed with [`normadb_types::jcs::jcs_sha256`]. JCS sorts object
//! members, so key order, comments, whitespace, quoting style and the choice
//! between inline and standard tables do not change the hash.

use normadb_types::{jcs, NormaError, Result, Sha256};
use serde_json::{Map, Number, Value as Json};
use toml::Value as Toml;

/// Parses pack TOML text into a table. Syntax errors are `invalid_request`.
///
/// # Errors
///
/// `invalid_request` when `text` is not valid TOML.
pub fn parse_toml(text: &str) -> Result<toml::Table> {
    toml::from_str::<toml::Table>(text)
        .map_err(|e| NormaError::invalid_request(format!("pack is not valid TOML: {e}")))
}

/// Converts a TOML value to the JSON value hashed by the pack hash.
///
/// Fails only on a non-finite float (`inf`, `nan`), which JCS cannot
/// represent.
///
/// # Errors
///
/// `invalid_request` when `value` contains a non-finite float.
pub fn toml_to_json(value: &Toml) -> Result<Json> {
    Ok(match value {
        Toml::String(s) => Json::String(s.clone()),
        Toml::Integer(i) => Json::Number(Number::from(*i)),
        Toml::Float(f) => Json::Number(Number::from_f64(*f).ok_or_else(|| non_finite(*f))?),
        Toml::Boolean(b) => Json::Bool(*b),
        Toml::Datetime(d) => Json::String(d.to_string()),
        Toml::Array(a) => Json::Array(a.iter().map(toml_to_json).collect::<Result<_>>()?),
        Toml::Table(t) => table_to_json(t)?,
    })
}

/// The error for a float JCS cannot represent; cold, as valid packs never
/// contain one.
#[cold]
#[inline(never)]
fn non_finite(f: f64) -> NormaError {
    NormaError::invalid_request(format!("pack contains a non-finite number {f}"))
}

/// Converts a TOML table to a JSON object.
///
/// # Errors
///
/// `invalid_request` when `table` contains a non-finite float.
pub fn table_to_json(table: &toml::Table) -> Result<Json> {
    let mut map = Map::with_capacity(table.len());
    for (k, v) in table {
        map.insert(k.clone(), toml_to_json(v)?);
    }
    Ok(Json::Object(map))
}

/// The pack hash of a parsed document.
///
/// # Errors
///
/// `invalid_request` when `table` contains a non-finite float.
pub fn pack_hash_of_table(table: &toml::Table) -> Result<Sha256> {
    jcs::jcs_sha256(&table_to_json(table)?)
}

/// The pack hash of TOML text.
///
/// # Errors
///
/// `invalid_request` when `text` is not valid TOML or contains a non-finite
/// float.
pub fn pack_hash(text: &str) -> Result<Sha256> {
    pack_hash_of_table(&parse_toml(text)?)
}

/// The RFC 8785 canonical JSON of the parsed document: the exact bytes
/// whose SHA-256 is the pack hash.
///
/// # Errors
///
/// `invalid_request` when `text` is not valid TOML or contains a non-finite
/// float.
pub fn canonical_json(text: &str) -> Result<String> {
    jcs::to_jcs_string(&table_to_json(&parse_toml(text)?)?)
}
