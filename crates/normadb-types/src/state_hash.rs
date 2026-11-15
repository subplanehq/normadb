//! Optimistic-concurrency state hashes (`expect_state_hash`, spec 08 §6).
//!
//! The state hash of a version or edge is the SHA-256 of the RFC 8785 (JCS)
//! canonical JSON of its current state tuple:
//!
//! ```text
//! {"acl_set_id": u32, "asserted_at": "YYYY-MM-DD" | null,
//!  "end_asserted_at": "YYYY-MM-DD" | null,   (edges only)
//!  "flags": u32, "lifecycle": "proposed" | "verified" | "rejected" | "retracted",
//!  "tier": string, "tx": u64,
//!  "valid_from": "YYYY-MM-DD" | null, "valid_to": "YYYY-MM-DD" | null}
//! ```
//!
//! Days use the ISO 8601 form of [`Day::to_iso_string`]; the `DAY_MIN` and
//! `DAY_MAX` sentinels and unknown assertion days are `null`. Members appear
//! in JCS order (every name is ASCII, so byte order). The JSON is written
//! directly, without an intermediate value, so hashing cannot fail.

use std::fmt::Write as _;

use crate::id::{AclSetId, Sha256, Tx};
use crate::jcs::write_jcs_string;
use crate::model::{Flags, Lifecycle};
use crate::time::{Assertion, Day};

/// The state fields of a version or edge that its state hash covers.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct StateHashInput<'a> {
    /// The commit that set this state.
    pub tx: Tx,
    /// Start of validity, inclusive.
    pub valid_from: Day,
    /// End of validity, exclusive.
    pub valid_to: Day,
    /// Assertion day.
    pub asserted_at: Assertion,
    /// Lifecycle state.
    pub lifecycle: Lifecycle,
    /// Verification tier.
    pub tier: &'a str,
    /// Flag bits.
    pub flags: Flags,
    /// ACL set.
    pub acl_set_id: AclSetId,
}

fn push_day(out: &mut String, day: Option<Day>) {
    match day.and_then(Day::to_iso_string) {
        Some(iso) => write_jcs_string(out, &iso),
        None => out.push_str("null"),
    }
}

fn state_jcs(state: &StateHashInput<'_>, end_asserted_at: Option<Assertion>) -> String {
    let mut out = String::with_capacity(192 + state.tier.len());
    let _ = write!(out, "{{\"acl_set_id\":{}", state.acl_set_id.get());
    out.push_str(",\"asserted_at\":");
    push_day(&mut out, state.asserted_at.as_day());
    if let Some(end) = end_asserted_at {
        out.push_str(",\"end_asserted_at\":");
        push_day(&mut out, end.as_day());
    }
    let _ = write!(out, ",\"flags\":{}", state.flags.bits());
    out.push_str(",\"lifecycle\":");
    write_jcs_string(&mut out, state.lifecycle.as_str());
    out.push_str(",\"tier\":");
    write_jcs_string(&mut out, state.tier);
    let _ = write!(out, ",\"tx\":{}", state.tx.get());
    out.push_str(",\"valid_from\":");
    push_day(&mut out, Some(state.valid_from));
    out.push_str(",\"valid_to\":");
    push_day(&mut out, Some(state.valid_to));
    out.push('}');
    out
}

/// The canonical JSON a version state hash covers.
#[must_use]
pub fn version_state_jcs(state: &StateHashInput<'_>) -> String {
    state_jcs(state, None)
}

/// The canonical JSON an edge state hash covers.
#[must_use]
pub fn edge_state_jcs(state: &StateHashInput<'_>, end_asserted_at: Assertion) -> String {
    state_jcs(state, Some(end_asserted_at))
}

/// The state hash of a version.
#[must_use]
pub fn version_state_hash(state: &StateHashInput<'_>) -> Sha256 {
    Sha256::digest(version_state_jcs(state).as_bytes())
}

/// The state hash of an edge; `end_asserted_at` is
/// [`Assertion::UNKNOWN`] when the end of validity was never asserted.
#[must_use]
pub fn edge_state_hash(state: &StateHashInput<'_>, end_asserted_at: Assertion) -> Sha256 {
    Sha256::digest(edge_state_jcs(state, end_asserted_at).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jcs::to_jcs_string;
    use crate::time::{DAY_MAX, DAY_MIN};

    fn input(tier: &str) -> StateHashInput<'_> {
        StateHashInput {
            tx: Tx::new(42).unwrap(),
            valid_from: Day::parse_iso("2024-01-01").unwrap(),
            valid_to: DAY_MAX,
            asserted_at: Assertion::known(Day::parse_iso("2024-02-03").unwrap()),
            lifecycle: Lifecycle::Verified,
            tier,
            flags: Flags(0x101),
            acl_set_id: AclSetId::new(7).unwrap(),
        }
    }

    #[test]
    fn version_form_is_jcs() {
        let s = input("gold");
        let j = version_state_jcs(&s);
        assert_eq!(
            j,
            r#"{"acl_set_id":7,"asserted_at":"2024-02-03","flags":257,"lifecycle":"verified","tier":"gold","tx":42,"valid_from":"2024-01-01","valid_to":null}"#
        );
        let v = serde_json::json!({
            "tx": 42, "valid_from": "2024-01-01", "valid_to": null,
            "asserted_at": "2024-02-03", "lifecycle": "verified", "tier": "gold",
            "flags": 257, "acl_set_id": 7
        });
        assert_eq!(to_jcs_string(&v).unwrap(), j);
        assert_eq!(version_state_hash(&s), Sha256::digest(j.as_bytes()));
        assert_eq!(version_state_hash(&s), crate::jcs::jcs_sha256(&v).unwrap());
    }

    #[test]
    fn edge_form_is_jcs() {
        let mut s = input("tier \"q\"\n\u{1}é");
        s.valid_from = DAY_MIN;
        s.asserted_at = Assertion::UNKNOWN;
        let end = Assertion::known(Day::parse_iso("2030-12-31").unwrap());
        let j = edge_state_jcs(&s, end);
        let v = serde_json::json!({
            "tx": 42, "valid_from": null, "valid_to": null,
            "asserted_at": null, "end_asserted_at": "2030-12-31",
            "lifecycle": "verified", "tier": "tier \"q\"\n\u{1}é",
            "flags": 257, "acl_set_id": 7
        });
        assert_eq!(to_jcs_string(&v).unwrap(), j);
        assert_eq!(edge_state_hash(&s, end), Sha256::digest(j.as_bytes()));
        let none = edge_state_jcs(&s, Assertion::UNKNOWN);
        assert!(none.contains(r#""end_asserted_at":null"#));
    }

    #[test]
    fn hashes_are_deterministic_and_field_sensitive() {
        let base = input("gold");
        let h = version_state_hash(&base);
        assert_eq!(h, version_state_hash(&input("gold")));
        let variants = [
            StateHashInput {
                tx: Tx::new(43).unwrap(),
                ..base
            },
            StateHashInput {
                valid_from: Day(base.valid_from.0 + 1),
                ..base
            },
            StateHashInput {
                valid_to: Day(20_000),
                ..base
            },
            StateHashInput {
                asserted_at: Assertion::UNKNOWN,
                ..base
            },
            StateHashInput {
                lifecycle: Lifecycle::Retracted,
                ..base
            },
            StateHashInput {
                tier: "silver",
                ..base
            },
            StateHashInput {
                flags: Flags(0x100),
                ..base
            },
            StateHashInput {
                acl_set_id: AclSetId::new(8).unwrap(),
                ..base
            },
        ];
        let mut seen = std::collections::BTreeSet::from([h.0]);
        for v in &variants {
            assert!(seen.insert(version_state_hash(v).0), "{v:?}");
        }
        let e1 = edge_state_hash(&base, Assertion::UNKNOWN);
        let e2 = edge_state_hash(&base, Assertion::known(Day(1)));
        assert_ne!(e1, e2);
        assert_ne!(e1, h);
        assert_eq!(e1, edge_state_hash(&base, Assertion::UNKNOWN));
        assert_eq!(
            h.to_hex(),
            Sha256::digest(version_state_jcs(&base).as_bytes()).to_hex()
        );
    }
}
