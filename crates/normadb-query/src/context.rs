//! The resolved read context (spec 06 §1) and label handling
//! (spec 08 §3, spec 06 §8).

use std::collections::BTreeSet;

use normadb_pack::DomainPack;
use normadb_types::model::{check_label_count, validate_label, PUBLIC_LABEL};
use normadb_types::{
    edge_covers, is_effective, AclSet, AclSetId, Assertion, Day, ErrorCode, Lifecycle, NormaError,
    Permission, Result, Sha256, ShadowRecord, Tx,
};
use roaring::RoaringBitmap;

/// A read context with every default resolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadContext {
    /// The pinned commit.
    pub tx: Tx,
    /// The valid-time day.
    pub as_of: Day,
    /// The assertion cutoff; `None` is unbounded.
    pub assertion_cutoff: Option<Day>,
    /// The caller's labels after narrowing; always holds `public`.
    pub labels: BTreeSet<String>,
    /// The lifecycle filter.
    pub lifecycle: BTreeSet<Lifecycle>,
    /// The minimum tier, if any.
    pub min_tier: Option<String>,
    /// The rank of `min_tier` (0 when there is none).
    pub min_tier_rank: u8,
}

impl ReadContext {
    /// SHA-256 of the sorted labels joined by line feeds (spec 06 §8).
    #[must_use]
    pub fn labels_sha256(&self) -> Sha256 {
        labels_sha256(&self.labels)
    }

    /// The lifecycle filter as a list in code order.
    #[must_use]
    pub fn lifecycle_list(&self) -> Vec<Lifecycle> {
        self.lifecycle.iter().copied().collect()
    }

    /// Whether a lifecycle state passes the filter.
    #[must_use]
    #[inline]
    pub fn lifecycle_ok(&self, l: Lifecycle) -> bool {
        self.lifecycle.contains(&l)
    }

    /// Whether a tier rank passes `min_tier` (always, when unset).
    #[must_use]
    #[inline]
    pub fn tier_ok(&self, rank: u8) -> bool {
        self.min_tier.is_none() || rank >= self.min_tier_rank
    }

    /// Whether `as_of` lies in `[from, to)`.
    #[must_use]
    #[inline]
    pub fn time_ok(&self, from: Day, to: Day) -> bool {
        from <= self.as_of && self.as_of < to
    }

    /// Whether a version is effective at `(as_of, assertion_cutoff)`
    /// ([`normadb_types::is_effective`]).
    #[must_use]
    pub fn effective(
        &self,
        valid_from: Day,
        valid_to: Day,
        asserted_at: Assertion,
        shadows: &[ShadowRecord],
    ) -> bool {
        is_effective(
            valid_from,
            valid_to,
            asserted_at,
            shadows,
            self.as_of,
            self.assertion_cutoff,
        )
    }

    /// Whether an edge covers `(as_of, assertion_cutoff)`
    /// ([`normadb_types::edge_covers`]).
    #[must_use]
    pub fn edge_covers(
        &self,
        valid_from: Day,
        valid_to: Day,
        asserted_at: Assertion,
        end_asserted_at: Assertion,
    ) -> bool {
        edge_covers(
            valid_from,
            valid_to,
            asserted_at,
            end_asserted_at,
            self.as_of,
            self.assertion_cutoff,
        )
    }
}

/// SHA-256 of `labels`, sorted by byte order and joined by `'\n'`.
pub fn labels_sha256(labels: &BTreeSet<String>) -> Sha256 {
    let len = labels.iter().map(String::len).sum::<usize>() + labels.len().saturating_sub(1);
    let mut joined = String::with_capacity(len);
    for (i, l) in labels.iter().enumerate() {
        if i > 0 {
            joined.push('\n');
        }
        joined.push_str(l);
    }
    Sha256::digest(joined.as_bytes())
}

/// The labels a request may use (spec 08 §3).
///
/// * Without `requested`: the caller's labels plus `public`.
/// * With `requested`: each label must be valid and held by the caller;
///   the result is the requested set plus `public`. A label the caller
///   does not hold is `forbidden`, unless `audit_replay` is set and the
///   caller holds the `audit` permission (replay only).
///
/// Either way the result, `public` included, holds at most
/// [`normadb_types::model::MAX_ACL_LABELS`] labels.
///
/// # Errors
///
/// `forbidden` when a requested label is not held (outside an audit
/// replay), the label's own validation error when it is malformed, and
/// `invalid_request` when the result would exceed the label limit.
pub fn resolve_labels(
    caller_labels: &BTreeSet<String>,
    caller_permissions: &BTreeSet<Permission>,
    requested: Option<&[String]>,
    audit_replay: bool,
) -> Result<BTreeSet<String>> {
    let mut out: BTreeSet<String> = match requested {
        None => caller_labels.clone(),
        Some(req) => {
            let may_supply = audit_replay && caller_permissions.contains(&Permission::Audit);
            let mut set = BTreeSet::from([PUBLIC_LABEL.to_owned()]);
            for l in req {
                validate_label(l)?;
                if l != PUBLIC_LABEL && !caller_labels.contains(l) && !may_supply {
                    return Err(NormaError::new(
                        ErrorCode::Forbidden,
                        "requested labels must be a subset of the caller's labels",
                    ));
                }
                if set.insert(l.clone()) {
                    check_label_count("requested label set", set.len())?;
                }
            }
            set
        }
    };
    out.insert(PUBLIC_LABEL.to_owned());
    check_label_count("caller", out.len())?;
    Ok(out)
}

/// The lifecycle filter of a request; default `{verified}`. An empty list
/// is `invalid_request`.
///
/// # Errors
///
/// `invalid_request` for an empty list.
pub fn resolve_lifecycle(requested: Option<&[Lifecycle]>) -> Result<BTreeSet<Lifecycle>> {
    match requested {
        None => Ok(BTreeSet::from([Lifecycle::Verified])),
        Some([]) => Err(NormaError::invalid_request(
            "lifecycle must name at least one state",
        )),
        Some(l) => Ok(l.iter().copied().collect()),
    }
}

/// The rank of `min_tier`, checked against the pack.
///
/// # Errors
///
/// `invalid_request` when the pack has no such tier.
pub fn resolve_min_tier(pack: &DomainPack, min_tier: Option<&str>) -> Result<u8> {
    match min_tier {
        None => Ok(0),
        Some(t) => pack
            .tier_by_name(t)
            .ok_or_else(|| NormaError::invalid_request(format!("unknown tier {t:?}"))),
    }
}

/// Parses `as_of`, or returns today's UTC date.
///
/// # Errors
///
/// `invalid_request` for a malformed date or a sentinel day.
pub fn resolve_as_of(as_of: Option<&str>, today: Day) -> Result<Day> {
    match as_of {
        None => Ok(today),
        Some(s) => {
            let d = Day::parse_iso(s)?;
            if d.is_sentinel() {
                return Err(NormaError::invalid_request("as_of must be a real date"));
            }
            Ok(d)
        }
    }
}

/// Checks an assertion cutoff: `None` is unbounded; a supplied day must be
/// a real date, not `DAY_MIN` or `DAY_MAX` (`invalid_request`).
///
/// # Errors
///
/// `invalid_request` for a sentinel day.
pub fn resolve_assertion_cutoff(cutoff: Option<Day>) -> Result<Option<Day>> {
    match cutoff {
        Some(d) if d.is_sentinel() => Err(NormaError::invalid_request(
            "assertion_cutoff must be a real date",
        )),
        c => Ok(c),
    }
}

/// The current UTC date.
#[must_use]
#[expect(
    clippy::disallowed_methods,
    reason = "default as_of boundary fallback when caller omits date"
)]
pub fn utc_today() -> Day {
    Day::from_naive_date(chrono::Utc::now().date_naive())
}

/// The ACL sets a label set satisfies, computed once per request
/// (spec 06 §3) by testing every set with [`AclSet::satisfies`]. A loaded
/// commit answers the same question from its inverted index
/// ([`crate::LoadedCommit::acl_index`]).
pub fn satisfied_acl_sets<'a>(
    sets: impl IntoIterator<Item = (&'a AclSetId, &'a AclSet)>,
    labels: &BTreeSet<String>,
) -> RoaringBitmap {
    sets.into_iter()
        .filter(|(_, s)| s.satisfies(labels))
        .map(|(id, _)| id.get())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(ls: &[&str]) -> BTreeSet<String> {
        ls.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn labels_hash_and_narrowing() {
        let caller = set(&["public", "group:a", "group:b"]);
        let perms = BTreeSet::from([Permission::Read]);
        let all = resolve_labels(&caller, &perms, None, false).unwrap();
        assert_eq!(all, caller);
        assert_eq!(
            labels_sha256(&all),
            Sha256::digest(b"group:a\ngroup:b\npublic")
        );
        let narrowed =
            resolve_labels(&caller, &perms, Some(&["group:a".to_owned()]), false).unwrap();
        assert_eq!(narrowed, set(&["group:a", "public"]));
        let err =
            resolve_labels(&caller, &perms, Some(&["group:z".to_owned()]), false).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Forbidden);
        let err = resolve_labels(&caller, &perms, Some(&["group:z".to_owned()]), true).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Forbidden);
        let audit = BTreeSet::from([Permission::Audit]);
        let ok = resolve_labels(&caller, &audit, Some(&["group:z".to_owned()]), true).unwrap();
        assert_eq!(ok, set(&["group:z", "public"]));
    }

    #[test]
    fn label_limit() {
        use normadb_types::model::MAX_ACL_LABELS;
        let many = |n: usize| (0..n).map(|i| format!("team:{i:05}")).collect::<Vec<_>>();
        let perms = BTreeSet::from([Permission::Read]);
        let audit = BTreeSet::from([Permission::Audit]);
        let caller: BTreeSet<String> = many(MAX_ACL_LABELS - 1)
            .into_iter()
            .chain([PUBLIC_LABEL.to_owned()])
            .collect();
        assert_eq!(
            resolve_labels(&caller, &perms, None, false).unwrap().len(),
            MAX_ACL_LABELS
        );
        let req = many(MAX_ACL_LABELS - 1);
        assert_eq!(
            resolve_labels(&caller, &perms, Some(&req), false)
                .unwrap()
                .len(),
            MAX_ACL_LABELS
        );
        let mut doubled = req.clone();
        doubled.extend(req.iter().cloned());
        doubled.push(PUBLIC_LABEL.to_owned());
        assert!(resolve_labels(&caller, &perms, Some(&doubled), false).is_ok());

        let over: BTreeSet<String> = many(MAX_ACL_LABELS).into_iter().collect();
        let e = resolve_labels(&over, &perms, None, false).unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest);
        let req = many(MAX_ACL_LABELS);
        let e = resolve_labels(&over, &perms, Some(&req), false).unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest);
        let e = resolve_labels(&caller, &audit, Some(&many(MAX_ACL_LABELS + 1)), true).unwrap_err();
        assert_eq!(e.code(), ErrorCode::InvalidRequest);
        assert!(resolve_labels(&caller, &audit, Some(&many(MAX_ACL_LABELS - 1)), true).is_ok());
    }

    #[test]
    fn lifecycle_and_as_of() {
        assert_eq!(
            resolve_lifecycle(None).unwrap(),
            BTreeSet::from([Lifecycle::Verified])
        );
        assert!(resolve_lifecycle(Some(&[])).is_err());
        let today = Day(100);
        assert_eq!(resolve_as_of(None, today).unwrap(), today);
        assert_eq!(resolve_as_of(Some("1970-01-11"), today).unwrap(), Day(10));
        assert!(resolve_as_of(Some("bad"), today).is_err());
        assert_eq!(resolve_assertion_cutoff(None).unwrap(), None);
        assert_eq!(
            resolve_assertion_cutoff(Some(Day(10))).unwrap(),
            Some(Day(10))
        );
        for s in [normadb_types::DAY_MIN, normadb_types::DAY_MAX] {
            let e = resolve_assertion_cutoff(Some(s)).unwrap_err();
            assert_eq!(e.code(), ErrorCode::InvalidRequest);
        }
    }
}
