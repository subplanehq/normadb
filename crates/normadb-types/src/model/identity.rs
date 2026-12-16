use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::error::{NormaError, Result};

use super::acl::{check_label_count, validate_label, PUBLIC_LABEL};

/// A permission granted to an identity (spec 08 §3).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    /// Query, lookup, text, traverse, head, changes.
    Read,
    /// Stage and commit batches of new records and proposals.
    Write,
    /// Submit reviews and lifecycle changes.
    Review,
    /// Pack, settings, compaction, pins, rollback, verify.
    Admin,
    /// Erasure.
    Erase,
    /// Replay with caller-supplied labels; read manifests and views.
    Audit,
}

/// The database pattern that matches every database.
pub const ANY_DATABASE: &str = "*";
/// The longest database name, in bytes.
pub const MAX_DATABASE_NAME_BYTES: usize = 64;

#[inline]
fn is_database_name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

/// Checks a database name: 1 to 64 bytes of `[A-Za-z0-9_-]`.
///
/// # Errors
///
/// `invalid_request` when the name is empty, too long or holds another byte.
pub fn validate_database_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_DATABASE_NAME_BYTES {
        return Err(NormaError::invalid_request(format!(
            "database name {name:?} must be 1 to {MAX_DATABASE_NAME_BYTES} bytes"
        )));
    }
    if !name.bytes().all(is_database_name_byte) {
        return Err(NormaError::invalid_request(format!(
            "database name {name:?} may contain only letters, digits, '_' and '-'"
        )));
    }
    Ok(())
}

/// Checks a grant pattern: `"*"`, a valid database name, or a valid database
/// name prefix followed by `*`.
///
/// # Errors
///
/// `invalid_request` when the pattern is of none of these forms.
pub fn validate_database_pattern(pattern: &str) -> Result<()> {
    if pattern == ANY_DATABASE {
        return Ok(());
    }
    match pattern.strip_suffix('*') {
        Some(prefix) => {
            if prefix.len() >= MAX_DATABASE_NAME_BYTES {
                return Err(NormaError::invalid_request(format!(
                    "database pattern {pattern:?} has a prefix longer than {} bytes",
                    MAX_DATABASE_NAME_BYTES - 1
                )));
            }
            validate_database_name(prefix)
                .map_err(|_| NormaError::invalid_request(format!(
                    "database pattern {pattern:?} must be \"*\", a database name or a name prefix followed by '*'"
                )))
        }
        None => validate_database_name(pattern),
    }
}

/// A per-database scoped grant of an [`Identity`] (spec 08 §3): the
/// permissions, and optionally the ACL labels, the identity holds on every
/// database matching `pattern`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawDatabaseGrant")]
pub struct DatabaseGrant {
    pattern: String,
    permissions: BTreeSet<Permission>,
    #[serde(skip_serializing_if = "Option::is_none")]
    labels: Option<BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDatabaseGrant {
    pattern: String,
    permissions: Vec<Permission>,
    #[serde(default)]
    labels: Option<Vec<String>>,
}

impl TryFrom<RawDatabaseGrant> for DatabaseGrant {
    type Error = NormaError;

    fn try_from(r: RawDatabaseGrant) -> Result<Self> {
        let grant = Self::new(r.pattern, r.permissions)?;
        match r.labels {
            Some(labels) => grant.with_labels(labels),
            None => Ok(grant),
        }
    }
}

impl DatabaseGrant {
    /// A grant of `permissions` on the databases matching `pattern`, with no
    /// labels of its own.
    ///
    /// # Errors
    ///
    /// `invalid_request` when `pattern` is invalid (see
    /// [`validate_database_pattern`]).
    pub fn new(
        pattern: impl Into<String>,
        permissions: impl IntoIterator<Item = Permission>,
    ) -> Result<Self> {
        let pattern = pattern.into();
        validate_database_pattern(&pattern)?;
        Ok(Self {
            pattern,
            permissions: permissions.into_iter().collect(),
            labels: None,
        })
    }

    /// The same grant with its own ACL labels.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a label is invalid (see
    /// [`validate_label`](crate::model::validate_label)) or the labels,
    /// `public` included, number more than
    /// [`MAX_ACL_LABELS`](crate::model::MAX_ACL_LABELS).
    pub fn with_labels(
        mut self,
        labels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let labels: BTreeSet<String> = labels.into_iter().map(Into::into).collect();
        labels
            .iter()
            .map(String::as_str)
            .try_for_each(validate_label)?;
        let with_public = labels.len() + usize::from(!labels.contains(PUBLIC_LABEL));
        check_label_count("database grant", with_public)?;
        self.labels = Some(labels);
        Ok(self)
    }

    /// The database pattern.
    #[must_use]
    #[inline]
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// The permissions granted on matching databases.
    #[must_use]
    #[inline]
    pub fn permissions(&self) -> &BTreeSet<Permission> {
        &self.permissions
    }

    /// The grant's own ACL labels, if it has any.
    #[must_use]
    #[inline]
    pub fn labels(&self) -> Option<&BTreeSet<String>> {
        self.labels.as_ref()
    }

    /// True when the pattern matches database `db`.
    #[must_use]
    pub fn matches(&self, db: &str) -> bool {
        if self.pattern == ANY_DATABASE {
            return true;
        }
        match self.pattern.strip_suffix('*') {
            Some(prefix) => db.starts_with(prefix),
            None => self.pattern == db,
        }
    }
}

/// An authenticated caller (spec 08 §3). Deserialization goes through
/// [`Identity::new`] and [`Identity::with_grants`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawIdentity")]
pub struct Identity {
    /// A stable string identifying the caller.
    pub principal: String,
    /// One of the pack's principal classes.
    pub principal_class: String,
    /// The caller's ACL labels; always contains `public`.
    pub labels: BTreeSet<String>,
    /// The databases the caller may use.
    pub databases: BTreeSet<String>,
    /// The permissions granted.
    pub permissions: BTreeSet<Permission>,
    /// Per-database scoped grants, in addition to the flat `databases`,
    /// `permissions` and `labels`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub grants: Vec<DatabaseGrant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIdentity {
    principal: String,
    principal_class: String,
    labels: Vec<String>,
    databases: Vec<String>,
    permissions: Vec<Permission>,
    #[serde(default)]
    grants: Vec<DatabaseGrant>,
}

impl TryFrom<RawIdentity> for Identity {
    type Error = NormaError;

    fn try_from(r: RawIdentity) -> Result<Self> {
        Self::new(
            r.principal,
            r.principal_class,
            r.labels,
            r.databases,
            r.permissions,
        )?
        .with_grants(r.grants)
    }
}

impl Identity {
    /// An identity; `public` is added to `labels` and every label is checked.
    ///
    /// # Errors
    ///
    /// `invalid_request` when a label is invalid (see
    /// [`validate_label`](crate::model::validate_label)) or the labels,
    /// `public` included, number more than
    /// [`MAX_ACL_LABELS`](crate::model::MAX_ACL_LABELS).
    pub fn new(
        principal: impl Into<String>,
        principal_class: impl Into<String>,
        labels: impl IntoIterator<Item = impl Into<String>>,
        databases: impl IntoIterator<Item = impl Into<String>>,
        permissions: impl IntoIterator<Item = Permission>,
    ) -> Result<Self> {
        let mut labels: BTreeSet<String> = labels.into_iter().map(Into::into).collect();
        labels
            .iter()
            .map(String::as_str)
            .try_for_each(validate_label)?;
        labels.insert(PUBLIC_LABEL.to_owned());
        check_label_count("caller", labels.len())?;
        Ok(Self {
            principal: principal.into(),
            principal_class: principal_class.into(),
            labels,
            databases: databases.into_iter().map(Into::into).collect(),
            permissions: permissions.into_iter().collect(),
            grants: Vec::new(),
        })
    }

    /// The same identity with these per-database grants, replacing any it had.
    ///
    /// # Errors
    ///
    /// `invalid_request` when two grants have the same pattern.
    pub fn with_grants(mut self, grants: Vec<DatabaseGrant>) -> Result<Self> {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        if let Some(dup) = grants.iter().find(|g| !seen.insert(g.pattern())) {
            return Err(NormaError::invalid_request(format!(
                "duplicate database grant pattern {:?}",
                dup.pattern()
            )));
        }
        self.grants = grants;
        Ok(self)
    }

    /// The per-database grants.
    #[must_use]
    #[inline]
    pub fn grants(&self) -> &[DatabaseGrant] {
        &self.grants
    }

    /// True when the identity holds `p`.
    #[must_use]
    #[inline]
    pub fn has_permission(&self, p: Permission) -> bool {
        self.permissions.contains(&p)
    }

    /// True when the identity may use database `db`.
    #[must_use]
    #[inline]
    pub fn may_use_database(&self, db: &str) -> bool {
        self.databases.contains(db)
    }

    #[inline]
    fn flat_access(&self, db: &str) -> bool {
        self.databases.contains(db) || self.databases.contains(ANY_DATABASE)
    }

    fn matching_grants<'a>(&'a self, db: &'a str) -> impl Iterator<Item = &'a DatabaseGrant> + 'a {
        self.grants.iter().filter(move |g| g.matches(db))
    }

    /// True when the identity may access database `db`: the flat
    /// `databases` list names it or holds `"*"`, or a grant matches it.
    #[must_use]
    pub fn may_access_database(&self, db: &str) -> bool {
        self.flat_access(db) || self.matching_grants(db).next().is_some()
    }

    /// The permissions held on database `db`: the flat `permissions` when the
    /// flat `databases` list gives access, plus those of every matching grant.
    /// Empty when the identity may not access `db`.
    #[must_use]
    pub fn permissions_for(&self, db: &str) -> BTreeSet<Permission> {
        let mut out = if self.flat_access(db) {
            self.permissions.clone()
        } else {
            BTreeSet::new()
        };
        for g in self.matching_grants(db) {
            out.extend(g.permissions.iter().copied());
        }
        out
    }

    /// The ACL labels held on database `db`, always including `public`: the
    /// union of the labels of every matching grant that has labels, or the
    /// flat `labels` when no matching grant has any. Only `public` when the
    /// identity may not access `db`.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the union holds more than
    /// [`MAX_ACL_LABELS`](crate::model::MAX_ACL_LABELS) labels.
    pub fn labels_for(&self, db: &str) -> Result<BTreeSet<String>> {
        let mut scoped: Option<BTreeSet<String>> = None;
        for labels in self.matching_grants(db).filter_map(DatabaseGrant::labels) {
            scoped
                .get_or_insert_with(BTreeSet::new)
                .extend(labels.iter().cloned());
        }
        let mut out = match scoped {
            Some(s) => s,
            None if self.may_access_database(db) => self.labels.clone(),
            None => BTreeSet::new(),
        };
        out.insert(PUBLIC_LABEL.to_owned());
        check_label_count("caller", out.len())?;
        Ok(out)
    }
}
