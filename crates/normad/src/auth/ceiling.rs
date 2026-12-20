//! Grant ceilings of OIDC signing keys (spec 08 §3): each entry bounds the
//! databases, permissions, labels and principal classes a token may claim.
//!
//! A token's flat claims, taken as one grant, and each of its grants must
//! fit a single entry. Grants that match one database combine there:
//! the caller holds the union of their permissions and labels. Entries of
//! one ceiling that share a principal class and a database must therefore
//! be nested (one allows every permission and label the other allows), or
//! [`compile_ceiling`] refuses them. Among nested entries the widest one
//! covering a database bounds every combination of grants on it, so
//! fitting each grant into an entry bounds what a token holds on every
//! database.

use std::collections::BTreeSet;
use std::fmt;

use normadb_types::{validate_database_pattern, Identity, NormaError, Permission, PUBLIC_LABEL};

use super::ANY_DATABASE;
use crate::config::CeilingEntry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DbPattern<S> {
    Any,
    Exact(S),
    Prefix(S),
}

impl<'a> DbPattern<&'a str> {
    #[inline]
    pub(super) fn of_valid(pattern: &'a str) -> Self {
        if pattern == ANY_DATABASE {
            return Self::Any;
        }
        match pattern.strip_suffix('*') {
            Some(prefix) => Self::Prefix(prefix),
            None => Self::Exact(pattern),
        }
    }
}

impl DbPattern<String> {
    pub(super) fn compile(pattern: &str) -> Result<Self, NormaError> {
        validate_database_pattern(pattern)?;
        Ok(match DbPattern::of_valid(pattern) {
            DbPattern::Any => Self::Any,
            DbPattern::Exact(name) => Self::Exact(name.to_owned()),
            DbPattern::Prefix(prefix) => Self::Prefix(prefix.to_owned()),
        })
    }

    #[inline]
    pub(super) fn covers(&self, pattern: DbPattern<&str>) -> bool {
        match (pattern, self) {
            (_, Self::Any) => true,
            (DbPattern::Exact(name), Self::Exact(bound)) => name == bound,
            (DbPattern::Exact(p) | DbPattern::Prefix(p), Self::Prefix(bound)) => {
                p.starts_with(bound.as_str())
            }
            (DbPattern::Any, _) | (DbPattern::Prefix(_), Self::Exact(_)) => false,
        }
    }

    /// Whether some database matches both patterns.
    fn meets(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Any, _) | (_, Self::Any) => true,
            (Self::Exact(a), Self::Exact(b)) => a == b,
            (Self::Exact(name), Self::Prefix(p)) | (Self::Prefix(p), Self::Exact(name)) => {
                name.starts_with(p.as_str())
            }
            (Self::Prefix(a), Self::Prefix(b)) => {
                a.starts_with(b.as_str()) || b.starts_with(a.as_str())
            }
        }
    }
}

impl fmt::Display for DbPattern<String> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str(ANY_DATABASE),
            Self::Exact(name) => f.write_str(name),
            Self::Prefix(prefix) => write!(f, "{prefix}*"),
        }
    }
}

#[inline]
const fn permission_bit(p: Permission) -> u8 {
    match p {
        Permission::Read => 1,
        Permission::Write => 1 << 1,
        Permission::Review => 1 << 2,
        Permission::Admin => 1 << 3,
        Permission::Erase => 1 << 4,
        Permission::Audit => 1 << 5,
    }
}

#[inline]
fn permission_mask<'a>(permissions: impl IntoIterator<Item = &'a Permission>) -> u8 {
    permissions
        .into_iter()
        .fold(0, |mask, p| mask | permission_bit(*p))
}

#[inline]
fn is_label_prefix(prefix: &str) -> bool {
    prefix.is_empty() || prefix.find(':').is_some_and(|i| i > 0)
}

/// One ceiling entry, checked and compiled at start-up.
#[derive(Clone, Debug)]
pub(super) struct CompiledEntry {
    databases: Vec<DbPattern<String>>,
    permissions: u8,
    label_prefixes: Vec<String>,
    principal_classes: Vec<String>,
}

impl CompiledEntry {
    fn compile(entry: &CeilingEntry) -> anyhow::Result<Self> {
        let databases = entry
            .databases
            .iter()
            .map(|p| DbPattern::compile(p).map_err(|e| anyhow::anyhow!("{}", e.message())))
            .collect::<anyhow::Result<_>>()?;
        if let Some(bad) = entry.label_prefixes.iter().find(|p| !is_label_prefix(p)) {
            anyhow::bail!("label prefix {bad:?} must be \"\" or start with \"namespace:\"");
        }
        Ok(Self {
            databases,
            permissions: permission_mask(&entry.permissions),
            label_prefixes: entry.label_prefixes.clone(),
            principal_classes: entry.principal_classes.clone(),
        })
    }

    #[inline]
    fn admits_label(&self, label: &str) -> bool {
        label == PUBLIC_LABEL
            || self
                .label_prefixes
                .iter()
                .any(|p| label.starts_with(p.as_str()))
    }

    fn admits<'a>(
        &self,
        class: &str,
        permissions: u8,
        labels: &BTreeSet<String>,
        mut databases: impl Iterator<Item = DbPattern<&'a str>>,
    ) -> bool {
        permissions & !self.permissions == 0
            && self.principal_classes.iter().any(|c| c == class)
            && labels.iter().all(|l| self.admits_label(l))
            && databases.all(|d| self.databases.iter().any(|c| c.covers(d)))
    }

    /// Whether this entry allows every permission and label `other` allows.
    fn includes(&self, other: &Self) -> bool {
        other.permissions & !self.permissions == 0
            && other.label_prefixes.iter().all(|q| {
                self.label_prefixes
                    .iter()
                    .any(|p| q.starts_with(p.as_str()))
            })
    }

    /// A principal class and a database pattern of each entry where the
    /// two meet, if they do.
    fn meeting<'a>(
        &'a self,
        other: &'a Self,
    ) -> Option<(&'a str, &'a DbPattern<String>, &'a DbPattern<String>)> {
        let class = self
            .principal_classes
            .iter()
            .find(|c| other.principal_classes.contains(c))?;
        self.databases.iter().find_map(|a| {
            other
                .databases
                .iter()
                .find(|b| a.meets(b))
                .map(|b| (class.as_str(), a, b))
        })
    }
}

/// What `identity` claims beyond the ceiling `entries`, or `None` when its
/// flat claims, taken as one grant, and each of its grants fit within a
/// single entry. A grant without labels of its own carries the flat labels.
pub(super) fn ceiling_excess(entries: &[CompiledEntry], identity: &Identity) -> Option<String> {
    if let Some(bad) = identity
        .databases
        .iter()
        .find(|d| validate_database_pattern(d).is_err())
    {
        return Some(format!("invalid database {bad:?}"));
    }
    let class = identity.principal_class.as_str();
    let flat = permission_mask(&identity.permissions);
    let flat_dbs = || identity.databases.iter().map(|d| DbPattern::of_valid(d));
    if !entries
        .iter()
        .any(|e| e.admits(class, flat, &identity.labels, flat_dbs()))
    {
        return Some("the flat databases, permissions and labels".to_owned());
    }
    for g in identity.grants() {
        let pattern = DbPattern::of_valid(g.pattern());
        let permissions = permission_mask(g.permissions());
        let labels = g.labels().unwrap_or(&identity.labels);
        let fits =
            |e: &CompiledEntry| e.admits(class, permissions, labels, std::iter::once(pattern));
        if !entries.iter().any(fits) {
            return Some(format!("grant {:?}", g.pattern()));
        }
    }
    None
}

/// Compiles the ceiling `name`, refusing two entries that share a
/// principal class and a database unless one includes the other.
pub(super) fn compile_ceiling(
    name: &str,
    entries: &[CeilingEntry],
) -> anyhow::Result<Vec<CompiledEntry>> {
    let compiled = entries
        .iter()
        .enumerate()
        .map(|(i, e)| {
            CompiledEntry::compile(e).map_err(|err| anyhow::anyhow!("{name}[{i}]: {err}"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    for (i, a) in compiled.iter().enumerate() {
        for (j, b) in compiled.iter().enumerate().skip(i + 1) {
            let Some((class, da, db)) = a.meeting(b) else {
                continue;
            };
            if !a.includes(b) && !b.includes(a) {
                anyhow::bail!(
                    "{name}[{i}] and {name}[{j}] overlap (principal class {class:?}, databases \
                     {:?} and {:?}) but neither allows every permission and label the other \
                     does, so a token could combine grants fitting each into more than either \
                     allows on one database; make them disjoint or let one include the other",
                    da.to_string(),
                    db.to_string()
                );
            }
        }
    }
    Ok(compiled)
}
