//! Client-only options of system-of-record endpoints.

/// Query of `GET /v1/databases`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListDatabasesOptions {
    /// Only names starting with this prefix.
    pub prefix: Option<String>,
    /// Only names after this one (the previous page's `next_cursor`).
    pub cursor: Option<String>,
    /// Page size.
    pub limit: Option<u32>,
    /// Also lists the databases under `db_root` the caller administers.
    pub scan_root: bool,
}

impl ListDatabasesOptions {
    /// Sets `prefix`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Sets `cursor`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    /// Sets `limit`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Sets `scan_root`.
    #[must_use = "builder methods return the modified value; chain or assign it"]
    pub fn scan_root(mut self, on: bool) -> Self {
        self.scan_root = on;
        self
    }

    pub(crate) fn query(&self) -> Vec<(&'static str, String)> {
        let mut q = Vec::with_capacity(4);
        if let Some(p) = &self.prefix {
            q.push(("prefix", p.clone()));
        }
        if let Some(c) = &self.cursor {
            q.push(("cursor", c.clone()));
        }
        if let Some(l) = self.limit {
            q.push(("limit", l.to_string()));
        }
        if self.scan_root {
            q.push(("scan_root", "true".to_owned()));
        }
        q
    }
}
