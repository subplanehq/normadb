//! Client-only options of system-of-record endpoints, and the endpoints
//! that create, list, mount and delete databases.

use std::time::Duration;

use reqwest::Method;
use serde_json::Value;

use crate::client::{enc, Body, NormaClient};
use crate::error::{NormaClientError, Result};
use normadb_protocol::{
    CreateDatabaseRequest, DatabaseCreated, DatabaseDeleted, DatabaseEntry, DatabaseInfo,
    DatabaseList, DatabaseMounted, DatabaseUnmounted, MountDatabaseRequest,
};

/// The shortest timeout of a
/// [`delete_database`](NormaClient::delete_database) call that deletes data:
/// long enough for the server to wait out its write fence.
pub const DELETE_DATA_TIMEOUT: Duration = Duration::from_secs(300);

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

impl NormaClient {
    /// `POST /v1/databases`: creates a database with a pack.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty name or pack; API errors.
    pub async fn create_database(
        &self,
        name: &str,
        pack_toml: &str,
        settings: Option<Value>,
    ) -> Result<DatabaseCreated> {
        if name.is_empty() || pack_toml.is_empty() {
            return Err(NormaClientError::Validation(
                "create_database: name and pack_toml are required".into(),
            ));
        }
        let mut body = serde_json::json!({"name": name, "pack_toml": pack_toml});
        if let Some(s) = settings {
            body["settings"] = s;
        }
        self.transport
            .json(Method::POST, "/v1/databases", &[], Body::json(&body)?)
            .await
    }

    /// `POST /v1/databases` with every option: `storage_url`, `settings`
    /// and `start_committer`.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty name or pack; API errors.
    pub async fn create_database_with(
        &self,
        req: &CreateDatabaseRequest,
    ) -> Result<DatabaseCreated> {
        if req.name.is_empty() || req.pack_toml.is_empty() {
            return Err(NormaClientError::Validation(
                "create_database: name and pack_toml are required".into(),
            ));
        }
        self.transport
            .json(Method::POST, "/v1/databases", &[], Body::json(req)?)
            .await
    }

    /// `GET /v1/databases`: one page of the databases the caller may use,
    /// sorted by name.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_databases(&self, opts: &ListDatabasesOptions) -> Result<DatabaseList> {
        self.transport
            .json(Method::GET, "/v1/databases", &opts.query(), Body::None)
            .await
    }

    /// Every database the caller may use, following `next_cursor`.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn list_all_databases(
        &self,
        opts: &ListDatabasesOptions,
    ) -> Result<Vec<DatabaseEntry>> {
        let mut o = opts.clone();
        let mut out = Vec::new();
        loop {
            let page = self.list_databases(&o).await?;
            out.extend(page.databases);
            match page.next_cursor {
                Some(c) if Some(&c) != o.cursor.as_ref() => o.cursor = Some(c),
                _ => return Ok(out),
            }
        }
    }

    /// `GET /v1/databases/{db}`: the database's head and this process's
    /// state for it.
    ///
    /// # Errors
    ///
    /// `not_found` and other API errors.
    pub async fn get_database(&self, name: &str) -> Result<DatabaseInfo> {
        self.transport
            .json(Method::GET, &databases_path(name, ""), &[], Body::None)
            .await
    }

    /// `DELETE /v1/databases/{db}`: unmounts the database and, with
    /// `delete_data`, deletes every object of it (needs a `db_root` with
    /// `allow_delete`).
    ///
    /// Deleting data first waits out the server's write fence (see
    /// `docs/semantics.md`), about 75 s with the default settings, so that
    /// request may run for up to [`DELETE_DATA_TIMEOUT`], or the client's own
    /// timeout when longer. A client built on a custom
    /// [`http_client`](crate::NormaClientBuilder::http_client) keeps that
    /// client's timeout.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn delete_database(&self, name: &str, delete_data: bool) -> Result<DatabaseDeleted> {
        let body = serde_json::json!({"confirm_database": name, "delete_data": delete_data});
        let timeout = if delete_data {
            self.transport.at_least(DELETE_DATA_TIMEOUT)
        } else {
            None
        };
        self.transport
            .json_keyed(
                Method::DELETE,
                &databases_path(name, ""),
                &[],
                Body::json(&body)?,
                None,
                timeout,
            )
            .await
    }

    /// `POST /v1/databases/{db}/mount`: serves an existing database.
    ///
    /// # Errors
    ///
    /// `Validation` for an empty storage URL; API errors.
    pub async fn mount_database(
        &self,
        name: &str,
        req: &MountDatabaseRequest,
    ) -> Result<DatabaseMounted> {
        if req.storage.is_empty() {
            return Err(NormaClientError::Validation(
                "mount_database: storage is required".into(),
            ));
        }
        self.transport
            .json(
                Method::POST,
                &databases_path(name, "/mount"),
                &[],
                Body::json(req)?,
            )
            .await
    }

    /// `POST /v1/databases/{db}/unmount`: stops serving a database; its data
    /// stays in the store.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn unmount_database(&self, name: &str) -> Result<DatabaseUnmounted> {
        self.transport
            .json(
                Method::POST,
                &databases_path(name, "/unmount"),
                &[],
                Body::json(&serde_json::json!({}))?,
            )
            .await
    }
}

/// `/v1/databases/{name}` followed by `suffix`.
fn databases_path(name: &str, suffix: &str) -> String {
    const PREFIX: &str = "/v1/databases/";
    let encoded = enc(name);
    let mut p = String::with_capacity(PREFIX.len() + encoded.len() + suffix.len());
    p.push_str(PREFIX);
    p.push_str(&encoded);
    p.push_str(suffix);
    p
}
