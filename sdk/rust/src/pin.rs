//! Pinned snapshots: a commit kept readable for external engines (spec 02
//! §9, spec 08 §9).

use std::collections::BTreeMap;
use std::sync::Arc;

use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::Result;
use crate::reads::BoxFuture;
use crate::transport::{enc, new_idempotency_key, Body, Call};
use crate::view::DbTarget;
use normadb_protocol::{CreatePinRequest, HeadResponse, Pin, TimestampUs, Tx};

/// One canonical file of a [`CanonicalView`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewFile {
    /// Root-relative path.
    pub path: String,
    /// Canonical format name.
    pub format: String,
    /// Row count.
    pub rows: u64,
}

/// `GET /views/{tx}`: the canonical files live at a commit, per table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CanonicalView {
    /// The database ID.
    pub db_id: String,
    /// The commit.
    pub tx: Tx,
    /// Its manifest hash.
    pub manifest_sha256: String,
    /// Files per table, in segment order.
    #[serde(default)]
    pub tables: BTreeMap<String, Vec<ViewFile>>,
    /// Other members.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// `db.pin()` being built: pins the head (or [`tx`](Self::tx)) and reads
/// the canonical view of the pinned commit.
#[must_use = "a call does nothing until it is sent or awaited"]
#[derive(Debug)]
pub struct PinOpen<'a> {
    db: &'a Arc<DbTarget>,
    tx: Option<Tx>,
    reason: String,
    expires_at: Option<TimestampUs>,
}

impl<'a> PinOpen<'a> {
    pub(crate) fn new(db: &'a Arc<DbTarget>) -> Self {
        Self {
            db,
            tx: None,
            reason: String::new(),
            expires_at: None,
        }
    }

    /// Why the commit is pinned.
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = reason.into();
        self
    }

    /// Pins commit `tx` instead of the head.
    pub fn tx(mut self, tx: Tx) -> Self {
        self.tx = Some(tx);
        self
    }

    /// Lets the pin expire at `micros` (µs since the epoch).
    pub fn expires_at(mut self, micros: TimestampUs) -> Self {
        self.expires_at = Some(micros);
        self
    }

    /// Creates the pin.
    ///
    /// # Errors
    ///
    /// API errors (creating a pin needs the admin permission, reading the
    /// view the audit permission).
    pub async fn send(self) -> Result<PinnedSnapshot> {
        let tx = match self.tx {
            Some(tx) => tx,
            None => {
                let head: HeadResponse = self
                    .db
                    .call(Call::get(self.db.path(&["/head"])))
                    .await?
                    .data;
                head.tx
            }
        };
        let mut pin_id = String::from("sdk-");
        pin_id.push_str(&new_idempotency_key());
        let req = CreatePinRequest {
            pin_id,
            tx,
            reason: self.reason,
            expires_at: self.expires_at,
        };
        let call = Call::write(Method::POST, self.db.path(&["/pins"]), Body::json(&req)?);
        let pin: Pin = self.db.call(call).await?.data;
        let view_call = Call::get(self.db.path(&["/views/", &pin.tx.to_string()]));
        let view = match self.db.call::<CanonicalView>(view_call).await {
            Ok(v) => v.data,
            Err(e) => {
                let _best_effort_release = release(self.db, &pin.pin_id).await;
                return Err(e);
            }
        };
        Ok(PinnedSnapshot {
            db: Arc::clone(self.db),
            pin,
            view,
        })
    }
}

impl<'a> std::future::IntoFuture for PinOpen<'a> {
    type Output = Result<PinnedSnapshot>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

async fn release(db: &DbTarget, pin_id: &str) -> Result<()> {
    let call = Call::write(
        Method::DELETE,
        db.path(&["/pins/", &enc(pin_id)]),
        Body::None,
    );
    db.transport.send(&call).await?;
    Ok(())
}

/// A pinned commit: its manifest and canonical Parquet files stay readable
/// by `DuckDB`, Polars or any Parquet reader until
/// [`release`](Self::release) (or the pin's expiry).
///
/// ```no_run
/// # async fn f(db: normadb_client::Database) -> normadb_client::Result<()> {
/// let pinned = db.pin().reason("monthly-audit").await?;
/// for path in pinned.parquet_files("versions") {
///     println!("{path}");
/// }
/// pinned.release().await?;
/// # Ok(()) }
/// ```
#[derive(Debug)]
pub struct PinnedSnapshot {
    db: Arc<DbTarget>,
    pin: Pin,
    view: CanonicalView,
}

impl PinnedSnapshot {
    /// The pin.
    #[must_use]
    #[inline]
    pub fn pin(&self) -> &Pin {
        &self.pin
    }

    /// The pinned commit.
    #[must_use]
    #[inline]
    pub fn tx(&self) -> Tx {
        self.pin.tx
    }

    /// The canonical view of the pinned commit.
    #[must_use]
    #[inline]
    pub fn view(&self) -> &CanonicalView {
        &self.view
    }

    /// The root-relative paths of `table`'s canonical Parquet files, in
    /// segment order (empty for an unknown table).
    #[must_use]
    pub fn parquet_files(&self, table: &str) -> Vec<&str> {
        self.view
            .tables
            .get(table)
            .into_iter()
            .flatten()
            .filter(|f| f.format == "parquet")
            .map(|f| f.path.as_str())
            .collect()
    }

    /// Deletes the pin.
    ///
    /// # Errors
    ///
    /// API errors.
    pub async fn release(self) -> Result<()> {
        release(&self.db, &self.pin.pin_id).await
    }
}
