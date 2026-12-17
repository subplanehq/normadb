//! GC deletions that keep change logs durable before their WAL entry is
//! collected: existing logs are synced, missing or damaged ones are
//! regenerated from the WAL entry, and only then are the WAL files deleted.

use std::collections::BTreeSet;

use bytes::Bytes;
use normadb_canonical::{batches_to_rows, CanonicalFormat, ChangeRow, ParquetFormat};
use normadb_store::{layout, DatabaseStore};
use normadb_types::{ErrorCode, NormaError, Result, TimestampUs, Tx};
use normadb_write::build::DatabaseSnapshot;
use normadb_write::commit::{encode_change_rows, stored_wal_changes};

use crate::gc::GcSweepReport;

#[derive(Debug, Default)]
pub(crate) struct SweepDeletes {
    wal: Vec<(String, Option<TimestampUs>)>,
    plans: Vec<Tx>,
}

impl SweepDeletes {
    pub(crate) async fn delete(
        &mut self,
        store: &DatabaseStore,
        path: &str,
        written_by: Option<TimestampUs>,
        report: &mut GcSweepReport,
    ) -> Result<()> {
        if layout::parse_wal_path(path).is_some() {
            self.wal.push((path.to_owned(), written_by));
            return Ok(());
        }
        delete_existing(store, path, written_by, report).await
    }

    pub(crate) fn complete_plan(&mut self, tx: Tx) {
        self.plans.push(tx);
    }

    pub(crate) async fn finish(
        self,
        store: &DatabaseStore,
        report: &mut GcSweepReport,
    ) -> Result<()> {
        if !self.wal.is_empty() {
            let paths: BTreeSet<String> = self.wal.iter().map(|(p, _)| p.clone()).collect();
            ensure_wal_change_logs(store, &paths).await?;
            for (path, written_by) in self.wal {
                delete_existing(store, &path, written_by, report).await?;
            }
        }
        for tx in self.plans {
            store.delete_gc_plan(tx).await?;
            report.plans_completed.push(tx);
        }
        Ok(())
    }
}

async fn delete_existing(
    store: &DatabaseStore,
    path: &str,
    written_by: Option<TimestampUs>,
    report: &mut GcSweepReport,
) -> Result<()> {
    match store.client().head(path).await {
        Ok(meta) if written_by.is_some_and(|t| meta.last_modified > t) => {
            report.pending += 1;
        }
        Ok(_) => {
            store.client().delete(path).await?;
            report.deleted.push(path.to_owned());
        }
        Err(e) if e.code() == ErrorCode::NotFound => report.already_missing += 1,
        Err(e) => return Err(e),
    }
    Ok(())
}

fn change_log_parses(bytes: &Bytes) -> bool {
    let format = ParquetFormat::new();
    format
        .scan(bytes, None, None)
        .is_ok_and(|batches| batches_to_rows::<ChangeRow>(&batches).is_ok())
}

async fn head_snapshot(store: &DatabaseStore) -> Result<Option<DatabaseSnapshot>> {
    let Some(tx) = store.find_head_tx(None).await? else {
        return Ok(None);
    };
    let (head, _) = store.read_manifest_arc(tx).await?;
    Ok(Some(
        DatabaseSnapshot::load_without_shadows(store, &head).await?,
    ))
}

async fn ensure_wal_change_logs(store: &DatabaseStore, paths: &BTreeSet<String>) -> Result<()> {
    let mut txs = BTreeSet::new();
    for path in paths {
        let Some(layout::WalFile::Data(_)) = layout::parse_wal_path(path) else {
            continue;
        };
        let bytes = match store.client().get(path).await {
            Ok(bytes) => bytes,
            Err(e) if e.code() == ErrorCode::NotFound => continue,
            Err(e) => return Err(e),
        };
        let decoded = tokio::task::spawn_blocking(move || {
            normadb_canonical::decode_wal_parquet_with_tx(bytes)
        })
        .await
        .map_err(|e| {
            NormaError::new(ErrorCode::Unavailable, format!("decoding a WAL entry: {e}"))
        })??;
        if let Some(tx) = decoded.0 {
            txs.insert(tx);
        }
    }
    let mut snapshot: Option<DatabaseSnapshot> = None;
    let mut durable: BTreeSet<String> = BTreeSet::new();
    for tx in txs {
        let path = layout::change_path(tx);
        if store
            .client()
            .get_opt(&path)
            .await?
            .is_some_and(|bytes| change_log_parses(&bytes))
        {
            durable.insert(path);
            continue;
        }
        if snapshot.is_none() {
            snapshot = head_snapshot(store).await?;
        }
        let Some(snap) = snapshot.as_ref() else {
            continue;
        };
        let Some((manifest, _, rows)) = stored_wal_changes(store, tx, snap).await? else {
            continue;
        };
        let bytes = encode_change_rows(manifest.db_id, &rows)?;
        store
            .client()
            .put_overwrite_best_effort(&path, bytes)
            .await?;
        durable.insert(path);
    }
    if !durable.is_empty() {
        let paths: Vec<String> = durable.into_iter().collect();
        store.client().make_durable(&paths).await?;
    }
    Ok(())
}
