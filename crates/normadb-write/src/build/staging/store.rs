//! The `staging/<batch_id>/` area of the object store (spec 03 §5).

use bytes::Bytes;
use normadb_store::{layout, DatabaseStore};
use normadb_types::{BatchId, ErrorCode, NormaError, Result};
use serde::Serialize;

use crate::build::builder::CommitRequest;
use crate::build::concurrent::OrderedTasks;

use super::types::{BatchMetadata, InputTable, StagedBatch};
use super::upload::CONTENT_TYPE_NDJSON;

/// `staging/<batch_id>/meta.json`.
pub const META_FILE: &str = "meta.json";
/// `staging/<batch_id>/built.json`.
pub const BUILT_FILE: &str = "built.json";

fn table_file(table: InputTable, part: Option<u32>) -> String {
    match part {
        None => format!("{}.ndjson", table.name()),
        Some(p) => format!("{}.{p:06}.ndjson", table.name()),
    }
}

fn json_bytes<T: Serialize>(v: &T) -> Result<Bytes> {
    serde_json::to_vec(v)
        .map(Bytes::from)
        .map_err(|e| NormaError::invalid_request(format!("cannot encode staging record: {e}")))
}

/// Writes `meta.json` if absent; `false` if the batch already exists.
///
/// # Errors
///
/// Any object-store error.
pub async fn save_batch_meta(store: &DatabaseStore, meta: &BatchMetadata) -> Result<bool> {
    store
        .put_staging_file(&meta.batch_id, META_FILE, json_bytes(meta)?)
        .await
}

/// Reads `meta.json`.
///
/// # Errors
///
/// `corrupt` if the file does not parse; any object-store error
/// (including a missing batch).
pub async fn load_batch_meta(store: &DatabaseStore, batch: &BatchId) -> Result<BatchMetadata> {
    let bytes = store.get_staging_file(batch, META_FILE).await?;
    serde_json::from_slice(&bytes)
        .map_err(|e| NormaError::corrupt(format!("staged {META_FILE} of {batch}: {e}")))
}

/// Parses an upload and stores it as part `part` of `table`; returns the
/// number of rows. Parts are loaded in part order after `<table>.ndjson`.
///
/// # Errors
///
/// `invalid_request` if the upload does not parse; `conflict` if the part
/// already exists; any object-store error.
pub async fn save_upload_part(
    store: &DatabaseStore,
    batch: &BatchId,
    table: InputTable,
    part: u32,
    content_type: &str,
    bytes: &[u8],
) -> Result<usize> {
    let mut tmp = StagedBatch::new(BatchMetadata::new(batch.clone(), ""));
    let n = tmp.append_upload(table, content_type, bytes)?;
    let body = tmp.table_ndjson(table)?;
    if !store
        .put_staging_file(batch, &table_file(table, Some(part)), Bytes::from(body))
        .await?
    {
        return Err(NormaError::new(
            ErrorCode::Conflict,
            format!("part {part} of table {table} of batch {batch} already exists"),
        ));
    }
    Ok(n)
}

/// Writes a whole staged batch: `meta.json` and `<table>.ndjson` for every
/// non-empty table. Existing files are replaced.
///
/// # Errors
///
/// Any encoding or object-store error.
pub async fn save_staged_batch(store: &DatabaseStore, batch: &StagedBatch) -> Result<()> {
    let id = &batch.meta.batch_id;
    let client = store.client();
    client
        .put_overwrite(
            &layout::staging_path(id, META_FILE)?,
            json_bytes(&batch.meta)?,
        )
        .await?;
    for t in InputTable::ALL {
        if batch.table_len(t) == 0 {
            continue;
        }
        let body = Bytes::from(batch.table_ndjson(t)?);
        client
            .put_overwrite(&layout::staging_path(id, &table_file(t, None))?, body)
            .await?;
    }
    Ok(())
}

/// Reads a staged batch: `meta.json`, then for every table
/// `<table>.ndjson` followed by its parts in part order.
///
/// The files are fetched concurrently and parsed in that order, so the
/// result equals a sequential read.
///
/// # Errors
///
/// `corrupt` if `meta.json` does not parse; `invalid_request` if a staged
/// table does not parse; any object-store error.
pub async fn load_staged_batch(store: &DatabaseStore, batch: &BatchId) -> Result<StagedBatch> {
    let meta = load_batch_meta(store, batch).await?;
    let mut out = StagedBatch::new(meta);
    let prefix = format!("{}/", layout::staging_dir(batch));
    let names: Vec<String> = store
        .list_staging(batch)
        .await?
        .into_iter()
        .filter_map(|m| m.path.strip_prefix(&prefix).map(str::to_owned))
        .collect();
    let mut fetches = Vec::new();
    let mut tables = Vec::new();
    for t in InputTable::ALL {
        let whole = table_file(t, None);
        let mut whole_file_then_parts_in_name_order: Vec<&String> = names
            .iter()
            .filter(|n| **n == whole || is_part_file(n, t))
            .collect();
        whole_file_then_parts_in_name_order
            .sort_by(|a, b| (**a != whole, *a).cmp(&(**b != whole, *b)));
        for f in whole_file_then_parts_in_name_order {
            let store = store.clone();
            let batch = batch.clone();
            let name = f.clone();
            tables.push(t);
            fetches.push(async move { store.get_staging_file(&batch, &name).await });
        }
    }
    let mut bodies = OrderedTasks::new(fetches, STAGING_READ_CONCURRENCY);
    for t in tables {
        let Some(bytes) = bodies.next().await else {
            break;
        };
        out.append_upload(t, CONTENT_TYPE_NDJSON, &bytes?)?;
    }
    Ok(out)
}

/// How many staged files are fetched at once.
const STAGING_READ_CONCURRENCY: usize = 8;

/// Whether `name` is `<table>.<digits>.ndjson`.
fn is_part_file(name: &str, table: InputTable) -> bool {
    name.strip_prefix(table.name())
        .and_then(|rest| rest.strip_prefix('.'))
        .and_then(|rest| rest.strip_suffix(".ndjson"))
        .is_some_and(|digits| digits.bytes().all(|b| b.is_ascii_digit()))
}

/// Writes `built.json`, replacing an earlier build of the same batch.
///
/// # Errors
///
/// Any encoding or object-store error.
pub async fn save_built(store: &DatabaseStore, request: &CommitRequest) -> Result<()> {
    store
        .client()
        .put_overwrite(
            &layout::staging_path(&request.batch_id, BUILT_FILE)?,
            json_bytes(request)?,
        )
        .await
}

/// Reads `built.json`; `None` if the batch has not been built.
///
/// # Errors
///
/// `corrupt` if the file does not parse; any object-store error.
pub async fn load_built(store: &DatabaseStore, batch: &BatchId) -> Result<Option<CommitRequest>> {
    let Some(bytes) = store
        .client()
        .get_opt(&layout::staging_path(batch, BUILT_FILE)?)
        .await?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| NormaError::corrupt(format!("staged {BUILT_FILE} of {batch}: {e}")))
}
