use std::sync::Arc;

use normadb_store::{layout, DatabaseStore, ManifestCache, ObjectStoreClient, TwoTierCache};
use normadb_types::{ErrorCode, NormaError};

use crate::config::DatabaseConfig;

/// Most object deletions in flight while a database's data is deleted.
const DELETE_CONCURRENCY: usize = 16;

/// Opens the store of a database configuration over `shared`, the
/// server's read cache, unless the database sets cache fields of its own
/// (then it gets a dedicated cache), and over `manifests`, the server's
/// manifest cache.
///
/// # Errors
///
/// Fails on a bad URL, an unreachable local directory, an unusable ring
/// directory, or a dedicated ring directory that is the shared cache's.
pub fn open_store(
    config: &DatabaseConfig,
    shared: &Arc<TwoTierCache>,
    manifests: &Arc<ManifestCache>,
) -> Result<Arc<DatabaseStore>, NormaError> {
    let client = ObjectStoreClient::from_url(&config.storage)?;
    let cache = match config.dedicated_cache_config() {
        None => Arc::clone(shared),
        Some(dedicated) => {
            if dedicated.ring_dir.is_some() && dedicated.ring_dir.as_deref() == shared.ring_dir() {
                return Err(shared_ring_dir_reused(shared));
            }
            Arc::new(TwoTierCache::try_new(dedicated)?)
        }
    };
    Ok(Arc::new(
        DatabaseStore::with_cache(client, cache).with_manifest_cache(Arc::clone(manifests)),
    ))
}

/// The error of a dedicated ring directory that is the shared cache's.
#[cold]
#[inline(never)]
fn shared_ring_dir_reused(shared: &TwoTierCache) -> NormaError {
    NormaError::invalid_request(format!(
        "ring directory {} belongs to the shared cache",
        shared
            .ring_dir()
            .map_or_else(String::new, |d| d.display().to_string())
    ))
}

/// Opens [`open_store`] on the blocking pool: a local directory or a
/// dedicated ring directory is created on disk.
///
/// # Errors
///
/// As [`open_store`]; `unavailable` when the blocking task fails.
pub async fn open_store_blocking(
    config: DatabaseConfig,
    shared: Arc<TwoTierCache>,
    manifests: Arc<ManifestCache>,
) -> Result<Arc<DatabaseStore>, NormaError> {
    tokio::task::spawn_blocking(move || open_store(&config, &shared, &manifests))
        .await
        .map_err(|e| {
            NormaError::new(
                ErrorCode::Unavailable,
                format!("cannot open the store: {e}"),
            )
        })?
}

/// Deletes every object of the database in `store`, `_normadb.json` and
/// then `_deleting.json` last, so a deletion interrupted midway is resumed
/// by running it again, then removes empty local directories. Returns how
/// many objects were deleted.
///
/// # Errors
///
/// Store errors; `unavailable` when a deletion task fails.
pub async fn delete_database_objects(store: &DatabaseStore) -> Result<usize, NormaError> {
    let client = store.client().clone();
    let metas = client.list_prefix("").await?;
    let mut deleted = 0usize;
    let mut tasks: tokio::task::JoinSet<Result<(), NormaError>> = tokio::task::JoinSet::new();
    for meta in metas {
        if meta.path == layout::MARKER || meta.path == layout::DELETING {
            continue;
        }
        while tasks.len() >= DELETE_CONCURRENCY {
            if let Some(done) = tasks.join_next().await {
                done.map_err(|e| deletion_task_failed(&e))??;
            }
        }
        let c = client.clone();
        tasks.spawn(async move { c.delete(&meta.path).await });
        deleted = deleted.saturating_add(1);
    }
    while let Some(done) = tasks.join_next().await {
        done.map_err(|e| deletion_task_failed(&e))??;
    }
    client.delete(layout::MARKER).await?;
    client.delete(layout::DELETING).await?;
    client.remove_empty_dirs().await?;
    Ok(deleted.saturating_add(2))
}

#[cold]
#[inline(never)]
fn deletion_task_failed(e: &tokio::task::JoinError) -> NormaError {
    NormaError::new(
        ErrorCode::Unavailable,
        format!("a deletion task failed: {e}"),
    )
}
