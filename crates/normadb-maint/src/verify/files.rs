//! The `files` check: the size and SHA-256 of every live file and of every
//! segment list the head's root names, and whether the store keeps object
//! versions.
//!
//! Physical erasure deletes objects; a store that keeps versions (S3 with
//! bucket versioning on) keeps every deleted object readable as a
//! noncurrent version, so erasure is physical only when a lifecycle rule
//! expires noncurrent versions within `grace_secs`. The check asks the
//! store for the head manifest's metadata, the newest object written, and
//! warns when it carries a version ID. The S3 client offers no call to read
//! a bucket's versioning or lifecycle configuration, so a lifecycle rule
//! cannot be confirmed (the warning stays), and versioning turned on after
//! the head was written shows only from the next commit. A suspended
//! bucket reports the version `null` for new objects and is not warned
//! about, though versions kept while it was enabled remain.
//!
//! Files are fetched concurrently in a bounded window; each fetch reduces to
//! its finding inside its own future (so at most a window of file bodies is
//! in memory) and findings are reported in manifest order, exactly as a
//! sequential scan reports them.

use normadb_store::{backend::verify_bytes, layout, DatabaseStore, Manifest, SegmentListRef};

use super::{CheckResult, Issues, VerifyCheck};
use crate::fanout::{join_ordered, IO_CONCURRENCY};

pub(super) async fn check_files(
    store: &DatabaseStore,
    head: &Manifest,
    lists: &[SegmentListRef],
) -> CheckResult {
    let mut is = Issues::default();
    let head_path = layout::manifest_path(head.tx);
    match store.client().head(&head_path).await {
        Ok(meta) => {
            if let Some(version) = meta.version.filter(|v| v != "null") {
                is.warn(
                    "bucket_versioning",
                    head_path,
                    format!(
                        "the store reports version {version:?} for this object, so it keeps \
                         object versions and every erased or collected object stays readable \
                         as a noncurrent version; turn bucket versioning off, or expire \
                         noncurrent versions within grace_secs ({} s) with a lifecycle rule",
                        head.settings.grace_secs
                    ),
                );
            }
        }
        Err(e) => is.add("missing", head_path, e.message().to_owned()),
    }
    is.checked += 1;
    match store.client().get(&head.pack.path).await {
        Ok(bytes) => match std::str::from_utf8(&bytes)
            .ok()
            .and_then(|t| normadb_pack::hash::pack_hash(t).ok())
        {
            Some(h) if h == head.pack.sha256 => {}
            _ => is.add(
                "pack",
                head.pack.path.clone(),
                "the pack file does not hash to the recorded pack hash",
            ),
        },
        Err(e) => is.add("missing", head.pack.path.clone(), e.message().to_owned()),
    }
    let fetches: Vec<_> = lists
        .iter()
        .map(SegmentListRef::file)
        .chain(head.files())
        .map(|f| async move {
            let finding = match store.client().get(&f.path).await {
                Ok(bytes) => verify_bytes(&f.path, &bytes, f.size, f.sha256)
                    .err()
                    .map(|e| {
                        let rule = if u64::try_from(bytes.len()).ok() == Some(f.size) {
                            "sha256"
                        } else {
                            "size"
                        };
                        (rule, e.message().to_owned())
                    }),
                Err(e) => Some(("missing", e.message().to_owned())),
            };
            finding.map(|(rule, msg)| (rule, f.path, msg))
        })
        .collect();
    is.checked += u64::try_from(fetches.len()).unwrap_or(u64::MAX);
    for (rule, path, msg) in join_ordered(fetches, IO_CONCURRENCY)
        .await
        .into_iter()
        .flatten()
    {
        is.add(rule, path, msg);
    }
    is.finish(VerifyCheck::Files)
}
