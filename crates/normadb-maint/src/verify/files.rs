//! The `files` check: the size and SHA-256 of every live file and of every
//! segment list the head's root names, and whether the store keeps object
//! versions.
//!
//! Physical erasure deletes objects; a store that keeps versions (S3 with
//! bucket versioning on) keeps every deleted object readable as a
//! noncurrent version, so erasure is physical only when a lifecycle rule
//! expires noncurrent versions within `grace_secs`. The check reads the
//! metadata (one `HEAD` each) of the head manifest, the newest object
//! written, and of the head's pack file, usually the oldest live object,
//! and warns once, naming the first of them that carries a version ID
//! other than `null`.
//!
//! What it cannot see: the `object_store` S3 client has no call for a
//! bucket's versioning state (`GetBucketVersioning`) or lifecycle rules,
//! so the check infers versioning from object metadata only.
//!
//! * A lifecycle rule that expires noncurrent versions (and removes the
//!   delete markers) within `grace_secs` cannot be confirmed: the warning
//!   still appears, and is then safe to ignore.
//! * Versioning turned on after both objects were written shows only once
//!   a later commit writes a new head.
//! * A bucket whose versioning is suspended reports the version `null` for
//!   objects written since; it is warned about only while the pack file
//!   (or head manifest) was written while versioning was on. The versions
//!   kept from then remain readable either way.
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
            let versioned = match meta.version.filter(|v| v != "null") {
                Some(v) => Some((head_path, v)),
                None => match store.client().head(&head.pack.path).await {
                    Ok(pack) => pack
                        .version
                        .filter(|v| v != "null")
                        .map(|v| (head.pack.path.clone(), v)),
                    Err(_) => None,
                },
            };
            if let Some((target, version)) = versioned {
                is.warn(
                    "bucket_versioning",
                    target,
                    format!(
                        "the store reports version {version:?} for this object, so it keeps \
                         (or kept) object versions and every erased or collected object stays \
                         readable as a noncurrent version; turn bucket versioning off, or \
                         expire noncurrent versions and their delete markers within \
                         grace_secs ({} s) with a lifecycle rule. verify reads object \
                         metadata only, not the bucket's versioning or lifecycle \
                         configuration: when such a rule is in place this warning is safe \
                         to ignore",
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
