# normadb-store

Object-store access, the manifest log and the local read cache. Every
backend offers the conditional-write semantics the manifest log needs.

## Entry points

- `ObjectStoreClient::from_url`: `memory://`, `file://`, `s3://` (or
  `s3a://`) and `http(s)://` stores, with create-if-absent, ranged and
  verified reads, and retries. S3 is configured from `AWS_*` variables;
  conditional PUT defaults to ETag unless `AWS_CONDITIONAL_PUT` is set.
  `file://` writes are durable when they return: staged, `fsync`ed,
  `link()`ed (or renamed for overwrites), then the directory is `fsync`ed
  (the hidden `local_fs_with_probe` observes each step for crash tests
  and can fail a sync). The one exception is the manifest:
  `DatabaseStore::stage_manifest` writes and syncs it under a hidden name
  while the files it names are still being written, and
  `DatabaseStore::publish_manifest` links it. It is visible when that
  returns and durable once `sync_published` returns, which the committer
  awaits before it acknowledges the commit. Every pending directory, the
  previous manifest's included, is synced before a manifest is linked, so
  the log never has a gap.
  `list_staged` and `delete_staged` let GC remove the staged files a crash
  leaves behind.
- `DatabaseStore`: one database's manifest log and files.
- `WritePermits`, `WritePermit`, `FenceTiming`: the write fence behind
  database deletion. A client fenced by `WritePermits::fence` issues each
  write only under a permit renewed against `_deleting.json` and
  `_normadb.json`, and abandons it after the write bound
  ([semantics](../../docs/semantics.md#deleting-a-database-and-the-write-fence)).
  Every node follows `FenceTiming::protocol()`; other timings are for
  tests only.
- `Manifest` and its parts. Format 4 manifests are stored as a root over
  content-addressed segment lists (`lists/<sha256>.json`, 64 entries
  each; `manifest::root`):
  - `PreparedManifest::after` (through `DatabaseStore::prepare_manifest`)
    re-encodes only the lists a commit changes.
  - `read_manifest_header` reads a root alone, for commits whose lists GC
    already collected.
  - `read_manifest_uncached` reads for verification, bypassing every cache.
- `ManifestCache`: decoded manifests and segment lists (keyed by hash),
  within one byte budget.
- `SegmentDigests`, `FileDigests`: the per-segment block digests sidecar
  (`segments/<id>/digests/e<epoch>.bin`). It holds the SHA-256 of each
  256 KiB block of every canonical and sidecar file.
  - `write_segment_digests` writes it.
  - `adopt_segment_digests` pins it for a manifest, so each block fetched
    by a ranged read is verified against it.
  - Segments without a digests sidecar fall back to whole-file
    verification.
- `TwoTierCache`, `CacheConfig`: the block cache (256 KiB blocks). A disk
  ring keeps its block files across restarts and adopts them again by
  digest instead of wiping them. A RAM tier above it (`ram_blocks`) holds
  blocks verified once, on promotion from disk, so hits hash nothing. A
  resident tier (`resident_bytes`) holds hot whole files contiguously, so
  ranges crossing blocks are zero-copy slices. It promotes only files
  whose every block is already cached, so it never fetches.
- `offload`: keeps heavy work off the async workers. `off_worker` runs owned
  work on Tokio's blocking pool, for several jobs at once within one task;
  `in_place` runs borrowed work on the calling thread while another thread
  takes over the worker, and never waits for the blocking pool. Every crate
  above uses these two.
- `MultipartConfig`: multipart upload of large segment files, from memory
  or read part by part from a local file. An upload holds at most
  `concurrency` parts in memory (32 MiB by default).
- Feature `s3-mock`: `s3_mock::MockS3Server`, an in-process S3 server for
  other crates' tests.

## Tests

`tests/backend.rs`, `tests/cache.rs`, `tests/log.rs`,
`tests/file_upload.rs`, `tests/disk_ring.rs`, `tests/fence.rs`,
`tests/segment_lists.rs`. `tests/manifest_cost.rs` (manual, `--release
-- --ignored --nocapture`) prints the manifest prepare cost per commit. `tests/power_loss.rs` stops
a child process after every step of every `file://` write, drops what was
not yet synced, and checks that acknowledged commits survive and
create-if-absent still admits one writer. `tests/s3_compat.rs` runs the
live S3 contract suite when `NORMADB_S3_ENDPOINT` and `NORMADB_S3_BUCKET`
point at a server such as RustFS (`just s3-live`).

## Gates

`just check` (which also lints with `--features s3-mock`). The CI live S3
job runs `s3_compat` against RustFS.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#4-module-map--dependency-boundaries).
