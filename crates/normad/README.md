# normad

The NormaDB server binary: the `/v1` HTTP API, authentication, Prometheus
metrics, background maintenance, and the offline maintenance subcommands
(`init`, `verify`, `check`, `repair`, `compact`, `gc`). Background
maintenance detects stale derived sidecars from their headers and rebuilds
them at the next layout epoch; `verify` reports stale sidecars as `stale` and
never repairs them.

`normad repair --storage <url>` is the operator action for a state patch
that `verify` (check `rebuild`, rule `patch`) reports as corrupt, missing,
wrong or stale. It flushes the write-ahead log (a corrupt WAL delta patch
leaves the head with its entry), then rewrites every live segment patch that
does not hold at the head from canonical rows in one fenced commit: the new
patch goes to `patches/<segment_id>/<tx>.nrmx` of the new commit and its
manifest names the new hash; no file is overwritten, and the old patch is
left to GC. It prints `{"repaired": [segment IDs], "tx", "manifest_sha256"}`;
`repaired` is empty and nothing is committed when every patch holds.

## Entry points

- Binary `normad`; `cli::main_with_args` parses and runs a subcommand.
- `NormadApp::new(config)`, then `serve(addr)` (returns a `RunningServer`)
  or `run_until_shutdown_signal()`.
- `NormadApp::router()`: the Axum router, for in-process tests.
- `config::ServerConfig`: the TOML configuration.
- `routes`: one module per endpoint group (reads, writes, reviews, mutate,
  sync, drafts, admin).

Run `normad --help` and `normad <command> --help` for flags.

## Memory

On glibc the binary re-executes itself once with `GLIBC_TUNABLES` set to
`malloc::MALLOC_TUNABLES` (4 arenas, fixed 128 KiB trim and `mmap`
thresholds), so memory freed after a burst of writes or evictions goes back
to the kernel instead of holding the peak resident set. A `GLIBC_TUNABLES`
that already sets a `glibc.malloc` tunable is kept as it is. Background
maintenance (every task's runs, soft-threshold flushes, a stopped
committer's last flush) runs at most `maintenance_concurrency` at a time
across the process.

Request bodies share one memory budget of twice `max_body_bytes` (default
256 MiB). The token, and the grant on the database the path names, are
checked before any of a body is read. A request then reserves its
`Content-Length` (`max_body_bytes` when it sends none) until its handler
ends. One that does not fit is refused at once with a retryable
`unavailable` (503, `Retry-After`); requests without a body, the health
probes and `/metrics` among them, reserve nothing.

## Maintenance

Compaction, garbage collection and verification run in the background only
when `[maintenance]` sets their interval, and only in a process with the
`committer` role. **Every interval is off by default**: segments then pile
up, and replaced files and erased content stay in the store. Such a process
logs one warning at start-up when the compaction or the GC interval is
missing. They are not on by default because GC deletes the files of commits
older than the database's `retention_secs`, and because a compaction starts a
committer, which takes over from one running in another process: with several
processes on one database, set the intervals only on the one that commits.

```toml
maintenance_concurrency = 4

[maintenance]
wal_flush_interval_secs = 60
compact_interval_secs = 300
gc_interval_secs = 3600
verify_interval_secs = 86400
```

| Key | Default | Meaning |
| --- | --- | --- |
| `wal_flush_interval_secs` | `compact_interval_secs` | Flush the write-ahead log to a segment once a `wal.flush_max_*` threshold of the database is met. Unset or 0, it runs at the compaction interval, since compaction rewrites segments only. |
| `compact_interval_secs` | off | Run the database's compaction policy, which also rewrites segments that hold erased content. |
| `gc_interval_secs` | off | Plan the deletion of unreferenced files, and delete those of plans older than the database's `grace_secs`. |
| `verify_interval_secs` | off | Run `verify_checks` and log an error on a failure. |
| `compact_min_segments` | unset | Also compact everything into one segment when the policy picks nothing and at least this many (2 or more) are live. |
| `verify_checks` | `["chain", "files", "invariants"]` | `rebuild` and `oracle` are expensive and opt-in. |
| `maintenance_concurrency` (top level) | 4 | Background runs at once across the process. |

Each `*_secs` interval has an `*_ms` twin that takes precedence; 0 turns the
task off (the flush stays on while compaction is). A task visits every open
configured database at each interval. A database under `db_root`, or one
whose handle was evicted, is visited only while it has work: every commit
this process makes on it queues it for every task, and a failed run, a
deletion still inside its grace or a log too young to flush keeps it queued.
Once nothing is left it costs no store request until its next commit. This
queue is in memory: after a restart such a database is visited again once it
commits.

Without a schedule, run `normad compact`, then `normad gc` and,
once the grace has passed, `normad gc --sweep` on the storage URL.

## Read cache

Each database reads through a verified block cache (256 KiB blocks), shared
by every database without cache settings of its own. Top-level keys set the
shared cache; the same keys under `[databases.<name>]` give that database
its own.

| Key | Default | Meaning |
| --- | --- | --- |
| `cache_ring_blocks` | 4096 (1 GiB) | Ring capacity in blocks: in RAM, or on disk with `ring_dir`. |
| `cache_small_file_limit` | 4 MiB | Files up to this size without block digests are read and verified whole. |
| `ring_dir` | unset | Keep ring blocks as content-addressed files here (local NVMe). |
| `cache_ram_blocks` | 512 (128 MiB) | RAM tier above a disk ring. A block read from disk is checked against its SHA-256 digest once, when promoted, and then served from RAM with no hashing; 0 reads and checks the file on every hit. Not used without `ring_dir`. |
| `cache_resident_bytes` | 256 MiB | Budget for hot whole files, each read through the verified paths after 8 range reads and held contiguously, so a range crossing blocks is not copied. Files above a quarter of the budget are never promoted. 0 disables it. |

The cache never maps files into memory: block files are read with
positional reads on the blocking pool, so an I/O error is a typed error and
never stalls an async worker.

## Authentication

`[auth]` selects one verifier, `mode = "static"` or `mode = "oidc"`, read
at start-up only (spec 08 §3). With OIDC, several keys each need a
distinct key ID (`hs256_kid`, `rsa_pem_kid`, `ec_pem_kid` or the JWK
`kid`): start-up fails with several keys and a missing key ID, or with a
duplicate key ID, and tokens must then carry `kid`. Bound each key with
`[[auth.key_ceilings.<kid>]]` entries or `[[auth.default_ceiling]]`
(`databases`, `permissions`, `label_prefixes`, `principal_classes`): each
grant of a token, and its flat claims, must fit one entry, or the token
gets `401`. A key without any ceiling may grant anything and is logged as
a warning at start-up.

Grants that match one database combine there: the caller holds the union
of their permissions and labels. So entries of one ceiling that share a
principal class and can match a common database must be nested, one
allowing every permission and every label the other allows (each of its
label prefixes is a prefix of one of the other's). Start-up refuses any
other overlap with an error naming both entries; make them disjoint (by
database pattern or principal class) or widen one to include the other.
With that rule, the widest entry covering a database bounds everything a
token holds on it.

A rejected token is logged as a warning at most once a minute per cause
(an unknown `kid`, or claims beyond a given key's ceiling); the next
warning of that cause carries `suppressed`, how many rejections of it
were not logged in between.

## Metrics

`GET /metrics` (also `/v1/metrics`) needs no token, as the health probes do
not, so anyone who can reach the port can read it. Its `db` label names
databases unless `metrics_db_label_mode` says otherwise:

| Value | `db` label |
| --- | --- |
| `all` (default without a `db_root`) | Every database by name. |
| `configured_only` (default with a `db_root`) | Databases of `[databases]` by name, those opened from the `db_root` as `__dynamic__`. |
| `aggregate` | `__all__` for every database. |

Set `aggregate` when the names are confidential, or `metrics_enabled = false`
to answer `404`.

## Read freshness

A read that names a `tx` at or below the newest head this process knows
does no head discovery. A read without `tx` lists the manifest log once
per burst of concurrent reads, from the head it knows; reads on a node
whose committer just published a commit start from that commit. Set
`read_max_staleness_ms` (default 0, off) to let such reads serve a head
this process confirmed up to that many milliseconds earlier without any
store request; every response still names the `tx` it served. See
[docs/semantics.md](../../docs/semantics.md#head-discovery-and-read-freshness).

With `background_adoption` (default true), a database whose engine already
holds an adopted commit adopts every new head the node learns of, from its
own committer or a read's listing, in the background: one adoption at a
time per database, newer heads coalesced, on the blocking pool and the
maintenance permits. A read that needs the commit sooner awaits that same
adoption. It is safe for memory: it only advances the commits a reading
engine already caches (bounded by `max_cached_commits`), never warms a
database no read touched, and stops when the handle is evicted, never
keeping it resident or reopening it.

## Tests

`tests/http.rs`, `cli.rs`, `boot.rs`, `hardening.rs`, `leases.rs`,
`body_budget.rs` (request bodies: who is read, and how much at once),
`multitenant.rs`, `delete_race.rs`, `delete_fence.rs` (database deletion
under the write fence), `density.rs`, `editorial.rs`, `sync_http.rs` and
`schemas.rs` (responses against `schemas/`). The SDK live E2E tests start
the built binary from `NORMAD_BIN`.

## Gates

`just check`, and `just sdk-python` and `just sdk-ts` when the HTTP API
changes. Never log tokens or URL credentials: redact them in `Debug` impls
and `tracing` fields.

Overview: [ARCHITECTURE.md](../../ARCHITECTURE.md#5-how-the-pieces-work-together).
