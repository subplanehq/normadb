# 08. API

The supported surfaces of v0.1 are the `normad` HTTP API and the three
official SDKs: Python (§9), TypeScript (§10) and Rust (§12). The Rust crates
behind `normad` carry no stability promise.

## 1. Conventions

- Base path `/v1`. Requests and responses are JSON (`application/json`,
  UTF-8) unless stated.
- Dates are ISO 8601 (`YYYY-MM-DD`). Timestamps are integer microseconds
  since the Unix epoch.
- 64-bit IDs are JSON numbers. `VersionId`, `EdgeId` and `MentionId` stay
  below 2^53 within the design envelope; SDKs MUST still parse them
  losslessly.
- Unknown request fields are rejected with `invalid_request`.
- Every response carries `x-normadb-tx` (the commit served) and
  `x-normadb-request-id`.

## 2. Deployment

`normad` starts in one or more roles: `query`, `builder`, `committer`,
`maintainer`. A minimal deployment is one process with all roles; a scaled
one runs many `query` processes and one `committer`. Read endpoints are
served by `query`; write and admin endpoints by `committer`, which
dispatches builds to `builder` processes. A `committer` may also run the
automatic maintenance loops ([07](07-maintenance.md) §9).

`normad` makes no outbound network calls except to the object store.

### 2.1 Metrics

`GET /metrics` (also `GET /v1/metrics`) returns the Prometheus text
exposition format, version 0.0.4
(`text/plain; version=0.0.4; charset=utf-8`). It needs no token and is
answered with `404 not_found` when disabled (`metrics_enabled = false`;
default on). Every label set is bounded: routes are reported by template,
unmatched paths as `unmatched`.

| Metric | Type | Labels |
|---|---|---|
| `normad_http_requests_total` | counter | `route`, `method`, `status` |
| `normad_http_request_duration_seconds` | histogram | `route` |
| `normad_http_requests_in_flight` | gauge | |
| `normad_errors_total` | counter | `code` |
| `normad_queries_total`, `normad_query_duration_seconds` | counter, histogram | `db`, `endpoint` |
| `normad_commits_total`, `normad_commit_duration_seconds` | counter, histogram | `db`, `kind` |
| `normad_maintenance_runs_total` | counter | `db`, `task`, `outcome` |
| `normad_databases_registered` | gauge | |
| `normad_databases_open` | gauge | |
| `normad_database_handles_evicted_total` | counter | |
| `normad_committers_active` | gauge | |
| `normad_committers_evicted_total` | counter | |
| `normad_wal_flushes_total` | counter | `db`, `reason` |
| `normad_wal_commit_duration_seconds` | histogram | `db` |
| `normad_wal_group_size` | histogram | `db` |
| `normad_wal_entries` | gauge | `db` |
| `normad_uptime_seconds` | gauge | |

Latency histograms use the buckets 1, 5, 10, 25, 50, 100, 250, 500 ms and
1, 2.5, 5, 10 s. `normad_databases_registered` counts the databases served,
open or evicted; `normad_databases_open` counts the open handles (§2.4);
`normad_committers_active` counts the committers running and
`normad_committers_evicted_total` the idle ones stopped while their handle
stayed open (§2.5).

`normad_wal_commit_duration_seconds` is the latency of operations committed
through the write-ahead log (§6.5), from submission to durable WAL entry;
`normad_wal_group_size` the number of operations per group commit (buckets
1, 2, 4, 8, 16, 32, 64, 128); `normad_wal_flushes_total` counts flushes of
WAL entries into level-0 segments, by reason (`entries`, `bytes`,
`passages`, `age`, `erasure`, `forced`). `normad_wal_entries` is the
length of `wal[]` in the newest head each open database has observed,
summed over the databases sharing a `db` label; it is read from manifests
already cached, never from the object store, and a database stops being
reported when its handle closes. The background flush runs every
`maintenance.wal_flush_interval_secs` when configured (off by default) and
flushes when the database's `wal.flush_max_*` thresholds are met; the group
committer also forces a flush when the log applies backpressure. Evicting
an idle committer (§2.5) shuts its group committer down and flushes a dirty
log first, best effort.

The `db` label is bounded by `metrics_db_label_mode`:

| Mode | `db` label |
|---|---|
| `all` (default without `db_root`) | Every database under its own name |
| `configured_only` (default with `db_root`) | Configured, mounted and `data_dir` databases under their own name; databases opened or created under `db_root` under `__dynamic__` |
| `aggregate` | Every database under `__all__` |

So the series count stays independent of the number of tenant databases;
per-database state is available on demand from `GET /v1/databases/{db}`.

### 2.2 Timeouts and shutdown

- A request running longer than `request_timeout_secs` (default 60; `0`
  disables the limit) is answered with `503 unavailable` and its handler is
  aborted. A client that disconnects aborts its handler the same way. A
  panicking handler is answered with `500 corrupt`, never a dropped
  connection.
- On SIGINT or SIGTERM, `normad` shuts down gracefully: it stops accepting
  connections, waits for in-flight requests, stops the maintenance loops
  (a run in progress finishes first), stops lease renewal and deletes every
  reader lease it holds ([07](07-maintenance.md) §3.1), so GC is not held
  back by a node that is gone. The renewal task deletes the leases as it
  stops, and the server deletes them again afterwards, which covers a
  renewal task that died; deleting a lease that is already gone is not an
  error.
- Reader leases are renewed every `lease_renew_secs` (default 60, at most
  60).

### 2.3 Start-up and the shared cache

- Start-up writes nothing to any database: `normad` reads each head and
  registers it. The committer takes over, with its `epoch` commit
  ([03](03-commits.md) §12), on the first write, commit or fenced operation;
  creating a database over the API counts as one. A reader lease is written
  by the first read; only written leases are renewed and deleted on
  shutdown.
- Every database without cache settings of its own shares one read cache
  ([07](07-maintenance.md) §6) sized by the server-level
  `cache_ring_blocks`, `cache_small_file_limit` and `ring_dir`. A database
  that sets any of these fields keeps a dedicated cache, whose `ring_dir`
  must differ from the shared one.
- Every database also shares one cache of decoded manifests, keyed by
  database and commit and bounded by the server-level
  `shared_manifest_cache_bytes` (estimated bytes; default 256 MiB), least
  recently used first out.

### 2.4 Open handles, mount and unmount

The catalogue of tenants and the routing of requests to processes live
outside `normad`; a process only serves the databases it is configured
with, finds under `data_dir`, creates or mounts.

- `max_open_databases` (server level, at least 1; default: no limit) bounds
  the database handles a process keeps open. When opening a handle would
  exceed it, the least recently used *idle* handles are evicted: those no
  request, batch commit or background task is using. A request already
  holding a handle finishes on it. If too few handles are idle the bound is
  exceeded until they become idle. An evicted handle drops its query state
  and committer, and the reader lease it published is deleted in the
  background. The database stays served: its next request reopens the
  handle, reading only the head (no commit and no lease until used, as at
  start-up, §2.3). Background maintenance skips evicted databases.
- `POST /v1/databases/{db}/mount` serves an existing database in this
  process. The body is a database configuration: `storage` (required),
  `cache_ring_blocks`, `cache_small_file_limit`, `ring_dir` and
  `max_cached_commits` (optional, as in the configuration file; any cache
  field gives the database a dedicated cache, whose `ring_dir` must differ
  from the shared one). Only the head is read. Answers `200` with
  `{"database", "mounted": true, "already_mounted", "db_id", "tx",
  "manifest_sha256"}`; mounting the same storage again is idempotent
  (`already_mounted: true`), another storage URL for a served name is
  `409 conflict`, a storage without commits is `404 not_found`, and a bad
  name, URL or ring directory is `400 invalid_request`.
- `POST /v1/databases/{db}/unmount` (empty body or `{}`) stops serving the
  database in this process and deletes nothing in the object store. It is
  `409 conflict` while a batch commit runs on the database and
  `404 not_found` when the database is not served. It deletes the reader
  lease the process published and answers `200` with
  `{"database", "unmounted": true, "lease_released"}`; the database then
  answers `404 not_found` until it is mounted again.
- Both need `admin` on `{db}` (§3), as `POST /v1/databases`, but no
  role: a `query`-only process mounts the databases it serves. Storage URLs
  are never logged with their credentials.

### 2.5 Dynamic databases under `db_root`

```toml
[db_root]
storage = "s3://normadb-prod/tenants"   # or file:///var/lib/normad/tenants
auto_open = true                        # default true
allow_create = true                     # default true
allow_delete = false                    # default false
negative_cache_secs = 5                 # default 5; 0 disables
```

Database `name` lives at `<storage>/<name>` (`file`, `s3`, `s3a`, `http`
and `https` roots; in-memory roots are refused at start-up). Start-up lists
and opens nothing under the root.

- **Lazy open.** A request for a database that is neither open nor known is
  resolved under the root when `auto_open` is on. The grant on `{db}` is
  checked first (§3): a caller without one gets `403 forbidden` and the
  store is never probed. Then the name is checked, a recent negative probe
  answers `404 not_found` (`negative_cache_secs`; at most 4,096 names are
  remembered), and concurrent cold requests for one name are coalesced
  into one probe. The probe reads `<name>/_deleting.json` (present: a
  deletion is in progress, `404`) and `<name>/_normadb.json` (absent:
  remembered, `404`). An existing database is registered after reading its
  head only: no commit and no lease until used (§2.3), bounded by
  `max_open_databases` (§2.4).
- **`POST /v1/databases`** resolves the storage in order: `storage_url`,
  else `<db_root>/<name>` (`403 forbidden` when `allow_create` is off),
  else `data_dir/<name>`, else memory. Under the root an existing database
  or a deletion in progress is `409 conflict`, and `start_committer`
  defaults to `false`, so provisioning a database writes only
  `_normadb.json` and the first manifest (no `epoch` commit); elsewhere it
  defaults to `true`. The response adds `configured` (false under the root)
  and `committer_active`.
- **`GET /v1/databases?prefix=&cursor=&limit=&scan_root=`** (any
  authenticated caller) lists the known databases the caller may use,
  sorted by name, `limit` (1 to 1,000, default 100) after `cursor`:
  `{"databases": [{"name", "open", "committer_active", "configured",
  "known"}], "next_cursor"}` (`null` on the last page). With
  `scan_root=true` the databases under the root on which the caller holds
  `admin` are added with `known: false`; this lists every object under the
  root and is meant for administration, not request paths.
- **`GET /v1/databases/{db}`** (`read` or `admin` on `{db}`, no role) opens
  the database on demand and answers `{"database", "db_id", "tx",
  "manifest_sha256", "open", "committer_active", "configured",
  "wal_entries", "segments", "pack", "settings"}`.
- **`DELETE /v1/databases/{db}`** (`admin` and `erase` on `{db}`) takes
  `{"confirm_database": "<db>", "delete_data": false}`; a
  `confirm_database` other than `{db}` is `400 invalid_request`, and a
  running batch commit is `409 conflict`. Without `delete_data` it unmounts
  the database (§2.4; a database under the root opens again on its next
  request). With `delete_data: true` it needs a `db_root` with
  `allow_delete` (else `403 forbidden`) and the `committer` role: it writes
  `_deleting.json` first, so no process opens the database any more,
  unmounts it and deletes its published lease, then deletes every object
  of the database, `_normadb.json` and `_deleting.json` last. A deletion
  interrupted midway is resumed by sending the request again (also on a
  process that never opened the database). It answers `{"database",
  "deleted": true, "data_deleted", "lease_released", "objects_deleted",
  "resumed"}`.

**Two-tier eviction.** Committers and handles are evicted independently:

| Setting | Effect |
|---|---|
| `max_active_committers` | At most this many committers run; before a write starts one, the least recently written idle committers of other databases are stopped |
| `committer_idle_secs` | A committer without a write for this long is stopped |
| `handle_idle_secs` | A handle without a request for this long is evicted (§2.4) |
| `lease_idle_secs` | A published reader lease is deleted once its database served no read for this long; the next read writes it again |
| `default_max_cached_commits` | The engine commit cache of databases without their own `max_cached_commits` |

A stopped committer keeps its handle and query engine open, so reads pay
no cold start; the next write starts a committer again with its `epoch`
commit. A committer is idle when no batch commit, queued commit or staging
change uses it. A background reaper applies these limits every 15 s (or
half the shortest idle timeout, at least 1 s) and drops query-engine
overlay bases unused for 60 s.

**Dirty-database maintenance.** The periodic maintenance loops
([07](07-maintenance.md) §9) visit configured databases only. Databases
opened from the root are queued when they commit (any commit but a
compaction) and visited once per shortest enabled maintenance interval, at
most `maintenance_concurrency` (default 4) at a time; an idle tenant
database causes no background object-store call.

## 3. Authentication and authorisation

Every request carries `Authorization: Bearer <token>`. `normad` is
configured with one verifier:

- **Static:** a file mapping tokens to identities; for development and
  single-tenant use.
- **OIDC:** a JWT verified against locally configured issuer keys, with a
  configured mapping from claims to identity.

| Identity field | Meaning |
|---|---|
| `principal` | A stable string identifying the caller |
| `principal_class` | One of the pack's principal classes |
| `labels` | The caller's ACL labels; `public` is always added |
| `databases` | The databases the caller may use (`"*"`: every database) |
| `permissions` | A subset of the table below |
| `grants` | Per-database scoped grants (below) |

A grant is `{"pattern", "permissions", "labels"?}`: `pattern` is a
database name, a name prefix followed by `*` (`tenant-acme-*`) or `*`. On
database `db` a caller holds the flat `permissions` when the flat
`databases` name `db` or hold `"*"`, plus the permissions of every grant
whose pattern matches `db`; it may use `db` when it holds either. Its
labels on `db` are the union of the labels of the matching grants that set
any, else the flat `labels`, always with `public` (at most 4,096). Every
check of a request on `{db}` (the grant, the permission, and the labels
the query engine and committer see) uses these scoped values, so one
caller can hold `read` on a shared `public-law` and `read`, `write` and
`erase` on its own `tenant-acme-*` databases.

- Static tokens take `grants = [{pattern, permissions, labels}]` beside
  the flat fields.
- OIDC reads grants from the claim named by `grants_claim` (unset: none):
  an array of `{"pattern" | "db", "permissions", "labels"?}` objects or a
  map from pattern to a permission list (or to `{"permissions",
  "labels"?}`); entries naming one pattern are merged, unknown permission
  names are ignored, and an invalid pattern or label makes the token
  `401 unauthenticated`.

**OIDC signing keys.** Each configured key may carry a key ID: the JWK
`kid`, or `hs256_kid`, `rsa_pem_kid` and `ec_pem_kid` for the single keys.
When more than one key is configured, every key needs a key ID, and key
IDs must be distinct: start-up fails with several keys of which one has no
key ID, and with a duplicate key ID. A token is checked only against the
key with its `kid`; it is `401 unauthenticated` when it has no `kid` and
several keys are configured, or when its `kid` names no configured key.
With one key, a token without `kid` is checked against it (and its
ceiling applies). Requiring key IDs is a breaking change for
configurations with several keys and no key IDs.

**Grant ceilings.** `key_ceilings.<kid>` bounds what the key with that key
ID may grant, and `default_ceiling` bounds every key without an entry
(including a single key without key ID). A ceiling is a list of entries:

```toml
[[auth.key_ceilings.tenant-acme]]
databases = ["public-law"]
permissions = ["read"]
principal_classes = ["automation"]

[[auth.key_ceilings.tenant-acme]]
databases = ["tenant-acme-*"]
permissions = ["read", "write"]
label_prefixes = ["group:acme:"]
principal_classes = ["automation"]
```

A verified token is `401 unauthenticated`, before any database is opened,
unless each of its grants, and its flat `databases`, `permissions` and
`labels` taken as one more grant, fits within a single entry of the
ceiling of the key that signed it. A grant fits an entry when all of the
following hold:

- its pattern (for the flat claims: every flat `databases` entry, read as
  a pattern) lies within one of the entry's `databases` patterns. Pattern
  A lies within pattern B when every database A can match is matched by B:
  any pattern within `*`; an exact name within the same name or within a
  `prefix*` it starts with; a `prefix*` within a `bound*` when `prefix`
  starts with `bound`; `*` only within `*`. Comparison is byte-wise and
  case-sensitive, as grant matching is. An invalid flat entry fits no
  entry;
- its permissions are all in the entry's `permissions` (unknown
  permission names are dropped before the check);
- its labels other than `public` each start with one of the entry's
  `label_prefixes`. A grant without labels of its own is checked with the
  flat `labels`, which it carries on its databases. A prefix is `""`
  (every label) or starts `namespace:`; any other prefix fails start-up.
  Prefixes are raw string prefixes, so `group:acme` also admits
  `group:acmecorp`; end a prefix with a separator;
- the token's `principal_class` is in the entry's `principal_classes`.
  Packs restrict reviews by principal class (`allowed_classes`,
  [05](05-domain-packs.md) §8), so a key for automation should not admit `human`.

Each grant is checked on its own, so the example lets a token hold `read`
on `public-law` and `write` on `tenant-acme-*`, but not `write` on
`public-law`, nor one grant whose permissions or labels only two entries
cover together. When the `databases` of two entries overlap, a token can
hold on a database both match the union of what two grants claim there
(see the scoped values above); keep overlapping entries consistent.

Empty lists admit nothing, and an empty ceiling (`default_ceiling = []`)
admits no token. A `key_ceilings` entry naming no configured key ID, an
invalid database pattern or an invalid label prefix fails start-up. A key
with no ceiling at all (no entry and no `default_ceiling`) may grant
anything; `normad` logs a warning for each such key at start-up.

A ceiling does not bound the principal: a key can sign a token for any
`sub`. Rules that count distinct principals, such as review quorums
(`distinct_principals`, [05](05-domain-packs.md) §8), therefore trust the issuer
for subjects; give every key that may sign reviews to an issuer trusted
to assign them.

**Limits.** A server runs one verifier: static tokens or OIDC, never both.
Callers of both kinds go through one OIDC issuer, or through separate
`normad` processes. Static tokens, token files, keys and ceilings are read
at start-up only: rotating a key, revoking a token or changing a ceiling
needs a restart (a rolling restart behind a load balancer keeps the
service up).

| Permission | Allows |
|---|---|
| `read` | Query, lookup, text, traverse, head, changes |
| `write` | Stage and commit batches of new records and proposals |
| `review` | Submit reviews and lifecycle changes |
| `admin` | Pack, settings, compaction, pins, rollback, verify |
| `erase` | Erasure |
| `audit` | Replay with caller-supplied labels; read manifests and views |

Labels come from the verified identity; a request may narrow them with
`labels` (a subset). Only an `audit` caller may supply labels it does not
hold, and only on the replay endpoint. The `principal` and
`principal_class` recorded on reviews and state changes are always taken
from the verified identity, never from the request body.

## 4. Endpoints

`{db}` is a database name configured in `normad` and mapped to a storage
prefix.

| Method and path | Permission | Purpose |
|---|---|---|
| `POST /v1/db/{db}/query` | read | Run a query, return an EvidencePack |
| `POST /v1/db/{db}/lookup` | read | Resolve URIs or IDs as of a date |
| `POST /v1/db/{db}/text` | read | Fetch exact spans |
| `POST /v1/db/{db}/traverse` | read | One hop of adjacency |
| `POST /v1/db/{db}/scan` | read | Exhaustive, ordered, counted version scan |
| `POST /v1/db/{db}/replay` | read or audit | Replay a recorded query |
| `GET /v1/db/{db}/head` | read | Head commit, pack, settings |
| `GET /v1/db/{db}/changes?from_tx=&limit=` | read | Change log |
| `GET /v1/db/{db}/manifests/{tx}` | audit | A manifest |
| `GET /v1/db/{db}/views/{tx}` | audit | Canonical file list for external engines |
| `POST /v1/db/{db}/batches` | write | Open a batch |
| `PUT /v1/db/{db}/batches/{id}/records/{table}` | write | Upload records |
| `POST /v1/db/{db}/batches/{id}/commit` | write | Build and commit |
| `POST /v1/db/{db}/batches/{id}/build` | write | Build without committing, for an overlay |
| `GET /v1/db/{db}/batches/{id}` | write | Batch status |
| `DELETE /v1/db/{db}/batches/{id}` | write | Discard an uncommitted batch |
| `POST /v1/db/{db}/reviews` | review | Submit reviews and lifecycle changes (§6.3) |
| `POST /v1/db/{db}/rollback` | admin | Withdraw a batch |
| `POST /v1/db/{db}/erase` | erase | Erase items (§6.4) |
| `POST /v1/db/{db}/mutate` | write (+ review, erase) | Commit a small batch synchronously (§6.5) |
| `POST /v1/db/{db}/versions` | write (+ review) | Create one version synchronously (§6.5) |
| `PATCH /v1/db/{db}/versions/{id}/state`, `PATCH …/edges/{id}/state` | write (+ review) | Change an item's state (§6.5) |
| `POST /v1/db/{db}/versions/{id}/retract`, `POST …/edges/{id}/retract` | write | Retract an item (§6.5) |
| `POST /v1/db/{db}/sync` | write (+ review) | Declarative scoped sync through the write-ahead log (§6.7) |
| `POST /v1/db/{db}/sync/bulk` | write (+ review) | Declarative scoped sync through the segment path, without the interactive limits (§6.7) |
| `POST /v1/db/{db}/drafts`, `GET …/drafts` | write | Create or list WIP drafts (§6.6) |
| `GET`, `PUT`, `DELETE /v1/db/{db}/drafts/{id}` | write | Read, save or discard a draft (§6.6) |
| `POST /v1/db/{db}/drafts/{id}/preview` | write and read | Validate a draft or query it as an overlay (§6.6) |
| `POST /v1/db/{db}/drafts/{id}/submit` | write (+ review, erase) | Commit a draft and delete it (§6.6) |
| `POST /v1/db/{db}/pins`, `DELETE …/pins/{id}`, `GET …/pins` | admin | Manage pins |
| `PUT /v1/db/{db}/pack` | admin | Activate a pack version |
| `PATCH /v1/db/{db}/settings` | admin | Change settings |
| `POST /v1/db/{db}/compact` | admin | Request compaction |
| `POST /v1/db/{db}/verify` | admin | Run verification checks |
| `POST /v1/databases` | admin | Create a database with a pack (§2.5) |
| `GET /v1/databases` | any | List the databases the caller may use (§2.5) |
| `GET /v1/databases/{db}` | read or admin | Describe a database (§2.5) |
| `DELETE /v1/databases/{db}` | admin and erase | Unmount or delete a database (§2.5) |
| `POST /v1/databases/{db}/mount` | admin | Serve an existing database in this process (§2.4) |
| `POST /v1/databases/{db}/unmount` | admin | Stop serving a database in this process (§2.4) |
| `GET /v1/healthz`, `GET /v1/readyz` | none | Liveness and readiness |
| `GET /metrics`, `GET /v1/metrics` | none | Prometheus metrics (§2.1) |

## 5. Read endpoints

Every read request (`query`, `lookup`, `text`, `traverse`, `scan`, and the request
inside `replay`) accepts the read context of [06](06-query.md) §1: `tx`,
`as_of`, `assertion_cutoff`, `lifecycle`, `min_tier` and `labels`.
`assertion_cutoff` is `YYYY-MM-DD` or `null` (absent or `null`: unbounded),
echoed as `context.assertion_cutoff`; any other value is rejected with
`invalid_request`.

### 5.1 Query
Request and response are defined in [06](06-query.md) §2 and §8.

### 5.2 Lookup
```json
{"as_of": "2024-03-01", "assertion_cutoff": "2024-05-01",
 "uris": ["/us/ny/lab/s201"],
 "variants": ["en"], "history": false, "include_text": true}
```
Returns, per URI, the node and its eligible versions, or `null` if the
caller can see none; a caller cannot distinguish a URI that does not exist
from one it may not see.

With `history: false`, each version carries `valid_from`/`valid_to` as
asserted, `asserted_at`, and `effective_from`/`effective_to` (each a string
or `null`) as in [06](06-query.md) §8. With `history: true`, versions follow
[06](06-query.md) §10: void versions with `void: true`, no
`effective_from`/`effective_to`, a per-version `effective` list, ordered by
`(valid_from, asserted_at, version_id)` with unknown `asserted_at` last.

```json
{"version_id": 220101, "variant": "en", "void": false,
 "valid_from": "2020-01-01", "valid_to": null, "asserted_at": "2019-12-01",
 "effective": [{"from": "2020-01-01", "to": "2024-01-01"}], "lifecycle": "verified"}
```

A lookup at the head (no `tx` and no `as_of_tx_time`) also returns, on each
version, `state_hash`: the hex SHA-256 of its current canonical state row,
the value `expect_state_hash` (§6.5) compares against.

### 5.3 Text and traverse
```json
{"as_of": "2024-03-01",
 "spans": [{"version_id": 220145, "byte_start": 0, "byte_len": 400}]}
```
```json
{"as_of": "2024-03-01", "node": "/us/ny/lab/s201", "direction": "in",
 "edge_kinds": ["interprets"], "limit": 100, "cursor": null}
```
Both honour the full read context. `traverse` returns entries in priority
order with the far node, the edge's state (including `valid_from`,
`valid_to`, `asserted_at` and `end_asserted_at`) and its evidence span.
Neither has an `omitted` block.

### 5.4 Replay
```json
{"request": { "…the original query request…" },
 "token": "…",
 "labels": ["public", "group:litigation"],
 "expect_result_sha256": "…"}
```
The replayed request is normalised before hashing (absent and `null`
`assertion_cutoff` match, [09](09-determinism.md) §3). Returns the
EvidencePack, plus `{"match": true|false}` when `expect_result_sha256` is
given. `normad` returns the EvidencePack flattened, with `explain` (from
`query`) or `match` (from `replay`) beside its members; neither is part of
the pack or of `result_sha256`. Fails with `replay_unavailable` when the commit can be served neither
exactly nor in reconstructed mode.

### 5.5 Scan
```json
{"as_of": "2024-03-01", "mode": "timeline",
 "window": {"from": "2020-01-01", "to": "2025-01-01"},
 "valid_from": {"gte": "2019-01-01"}, "include_superseded": false,
 "order": "valid_from_asc", "filter": {"kinds": ["statute_section"]},
 "page": {"limit": 100, "cursor": null}, "count": true,
 "text": {"max_bytes_per_row": 4096}, "budget": {"max_bytes": 4194304}}
```
Semantics are in [06](06-query.md) §10.1. The response carries `context`,
`request_sha256`, `replay`, `mode`, `order`, `rows` (each
`{node, version, text?}`), `total_count` (with `count: true`),
`next_cursor`, `budget` (`max_bytes`, `used_bytes`) and `result_sha256`.
A cursor from another scan, commit or label set fails with
`invalid_request`.

`target` (`versions`, the default, `edges` or `mentions`) lists edges or
mentions instead of versions, for example every `proposed` edge of a
review queue:
```json
{"target": "edges", "mode": "timeline", "lifecycle": ["proposed"],
 "filter": {"kinds": ["amends"]}, "page": {"limit": 100}, "count": true}
```
The response then also carries `target`, `rows` is empty, and the page is
in `edges` (each `{edge, src, dst}`) or `mentions` (each
`{mention, node}`). A version scan's request and response are unchanged:
`target`, `edges` and `mentions` are absent.

### 5.6 Changes
Returns change-log rows ([03](03-commits.md) §9) for commits after
`from_tx`, in order, with the next cursor. Rows for items the caller cannot
see are omitted unless the caller has `audit`.

## 6. Writing

### 6.1 Flow

1. `POST /batches` with `{"producer": "...", "producer_version": "...",
   "note": "..."}` returns `{"batch_id": "..."}`.
2. Upload records, one or more requests per table, as newline-delimited JSON
   (`application/x-ndjson`), an Arrow IPC stream
   (`application/vnd.apache.arrow.stream`) or Parquet
   (`application/vnd.apache.parquet`), with the field names below.
3. `POST /batches/{id}/commit` returns `202` with the batch status.
4. Poll `GET /batches/{id}` until `state` is `committed` or `rejected`.

`batch_id` is the idempotency key: committing a committed batch returns its
original result, also after a restart or on another committer
([07](07-maintenance.md) §10).

```json
{"batch_id": "01JEXAMPLEBATCH", "state": "committed", "tx": 43,
 "assigned": {"nodes": {"/us/ny/lab/s201": 8812},
              "versions": {"v1": 220145}, "edges": {"e1": 771200}},
 "triggered": 3, "error": null}
```

`state` is one of `open`, `queued`, `building`, `committing`, `committed`,
`rejected`. A rejected batch carries an error (§8) with every violation.

### 6.2 Input schema

Items in a batch refer to each other by batch-local `ref` strings and to
existing items by ID; nodes are always named by URI. A reference is
`{"ref": "v1"}` or `{"id": 220145}`.

| Table | Fields |
|---|---|
| `nodes` | `uri`, `kind`, `scope`, `attrs`, `aliases` |
| `versions` | `ref`, `node` (URI), `variant`, `title`, `text`, `attrs`, `evidence` (list of `{version, byte_start, byte_len}`), `source`, `void`, `state` |
| `passages` | `version` (reference), `seq`, `byte_start`, `byte_len`, `vectors` (`{space: vector}`, see below) |
| `vectors` | `version` (ID of an existing version), `seq`, `space`, `vector` (a vector, see below): a vector for an existing passage in a space where it has none (format 3) |
| `edges` | `ref`, `kind`, `src` (URI), `dst` (URI) or `dst_mention` (reference), `severity`, `evidence`, `target_span`, `attrs`, `source`, `state` |
| `mentions` | `ref`, `version` (reference), `byte_start`, `byte_len`, `surface`, `expected_kind`, `source`, `resolution` |
| `state_changes` | `target` (`{type, id}`), `set`, `expect_tx`, `correction` |
| `reviews` | `target` (`{type, id}` or `{type, ref}`), `verdict`, `tier`, `note` |
| `resolutions` | `mention` (ID), `node` (URI or `null`), `confidence`, `lifecycle` |
| `redirects` | `node` (URI), `to` (URI or `null`) |
| `erasures` | `target`, `reason`, `immediate` |

**Vectors.** In every JSON body or NDJSON row that carries passage
vectors (this table, `POST /mutate`, `POST /versions`, drafts,
`POST /sync` and `POST /sync/bulk`), a vector is either a JSON array of
numbers, each rounded to the nearest `f32`, or a string holding the
little-endian IEEE 754 `f32` values, 4 bytes each, in standard base64
(RFC 4648 §4, `+` and `/`; trailing `=` padding optional; no whitespace or
URL-safe alphabet). The string is about half the size of the array. Both
forms decode to the same `f32` values and are stored identically, so the
canonical bytes, state hashes and commit do not depend on the form. A
string that is not base64, does not decode to a whole number of `f32`
values or holds a NaN or infinity is `400 invalid_request`, as is an array
number outside the `f32` range; the dimension and cosine norm of a decoded
vector are checked by K10 as for an array.

`state` on a new version or edge:

```json
{"valid_from": "2019-01-01", "valid_to": null, "asserted_at": "2018-11-20",
 "lifecycle": "proposed", "tier": "machine", "flags": [],
 "acl": {"allow": ["public"], "deny": []}}
```

- `lifecycle` defaults to `proposed`. A writer without `review` may only
  create `proposed` items.
- `asserted_at` is the day the outside authority published, issued or filed
  the item, or `null` (default) when unknown. It is never derived from the
  commit date or `valid_from`. A pack may require it per kind
  ([05](05-domain-packs.md)), checked on new items and on state changes
  that modify it (K8). A pack's display label for the field (e.g.
  `published_at`) never appears in request or response keys.
- `end_asserted_at` (edges only): the day the edge's end became known, or
  `null` (default) when the end was part of the original assertion or the
  edge is open. It lets a historically ended edge be ingested in one batch
  (K14).
- `void` (versions, default `false`): records that the version key has no
  content over its valid interval (a repeal, annulment or suspension). A
  void version has empty `text`, no passages, vectors or `evidence`, is
  allowed only for kinds with `supersession = true` (K15), and is immutable.

`set` in a state change contains any of `valid_from`, `valid_to`,
`asserted_at`, `end_asserted_at` (edges only), `lifecycle`, `tier`, `acl`,
`flags_set`, `flags_clear`; unnamed fields keep their value. `expect_tx`, if
given, is the `tx` of the state row the client last saw; the change is
rejected with `conflict` if the item's state has changed since.

`correction` is an optional non-empty string, stored on the resulting
canonical state row and logged with `op = correct` ([03](03-commits.md) §9).
K13 requires it for every change to a time coordinate of an item whose
previous `asserted_at` is known:

```json
{"target": {"type": "version", "id": 220101},
 "set": {"valid_to": "2024-01-01"},
 "correction": "valid_to entered as 2024-10-01 by the extractor",
 "expect_tx": 41}
```

A node row for an existing URI MUST match the node's `kind` and `scope`; it
is then a no-op.

A `vectors` row adds a vector, for example of a new embedding model, to a
passage of a version committed earlier, without a new version or a new
review. The version must exist and be neither void, erased nor withdrawn,
the passage must exist, and the passage must have no vector in that space
yet: a second vector for one passage and space is rejected with
`invariant_violation` (K2), so an existing vector is never replaced. The
vectors of a version created in the same batch are given on its passages.

The committer records the authenticated principal that commits a batch as
`created_by` of every version, edge and mention it creates; the batch's
`producer` is free metadata ([05](05-domain-packs.md) §8).

### 6.3 Reviews

`POST /reviews` is a convenience for a `state` batch, committed
synchronously through the write-ahead log:

```json
{"reviews": [{"target": {"type": "version", "id": 220145},
              "verdict": "approve", "tier": "counsel", "note": "checked against gazette",
              "expect_tx": 41}],
 "apply": true, "idempotency_key": "review-220145-counsel"}
```

With `apply: true`, the committer also moves each version or edge to
`verified` at the reviewed tier when the pack's review rules are now
satisfied, and to `rejected` when the request rejects it and the rules are
not satisfied. The response says, per target, whether it was verified or
how many approvals are still required:

```json
{"tx": 44, "manifest_sha256": "…", "batch_id": "…", "review_ids": [9001],
 "targets": [{"target_type": "version", "target_id": 220145, "verified": true,
              "remaining_approvals": 0, "blocked_by_reject": false}],
 "triggered": 0, "idempotent_replay": false}
```

The request takes the idempotency key, `expected_head_tx` and limits of
§6.5, and per review `expect_tx` and `expect_state_hash`, checked
atomically with the commit (`409 conflict` when they no longer hold).
A request with a key, a precondition or a rejection to apply also returns
`state_hashes` (§6.5) and `rejected`, the targets now `rejected`.

### 6.4 Rollback, erase, pins

```json
{"batch_ids": ["01JEXAMPLEBATCH"], "purge": false, "reason": "extractor bug"}
```
```json
{"targets": [{"type": "version", "id": 220145}], "reason": "court order", "immediate": false}
```
```json
{"pin_id": "audit-2026-q4", "tx": 1021, "reason": "regulatory audit", "expires_at": null}
```

Erasure targets may be versions, edges, mentions, nodes (`node`, with W9
cascading to the node's versions) or a node's attributes (`node_attrs`).
`erase` is committed through the write-ahead log, takes the idempotency key
of §6.5 and answers `{tx, manifest_sha256, batch_id, idempotent_replay}`
plus, with `immediate: true` on a maintainer, the report of the erasure
pipeline, which flushes the erased WAL entries into segments before
compacting them away. `rollback` and `PUT /pack` flush the write-ahead log
first when it holds entries.

### 6.5 Interactive mutations

`POST /mutate` commits a small batch synchronously: it is staged, built and
committed as one write-ahead-log entry by the database's group committer,
which commits concurrent requests together, and the response carries the
committed `tx`. The body has the tables of §6.2 as arrays (`nodes`,
`versions`, `passages`, `vectors`, `edges`, `mentions`, `state_changes`,
`reviews`, `resolutions`, `redirects`, `erasures`) plus `producer`
(default: the principal), `producer_version`, `expected_head_tx` and
`idempotency_key` (`schemas/mutate-request.schema.json`). A version may
carry its passages inline, `{seq, byte_start, byte_len, vectors}`, each
defaulting to the whole text; a version without `ref` is referenced as
`$versions[i]`. Vectors take either form of §6.2; the base64 form halves
the bytes a vector costs against the body limit below.

```json
{"idempotency_key": "ed-7f3a",
 "versions": [{"ref": "v1", "node": "/us/ny/lab/s201", "text": "…",
               "source": {"producer": "editor", "method": "manual"},
               "state": {"valid_from": "2024-01-01", "lifecycle": "proposed", "tier": "machine"},
               "passages": [{"vectors": {"default": [0.6, 0.8]}},
                            {"seq": 1, "vectors": {"default": "mpkZP83MTD8="}}]}]}
```

The other endpoints are shorthands for one-row mutations:

- `POST /versions`: one version; `node` (a node row, created if absent)
  or `node_uri` (an existing node), plus the version fields. The response
  adds `version_id`.
- `PATCH /versions/{id}/state`, `PATCH /edges/{id}/state`:
  `{set, correction, state_note, expect_tx, expect_state_hash,
  expected_head_tx}`. A non-null `correction` makes the change a K13
  correction (`op = correct`).
- `POST /versions/{id}/retract`, `POST /edges/{id}/retract`: sets
  `lifecycle = retracted`. The optional `note` becomes the state row's
  `state_note` (`op = state`); a retraction is never a correction.

Every interactive write answers `200` with `x-normadb-tx`:

```json
{"tx": 45, "manifest_sha256": "…", "batch_id": "01J…", "kind": "batch",
 "idempotent_replay": false,
 "assigned": {"nodes": {}, "versions": {"v1": 220146}, "edges": {}, "mentions": {}},
 "state_hashes": {"versions": {"220146": "…"}, "edges": {}}, "triggered": 0}
```

`state_hashes` holds the new state hash of every version and edge whose
state the commit wrote.

**Optimistic concurrency.** `expected_head_tx` rejects the commit with
`409 conflict` unless the head is still at that `tx`; `expect_tx` (§6.2)
compares the item's state `tx`; `expect_state_hash` compares the item's
state hash (`state_hash` of a lookup, §5.2, or a previous `state_hashes`).
All are checked atomically with the commit.

**Idempotency.** The key is the `Idempotency-Key` header or the
`idempotency_key` member, 1 to 128 printable ASCII characters; when both
are given they must be equal (`400` otherwise). A canonical ULID key is used
as the `batch_id`; any other key is hashed with the principal into one, so
keys are scoped per principal. Repeating a committed key returns the
original commit with `idempotent_replay: true`. Without a key every request
commits anew.

A keyed commit records a request digest in its manifest (`summary.
request_digests`, [03](03-commits.md) §2): the SHA-256 of a domain tag, the
endpoint and the RFC 8785 (JCS) bytes of the normalized request, so
whitespace and member order do not change it. For `/mutate`, `/versions`,
state patches, retractions and draft submission the normalized request is
the staged batch, which names the principal (`created_by_principal`) and
the effective producer; reviews hash the batch metadata, the reviews and
`apply`; erase hashes its staged erasures. A request whose key names a
committed batch with another digest is answered `409 conflict` (rule
`idempotency_key`) and commits nothing, also when a ULID key is reused by
another principal. A batch committed without a recorded digest (before
the digest existed, or through `/batches`) replays without the check.
`expected_head_tx` and `expect_state_hash` are not part of the digest, so a
retry may re-read the head without losing its replay.

**Limits.** A body over 4 MiB, or more than 1,000 rows across all tables,
is rejected with `400 invalid_request` naming `/batches`, which has no such
limit. Creating items other than `proposed`, reviews and state changes to
`verified` or a tier need `review`; erasures need `erase`.

### 6.6 WIP drafts

A draft is an editor's unsaved work: a mutate request (§6.5) stored as a
mutable record `drafts/<draft_id>.json` outside the manifest log. Saving a
draft writes no manifest and no WAL entry and allocates no ID; drafts are
invisible to every read endpoint and never appear in the change log
(`schemas/draft.schema.json`). A preview does allocate IDs (below).

- `POST /drafts` `{draft_id?, acl?, payload}` creates a draft (`201`;
  `draft_id` defaults to a new ULID, `409` if it exists) and returns
  `{draft_id, draft_rev: 1, owner_principal, updated_at}`.
- `GET /drafts` lists the drafts the caller may see.
- `GET /drafts/{id}` returns the draft with its payload.
- `PUT /drafts/{id}` `{expect_rev, acl?, payload}` saves it when
  `expect_rev` is the current `draft_rev` (`409 conflict`, rule
  `expect_rev`, otherwise) and increments `draft_rev`.
- `DELETE /drafts/{id}` discards it.
- `POST /drafts/{id}/preview` `{query?}` builds the draft against the head
  without committing it. Without `query` it answers
  `{draft_id, draft_rev, valid, violations, triggered, base_tx, assigned}`;
  with one, the EvidencePack of that query with the draft as an overlay (§7).
  It reserves IDs for the draft's new items from the committer's pool
  ([03](03-commits.md) §6.1), writing a `reserve` commit when the pool runs
  short, so `assigned` holds real IDs. The preview commits no content; its
  IDs are lost, not reused, and `submit` reserves its own.
- `POST /drafts/{id}/submit` commits the payload as `POST /mutate` would
  (the idempotency key defaults to the draft's ID and revision), deletes the
  draft and answers the mutation result plus `draft_id` and
  `draft_deleted`.

A draft is visible to its owner, to `admin`, and to principals whose labels
satisfy its `acl` (default: owner only); to anyone else every draft
endpoint answers `404 not_found`, so a draft's existence never leaks.
Payloads obey the limits of §6.5 on every save.

### 6.7 Declarative scoped sync

A producer that mirrors an external source (a gazette feed, a formulary,
a document management system) sends the state it wants, not the changes
(decision D47). The server diffs the request against the head and commits
only what differs, through the same validation (K1–K15, pack invariants,
review rules) and triggers as any batch.

- `POST /sync` commits through the database's group committer, like
  `POST /mutate` (§6.5), and answers once the WAL entry is durable.
- `POST /sync/bulk` commits through the staged segment path, like a
  committed batch (§6.1), and answers once the commit is durable. It takes
  the same body and answers the same outcome.

Both plan the sync on the head and commit the plan pinned to that head;
the pin is checked atomically with the commit, as `expected_head_tx` in
§6.5. The `reserve` commit ([03](03-commits.md) §6.1) that `/sync/bulk`
may write to draw its own IDs moves the pin along with it. When another
commit lands between planning and committing, a sync with
`expected_head_tx` fails with `409 conflict` (rule `expected_head_tx`); one
without it is planned again on the new head, a bounded number of times,
and fails with that conflict once they are spent.

The body is `schemas/sync-request.schema.json`; unknown members are
rejected.

```json
{"mode": "scoped_reconcile",
 "scope_filter": {"uri_prefix": "/us/ny/lab/"},
 "missing_policy": {"action": "void", "valid_from": "2024-06-01", "asserted_at": "2024-06-01"},
 "update_strategy": "supersede",
 "items": [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny",
            "variant": "en", "text": "…",
            "source": {"uri": "https://example.org/s201", "producer": "feed"},
            "state": {"valid_from": "2024-01-01", "asserted_at": "2024-01-15", "tier": "machine"},
            "passages": [{"seq": 0, "byte_start": 0, "byte_len": 52}]}],
 "edges": []}
```

- `items`: a node and, when `state` is present, the version of key
  `(uri, variant)` (`source` is then required). `passages` are written with
  a new version. Spans may name an earlier item's version as
  `{"ref": "<uri>#<variant>"}`.
- `edges`: matched against active edges by `(kind, src_uri, dst_uri,
  sync_key)`; `sync_key` is stored as the `sync_key` attribute.
- `mode`: `upsert` (default) touches only what the request names;
  `scoped_reconcile` also applies `missing_policy` (`ignore`, `retract`,
  `void`, `close_valid_to`) to every active version and edge within
  `scope_filter` that the request leaves out. The scope needs a non-empty
  `uri_prefix` unless `allow_full_scan` is `true`.
- `match_by`: `text_and_attrs` (default), `text_sha256` or
  `source_sha256`.
- `update_strategy` for a changed item: `supersede` (default),
  `close_and_replace` or `retract_and_replace` (the last survives any
  number of same-day edits).
- `node_attrs_mismatch`: `error` (default, K3) or `ignore`.
- `dry_run`: plans, validates and runs triggers on a discarded tentative
  state; nothing is committed and violations are reported instead of
  failing.
- `expected_head_tx`, `producer`, `producer_version`, `correction`,
  `state_note` as in §6.5.

An unchanged item emits no row: an identical repeat commits nothing, keeps
the head `tx` and never grows a resolution set (K9).

Both endpoints answer `200` with `x-normadb-tx` and the outcome
(`$defs/sync_outcome`):

```json
{"tx": 52, "manifest_sha256": "…", "batch_id": "01J…", "dry_run": false,
 "idempotent_replay": false,
 "counts": {"nodes_added": 0, "versions_added": 4, "versions_superseded": 4,
            "versions_state_updated": 0, "versions_retracted": 0, "versions_voided": 1,
            "versions_unchanged": 95, "edges_added": 0, "edges_state_updated": 0,
            "edges_retracted": 0, "edges_closed": 0, "edges_unchanged": 0},
 "assigned": {"nodes": {}, "versions": {"/us/ny/lab/s201#en": 220147}, "edges": {}, "mentions": {}},
 "state_hashes": [{"target_type": "version", "target_id": 220147, "state_hash": "…"}],
 "triggered": 0, "violations": []}
```

`assigned` names versions `<uri>#<variant>` and edges
`<kind>|<src>|<dst>[|<sync_key>]`. When nothing differs, `tx` and
`manifest_sha256` are the head's and `batch_id` is `null`. A dry run has
`tx: null`, `dry_run: true` and the `violations` it found; `x-normadb-tx`
is then the last commit observed.

**Permissions.** Both need `write` on a `committer` process. An item or
edge whose wanted `lifecycle` is not `proposed` also needs `review`
(`403 forbidden` otherwise); the sync adds the caller's approval for new
and promoted `verified` items, so the pack's review rules apply as for any
batch (`422 review_required`, rule `K7`, when they ask for more).

**Idempotency.** The `Idempotency-Key` header and the `idempotency_key`
member follow §6.5 (both given must be equal, `400 invalid_request`
otherwise). A canonical ULID key is the `batch_id`; any other key is
hashed into one. Unlike §6.5 the hash does not include the principal, so a
key names one sync across callers. Repeating a committed key returns that
commit with `idempotent_replay: true` and empty `counts`. Both endpoints
record and check the request digest of §6.5 (endpoint `sync`, shared by
`/sync` and `/sync/bulk`): the request without `idempotency_key`,
`dry_run` and `expected_head_tx`, with `producer` set to the effective
producer. A replay with another body answers `409 conflict` (rule
`idempotency_key`). Callers that share a key therefore replay one sync
only when they send the same body and an explicit, equal `producer`; a
caller that leaves `producer` out writes as itself, and its digest differs
from another principal's.

**Limits.** `POST /sync` rejects a body over 4 MiB, or more than 1,000
`items` and `edges` together, with `400 invalid_request` naming
`POST /v1/db/{db}/sync/bulk`. The bulk endpoint is bounded only by the
server's `max_body_bytes`.

## 7. Overlays

`POST /batches/{id}/build` builds a batch without committing it, after
flushing the write-ahead log (§6.5) so the overlay applies to segments
only. A query may
then name it with `"overlay": "<batch_id>"`. Overlay responses carry
`context.overlay` and `replay.level = "overlay"`.

## 8. Errors

```json
{"error": {"code": "invariant_violation", "message": "…",
           "details": [{"rule": "K9", "target": {"type": "version", "ref": "v1"},
                        "message": "overlaps version 220101 on 2019-01-01..2020-06-30 with the same asserted_at 2018-12-15"}]}}
```

| Code | Status | Meaning |
|---|---|---|
| `invalid_request` | 400 | Malformed or unknown fields |
| `unauthenticated` | 401 | Missing or invalid token |
| `forbidden` | 403 | Permission or database not granted |
| `not_found` | 404 | Unknown database, batch or pin |
| `conflict` | 409 | Stale base, `expect_tx` or `expected_head_tx` mismatch, an idempotency key reused with another request (rule `idempotency_key`), rollback conflict |
| `invariant_violation` | 422 | A kernel or pack invariant failed |
| `review_required` | 422 | A lifecycle change lacks the required approvals |
| `pack_change_forbidden` | 422 | A pack change is in the forbidden class |
| `trigger_too_large` | 422 | A trigger would exceed `max_targets` |
| `replay_unavailable` | 410 | The commit can no longer be replayed |
| `reconstruction_limit` | 422 | A reconstructed read exceeded its bounds |
| `not_committer` | 421 | This process does not hold the committer role |
| `unavailable` | 503 | Object store or cache not ready, or the request timed out (§2.2) |
| `corrupt` | 500 | A file failed verification, or an internal error |

`details` lists every violation found, not only the first. Time-related
rules are reported as `invariant_violation` with the rule in
`details[].rule`:

| Rule | Rejected when |
|---|---|
| K8 | A pack requires `asserted_at` for the kind and a new item, or a state change that modifies `asserted_at`, leaves it `null` |
| K9 | Two members of one resolution set (versions of one version key that are `verified` and not withdrawn by a rollback, erased versions included) overlap in valid time and either has an unknown `asserted_at` or both have the same one; or a resolution set would exceed 4,096 members |
| K13 | `valid_from`, `valid_to`, `asserted_at` or `end_asserted_at` of an item whose previous `asserted_at` is known changes without a non-empty `correction`. Exception: an edge's open end (`valid_to = DAY_MAX`, `end_asserted_at = null`) may be closed once without a note when `end_asserted_at` is supplied in the same change and `valid_from` and `asserted_at` are unchanged. Not applied to rollbacks |
| K14 | `end_asserted_at` is set while `valid_to = DAY_MAX`, or is before a known `asserted_at` |
| K15 | A void version has text, passages, vectors or evidence, or its kind has `supersession = false` |

A pack version that changes `supersession` on any existing node kind is
rejected with `pack_change_forbidden` ([05](05-domain-packs.md) §11).

## 9. Python SDK

Package `normadb` (`sdk/python`): a typed client for every endpoint of §4
except `metrics`, plus helpers for bulk ingestion and direct reads of
canonical files.

```python
from normadb import Client

db = Client("https://normad.example.org", token=...).database("ny-law")
pack = db.query(text="termination without notice", vectors={"default": embed(q)},
                as_of="2024-03-01", assertion_cutoff=None,   # unbounded (default)
                filter={"scope": ["us/ny"]}, top_k=10, max_tokens=6000)
assert db.replay(pack.audit_record()).match   # request, token, result hash

with db.batch(producer="statute-extractor", producer_version="3.1") as b:
    b.nodes.add(uri="/us/ny/lab/s201", kind="statute_section", scope="us/ny")
    v = b.versions.add(node="/us/ny/lab/s201", variant="en", text=text,
                       valid_from="2019-01-01", asserted_at="2018-11-20")
    b.passages.add(version=v, seq=0, byte_start=0, byte_len=len(text.encode()),
                   vectors={"default": vec})
result = b.result                              # committed tx and assigned IDs

with db.pin(reason="monthly analytics") as snapshot:
    files = snapshot.canonical_files("versions")   # paths for DuckDB or Polars
```

- Bulk tables accept `pyarrow.Table` and are uploaded as Parquet.
- `mutate`, `create_version`, `sync`, `sync_bulk` and the draft calls send
  passage vectors in the base64 form of §6.2 (`encode_vector`); a vector
  given as a string is sent unchanged.
- The batch tables' `add` methods validate spans against in-batch text
  before upload.
- `snapshot.canonical_files(table)` lists a table's canonical files at the
  pinned commit, from its view (`GET /views/{tx}`).

## 10. TypeScript SDK

Package `@normadb/client` (`sdk/typescript`): a typed client for every
endpoint of §4 except `metrics`, sending batch records as NDJSON. It runs
in Node, edge runtimes and browsers, with no dependency beyond `fetch`.

```ts
import { NormaClient } from "@normadb/client";

const db = new NormaClient({ baseUrl, token }).database("ny-law");
const pack = await db.query({
  query: { text: "termination without notice", vectors: { default: vec } },
  as_of: "2024-03-01",
  retrieval: { top_k: 10 },
  budget: { max_tokens: 6000 },
});
```

64-bit IDs are exposed as `bigint`. Request and response types are written
by hand to match the JSON Schemas of §11. `mutate`, `createVersion`, `sync`,
`syncBulk`, `createDraft` and `saveDraft` send passage vectors in the
base64 form of §6.2 (`encodeVector`); a vector given as a string is sent
unchanged.

## 11. Versioning

- The URL prefix `/v1` changes only on a breaking change.
- Fields may be added to responses; clients MUST ignore unknown response
  fields.
- The JSON Schemas for requests, the EvidencePack, the manifest, errors,
  the batch input and the database lifecycle bodies
  (`schemas/database-admin.schema.json`) are published with each release
  and are part of the conformance suite.

## 12. Rust SDK

Crate `normadb-client` (`sdk/rust`): an async typed client (`reqwest`,
rustls) with native `u64` IDs. It covers every endpoint of §4, including
`metrics`, `mount` and `unmount`, and validates batches locally (UTF-8
spans, K13, K14, K15).
Passage vectors are sent in the base64 form of §6.2
(`encode_vector_base64`) and read back in either form.
`PatchField<T>` (`Unset` / `Null` / `Set`) distinguishes an omitted field
from an explicit `null`; `NormaClientError::is_retryable()` is true for 429,
503, timeouts and connection failures.

```rust
use normadb_client::*;

let db = NormaClient::builder(base_url).token(token).build()?.database("ny-law");
let q = QueryRequest::text("termination without notice")
    .as_of("2024-03-01")
    .assertion_cutoff(None::<&str>);            // unbounded (default)
let pack = db.query(&q).await?;
let replay = db.replay_audit(&db.audit_record(&pack, &q)).await?;
assert_eq!(replay.matches, Some(true));
```

`with_batch` opens a batch, runs an async closure that adds records,
commits on `Ok` and discards on `Err`.

All three SDKs share these rules: they never embed, chunk or rerank;
absent and `null` `assertion_cutoff` produce the same request; responses
ignore unknown fields (§11).
