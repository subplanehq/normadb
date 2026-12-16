# 02. Storage

## 1. Storage contract

| Tier | Contents | Format | Role |
|---|---|---|---|
| **Canonical** | Every table in §5 | An open columnar format; Parquet in v0.1 | Source of truth |
| **Sidecar** | Indexes in [04](04-indexes.md), state patches | The NormaDB sidecar container | Derived; rebuildable |

- Every fact is in a canonical file (G-OPEN). A sidecar holds nothing that
  cannot be recomputed.
- Every file is immutable once written. A change is a new file and a new
  manifest.
- Every file is named in a manifest with its size and SHA-256. A reader MUST
  verify the hash before trusting a file it has not verified before.

## 2. Object store requirements

A database lives under one prefix of an object store. The store MUST provide:

1. read-after-write consistency for a single object;
2. byte-range reads;
3. **create-if-absent** for a single object (an atomic "put only if no object
   has this key");
4. listing by prefix.

Amazon S3, Cloudflare R2, Google Cloud Storage, Azure Blob Storage, MinIO and
a local POSIX directory meet these requirements. Create-if-absent is:

- on a local directory, `link()` (or `open(O_CREAT|O_EXCL)`) after a full
  write to a temporary name; never `rename()`, which would replace an
  existing manifest and break fencing;
- on `s3://` and S3-compatible stores, a conditional `PUT` with
  `If-None-Match: *` (the `ETagMatch` conditional-put mode, which manifest
  fencing depends on).

A write is durable when it returns. On a local directory every write
stages the bytes under `<key>#<n>` (hidden from listings), `fsync`s the
staged file, publishes it (`link()` for create-if-absent, `rename()` for
the documented overwrites), and `fsync`s the parent directory; a directory
created on the way is made durable by `fsync`ing its parent. Segment and
WAL files may defer their directory `fsync`s to the next manifest or other
write, which MUST sync every deferred directory before it publishes, so a
manifest is never durable before the files it names, and a group commit
shares one directory sync per directory. A crash can leave staged
`<key>#<n>` files behind; they are never listed or read.

A backend that cannot create-if-absent fails with `unavailable`; it never
falls back to an unconditional write. Remote stores retry transient
failures (HTTP `5xx`, `429`, `408`, connection errors) with bounded
exponential backoff (default: at most 5 retries within 30 s, 100 ms
doubling to 5 s) before surfacing `unavailable`. A store failure is never
`corrupt`; corruption is declared only after verifying bytes read.

### 2.1 Multipart upload of segment files

Every immutable object is written with create-if-absent, with one exception:
a **segment file** (`segments/<segment_id>/canonical/<table>.parquet` or
`segments/<segment_id>/index/e<layout_epoch>/<name>.nrmx`) larger than the
multipart threshold (default 64 MiB) MAY be written by an **unconditional**
multipart upload, because public multipart completion on S3-compatible
stores overwrites. This is safe only because `<segment_id>` is freshly
reserved from the committer, so no other writer targets the key; a retried
build writes identical bytes. The writer MUST:

1. check the expected size and SHA-256 of the bytes before uploading
   (admission); a mismatch is `corrupt` and nothing is written;
2. `HEAD` the key first; an existing object is left untouched and treated
   as already written (identical bytes are idempotent, different bytes are
   `conflict`);
3. upload parts (default 8 MiB each, raised so a file needs at most 10,000
   parts) and complete the upload;
4. check the stored size; a mismatch is `corrupt`;
5. abort the upload when any part, the completion or a check fails, before
   reporting the error.

On stores with a multipart API that can be listed by NormaDB (S3 and
S3-compatible stores, memory), each upload is journaled as
`multipart/<sha256(path NUL upload_id)>.json`
(`{"format": 1, "path": "<segment file>", "upload_id": "<id>"}`) between
creation and completion or abort. Garbage collection aborts journaled
uploads older than `grace_secs` ([07](07-maintenance.md) §4.2). A crash
between creating an upload and writing its record leaves an unjournaled
upload; a bucket lifecycle rule that aborts incomplete multipart uploads
after a few days is RECOMMENDED as a backstop. A local directory writes
a large segment file like any other immutable file (staged, synced, then
`link()`ed), so it needs no journal.

Manifests, the database marker, packs, pins, GC plans, change logs, views,
patches and staged files are never written by multipart upload: they stay
strictly create-if-absent (or, for `_head.json`, `_batches.json` and
leases, the documented overwrites).

## 3. Layout

```
<root>/
  _normadb.json                         database marker
  _head.json                            hint to the latest manifest (not authoritative)
  _batches.json                         legacy batch_id index checkpoint (read on upgrade, 03 §7.2)
  _batches/<shard>.json                 sharded batch_id index checkpoint; root _batches/_index.json
  _deleting.json                        tombstone written before a database is deleted
  manifests/<tx>.json                   one per commit; <tx> is 20 decimal digits
  packs/<pack_hash>.toml                every Domain Pack version ever active
  segments/<segment_id>/
    canonical/<table>.parquet           canonical tables for this segment
    index/e<layout_epoch>/<name>.nrmx   sidecars built over this segment
  patches/<segment_id>/<tx>.nrmx        state patch for a segment as of a commit
  wal/<wal_id>.parquet                  write-ahead log entry: one unified canonical table (§5.18)
  wal/<wal_id>.patch.nrmx               optional delta patch of a write-ahead log entry
  drafts/<draft_id>.json                mutable drafts (ETag-guarded overwrite; collected after draft_ttl_secs)
  changes/<tx>.parquet                  change log for a commit
  views/<tx>.json                       read-only file list for external engines
  staging/<batch_id>/...                batches not yet committed
  leases/<reader_id>.json               reader leases
  pins/<pin_id>.json                    pins
  gc/<tx>.json                          garbage-collection plans
  multipart/<upload_hash>.json          in-flight multipart segment uploads (§2.1)
```

- `<segment_id>` and `<wal_id>` are 16 lowercase hex digits of a
  committer-allocated `u64` from one shared ID space; `<pack_hash>` is 64
  lowercase hex digits.
- `wal/` files are written strictly with create-if-absent and never
  overwritten; `drafts/` records are replaced by conditional overwrite.
- `_normadb.json` is `{"format": 1, "db_id": "<uuid>", "created_at": <µs>}`.
  It is written once at creation with create-if-absent.

Only `manifests/` is authoritative. A file that no retained manifest names
is garbage ([07](07-maintenance.md) §4).

## 4. Segments

A segment is an immutable directory written by one build: the canonical
tables for a set of rows and the sidecars over exactly those rows. A
**delta segment** is produced by a commit that adds or changes records; a
**base segment** by compaction of one or more segments. It holds, for the
rows it introduces:

- content rows: nodes, versions, text blocks, passages, vectors, edges,
  mentions; from format 3 also vectors for passages of older segments
  (§5.8);
- state rows, for its own content and for items whose content lives in
  older segments;
- reviews, ACL sets and erasure records written by its commit.

### 4.1 Row order

Row order is fixed so that two builders given the same input produce the
same segment.

| Table | Sort key |
|---|---|
| `nodes` | `node_id` |
| `versions` | `(valid_from at build time, node_id, version_id)` |
| `text_blocks` | `(VersionOrd, block_no)` |
| `passages` | `(VersionOrd, seq)` |
| `vectors.<space>` | Same order as `passages`, restricted to passages that have a vector; then vectors for passages of older segments, by `(version_id, seq)` |
| `edges` | `edge_id` |
| `mentions` | `mention_id` |
| state tables | `(id, tx)` |
| `reviews` | `review_id` |
| `acl_sets` | `acl_set_id` |

Sorting versions by `valid_from` makes "started on or before a date" an
ordinal prefix ([04](04-indexes.md) §4). Passages of one version are
contiguous, so a set of versions maps to passage ranges.

`VersionOrd` is the row position in `versions`; `PassageOrd` in `passages`;
`BlockOrd` in `text_blocks`. `EdgeOrd` is the rank, by `edge_id`, of an edge
among the edges the segment indexes ([04](04-indexes.md) §6).

### 4.2 Segment metadata

The manifest records per segment its ID, level, `tx` range, row counts,
ID ranges, zone map, top-level scopes and every file with size and hash
([03](03-commits.md) §2).

Sidecars live under `index/e<layout_epoch>/`. A pack change that rebuilds
sidecars for a new layout epoch writes them beside the old ones and the
manifest switches to them ([05](05-domain-packs.md) §11).

## 5. Canonical tables

Arrow schemas; field names, types and order are normative. `span` is `struct<version_id: uint64, byte_start: uint32, byte_len: uint32>`.
`source` is the struct in [01](01-data-model.md) §10. Strings are UTF-8.
Timestamps are `timestamp[us, UTC]`. `Day` is `date32`, with `DAY_MIN` and
`DAY_MAX` stored as the minimum and maximum `int32`. A nullable `date32`
column holds an optional `Day`; null means unknown or absent.

### 5.1 `nodes`
```
node_id      uint32   not null
uri          string   not null
kind         string   not null   (dictionary-encoded)
scope        string   not null   (dictionary-encoded)
attrs        map<string, string>
created_tx   uint64   not null
```

### 5.2 `uri_aliases`
```
uri          string   not null
node_id      uint32   not null
created_tx   uint64   not null
```

### 5.3 `node_state`
```
node_id      uint32   not null
tx           uint64   not null
redirect_to  uint32   nullable
batch_id     string   not null
```

### 5.4 `versions`
```
version_id   uint64   not null
node_id      uint32   not null
variant      string   not null   (dictionary-encoded)
title        string   nullable
text_len     uint32   not null   bytes
text_sha256  fixed_size_binary[32] not null
attrs        map<string, string>
evidence     list<span>
source       source   not null
void         bool     not null
created_tx   uint64   not null
created_by   string   nullable   committing principal (schema "3")
```
`created_by` is the authenticated principal that committed the version,
recorded by the committer; `null` in files of schema `"1"` and `"2"`. The
text is in `text_blocks`. A void version has `text_len = 0`, the SHA-256
of the empty string, an empty `evidence` list and no blocks, passages or
vectors.

### 5.5 `text_blocks`
```
version_id   uint64   not null
block_no     uint32   not null   0-based
byte_offset  uint32   not null   offset of this block in the version's text
text         string   not null
```
A version's text is the concatenation of its blocks in `block_no` order. A
block is at most 65,536 bytes and ends on a character boundary; every block
but the last holds as many whole characters as fit. Empty text has no
blocks.

### 5.6 `version_state`
```
version_id   uint64   not null
tx           uint64   not null
valid_from   date32   not null
valid_to     date32   not null
asserted_at  date32   nullable   null = unknown
lifecycle    uint8    not null
tier         string   not null   (dictionary-encoded)
flags        uint32   not null
acl_set_id   uint32   not null
correction   string   nullable   correction note ([01](01-data-model.md) §5.9)
batch_id     string   not null
state_note   string   nullable   free-text note on the state change (schema "2")
```

### 5.7 `passages`
```
version_id   uint64   not null
seq          uint32   not null
byte_start   uint32   not null
byte_len     uint32   not null
```

### 5.8 `vectors.<space>`
One table per vector space declared by the pack.
```
version_id   uint64   not null
seq          uint32   not null
vector       fixed_size_list<float32>[dim] not null
```
From schema `"3"` a segment MAY hold vectors for passages of versions it
does not hold: vectors added to existing passages in a space where they had
none ([01](01-data-model.md) §6.2). Such a vector is canonical from its
commit on; it is indexed by the vector sidecar of the segment that holds
its passage once a compaction merges the two segments or moves the vector
into that segment, which the compaction policy schedules for every such
vector (rehome, [07](07-maintenance.md) §2.4; [04](04-indexes.md) §8). The manifest records the range of their version
IDs in `ids.added_vectors` ([03](03-commits.md) §2). Across a database a
passage has at most one vector per space.

### 5.9 `edges`
```
edge_id      uint64   not null
kind         string   not null   (dictionary-encoded)
src_node     uint32   not null
dst_node     uint32   nullable
dst_mention  uint64   nullable
severity     uint8    not null
evidence     span     nullable
target_span  span     nullable
attrs        map<string, string>
source       source   not null
created_tx   uint64   not null
created_by   string   nullable   committing principal (schema "3")
```

### 5.10 `edge_state`
```
edge_id          uint64   not null
tx               uint64   not null
valid_from       date32   not null
valid_to         date32   not null
asserted_at      date32   nullable   null = unknown
end_asserted_at  date32   nullable   null = none ([01](01-data-model.md) §5.8)
lifecycle        uint8    not null
tier             string   not null   (dictionary-encoded)
flags            uint32   not null
acl_set_id       uint32   not null
correction       string   nullable
batch_id         string   not null
state_note       string   nullable   (schema "2")
```

### 5.11 `mentions`
```
mention_id     uint64 not null
span           span   not null
surface        string not null
expected_kind  string nullable
source         source not null
created_tx     uint64 not null
created_by     string nullable   committing principal (schema "3")
```

### 5.12 `mention_state`
```
mention_id   uint64   not null
tx           uint64   not null
node_id      uint32   nullable
lifecycle    uint8    not null
confidence   uint16   not null
batch_id     string   not null
```

### 5.13 `reviews`
```
review_id        uint64 not null
target_type      string not null
target_id        uint64 not null
principal        string not null
principal_class  string not null
verdict          string not null
tier             string nullable
note             string nullable
tx               uint64 not null
```

### 5.14 `acl_sets`
```
acl_set_id   uint32        not null
allow        list<string>  not null   sorted, distinct
deny         list<string>  not null   sorted, distinct
created_tx   uint64        not null
```

### 5.15 `erasures`
```
target_type  string   not null   version | edge | mention | node | node_attrs
target_id    uint64   not null
tx           uint64   not null
reason       string   not null
principal    string   not null
```

### 5.16 `withdrawals`
```
batch_id     string   not null
tx           uint64   not null
principal    string   not null
reason       string   not null
purge        bool     not null
```
See [03](03-commits.md) §10.

`node` and `node_attrs` appear only in files of schema `"2"`. A reader MUST
refuse an `erasures` file holding a target type its schema version does
not define, and any schema version it does not know: silently skipping
such rows would keep serving erased content.

### 5.17 Table presence

A segment has a file for a table only if it has rows for it; an absent file
is an empty table.

### 5.18 `wal` (write-ahead log entries)

`wal/<wal_id>.parquet` holds every row one commit adds, across all the
tables above, in one frozen schema (`normadb.table = "wal"`,
`normadb.schema_version = "3"`; `"2"` is still read):

```
wal_seq       uint32   not null   0..N, the row's position in the file
tx            uint64   not null   the committing tx, the same on every row
batch_id      string   not null   state rows and withdrawals; "" otherwise
record_type   string   not null   (dictionary-encoded) the table of the row
entity_id     uint64   not null   the row's primary permanent ID (0 for a withdrawal)
payload_jcs   string   not null   the row's other fields as RFC 8785 JSON
text          string   nullable   text_blocks.text (text block rows only)
vector_space  string   nullable   vector rows only
vector        list<float32> nullable   vector rows only
```

Rows appear in canonical table order (§4.1). Every payload holds every field
of its row (`null` for an absent optional value), and the decoder rejects
unknown or missing members and any payload that is not the exact canonical
encoding of its row. Erasure payloads follow the `erasures` v2 target
types. Version, edge and mention payloads carry `created_by` in schema `"3"`
files and have no such member in schema `"2"` files.

### 5.19 Schema versions

Files are written with `normadb.schema_version = "3"`. Schema `"2"` adds
the trailing `state_note` column to `version_state` and `edge_state`, the
`node` and `node_attrs` erasure targets, and the `wal` table. Schema `"3"`
adds the trailing `created_by` column to `versions`, `edges` and
`mentions`, and allows vectors for passages of older segments (§5.8). A
reader accepts `"1"` (read without `state_note` and `created_by`), `"2"`
(read without `created_by`) and `"3"`, checks that each file's columns
match its declared version exactly, and refuses any other version, so a
reader of format 2 refuses format 3 files instead of misreading them.

## 6. Reading the current state externally (informative)

The current state of every version, in DuckDB, over the files listed in
`views/<tx>.json`:

```sql
SELECT v.*, s.valid_from, s.valid_to, s.asserted_at, s.lifecycle, s.tier
FROM read_parquet([...versions files...]) v
JOIN (
  SELECT * FROM read_parquet([...version_state files...])
  QUALIFY row_number() OVER (PARTITION BY version_id ORDER BY tx DESC) = 1
) s USING (version_id)
WHERE v.version_id NOT IN (
  SELECT target_id FROM read_parquet([...erasures files...])
  WHERE target_type = 'version');
```

State as of an earlier commit adds `WHERE tx <= :T` inside the subquery.
This query returns state rows; deciding which versions are effective under
supersession ([01](01-data-model.md) §5.6) is left to the external engine.

## 7. Canonical format interface

NormaDB uses canonical files only through this interface; any format that
implements it can be registered as a backend. A backend MUST:

1. write a sequence of Arrow record batches with the schemas of §5 to one
   immutable file, preserving row order;
2. read any subset of columns for any set of row positions without reading
   the whole file ("take");
3. scan with column projection and, for the columns marked in §7.1,
   min/max pruning;
4. expose the row count without reading data pages;
5. work over byte-range reads;
6. be readable by at least one general-purpose engine without NormaDB.

The manifest records each canonical file's `format`; v0.1 defines only
`parquet`. A database MAY mix formats. Sidecars are computed from the
logical rows this interface returns; canonical file bytes never influence a
sidecar.

### 7.1 Columns requiring statistics

`node_id`, `version_id`, `edge_id`, `mention_id`, `tx`, `valid_from`,
`valid_to`, `asserted_at`, `created_tx`.

## 8. Parquet profile (`format: "parquet"`)

| Property | Requirement |
|---|---|
| Parquet format version | 2.6 or later; data page V2 |
| Row group size | At most 1,048,576 rows and at most 256 MiB uncompressed |
| Compression | Zstandard, level 3, for all columns except `vector` |
| `vector` column | Uncompressed, `PLAIN` encoding |
| Data page size | 64 KiB target for `text`; 1 MiB target otherwise |
| Page index | Column index and offset index written for every column |
| Statistics | Min and max for the columns in §7.1 |
| Dictionary encoding | Enabled for columns marked "dictionary-encoded" |
| Arrow schema | Embedded in file metadata (`ARROW:schema`) |
| Key-value metadata | `normadb.table`, `normadb.schema_version` (`3`; `1` and `2` still read, §5.19), `normadb.segment_id`, `normadb.db_id` |
| Bloom filters | None |

Parquet bytes need not be reproducible; logical rows must be.

**Point reads.** To fetch a span, a reader maps the version to its
`BlockOrd` range with the rows sidecar ([04](04-indexes.md) §3), selects the
row group and data page through the offset index, and issues one ranged read
per page. With 64 KiB blocks and pages, an excerpt costs one or two reads of
at most about 64 KiB each.

## 9. Views for external engines

On every commit the committer writes `views/<tx>.json`:

```json
{
  "db_id": "…",
  "tx": 42,
  "manifest_sha256": "…",
  "tables": {
    "versions": [
      {"path": "segments/00000000000000a1/canonical/versions.parquet",
       "format": "parquet", "rows": 120000}
    ],
    "version_state": [ … ]
  }
}
```

A view lists every canonical file live at that commit, per table, and
(format 2, omitted when empty) under `"wal"` the write-ahead log entries of
the manifest. It is derived from the manifest and carries no authority. External readers that
scan for longer than the grace window MUST take a pin
([07](07-maintenance.md) §3). Catalog projections (e.g. Iceberg metadata)
are not part of v0.1.

## 10. Sizing (informative)

For the design envelope with 1024-dimension vectors and an average passage
of 1 KiB of text:

| Data | Approximate size |
|---|---|
| Text, 300 M passages, compressed | 100 GiB |
| Canonical vectors, `float32` | 1.2 TiB |
| Quantized vector codes | 300 GiB |
| Edges, canonical | 40 GiB |
| Graph sidecars, both directions | 64 GiB |
| Postings | 60 GiB |
| Bitmaps, temporal and row sidecars | under 5 GiB |

Canonical vectors dominate; they are read only for rebuilds and training and
stay on cold storage.
