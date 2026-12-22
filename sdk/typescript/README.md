# @normadb/client

Typed client for the NormaDB `/v1` HTTP API: query, lookup, text, traverse,
scan, changes, replay, interactive writes, NDJSON batches, drafts, sync,
reviews, pins and admin endpoints.

Server compatibility: this SDK supports `normad` servers of its own NormaDB
release and later; older servers are not supported, since their responses
lack fields the SDK requires (such as `created_tx` on traverse entries).

- **No runtime dependencies.** It uses only `fetch`, `Headers`,
  `AbortController`, `URL`, `TextEncoder` and `crypto.randomUUID`, so it runs
  on Node 20+, Bun, Deno, Workers and browsers.
- **64-bit values are `bigint`.** `Tx`, `VersionId`, `EdgeId`, `MentionId`,
  `ReviewId`, timestamps and i64 scores are parsed straight from JSON text
  and sent back as bare JSON integers.
- **One mental model across SDKs.** The Python and Rust SDKs share the
  snake_case names: a `Database` holds the flat core verbs plus the `drafts`
  and `admin` namespaces, and `db.at(...)` returns a read-only `ReadView`.

```ts
import { NormaClient, ChangeSet, chunk_paragraphs } from "@normadb/client";

const db = new NormaClient({ base_url: "http://127.0.0.1:8080", token }).database("ny-law");

const cs = new ChangeSet({ producer: "statute-extractor", producer_version: "2.0" });
cs.node("/us/ny/lab/s201", { kind: "statute_section", scope: "us/ny" });
const v = cs.version("/us/ny/lab/s201", {
  variant: "en",
  text,
  valid_from: "2019-01-01",
  asserted_at: "2018-11-20",
  tier: "machine",
  source: "https://gazette.example/201",
  passages: chunk_paragraphs(text, { embed: embed_fn }),
});

const out = await db.mutate(cs);
const v1 = out.version(v);                 // { id, state_hash }

const snap = db.at({ tx: out.tx, as_of: "2024-03-01", assertion_cutoff: "2024-05-01", min_tier: "reviewed" });
const pack = await snap.query("termination without notice", {
  vector: qvec,
  scope: "us/ny",
  top_k: 10,
  max_tokens: 6000,
});

const item = await snap.get("/us/ny/lab/s201");           // the item, or null
const raw = await snap.with_raw_response.get("/us/ny/lab/s201");
for await (const edge of snap.scan({ target: "edges", lifecycle: ["proposed"] })) {
  console.log(edge.edge_id, edge.kind);
}

const { match } = await db.replay(pack.audit_record());
```

## Reads and views

`db.at(options)` is pure: it makes no request and returns a `ReadView`
with the read context merged in. It accepts `tx`, `as_of`,
`assertion_cutoff`, `as_of_tx_time`, `min_tier`, `lifecycle`, `labels` and
`overlay`. Views chain. A key left out, or set to `UNSET`, keeps the parent
view's value. `null` clears it, which widens the read (for example, an
unbounded `assertion_cutoff`).

```ts
import { UNSET } from "@normadb/client";

const bounded = db.at({ as_of: "2024-05-01", assertion_cutoff: "2024-05-01" });
bounded.at({ assertion_cutoff: UNSET });   // same cutoff
bounded.at({ assertion_cutoff: null });    // unbounded again
const snap = await db.snapshot();          // one GET /head; every read pinned to that tx
db.with_overlay(batch_id);                 // reads see a built, uncommitted batch
```

A `ReadView` has no write or admin members. Only `Database` has them.

- `query(text, options)` or `query(options)` resolves to an `EvidencePack`.
  Common knobs are flat (`vector`, `vectors`, `lang`, `scope`, `top_k`,
  `max_tokens`). The full request (`filter`, `retrieval`, `closure`,
  `budget`, `projections`, `explain`) can also be passed. Per-call read
  params override the view.
- `get(uri)` resolves to one item or `null`. `lookup(uris)` always resolves
  to the full lookup result. Pass `{ history: true }` to get
  `LookupHistoryVersion`s, which `is_history_version()` tells apart.
  Versions carry their full text only with `{ include_text: true }` (off by
  default in every SDK).
- `text(version_id, { byte_start, byte_len })` and
  `traverse(uri, { direction, kinds, limit, cursor, budget })` each fetch one
  page; a traverse's `budget.max_bytes` counts whole entries, attrs
  included, as edge scans do, and a page it cuts short carries a cursor.
- `scan(...)` and `changes({ from_tx })` return lazy `Pager`s. Iterate them
  with `for await`, or call `collect_all()`; they follow the cursors.
  `changes` stops at the view's `tx` when the view is pinned.
- `replay(pack.audit_record())` resolves to `{ pack, match }`.
- `query`, `get`, `lookup` and `scan` take opt-in version projections:
  `include_attrs`, `include_facets`, `include_reviews`, `include_created_by`,
  `include_created_tx` (the commit that created the version, a `bigint`),
  `include_committed_at` (that commit's time in microseconds, a `bigint`,
  also set on each review) and `include_batch_id` (the creating batch).
  `include_attrs` also takes a list of up to 100 keys to return only those
  attributes; a query counts the JCS bytes of returned `attrs` toward
  `budget.max_bytes`. Edge scans and `traverse` take the same flags except
  `include_facets`; edge scan rows always carry `attrs` (narrowed by a key list) and `created_tx`,
  and mention scans take no projection. `changes({ include_created_by: true
  })` names who wrote each change where the log records it.
- Edge scans filter by `filter: { src_uri, dst_uri }`, by lists
  `filter: { src_uris, dst_uris }` of up to 100 URIs each (any URI of a list
  matches) or by URI prefixes `filter: { src_uri_prefix, dst_uri_prefix }`
  (every node a URI or alias of which starts with it); one form per end,
  source and destination filters intersect.
- Traverse entries always carry the edge's `created_tx`;
  `include_attrs` (`true` or a list of keys) and `include_source: true` add
  its `attrs` and `source`.

### Evidence packs

`EvidencePack` mirrors the wire pack field for field, and adds:

- `audit_record()` takes no arguments. The pack remembers its request and
  pins `tx` and `as_of` to the resolved values.
- `format_context()` returns a deterministic, plain-text rendering for an
  LLM prompt: the ranked items, the attached closure entries `[A1]`, …, and
  an `OMITTED:` block when something was left out.
- `has_warnings`, `has_omissions`, `needs_verification` and
  `contains(uri, version_id?)` are pure helpers.
- `explain` is the per-stage report when the query set `explain: true`, and
  `null` otherwise. It is outside `result_sha256`.

## Time axes

Every read takes an optional `assertion_cutoff` (`YYYY-MM-DD`). Absent and
`null` both mean unbounded and hash to the same `request_sha256`. The value
used is echoed as `context.assertion_cutoff`. A bounded cutoff sees only
rows asserted on or before it, supersession included. It leaves out undated
rows and counts them in `pack.omitted.undated_versions`.

```ts
const asKnown = await db.at({ as_of: "2024-05-01", assertion_cutoff: "2024-05-01" }).query("notice of termination");
asKnown.items[0]?.version.effective_to;

const item = await db.get(uri, { history: true, assertion_cutoff: "2025-01-01" });
for (const v of item?.versions ?? []) console.log(v.version_id, v.void, v.asserted_at, v.effective);
```

## Writing

`ChangeSet` is a pure builder with no I/O. It feeds `db.mutate`,
`db.drafts.create`/`update` and `batch.add_changeset`. Versions, edges and
mentions get batch-local refs, either the `ref` you pass or a generated
`~v1`, `~e1`, `~m1`; the `~` prefix is reserved for generated refs. Sources
given as a bare URI are attributed to the change set's producer.

Validation runs locally before anything is sent. The checks cover UTF-8
spans (in bounds, on character boundaries; K4), non-empty correction notes
(K13), edge end bounds (K14) and void versions (K15). Failures throw a
`NormaError` with `status: null`, `code` `invalid_request` or
`invariant_violation`, the `rule`, and the `param` path (such as
`versions[0].passages[1]`).

```ts
const cs = new ChangeSet({ producer: "statute-extractor" });
const amended = cs.version(uri, { text, source, tier: "machine", valid_from: "2024-01-01", asserted_at: "2024-12-01" });
const repeal = cs.void_version(other, { source, tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15" });
cs.edge("invalidates", src, uri, { source, tier: "machine", evidence: { version: amended, ...utf8_span(text, 0, 12) },
  valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" });
cs.mention(amended, { byte_start: 0, byte_len: 4, surface: "§201", source });
cs.add("state_changes", { target: { type: "version", id: vid }, set: { valid_to: "2024-01-01" }, correction: "mistyped" });
```

`chunk_paragraphs(text, { embed })` splits on blank lines, trims each
paragraph, and returns exact UTF-8 `byte_start`/`byte_len` spans.
`chunk_text(text, max_bytes)` cuts on character boundaries. An async
`embed` makes either function return a Promise.

### Interactive writes

```ts
const out = await db.mutate(cs);
const { id, state_hash } = out.version(v);
await db.update_version_state(id, { valid_to: "2030-01-01", expect_state_hash: state_hash });
await db.update_version_state(id, { asserted_at: null, valid_to: UNSET, correction: "unknown publication day" });
await db.retract_version(id, { note: "repealed" });
await db.withdraw_version(proposed_id, { note: "superseded draft" });
await db.review({ type: "version", id }, { verdict: "approve", apply: true });
await db.erase({ type: "version", id }, { reason: "gdpr request" });
```

In `update_*_state`, a field left out or set to `UNSET` keeps its value, and
`null` is sent and clears it. Other writes are `update_edge_state`,
`retract_edge`, `withdraw_edge`, `resolve_mention` and `redirect_node`.

A `proposed` item cannot be retracted. `withdraw_version` / `withdraw_edge`
set it `rejected`: on an item you created that is a withdrawal, needing only
`write` and recording no review. On another principal's item the same call
is a rejection: it needs `review` (else `forbidden` with rule
`reject_needs_review`) and records a `reject` review. A reviewer can also
reject with `review(target, { verdict: "reject", apply: true })`.
`retract_version` / `retract_edge` follow the same rule for a `verified`
item: its creator retracts it with `write` and no review; anyone else needs
`review` and records a `reject` review.

### Batches

```ts
const batch = await db.batch({ producer: "statute-extractor", producer_version: "3.1" });
batch.add_changeset(cs);           // validated against the change sets added before
const status = await batch.commit({ poll_interval_ms: 200, wait_timeout_ms: 600_000 });
status.assigned?.versions[v.ref];  // bigint
```

`add_changeset` buffers rows. Inline version passages go to the `passages`
table. `flush()` uploads NDJSON per table, split at `max_upload_bytes`; a
failed upload keeps its unsent rows. `commit()` and `build()` poll until the
batch settles. A rejected batch throws `NormaBatchRejectedError`, carrying
every violation in `details` and the final status in `batch`. A commit that
failed for a reason that is not the batch's own throws a `NormaError` with its
`code` (`unavailable`, `not_committer`) and keeps the uploaded rows: call
`commit()` again, which never writes them twice, or `discard()`. Until then no
row can be added.
`db.batch({ batch_id })` resumes a batch, and `{ import: true }` opens an
import batch.

### Drafts, sync and databases

```ts
const draft = await db.drafts.create(cs);
await db.drafts.update(draft.draft_id, cs2, { expect_rev: 1 });
if ((await db.drafts.preview(draft.draft_id)).valid) await db.drafts.submit(draft.draft_id);

await db.sync(items, { mode: "upsert" });                 // { bulk: true } for the bulk endpoint

const client = new NormaClient({ base_url, token });
await client.create_database({ name: "ny-law", pack_toml, start_committer: true });
for await (const d of client.list_databases({ prefix: "ny" })) console.log(d.name);
await client.unmount_database("ny-law");
await client.mount_database("ny-law", { storage: "file:///srv/normadb/ny-law" });
```

`db.admin` provides `info`, `compact`, `verify`, `rollback`, `settings`,
`update_settings`, `update_pack`, `manifest`, `view`, `pins` and
`delete_pin`.

Passage vectors in `mutate`, `sync` and drafts are sent as base64 of
little-endian `f32`. Pass arrays, `Float32Array`s or an already encoded
string; `encode_vector` and `decode_vector` convert. Batch uploads send
plain arrays.

## Retries and idempotency

Each client retries up to `max_retries` times (default 2). The delay is
exponential with full jitter (0.5 s doubling, capped at 8 s), or the
server's `Retry-After` in seconds (capped at 30 s).

- A 503 is retried only when it carries `Retry-After`, the server's sign
  that it clears with time (write-ahead-log backpressure, a committer
  starting); a 503 without it (no commit yet, no query role, a stale lease)
  fails at once, as do the 500 and 501 of a server defect or an unsupported
  store.
  `err.retry_after` holds the header's seconds (capped at 30), or `null`.
- Safe requests retry on transport errors, timeouts, 429, 502, such a 503
  and 504. Safe requests are GETs, read POSTs, and any request carrying an
  `Idempotency-Key`.
- Other writes retry only when the server refused before doing any work:
  429, or such a 503 with rule `wal_backpressure`.
- 500, other 4xx and the health probes (`health`, `ready`) never retry.
- `mutate`, `sync`, `drafts.submit`, `resolve_mention` and `redirect_node`
  send a random UUID `Idempotency-Key` when you pass none, and reuse it
  across retries, so a retry never commits twice. Pass `idempotency_key`
  (1 to 128 printable ASCII characters, not starting or ending with a
  space) to replay an earlier commit across
  processes.
- `idempotency_batch_id(principal, key)` and `sync_batch_id(key)` return the
  `batch_id` the server commits a keyed write or sync under, so
  `include_batch_id` or `changes()` can find what a key wrote.

## Errors

Every failure is a `NormaError` with these fields:

- `status`: the HTTP status, or `null` for a local or transport error.
- `code`, plus `rule`, `param` and `hint` when the server sends them.
- `message`: the server's text, verbatim.
- `details`: every violation.
- `request_id` and `tx`.

Subclasses are `NormaTimeoutError`, `NormaNetworkError` and
`NormaBatchRejectedError`.

Before sending, every SDK refuses the same malformed reads with
`invalid_request`, no status, and a `param` naming the wire member:
`as_of` or `assertion_cutoff` not a `YYYY-MM-DD` day; a query without text
or a vector (`query.text`) or with `retrieval.top_k` outside 1 to 100; a
lookup without URIs or node IDs (`uris`); a traverse `limit` outside 1 to
1000; a scan with `page.limit` outside 1 to 1000, a window or
`include_superseded` outside mode `timeline` (`mode`), `window.from` not
before `window.to` (`window`), two lower or two upper `valid_from` bounds,
`text.max_bytes_per_row` outside 1 to 65536 or `budget.max_bytes` 0;
version-only members on another target, or a timeline or `valid_from`
mention scan (`target`); edge endpoint filters on another target (`filter`);
an endpoint list over 100 URIs or beside its single URI
(`filter.src_uris`, `filter.dst_uris`); an empty URI prefix or one beside
another form of its end (`filter.src_uri_prefix`, `filter.dst_uri_prefix`);
and an `include_attrs` list over 100 keys (`include_attrs`).

## Raw responses

`db.with_raw_response.<method>(...)` returns
`{ tx, request_id, headers, data }` instead of `data` alone. It works on
any view too, and covers the namespaces as `db.with_raw_response.drafts.*`
and `db.with_raw_response.admin.*`.

## Pinned snapshots

```ts
const pinned = await db.pin({ reason: "monthly-audit" });
try {
  const files = pinned.parquet_files("versions", "s3://bucket/ny-law");
} finally {
  await pinned.release();
}
```

`pin()` keeps the commit's canonical Parquet files readable by external
engines until `release()`, which is idempotent.

## Development

```sh
bun install         # dev-only: typescript, @types/node
bun test            # or: node --test test/*.test.ts  (Node ≥ 22.6); live E2E uses $NORMAD_BIN
bun run typecheck
bun run build       # emits dist/
```

The default `fetch` is called with `globalThis` as its receiver, because some
runtimes reject any other `this`. A `fetch` passed in the client options is
called as given.
