# @normadb/client

Typed client for the NormaDB `/v1` HTTP API (spec 08 §10): query, lookup,
text, traverse, scan, replay, NDJSON batches, reviews and admin endpoints.

- **No runtime dependencies** — only `fetch`, `Headers`, `AbortController`,
  `URL`, `TextEncoder`. Runs on Node 18+, Bun, Deno, Workers and browsers.
- **64-bit values are `bigint`.** `Tx`, `VersionId`, `EdgeId`, `MentionId`,
  `ReviewId`, timestamps and i64 scores are parsed straight from JSON text
  and sent back as bare JSON integers.

```ts
import { NormaClient } from "@normadb/client";

const db = new NormaClient({ baseUrl: "http://127.0.0.1:8080", token }).database("ny-law");
const pack = await db.query({
  query: { text: "termination without notice", vectors: { default: vec } },
  as_of: "2024-03-01",
  retrieval: { top_k: 10 },
  budget: { max_tokens: 6000 },
});
for (const item of pack.items) console.log(item.node.uri, item.verification_required);
const { match } = await db.replay(db.auditRecord(pack));   // request, token, result hash

const status = await db.withBatch({ producer: "statute-extractor", producer_version: "3.1" }, (b) => {
  b.addNodes({ uri: "/us/ny/lab/s201", kind: "statute_section", scope: "us/ny" });
  const v = b.addVersion({ node: "/us/ny/lab/s201", variant: "en", text, source, state });
  b.addPassages({ version: v, seq: 0, byte_start: 0, byte_len: utf8ByteLength(text), vectors: { default: vec } });
});
status.tx;                    // bigint
status.assigned?.versions;    // ref → bigint
```

## Time axes

Every read (`query`, `lookup`, `text`, `traverse`, `scan`, and the request inside
`replay`) takes an optional `assertion_cutoff` (`YYYY-MM-DD`). Absent and
`null` both mean unbounded and hash to the same `request_sha256`; the value
used is echoed as `context.assertion_cutoff`. A bounded cutoff sees only rows
asserted on or before it — supersession included — and leaves out undated
rows, counted in `pack.omitted.undated_versions`.

```ts
// What did the law say on 2024-05-01, as known on 2024-05-01?
const asKnown = await db.query({ query, as_of: "2024-05-01", assertion_cutoff: "2024-05-01" });
asKnown.items[0]?.version.effective_to;    // end of the effective interval around as_of

// Full history under a cutoff, void versions (repeals) included.
const { results } = await db.lookup({ uris: [uri], history: true, assertion_cutoff: "2025-01-01" });
for (const v of results[0]?.versions ?? []) console.log(v.version_id, v.void, v.asserted_at, v.effective);
```

Versions carry `asserted_at` and `valid_from`/`valid_to` as asserted, plus
`effective_from`/`effective_to`. With `history: true`, `lookup` returns
`LookupHistoryVersion`s with `void` and an `effective` interval list instead
(`isHistoryVersion()` tells them apart). Treatments and traverse edge states
carry `valid_to`, `asserted_at` and `end_asserted_at`.

```ts
await db.withBatch({ producer: "statute-extractor" }, (b) => {
  // A later assertion supersedes the original where they overlap.
  b.addVersion({ node: uri, text, source, state: { tier: "machine", valid_from: "2024-01-01", asserted_at: "2024-12-01" } });
  // A repeal: a void version (no text, passages or evidence; K15).
  b.addVoidVersion({ node: other, source, state: { tier: "machine", valid_from: "2023-01-01", asserted_at: "2022-11-15" } });
  // An edge whose end was asserted later (K14).
  b.addEdges({ kind: "invalidates", src, dst: uri, source, evidence,
    state: { tier: "machine", valid_from: "2019-01-01", valid_to: "2020-01-01", asserted_at: "2019-01-01", end_asserted_at: "2019-12-15" } });
  // Changing a time coordinate of a dated item needs a correction note (K13).
  b.addCorrection({ type: "version", id: vid }, { valid_to: "2024-01-01" }, "valid_to mistyped by the extractor");
});
```

- In `state_changes.set`, an explicit `null` is sent (`asserted_at: null`
  resets to unknown); an omitted field keeps its value.
- Spans are checked against the version's UTF-8 text before upload (inside
  the text, on character boundaries).
- **Version projections.** `query`, `lookup` (both shapes) and `scan` accept
  opt-in `include_attrs`, `include_facets`, `include_reviews`,
  `include_created_by` and `include_created_tx` flags. With them versions
  carry `attrs`, pack-derived `facets`, canonical `reviews`
  ({@link VersionReview}), `created_by` (the committing principal, or
  `source.producer` for pre-format-3 rows) and `created_tx` (the commit that
  created the version, a `bigint`); default responses are unchanged.
- `scan({ target: "edges" | "mentions", lifecycle: ["proposed"] })` lists
  edges or mentions in ID order (the review queue) in `edges` / `mentions`;
  edge scans accept `filter: { src_uri, dst_uri }` equality filters or
  `filter: { src_uris, dst_uris }` lists of up to 100 URIs (any URI of a list
  matches; source and destination filters intersect), and
  `scanAllEdges` and `scanAllMentions` follow the cursors.
  `text.max_bytes_per_row` is 1 to 65,536 (default 4,096); omit it for the
  default and never send `null`.
- `openBatch({ producer, import: true })` opens an import batch (admin
  permission): K7 allows new versions, edges and mentions to start `rejected`
  in that batch; `mutate` has no such opt-in.
- `traverse({ ..., include_attrs: true, include_source: true })` adds each
  edge's `attrs` map and `source` to its entries; the default omits them.
  Every entry carries the edge's `created_tx`.
- `responseMeta(value)` returns the `x-normadb-tx` and `x-normadb-request-id`
  headers of any returned value. API errors throw `NormaApiError` with
  `status`, `code`, `message`, `details`, `requestId`, `tx`.

## System of Record

Interactive writes commit synchronously and resolve to a `MutationOutcome`
(`tx`, `assigned`, `state_hashes`, `idempotent_replay`). Pass
`{ idempotencyKey }` (1 to 128 printable ASCII characters, sent as the
`Idempotency-Key` header) so a retry returns the original commit.

```ts
const client = new NormaClient({ baseUrl, token });
await client.createDatabase({ name: "ny-law", pack_toml, start_committer: true });
const db = client.database("ny-law");
const source = { uri: "https://example.org/s201", producer: "editor" };
const state = { tier: "machine", valid_from: "2024-01-01" };
const out = await db.mutate(
  {
    nodes: [{ uri: "/us/ny/lab/s201", kind: "statute_section", scope: "us/ny" }],
    versions: [{ ref: "v1", node: "/us/ny/lab/s201", text: "Text.", source, state, passages: [{}] }],
  },
  { idempotencyKey: "ed-7f3a" },
);
const v1 = out.assigned.versions["v1"]!;
await db.updateVersionState(v1, {
  set: { valid_to: "2030-01-01" },
  expect_state_hash: out.state_hashes.versions[String(v1)],
});
await db.retractVersion(v1, { note: "withdrawn" });

const draft = await db.createDraft({ payload: { nodes: [{ uri: "/us/ny/lab/s202", kind: "statute_section", scope: "us/ny" }] } });
if ((await db.previewDraft(draft.draft_id)).valid) await db.submitDraft(draft.draft_id);

const synced = await db.sync(
  { mode: "upsert", items: [{ uri: "/us/ny/lab/s203", kind: "statute_section", scope: "us/ny", variant: "en", text: "Synced.", source, state }] },
  { idempotencyKey: "feed-2024-06-01" },
);

await client.unmountDatabase("ny-law");
await client.mountDatabase("ny-law", "file:///srv/normadb/ny-law");
```

- Databases: `createDatabase` (`start_committer`), `listDatabases`,
  `listAllDatabases`, `getDatabase`, `deleteDatabase`, `mountDatabase`,
  `unmountDatabase`.
- Interactive: `mutate`, `createVersion`, `updateVersionState`,
  `updateEdgeState`, `retractVersion`, `retractEdge`; `reviews` and `erase`
  take `{ idempotencyKey }`, reviews accept `expect_tx` / `expect_state_hash`
  / `expected_head_tx`, erase accepts `node` / `node_attrs` targets.
- Drafts: `createDraft`, `listDrafts`, `getDraft`, `saveDraft` (`expect_rev`),
  `deleteDraft`, `previewDraft`, `previewDraftQuery`, `submitDraft`.
- Sync: `sync`, `syncBulk` resolve to a `SyncOutcome`.
- Head lookups carry `state_hash` on each version.
- Passage vectors in `mutate`, `createVersion`, `sync`, `syncBulk`,
  `createDraft` and `saveDraft` are sent as base64 of little-endian `f32`
  (about half the bytes of a JSON array; stored identically). Pass arrays,
  `Float32Array`s or an already encoded string; `encodeVector` and
  `decodeVector` convert.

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
