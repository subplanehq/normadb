# NormaDB HTTP API, version 1

This is the contract between the engine and everything that calls it: the [SDKs, the web interface](architecture.md#19-around-the-engine) and customers' own code. The [architecture](architecture.md) explains the reasons behind it.

> **Status (2026-12-23):** first version, written before the engine. Paths, field names and error codes below are what clients should build on. Additions don't break clients: **ignore fields and enum values you don't know in answers**. The engine does the opposite and refuses unknown fields in requests, so that a typing mistake never changes a result silently. A breaking change would be `/v2`.

Shapes are written in TypeScript notation. `?` means optional. Everything is JSON in UTF-8, unless a section says `application/x-ndjson` (JSON Lines).

## Contents

1. [Conventions](#1-conventions) · 2. [Who is calling](#2-who-is-calling) · 3. [Records](#3-records) · 4. [Search](#4-search) · 5. [Explore](#5-reading-and-exploring) · 6. [Writes](#6-writes) · 7. [Import and export](#7-import-and-export) · 8. [Branches and merges](#8-branches-and-merges) · 9. [Snapshots](#9-retained-snapshots) · 10. [Permissions](#10-permissions) · 11. [Purges](#11-purges) · 12. [Ontology](#12-ontology) · 13. [Namespaces and operations](#13-namespaces-and-operations) · 14. [Errors](#14-errors) · 15. [Limits](#15-limits)

## 1. Conventions

- **Base path:** `/v1`. Namespace paths start with `/v1/ns/{ns}`, written `…` below. Names of namespaces, branches, retained snapshots and ACLs match `[a-z0-9][a-z0-9._-]{0,62}`. The first branch is `main`.
- **Transport:** HTTP/1.1. The engine speaks plain HTTP to a TLS proxy.
- **Request headers:** at most 32 headers and 8 KiB in total. Bodies are at most 8 MiB and need `Content-Length` or chunked encoding, without compression.
- **Paths:** percent-encode each path segment. A record ID contains `/`, so it goes in the body or in the `id` query parameter, never in the path.
- **Times** are RFC 3339 strings in UTC with up to microseconds: `"2026-12-23T22:36:44Z"`. **Durations** are integers whose field name ends in `_ms` or `_s`.
- **Integers** in the API are never above 2^53 − 1. Integer *properties* outside that range are sent and returned as strings.
- **Every answer** has the header `X-Norma-Trace`, an opaque ID to quote in a bug report.
- **`409`, `429` and `503`** answers may carry `Retry-After`, in seconds.

**Which data a read sees.** Every read takes these fields, in the body of a `POST` or in the query string of a `GET`:

```ts
type ReadAt = {
  branch?: string        // default "main"
  snapshot?: string      // a retained snapshot name. Not together with branch
  at_seq?: number        // exactly this commit. Works only while it is the branch's newest or a retained one
  min_seq?: number       // at least this commit: read your own writes
  latest?: boolean       // check the root for this request. Default false: up to about 1 s old
}
type SnapshotRef = { branch: string | null, seq: number, name?: string }  // branch is null if a retained snapshot's branch was dropped
```

Every answer to a read has `snapshot: SnapshotRef`. The same request with `at_seq` set to that `seq` gives the same answer, as long as the snapshot exists and permissions don't change.

**Paging.** A list answer has `next_cursor: string | null`. Send it back as `cursor` with the same other fields. Cursors are opaque, stay on one snapshot, and expire with it (`410 snapshot_expired`). `limit` sets the page size.

## 2. Who is calling

The engine stores no users. Each request carries a **key** that says which system is calling, and a **caller** that says for whom.

| Header | Meaning |
|---|---|
| `Authorization: Bearer <key>` | A key from the engine's configuration. Required, except in development mode on a loopback address |
| `X-Norma-User` | Percent-encoded name of the person, for the record of who approved or purged something. Optional |
| `X-Norma-Groups` | Comma-separated, percent-encoded group IDs. An empty value means "in no group" |
| `X-Norma-Groups-Count` | How many groups the header should have. Optional but recommended: a different number is refused, so a shortened list can't pass |
| `X-Norma-Rights` | Comma-separated rights. Optional, and can only reduce what the key allows |
| `X-Norma-Caller` | Instead of the four headers above: the ID of a registered caller, for long group lists |

- `Content-Type` must be `application/json`, or `application/x-ndjson` for an import. Development mode also needs a `Host` header that names `localhost` or `127.0.0.1`.
- A key has a list of namespaces, or `*` for all of them, a list of rights, and a flag saying whether it may name a caller. **The headers are read only for keys with that flag.** From any other key they are refused. A proxy must remove these headers from incoming requests and set its own.
- In a namespace with permissions on, a request without a group list is refused with `400 groups_required`. A missing list never means "sees everything".
- `everyone` is an ordinary group. If the application uses it, it sends it.
- At most 1,000 groups. More is refused, never cut.

**Rights:** `read`, `write`, `branch`, `merge`, `snapshot`, `permissions`, `ontology`, `purge`, `declare_destroyed`, `admin`. No right includes another. Rights say what a caller may *do*, and ACLs say what a caller may *see*. A caller with every right still sees only permitted records.

**Long group lists** don't fit in headers. Register them once:

```
POST /v1/callers   { user?: string, groups: string[], rights?: Right[] }
→ 200              { caller: string, expires_in_s: number }
```

The ID is derived from the content, so registering the same caller again gives the same ID and starts a new expiry. It lives in one node's memory. If a node answers `401 unknown_caller`, register again and repeat the request. SDKs do this without telling their user.

```
GET /v1/me → { user: string | null, groups_count: number | null, rights: Right[], namespaces: string[] }
```

## 3. Records

### IDs

A record's **public ID** is a string in every request and answer.

| Kind | Form | Example |
|---|---|---|
| Entity, passage | `Type/key` | `Company/acme`, `Passage/report-7#12` |
| Relation | `~type/from/to` or `~type/from/to/qualifier`, with `from`, `to` and `qualifier` percent-encoded | `~works_at/Person%2Fann/Company%2Facme` |

- Type names match `[A-Za-z][A-Za-z0-9_]{0,63}`.
- A key is 1 to 512 bytes of UTF-8 without control characters. It may contain `/`: only the first `/` separates the type.
- Percent-encoding inside a relation ID encodes every byte except `A-Z a-z 0-9 - . _`, with upper-case hex. Another spelling of the same ID is refused, so that one record has one ID.
- Clients normally build relations from `from`, `type`, `to` and `qualifier`, and only pass relation IDs along.

### Shape

```ts
type Record = Entity | Passage | Relation

type Common = {
  id?: string                     // always in answers. In writes: optional, must match if present
  type: string
  properties?: { [name: string]: Value }
  source?: Source                 // where the fact comes from
  confidence?: number             // 0 to 1
  valid_from?: string             // inclusive
  valid_to?: string               // exclusive
  acl?: string                    // name of an access list. See section 10
  vectors?: { [space: string]: DenseVector }
  sparse?: { [space: string]: SparseVector }
  tokens?: { [space: string]: MultiVector }   // for MaxSim
}
type Entity   = Common & { kind: "entity", key?: string, aliases?: string[] }
type Passage  = Common & { kind: "passage", key?: string, text: string, document?: string, position?: number, mentions?: string[] }
type Relation = Common & { kind: "relation", from: string, to: string, qualifier?: string }

type Value  = string | number | boolean | string[] | number[] | boolean[]   // null means "not set"
type Source = { uri?: string, document?: string, passage?: string, note?: string }  // document and passage are record IDs

type DenseVector  = { values: number[] | string, model?: string, version?: string }
type SparseVector = { indices: number[], weights: number[], model?: string, version?: string }
type MultiVector  = { values: number[][] | string, count?: number, model?: string, version?: string }
```

- **`key`:** if a write has neither `key` nor `id`, the engine derives a key from the request ID and the position in the request, so a retry names the same record.
- **`values` as a string** is base64 of little-endian float32. It is about a third of the size, and what SDKs should send. For a `MultiVector`, `count` is then the number of vectors.
- **`document`** and **`mentions`** are IDs of entities. `mentions` creates one `mentions` relation per entity, with the passage's ACL. The schema must declare `mentions` as a relation from passages to entities.
- The **ontology** defines the types of properties. Dates and times are strings in RFC 3339 form.
- **Vector spaces** are declared per namespace with a dimension and a distance (section 13). A record has at most one vector per space.
- Answers leave out vectors unless asked. `text` and `properties` are always returned as they were written.

## 4. Search

```
POST …/search    right: read
```

One request runs the whole pipeline against one snapshot. At least one of `text`, `vectors`, `sparse` or `start` is needed.

```ts
type SearchRequest = ReadAt & {
  // What to look for
  text?: string | { query: string, fields?: { [name: string]: number }, match?: "any" | "all" }
  vectors?: { space: string, values: number[] | string, weight?: number }[]          // at most 4
  sparse?:  { space: string, indices: number[], weights: number[], weight?: number }[] // at most 4
  aliases?: boolean               // default true: exact aliases in `text` also count as hits
  start?: string[]                // entities to start from, at most 100

  // What may be found
  kinds?: ("entity" | "passage" | "relation")[]   // default: entity and passage
  types?: string[]                // includes subtypes
  filter?: Filter
  valid_at?: string               // only facts true at this time. Default: no check
  min_confidence?: number
  within?: { ids: string[], hops: 1 | 2, relations?: string[] }   // hard scope: only the neighbourhood of these entities

  // How to use the graph. Off by default
  expand?: {
    method?: "typed" | "pagerank" // default "typed"
    hops?: 1 | 2                  // default 1. Typed only
    relations?: string[]          // default: all types. Prefix "^" follows a relation backwards. No prefix: both directions
    per_node?: number             // best relations per node and type. Default 20, at most 200
    intermediates?: number        // default 100, at most 1,000
    damping?: number              // PageRank only. Default 0.85
  }
  follow_chains?: { relations: string[], max_steps?: number }  // relations the ontology marks as chains. Default 5 steps, at most 10
  relation_weights?: { [type: string]: number }   // overrides the ontology's weights
  answer_types?: { type: string, weight?: number }[]  // preferred types. Default weight 1
  answer_types_only?: boolean     // default false: prefer. true: a strict filter

  // How to rank
  fusion?: { method: "rrf", k?: number, weights?: Weights }     // default: rrf with k = 60
         | { method: "linear", weights: Weights }
  maxsim?: { space: string, values: number[][] | string, count?: number, candidates?: number }  // default 100, 50 to 200
  exact?: boolean                 // scan all permitted vectors. Slow. For measuring recall
  effort?: number                 // 1 to 10. More clusters and candidates. Default: chosen by the engine

  // What to return
  limit?: number                  // default 10, at most 1,000
  include?: Include
  explain?: boolean               // default false
  deadline_ms?: number            // default 10,000, at most 30,000
}
type Weights = { text?: number, vector?: number, sparse?: number, alias?: number, graph?: number }
type Include = {
  properties?: boolean | string[] // default true
  text?: boolean                  // default true
  vectors?: boolean               // default false
  evidence?: boolean              // default true
  parent?: boolean                // default false: the document of each passage
  linked?: number                 // default 0: up to this many directly linked entities per result, at most 20
}
```

`text` in quotes, as in `"\"net revenue\" 2025"`, asks for a phrase.

### Filters

```ts
type Filter =
  | { and: Filter[] } | { or: Filter[] } | { not: Filter }
  | { field: string, op: "eq" | "ne" | "lt" | "lte" | "gt" | "gte", value: string | number | boolean }
  | { field: string, op: "in", value: (string | number | boolean)[] }     // at most 1,000 values
  | { field: string, op: "contains", value: string | number | boolean }   // the list property has this value
  | { field: string, op: "exists", value?: boolean }                      // default true
```

- `field` is a property name, or one of `@type`, `@kind`, `@confidence`, `@valid_from`, `@valid_to`, `@document`, `@source_uri`.
- A record **without** the property matches only `exists: false`. So `ne` means "has the property, with another value", and `not` over `eq` also matches records without it.
- At most 100 conditions, nested at most 8 deep. A property that isn't indexed is refused with `400 not_indexed`.

### Answer

```ts
type SearchResponse = {
  snapshot: SnapshotRef
  results: Hit[]                  // best first
  complete: boolean               // false: a limit cut the search, see `warnings`
  warnings: { code: string, message: string }[]
  took_ms: number
  explain?: Explain
}
type Hit = {
  id: string
  score: number                   // compare only within one answer
  record: Record                  // as chosen by `include`
  evidence?: Evidence
  parent?: Record
  linked?: { relation: string, record: Record }[]
}
type Evidence = {
  found_by: { search: "text" | "vector" | "sparse" | "alias" | "graph" | "maxsim", space?: string, rank: number, score?: number }[]
  paths: Path[]                   // how the graph led here. Best first, at most 3
  source?: Source
  confidence?: number
  valid_from?: string
  valid_to?: string
  restored_from?: "deleted"       // the record is deleted now, and visible only in this old snapshot
}
type Path = { score: number, implied: boolean, steps: Step[] }
type Step = { from: string, relation: string, type: string, to: string, backwards: boolean }
```

- `implied: true` marks a chain. The implied link itself has no source, so the path lists every stored relation behind it.
- Ties are broken by public ID, so equal requests give equal answers.
- A query never returns a partial result because of time. It fails with `504 deadline_exceeded` or `410 snapshot_expired`.
- **Warning codes:** `relations_limit` (100,000 visible relations read), `intermediates_limit`, `neighborhood_limit` (PageRank).

### Explain

```ts
type Explain = {
  plan: { vector: "none" | "scan" | "clusters", permitted: number | "over 10,000", text: "none" | "skip" | "exhaustive", shards: number }
  stages: { name: Stage, took_ms: number, candidates?: number, detail?: { [key: string]: number | string | boolean } }[]
  terms?: { term: string, documents: number, weight: number }[]  // word statistics, over what the caller may see
  hits: { id: string, parts: { search: string, rank: number, raw?: number, contribution: number }[] }[]
}
type Stage = "pin" | "scope" | "vector" | "text" | "sparse" | "alias" | "tail" | "expand" | "chains" | "fuse" | "rescore" | "maxsim" | "assemble"
```

- Every count covers only what the caller may see.
- In a namespace with permissions on and `strict_bm25` off, `terms`, `raw` and every text `score` are left out, because they would reveal words in hidden records.

### Example

```json
POST /v1/ns/acme/search
{ "text": "who approved the Q3 supplier contract",
  "vectors": [{ "space": "text", "values": "zczMPc3MTD6amZk+" }],
  "types": ["Passage", "Person"], "expand": { "hops": 1, "relations": ["approved_by"] },
  "answer_types": [{ "type": "Person" }], "limit": 5 }
```
```json
{ "snapshot": { "branch": "main", "seq": 1842 }, "complete": true, "warnings": [], "took_ms": 7.4,
  "results": [{ "id": "Person/ann", "score": 0.0325,
    "record": { "id": "Person/ann", "kind": "entity", "type": "Person", "key": "ann", "properties": { "name": "Ann Li" } },
    "evidence": { "found_by": [{ "search": "graph", "rank": 1 }],
      "paths": [{ "score": 0.71, "implied": false, "steps": [{ "from": "Contract/q3-supplier", "relation": "~approved_by/Contract%2Fq3-supplier/Person%2Fann", "type": "approved_by", "to": "Person/ann", "backwards": false }] }],
      "source": { "document": "Document/contract-91" }, "confidence": 0.97 } }] }
```

## 5. Reading and exploring

| Request | Right | Answer |
|---|---|---|
| `POST …/records/get` `ReadAt & { ids: string[], include?: Include }` | `read` | `{ snapshot, records: (Record \| null)[] }`, in the order of `ids`. At most 1,000 |
| `GET …/record?id=…` | `read` | `{ snapshot, record }`, or `404 not_found` |
| `POST …/neighbors` `NeighborsRequest` | `read` | `{ snapshot, node: Record, groups: NeighborGroup[] }` |
| `POST …/records/list` `ReadAt & { types?, kinds?, filter?, valid_at?, limit?, cursor?, include? }` | `read` | `{ snapshot, records: Record[], next_cursor }`. In no useful order. `limit` at most 1,000 |
| `POST …/count` `ReadAt & { types?, kinds?, filter?, valid_at?, by?: string }` | `read` | `{ snapshot, count, groups?: { value, count }[] }`. `by` is a field, and the top 100 values are returned |
| `POST …/duplicates` `ReadAt & { type?: string, limit?, cursor? }` | `read` | `{ snapshot, pairs: { a: string, b: string, score: number, reasons: string[] }[], next_cursor }` |

```ts
type NeighborsRequest = ReadAt & {
  id: string
  relations?: string[]            // as in `expand`
  valid_at?: string
  limit?: number                  // per group. Default 20, at most 200
  cursor?: string                 // from one group. Then only that group is returned
  include?: Include
}
type NeighborGroup = {
  type: string, backwards: boolean
  total: number                   // relations that the caller may see
  items: { relation: Relation, record: Record }[]
  next_cursor: string | null
}
```

**A hidden record and a missing record give the same answer** everywhere.

## 6. Writes

```
POST …/write     right: write
```

```ts
type WriteRequest = {
  request_id: string              // 16 to 64 characters of [A-Za-z0-9_-]. New and random for each new write, the same for a retry
  branch?: string                 // default "main"
  mode?: "durable" | "fast"       // default "durable"
  base?: number                   // the newest seq this client has seen. Recommended
  operations: Operation[]         // 1 to 10,000. All are applied, or none
}
type Operation =
  | { op: "put", record: Record }                       // create or replace the whole record
  | { op: "create", record: Record }                    // fails if it exists
  | { op: "patch", id: string, set?: Partial<Record>, unset?: string[] }  // `set.properties` is merged by name. `unset`: "properties.x", "source", …
  | { op: "delete", id: string }                        // also deletes its relations. Missing is not an error
  | { op: "combine", from: string, into: string }       // two entities are the same. `from` becomes an alias of `into`
  | { op: "uncombine", id: string }                     // undoes a combine

type WriteResponse = {
  request_id: string
  status: "committed" | "confirmed"  // "confirmed" only in fast mode
  seq: number | null              // null in fast mode. Then it can't be used as `base` or `min_seq`
  ids: string[]                   // one per operation
  replayed: boolean               // true: this request ID was already applied, and this is its first answer
  upload_lag_ms?: number          // fast mode: how far uploads are behind
  warnings: { code: string, message: string }[]
}
```

- **Retries:** after a timeout, a reset or any `5xx`, send the same bytes with the same `request_id`. It is applied at most once. Without `base` that only holds for as long as request IDs are remembered (1 hour, or 4 million requests), because the server can't tell that a retry is too old. The same ID with other content is refused with `409 request_id_reused`. `base` doesn't count as content, so an import can be resumed later with a newer one.
- **A `fast` write can be answered as `committed`**, with a `seq`, when `fast` isn't possible at the moment.
- **`409 request_expired`** means the ID is too old to remember. The write may or may not have been applied. Read the records before writing again.
- **Rule violations** are all reported at once, up to 100: `422 rule_violation` with `details: Violation[]`.
- **`fast`** confirms from the local disk. A confirmed write can still be lost if this node loses its disk or is replaced as the writer. Not allowed for anything in sections 8 to 12.

```ts
type Violation = { operation?: number, id: string, rule: string, message: string, field?: string }
```

`rule` is one of `unknown_type`, `unknown_property`, `property_type`, `required_property`, `endpoint_missing`, `endpoint_type`, `cardinality`, `required_link`, `unique`, `in_use`, `vector_space`, `unknown_acl`.

```
GET …/requests/{request_id}    right: write
→ { status: "committed" | "pending" | "unknown", seq?: number }
```

`unknown` covers "never seen" and "too old".

## 7. Import and export

### Import

```
POST …/import?request_id=…&branch=…&mode=…&base=…&on_error=reject    right: write
Content-Type: application/x-ndjson
```

- The body is JSON Lines, at most 8 MiB and 10,000 lines. Each line is a `Record`, or an `Operation` if it has `op`. Empty lines are skipped.
- One request is one write, with the same rules and the same `WriteResponse`, plus `lines: number`. SDKs split larger files, with one `request_id` per part, for example `<import id>-000017`.
- `on_error=reject` (default) applies nothing if any line is bad. `on_error=skip` leaves bad lines out and lists them in `rejected: { line: number, code: string, message: string }[]`, up to 1,000. A line that needs a rejected line is rejected too. A `create` of an existing ID is one rejected line with the code `already_exists`.
- Relations may come before the entities they link to within one request, not across requests.

### Export

```
POST …/exports    right: read and snapshot
  { request_id, branch?, snapshot?, kinds?, types?, filter?, include_vectors?: boolean, expires_in_s?: number }   // default 1 hour, at most 7 days
→ 201 { export: string, snapshot: SnapshotRef, cursor: string, expires_at: string }

GET …/exports/{export}?cursor=…&max_bytes=…    right: read
→ 200 application/x-ndjson, one Record per line
  X-Norma-Next-Cursor: <cursor>     // missing on the last page

DELETE …/exports/{export}    right: snapshot   → 204
```

- An export keeps its own retained snapshot, so it is consistent however long it takes. Delete it when done.
- `max_bytes` is 4 MiB by default and at most 8 MiB. A page always ends at a line end. A page can be read again with the same cursor, also after a restart or on another node.
- Entities come first, then passages, then relations. So the output can be imported part by part in the same order.
- Each page checks the caller's permissions as they are now. Exporting contains only what the caller may see.

## 8. Branches and merges

| Request | Right | Answer |
|---|---|---|
| `GET …/branches` | `read` | `{ branches: Branch[] }` |
| `POST …/branches` `{ request_id, name, from?: ReadAt }` | `branch` | `201 Branch`. `from` is a branch (default `main`) or a retained snapshot |
| `GET …/branches/{name}` | `read` | `Branch` |
| `DELETE …/branches/{name}?request_id=…` | `branch` | `204`. Refused for `main` and for a branch that has children |
| `POST …/branches/{name}/diff` `DiffRequest` | `read` | `Diff` |
| `POST …/branches/{name}/diff/summary` `{ min_seq?, direction? }` | `read` | `DiffSummary` |
| `POST …/branches/{name}/merge/check` `MergeRequest` without `request_id` | `merge` | `MergeCheck`. Changes nothing |
| `POST …/branches/{name}/merge` `MergeRequest` | `merge` | `{ request_id, seq, replayed, applied: Counts }` |

```ts
type Branch = { name: string, parent: string | null, created_at: string, seq: number, version: number }
type Counts = { created: number, changed: number, deleted: number }

type DiffRequest = { min_seq?: number, direction?: Direction, types?: string[], kinds?: Kind[],
                     changes?: ("created" | "changed" | "deleted")[], only_conflicts?: boolean,
                     min_confidence?: number, max_confidence?: number,   // of the source's record. The upper bound isn't included
                     sample?: number, seed?: number,                     // this many random changes of those that match, at most 1,000. The same seed gives the same ones
                     limit?: number, cursor?: string }
type Direction = "to_parent" | "from_parent"      // default "to_parent": what a merge would bring into the parent
type Diff = {
  source_version: number, target_version: number
  counts: Counts, conflicts: number
  changes: Change[], next_cursor: string | null
}
type DiffSummary = {             // for reviewing a large import group by group
  source_version: number, target_version: number
  groups: { type: string, kind: Kind, change: "created" | "changed" | "deleted",
            confidence: number | null,          // lower bound of a band of 0.1. null: no confidence given
            count: number, conflicts: number }[]
}
type Change = {
  id: string, change: "created" | "changed" | "deleted"
  base: Record | null, source: Record | null, target: Record | null
  fields: string[]                // what the source changed, such as "properties.name", "acl", "text"
  conflicts: string[]             // fields that both sides changed differently. "@record" is an edit against a delete
  widens_access: boolean          // someone could newly see this record
}

type MergeRequest = {
  request_id: string
  min_seq?: number                // only for merge/check
  direction?: Direction
  source_version: number          // the two versions that were reviewed
  target_version: number
  resolutions?: { id: string, field?: string, take: "source" | "target" | "value", value?: unknown }[]  // no field: the whole record
  message?: string
}
type MergeCheck = { source_version: number, target_version: number, counts: Counts,
                    unresolved: { id: string, field: string }[], violations: Violation[], can_merge: boolean }
```

- **`version`** is the content version. It rises only when records or the ontology change, not with background work.
- **Sending a merge is the approval** of exactly those two versions. If either side changed since, the answer is `409 version_changed` with the new versions, and the diff must be reviewed again. The person in `X-Norma-User` is recorded.
- A merge runs only between a branch and its parent.
- Unresolved conflicts give `409 merge_conflict` with `details` like `unresolved`. Broken rules in the merged result give `422 rule_violation`.
- **Reviewing needs the right to see every changed record.** Otherwise `diff`, `merge/check` and `merge` answer `403 review_forbidden`, without saying what is hidden.
- To reject a part of a branch, change or delete those records on the branch, then review again.

## 9. Retained snapshots

| Request | Right | Answer |
|---|---|---|
| `GET …/snapshots` | `read` | `{ snapshots: RetainedSnapshot[] }` |
| `POST …/snapshots` `{ request_id, name, branch?, expires_in_s?: number }` | `snapshot` | `201 RetainedSnapshot`. Keeps the branch as it is now. Without `expires_in_s` it is kept until deleted |
| `DELETE …/snapshots/{name}?request_id=…` | `snapshot` | `204` |

```ts
type RetainedSnapshot = { name: string, branch: string | null, seq: number, created_at: string, expires_at: string | null }
```

An old snapshot never shows more than the caller's current permissions allow. Records deleted since then are still shown to callers who may see them.

## 10. Permissions

An **access list (ACL)** names groups that may see a record, and groups that may not. A record points to one ACL, and an ACL can serve any number of records.

| Request | Right | Answer |
|---|---|---|
| `GET …/acls?limit=…&cursor=…` | `permissions` | `{ acls: Acl[], next_cursor }` |
| `GET …/acls/{name}` | `permissions` | `Acl` |
| `PUT …/acls/{name}` `{ request_id, allow: string[], deny?: string[] }` | `permissions` | `{ request_id, seq, replayed, acl: Acl }`. Creates it or replaces its rule |
| `POST …/acls/batch` `{ request_id, acls: { name, allow, deny? }[] }` | `permissions` | `{ request_id, seq, replayed }`. At most 10,000, all or none |
| `GET …/restrictions` | `permissions` | `{ ids: string[], next_cursor }` |
| `POST …/restrictions` `{ request_id, add?: string[], remove?: string[] }` | `permissions` | `{ request_id, seq, replayed }` |

```ts
type Acl = { name: string, allow: string[], deny: string[], version: number }
```

- A group ID is 1 to 128 bytes of text. **Use IDs without personal data**, not names or addresses of people.
- **Deny wins.** A deny rule is only as good as the caller's group list: if the application forgets a group, the rule doesn't apply. Prefer allow rules.
- **A record without an ACL is hidden from everyone** in a namespace with permissions on. A write that leaves it out gets the warning `no_acl`.
- An ACL change applies to every branch and every old snapshot, for new queries within about a second, and at most 5.
- To give a record another ACL, write the record.
- **Restricting** hides records from everyone, on every branch and snapshot, without deleting them.
- ACLs aren't deleted. One with an empty `allow` hides its records.

## 11. Purges

A purge removes records for good, from every branch and snapshot, for legal requests. **It can't be undone.**

| Request | Right | Answer |
|---|---|---|
| `POST …/purges` `{ request_id, ids: string[], reason?: string }` | `purge` | `202 Purge`. At most 10,000 IDs per request |
| `GET …/purges`, `GET …/purges/{id}` | `purge` | `{ purges: Purge[] }`, `Purge` |
| `POST /v1/nodes/{node}/declare-destroyed` `{ request_id, ns: string, reason: string }` | `declare_destroyed` | `{ request_id, seq, replayed }` |

```ts
type Purge = {
  id: string
  state: "started" | "hidden" | "rewriting" | "waiting" | "complete" | "complete_declared" | "blocked"
  records: number                 // how many. The IDs aren't kept
  created_at: string, hidden_at: string | null, completed_at: string | null
  waiting_for: ("rewrite" | "listing" | "credentials" | "leases" | "local_log" | "open_nodes" | "bucket_versioning")[]
  open_nodes: string[]            // nodes that must return, or be declared destroyed
  left_without_link: number       // records that now miss a required link
  declared: { node: string, by: string | null, at: string }[]
}
```

- Relations of a purged entity are purged with it. IDs that don't exist are accepted and not reported, so the answer reveals nothing.
- `reason` is kept, so it must not contain personal data.
- A purge doesn't reach exports, copies of the bucket, or disk images.

## 12. Ontology

| Request | Right | Answer |
|---|---|---|
| `GET …/ontology?branch=…` | `read` | `{ snapshot, version: number, source: string, compiled: CompiledOntology }` |
| `POST …/ontology/check` `{ branch?, source: string }` | `ontology` | `OntologyCheck`. Changes nothing |
| `PUT …/ontology` `{ request_id, branch?, base_version: number, source: string }` | `ontology` | `{ request_id, seq, replayed, version }` |

```ts
type OntologyCheck = {
  ok: boolean
  errors: { line: number, column: number, message: string }[]
  violations: Violation[]         // existing records that would break a new rule. The first 100
  violation_count: number
  changes: string[]               // in words, one per line
}
type CompiledOntology = {
  name: string
  entities:  Node[]
  passages:  Node[]
  relations: { name: string, from: string[], to: string[], inverse?: string, symmetric: boolean, chain: boolean, weight: number,
               min_out: number, max_out?: number, min_in: number, max_in?: number, properties: Property[], description?: string }[]
}
type Node = { name: string, parents: string[], subtypes: string[], abstract: boolean, properties: Property[], description?: string }
type Property = { name: string, type: "string" | "text" | "int" | "float" | "bool" | "date" | "datetime" | "enum", list: boolean,
                  required: boolean, unique: boolean, values?: string[], language?: string, description?: string }
```

- `source` is the schema file, as text. Its language is described with the ontology compiler. Clients that only need the types use `compiled`.
- `subtypes` holds all levels, and `parents` only the direct ones. `properties` includes inherited ones. `from` and `to` are as declared, and also accept every subtype. `max_out` limits the relations of one type that leave a record, and `max_in` those that reach it.
- `version` is another number for another schema, and 0 without one. It doesn't count upwards. `base_version` is the version the change was made from. `409 version_changed` if it isn't the newest.
- A schema that existing records would break is refused with `422 rule_violation`.

## 13. Namespaces and operations

| Request | Right | Answer |
|---|---|---|
| `GET /v1/ns` | `read` | `{ namespaces: string[] }`, only those the key covers |
| `PUT /v1/ns/{ns}` `NamespaceSettings & { request_id }` | `admin` | `201 Namespace`. Repeating it with the same settings gives `200` |
| `GET /v1/ns/{ns}` | `read` | `Namespace` |
| `PATCH /v1/ns/{ns}` `{ request_id, strict_bm25?, vector_spaces?, … }` | `admin` | `Namespace`. Vector spaces can be added, not changed |
| `GET …/usage` | `admin` | `{ records, bytes_stored, writes, queries, since }` |
| `GET …/status` | `admin` | `NamespaceStatus` |
| `GET …/lost-writes`, `POST …/lost-writes` `{ request_id, node, action: "import" \| "discard" }` | `admin` | `fast` writes that a replaced node reported |
| `GET /v1/health` | none | `200 { status: "ok" }` while the process runs |
| `GET /v1/ready` | none | `200` if it takes requests, `503` while it starts or shuts down |
| `GET /v1/version` | none | `{ version, api: 1 }` |

```ts
type NamespaceSettings = {
  permissions: boolean            // whether records need an ACL. Can't be changed later
  strict_bm25?: boolean           // default true if `permissions`. Word statistics from permitted records only
  vector_spaces?: { name: string, kind: "dense" | "sparse" | "multi", dimensions?: number, distance?: "cosine" | "dot" | "l2" }[]
  ontology?: string               // schema source. Without one, start with an empty ontology and deploy it later
}
type Namespace = NamespaceSettings & { name: string, created_at: string, seq: number }
type NamespaceStatus = {
  writer: { node: string, epoch: number } | null
  seq: number, unfolded_records: number, upload_lag_ms: number
  shards: number, branches: number, snapshots: number, open_nodes: string[]
}
```

There is no request that deletes a namespace. An operator removes it from the storage.

The web interface is served under `/ui/`, from the same address as the API. The engine sends no CORS headers.

## 14. Errors

Every answer with a status of 400 or more has this body:

```ts
type ErrorBody = { error: {
  code: string                    // stable. Decide by this, not by `message`
  message: string                 // for people. May change
  field?: string                  // where in the request, such as "filter.and[1].field"
  details?: unknown               // as described for the code
  retry: "no" | "same" | "changed"  // "same": repeat the same bytes. "changed": first do what the code says
} }
```

| Status | Codes | `retry` |
|---|---|---|
| **400** | `bad_json`, `bad_request`, `unknown_field`, `bad_id`, `bad_cursor`, `bad_vector`, `not_indexed`, `groups_required`, `groups_mismatch`, `too_many_groups`, `limit_exceeded` | no |
| **401** | `bad_key` (no), `unknown_caller` (register again) | no, changed |
| **403** | `right_required` (`details.right`), `caller_not_allowed`, `review_forbidden` | no |
| **404** | `not_found`, `namespace_not_found`, `branch_not_found`, `snapshot_not_found`, `no_route` | no |
| **405** | `method_not_allowed` | no |
| **409** | `already_exists`, `version_changed`, `merge_conflict`, `branch_has_children`, `request_id_reused`, `request_expired`, `base_too_old` (not applied. Read the records again and decide: repeating an old write with a newer `base` could bring back purged data), `purged` (touches a record purged after `base`) | changed |
| **410** | `snapshot_expired`, `export_expired` | changed |
| **413** | `too_large` | no |
| **415** | `bad_content_type` | no |
| **422** | `rule_violation` | no |
| **429** | `slow_down`: writes come faster than they can be folded | same |
| **500** | `internal`, `damaged_object` | same, no |
| **503** | `not_ready`, `shutting_down`, `overloaded`, `not_writer` (`details.node`), `storage_unavailable`, `permissions_stale`, `behind` (`min_seq` isn't reached yet), `outcome_unknown` | same |
| **504** | `deadline_exceeded` | same |

- **A connection reset counts as `503`:** repeat the same bytes. That is safe for every request here, because each one that changes something has a `request_id`.
- Wait between retries: `Retry-After` if present, else 100 ms, doubling up to 5 s, with some randomness.
- `refused_after_crash` (500, no) means this exact request stopped the engine twice. It isn't run again.
- Errors never reveal hidden records. The one exception is a refused write: `unique` and `already_exists` can hint that a hidden record holds that value.

## 15. Limits

| What | Limit |
|---|---|
| Request body | 8 MiB |
| Operations or lines per write | 10,000 |
| Text of one passage | 1 MiB |
| Properties per record, aliases per entity | 256, 256 |
| Vector dimensions, vectors per `MultiVector` | 4,096, 1,024 |
| Non-zero values in a sparse vector | 4,096 |
| Query text | 8 KiB |
| Groups per caller, per ACL | 1,000, 10,000 |
| Results per search | 1,000 |
| Query deadline | 30 s |

The limits of the storage design are in [section 13 of the architecture](architecture.md#13-limits).
