# 01. Data model

The logical model. Physical tables are in [02](02-storage.md).

## 1. Database

A database has a `db_id` (UUID v4, fixed at creation), one manifest log, one
active Domain Pack and its own ID spaces. A tenant or corpus is one database;
nothing is shared between databases.

## 2. Identifiers

### 2.1 Permanent identifiers

| Identifier | Type | Assigned by | Meaning |
|---|---|---|---|
| `NodeId` | `u32` | Committer | A node |
| `VersionId` | `u64` | Committer | A version of a node |
| `EdgeId` | `u64` | Committer | An edge |
| `MentionId` | `u64` | Committer | A mention |
| `ReviewId` | `u64` | Committer | A review record |
| `AclSetId` | `u32` | Committer | A distinct ACL set |
| `Tx` | `u64` | Committer | A commit |

- IDs start at 1; zero is never a valid ID.
- IDs are monotonic within a database and **never reused**, including after
  rollback or erasure. Gaps are permitted.
- IDs are stable across compaction and every commit.

### 2.2 Segment-local ordinals

`VersionOrd`, `PassageOrd`, `EdgeOrd` and `BlockOrd` are `u32` positions
within one segment ([02](02-storage.md) §4.1). Sidecars address rows by
ordinal. Ordinals change at compaction and MUST NOT appear in any API
response, log or `EvidencePack`.

### 2.3 URIs

Every node has one canonical URI and any number of aliases.

- A URI is UTF-8, at most 1024 bytes, with no ASCII control characters or
  spaces. URIs are compared byte for byte and never normalised.
- A URI, canonical or alias, resolves to at most one node and is never
  reassigned to a different node.

The URI is the recommended join key for external systems; `NodeId` is the
join key inside one database.

## 3. Nodes

| Field | Type | Mutable | Notes |
|---|---|---|---|
| `node_id` | `NodeId` | No | |
| `uri` | string | No | Canonical URI |
| `kind` | string | No | A node kind declared by the pack |
| `scope` | string | No | Scope path, for example `us/ny`; empty means global |
| `attrs` | map<string, string> | No | Free-form; keys declared as facets are indexed |
| `created_tx` | `Tx` | No | |

`kind` and `scope` are part of identity. To reclassify an entity, create a
new node and redirect the old one (§9.2).

**Node classes.** Each node kind belongs to one class, declared by the pack:

| Class | Meaning | Example |
|---|---|---|
| `authority` | A source that carries weight by itself | Statute section, regulation, judgment, drug label |
| `claim` | An assertion extracted from sources | A holding, a contraindication, a control requirement |
| `entity` | Something referred to | A court, a drug substance, an organisation, a defined term |
| `container` | A grouping with no text of its own | A code, a title, a chapter |

A non-void (§5.7) `claim` version MUST carry at least one evidence span.

**Scope** is a `/`-separated path. Scope `a/b` is *under* `a`. A query
restricted to `a` matches scope `a` and every scope under it.

## 4. Versions

| Field | Type | Notes |
|---|---|---|
| `version_id` | `VersionId` | |
| `node_id` | `NodeId` | |
| `variant` | string | Distinguishes parallel versions, for example a language tag; empty if unused |
| `title` | string, optional | A heading or label |
| `text` | string | Verbatim UTF-8; may be empty for `container` nodes |
| `text_sha256` | 32 bytes | SHA-256 of the UTF-8 bytes of `text` |
| `attrs` | map<string, string> | Free-form; facet keys are indexed |
| `evidence` | list<span> | Spans in other versions that support this one; required for `claim` nodes |
| `void` | bool | `true` for a void version (§5.7) |
| `source` | struct | Provenance (§10) |
| `created_tx` | `Tx` | |

- No field changes after commit (G-IMMUTABLE).
- `text` is stored exactly as supplied, never normalised, trimmed or
  re-encoded; search analysis works on a copy. It is at most 64 MiB.
- `(node_id, variant)` is the **version key**. All versions of one key are
  alternative states of the same thing over time.

## 5. State and time

### 5.1 State

The mutable facts about a version, edge, node or mention are its **state**,
recorded as append-only **state rows**, one per change.

Version and edge state:

| Field | Type | Notes |
|---|---|---|
| `tx` | `Tx` | The commit that set this state |
| `valid_from` | `Day` | Inclusive |
| `valid_to` | `Day` | Exclusive |
| `asserted_at` | `Day`, optional | Assertion day (§5.5); absent means unknown |
| `end_asserted_at` | `Day`, optional | Edges only: when the end became known (§5.8) |
| `lifecycle` | enum | §7 |
| `tier` | string | A verification tier declared by the pack |
| `flags` | `u32` bit set | §7.3 |
| `acl_set_id` | `AclSetId` | §8 |
| `correction` | string, optional | Note justifying a correction of time coordinates (§5.9) |
| `batch_id` | string | The batch that made the change |

The state of an item **at commit T** is its state row with the greatest
`tx ≤ T`. An item with no such row does not exist at `T`.

### 5.2 Valid time

- `Day` is an `i32` count of days since 1970-01-01, proleptic Gregorian.
  Valid time has day granularity; other calendars are converted by the
  client. The reference implementation converts between days and civil
  dates with Howard Hinnant's era-based `days_from_civil` and
  `civil_from_days` (400-year eras, years starting on 1 March).
- `DAY_MIN` (`i32::MIN`) means "unknown or unbounded start"; `DAY_MAX`
  (`i32::MAX`) means "still valid".
- A valid interval is half-open, `valid_from ≤ d < valid_to`, and
  `valid_from < valid_to` MUST hold.

### 5.3 Transaction time

- Each commit has a `Tx` and a `committed_at` timestamp (µs since the Unix
  epoch, UTC), non-decreasing along the log.
- A read pins a `Tx`, or names a timestamp that resolves to the last commit
  with `committed_at` at or before it.

### 5.4 Tritemporal resolution

A read context is `(T, D, A, labels, L)`: a commit, a day, an assertion
cutoff (a day, or unbounded), a label set and a lifecycle filter. A day
**passes the cutoff** when the cutoff is unbounded, or the day is known and
`≤ A`. An unknown day passes only an unbounded cutoff.

A version `v` is **eligible** when, for its state at `T`:

1. `v` is effective at `(T, D, A)` (§5.6);
2. `v` is not void (§5.7);
3. `lifecycle ∈ L`;
4. the caller's labels satisfy `acl_set_id` (§8);
5. `v` has not been erased (§11) or withdrawn by a rollback
   ([03](03-commits.md) §10) at or before `T`.

An edge is eligible when it covers `(D, A)` (§5.8) and conditions 3 to 5
hold for its own state. An edge is **traversable** only when it is eligible
and its far endpoint has at least one eligible version or is a `container`
or `entity` node.

With an unbounded cutoff and no `asserted_at` set anywhere, these rules
reduce to valid-time plus transaction-time resolution:
`valid_from ≤ D < valid_to` on the state at `T`.

### 5.5 Assertion time

- `asserted_at` is a `Day` or **unknown**. It is state, like `valid_from`
  and `valid_to`: a wrong date is fixed by a state change recorded in `tx`.
- Unknown is the write default. Nothing is derived (not the commit date,
  not `valid_from`). A pack MAY require a known value per kind
  ([05](05-domain-packs.md) §3, §4; K8).
- The name is always `asserted_at` in requests, responses and canonical
  files; a pack's display label ([05](05-domain-packs.md) §3) is for
  clients only.
- Under a bounded cutoff an item with unknown `asserted_at` is not eligible.

### 5.6 Supersession

Versions are append-only in valid time. A version asserted later does not
truncate an earlier one; it **supersedes** it where the two overlap.

For a version key of a kind with `supersession = true`
([05](05-domain-packs.md) §3), the **resolution set** at `T` is every
version of the key whose state at `T` is `verified` and that is not
withdrawn by a rollback (`verified && !withdrawn`). Erased versions stay in
the set, so erasing an amendment does not revive its predecessor. A
resolution set holds at most 4,096 members.

- `w` **supersedes** `v` on day `D` when both cover `D`
  (`valid_from ≤ D < valid_to`) and `w.asserted_at > v.asserted_at`.
- A member `v` is **effective** at `(T, D, A)` when it covers `D`, its
  `asserted_at` passes the cutoff, and no member whose `asserted_at` passes
  the cutoff supersedes it on `D`.
- A version outside the resolution set (`proposed`, `rejected`,
  `retracted`) is effective when it covers `D` and its `asserted_at` passes
  the cutoff. It supersedes nothing and nothing supersedes it.
- Supersession ignores ACL labels and tiers (§8.2).

K9 (§12) makes supersession total: two members whose valid intervals
overlap both have a known `asserted_at`, on different days. Hence:

- At most one version of a version key is effective at any `(T, D, A)`.
  There is no tie-break; ingestion order never decides a result.
- An undated member overlaps no other member. Without assertion days, an
  amendment closes the old version's `valid_to` and adds the new version
  starting on that day.
- Two overlapping members asserted on the same day are rejected; the client
  merges or reorders them.
- Because erased versions stay in the set, a replacement for an erased
  version over an overlapping interval with the same `asserted_at`, or with
  either undated, violates K9. Retract a version before erasing it if its
  interval must be reused.

Kinds with `supersession = false` have no resolution set: every covering
version whose `asserted_at` passes the cutoff is effective, K9 does not
apply, and there are no void versions, so closing a version's `valid_to` is
a correction (§5.9) and applies at every cutoff. This is a limit of v0.1.

The days on which a member is superseded are summarised by derived
**shadow records** ([04](04-indexes.md) §4.1), a pure function of the
canonical state rows at a commit.

### 5.7 Void versions

A **void version** asserts that its version key has no content over its
valid interval: a repeal, an annulment or a suspension.

- `void` is immutable. A void version has empty text and no passages,
  vectors or evidence spans (K15). It carries state like any version and
  joins the resolution set.
- It supersedes earlier members by §5.6 and is itself never eligible: never
  a candidate, never attached, never an eligible version of a far endpoint.
- It is allowed only for kinds with `supersession = true`.
- The builder keeps whatever content a client sends with a void version, so
  content on a void version is rejected by the committer under K15, never
  silently dropped.

A suspension is a void version over the suspension window; afterwards the
earlier version is effective again with no further write. A re-enactment is
a later non-void version over the void interval.

### 5.8 Edge time

Edges have no version key and no supersession. Their state carries two
assertion days:

- `asserted_at`: when the relation was asserted;
- `end_asserted_at`: when the end of the relation became known; absent when
  the end was part of the original assertion or the edge is open (K14).

An edge **covers** `(D, A)` when `valid_from ≤ D`, its `asserted_at` passes
the cutoff, and either `D < valid_to` or `end_asserted_at` is known and
after `A`. With an unbounded cutoff this is `valid_from ≤ D < valid_to`.

Only one `(valid_to, end_asserted_at)` pair is stored. An end moved a second
time by a later real-world event is not represented exactly; that change is
a correction (§5.9). This is a limit of v0.1.

### 5.9 Changing time coordinates

`valid_from`, `valid_to`, `asserted_at` and `end_asserted_at` change by
ordinary state changes, which MAY carry a `correction` note stored on the
new state row.

For an item whose previous `asserted_at` is known, a change to any of these
fields is a **correction** and requires a non-empty note (K13). Exception:
an open edge (`valid_to = DAY_MAX`, no `end_asserted_at`) may be given a
finite `valid_to` without a note, once, when `end_asserted_at` is supplied
in the same change and `valid_from` and `asserted_at` are unchanged.

Undated items change freely, so they need no notes and an assertion day can
be backfilled later. Corrections appear in the change log as `op = correct`
([03](03-commits.md) §9).

## 6. Passages, spans and edges

### 6.1 Spans

A span is `(version_id, byte_start, byte_len)` over the UTF-8 bytes of the
version's text. `byte_start` and `byte_start + byte_len` MUST fall on
character boundaries within the text. Text is immutable, so a span is a
permanent, exact citation.

### 6.2 Passages

A passage is a span indexed for retrieval.

| Field | Type | Notes |
|---|---|---|
| `version_id` | `VersionId` | |
| `seq` | `u32` | 0-based order within the version |
| `byte_start`, `byte_len` | `u32` | The span |

- A version has zero or more passages; they MAY overlap and need not cover
  the text.
- A passage has at most one vector per vector space. A vector is given with
  its passage or, from format 3, added later for a passage that has no
  vector in that space yet (for a new embedding model); an existing vector
  is never replaced or removed except by erasure.
- Passages are chosen by the client; NormaDB does not chunk text.
- A passage inherits the state of its version.

### 6.3 Edges

An edge is a typed, directed relation from a source node to a target.

| Field | Type | Notes |
|---|---|---|
| `edge_id` | `EdgeId` | |
| `kind` | string | An edge kind declared by the pack |
| `src_node` | `NodeId` | |
| `dst_node` | `NodeId`, optional | Exactly one of `dst_node`, `dst_mention` is set |
| `dst_mention` | `MentionId`, optional | The target is resolved through equivalence (§9) |
| `severity` | `u8` | 0 to 255; meaning declared per edge kind |
| `evidence` | span, optional | The excerpt that supports the edge |
| `target_span` | span, optional | The part of the target the edge refers to |
| `attrs` | map<string, string> | |
| `created_tx` | `Tx` | |

These fields are immutable; validity, lifecycle, tier, flags and ACL are
state (§5.1). The pack declares per edge kind whether `evidence` is
required, whether the kind is `negative` (it weakens or overrides its
target), and which closure rules use it.

## 7. Lifecycle

### 7.1 States

| State | Code | Meaning |
|---|---|---|
| `proposed` | 0 | Submitted, not yet accepted |
| `verified` | 1 | Accepted under the pack's review rules |
| `rejected` | 2 | Reviewed and refused; terminal |
| `retracted` | 3 | Was verified, then withdrawn; terminal |

Allowed transitions:

```
proposed --> verified --> retracted
    |
    +------> rejected
```

A `verified` item may also change `tier`. Every transition into `verified`
and every tier change is checked against the pack's review rules
([05](05-domain-packs.md) §8). A rejected or retracted item is corrected by
submitting a new version or edge. A query's default lifecycle filter is
`{verified}`.

### 7.2 Tiers

A tier is a named verification level, declared and ordered by the pack, for
example `machine < reviewed < expert`. One database holds facts of
different assurance; a query may set `min_tier`.

### 7.3 Flags

| Bit | Name | Set by |
|---|---|---|
| 0 | `reverify_needed` | Commit triggers ([05](05-domain-packs.md) §7) |
| 1–7 | Reserved | |
| 8–31 | Declared by the pack | Clients and triggers |

Flags never change eligibility. They are reported in the `EvidencePack`, and
`reverify_needed` sets `verification_required`.

### 7.4 Review records

A review is an immutable record that a principal judged an item.

| Field | Type |
|---|---|
| `review_id` | `ReviewId` |
| `target_type` | `version`, `edge` or `mention` |
| `target_id` | `u64` |
| `principal` | string: the reviewer's identity |
| `principal_class` | string: declared by the pack, for example `human`, `model`, `automated` |
| `verdict` | `approve` or `reject` |
| `tier` | string, when approving |
| `note` | string, optional |
| `tx` | `Tx` |

The principal is the writer's authenticated identity ([08](08-api.md) §3).
The kernel does not verify signatures in v0.1.

## 8. Permissions

### 8.1 Labels and ACL sets

- A **label** is a string `namespace:value`, at most 256 bytes. `public` is
  reserved; every caller holds it.
- An **ACL set** is a pair `(allow, deny)` of label sets; `allow` MUST NOT be
  empty, and the two sets together hold at most 4,096 labels.
- A caller with labels `C` **satisfies** an ACL set when `allow ∩ C ≠ ∅` and
  `deny ∩ C = ∅`. `deny` implements ethical walls.

Each distinct `(allow, deny)` pair is stored once under an `AclSetId` and is
never modified; changing a row's permissions is a state change to a
different `AclSetId`.

### 8.2 Where ACLs apply

Versions and edges carry an ACL set in their state. Nodes do not: a node
with no eligible version is invisible. URIs are identifiers, not secrets,
but an API MUST NOT confirm that a URI exists to a caller who can see no
version of it.

Supersession (§5.6) ignores ACL sets. A version superseded by one the caller
cannot see is not eligible for that caller, and nothing about the
superseding version is returned. The caller can therefore infer a hidden
successor, as a closed `valid_to` already reveals.

### 8.3 What ACLs do not protect

ACL sets are enforced by `normad`, not by storage. Anyone with object-store
credentials can read every canonical file.

## 9. Mentions and equivalence

### 9.1 Mentions

A mention is an immutable record that a span of text refers to some entity.

| Field | Type |
|---|---|
| `mention_id` | `MentionId` |
| `span` | span |
| `surface` | string: the text as written |
| `expected_kind` | string, optional |
| `created_tx` | `Tx` |

Extractors anchor edges to mentions when the target is unresolved or
uncertain. The edge row never changes; the resolution does.

**Mention state:**

| Field | Type |
|---|---|
| `tx` | `Tx` |
| `node_id` | `NodeId`, optional: the resolved node |
| `lifecycle` | enum (§7.1) |
| `confidence` | `u16`: basis points, 0 to 10,000 |

An edge with `dst_mention` is traversable only when the mention's state at
`T` has a `node_id` and a lifecycle in the read context's filter.

### 9.2 Node redirects

Two nodes found to be the same entity are merged by a **redirect**: a node
state row with `redirect_to` set to the survivor.

| Field | Type |
|---|---|
| `tx` | `Tx` |
| `redirect_to` | `NodeId`, optional |

- Redirects MUST NOT form a cycle. Chains resolve to the final node.
- A redirected node keeps its ID, URI, versions and edges. Queries present
  the survivor's identity and treat the redirected node's edges as the
  survivor's.
- A split is a later state row that clears `redirect_to`.

Merges and splits never rewrite canonical edge or version rows; they are
reversible and recorded in state history.

## 10. Provenance

Every version, edge and mention carries an immutable `source`:

| Field | Type | Notes |
|---|---|---|
| `uri` | string | Where the content came from |
| `locator` | string, optional | Page, paragraph or selector within the source |
| `retrieved_at` | timestamp, optional | |
| `sha256` | 32 bytes, optional | Hash of the source artefact |
| `producer` | string | The extractor or person that produced the record |
| `producer_version` | string, optional | |

`source` is set by the writer and is free metadata. Separately, from format
3 the committer records on every new version, edge and mention the
authenticated principal that committed it (`created_by`,
[02](02-storage.md) §5.4); review rules compare reviewers with it
([05](05-domain-packs.md) §8).

## 11. Erasure

Erasure permanently removes content for a legal or privacy obligation. It
is the only operation that destroys canonical data.

- Erasing a version removes its text, passages, vectors and mentions. Its
  `version_id`, `node_id` and state history remain, with an erasure record,
  so references do not dangle.
- Erasing an edge removes its attributes and spans.
- Erasing a node (`node`) also erases every version of it, every edge
  incident to it (as source, destination node, or through a destination
  mention resolved to it) and every mention resolved to it or found in one
  of its versions; the erase commit records one erasure row per item. The
  node keeps its `node_id` (D21) and `kind`. Its URI becomes
  `urn:normadb:erased:<node_id>`, its aliases stop resolving and its
  attributes are emptied.
- Erasing a node's attributes (`node_attrs`) empties them and touches
  nothing else.
- Every erased item also loses its `source.uri`, `source.locator` and
  `source.sha256` (the URI becomes `urn:normadb:erased`), the `correction`
  and `state_note` of its state rows, and the principal and note of its
  reviews. Change logs lose the URIs of erased nodes, and staged inputs of
  batches that wrote erased items are deleted. With `changelog_uris =
  false`, change logs never record URIs at all.
- Erasure takes effect for readers at the erasing commit and is made
  physical by compaction ([07](07-maintenance.md) §5). It overrides pins
  and retention (D28); no setting lets a pin keep erased bytes.
- An erased version keeps its state and stays in its resolution set
  (§5.6): it is never eligible, but it still supersedes.

## 12. Kernel invariants

The committer enforces these on every commit, in every domain. Pack
invariants are additional ([05](05-domain-packs.md) §6).

| # | Invariant |
|---|---|
| K1 | Every URI resolves to at most one node |
| K2 | IDs are never reused; references name existing items. A vector names a passage of its own segment or, for a version the segment does not hold, an existing passage of a live, non-void version that has no vector in that space |
| K3 | Committed versions, edges, mentions and reviews are never modified |
| K4 | `text_sha256` matches `text`; spans lie within text on character boundaries |
| K5 | `valid_from < valid_to` |
| K6 | A state row's `tx` is the committing `Tx` |
| K7 | Lifecycle transitions follow §7.1 and the pack's review rules |
| K8 | Kinds, tiers, flags, facets and vector spaces are declared by the active pack. An item of a kind with `assertion = "required"` has a known `asserted_at`; checked on new items and on state changes that modify `asserted_at` (not checked on rollback commits) |
| K9 | Two members of one resolution set (§5.6) whose valid intervals overlap both have a known `asserted_at`, and the two days differ. A resolution set holds at most 4,096 members |
| K10 | Vectors are finite, have the declared dimension and, for cosine spaces, unit norm within 10⁻³ |
| K11 | Redirects are acyclic |
| K12 | A `claim` version has at least one evidence span, unless it is void |
| K13 | For an item whose previous `asserted_at` is known, `valid_from`, `valid_to`, `asserted_at` and (for edges) `end_asserted_at` change only when the new state row carries a non-empty `correction`, except for closing an open edge (§5.9). Not checked on rollback commits |
| K14 | `end_asserted_at` is absent when `valid_to = DAY_MAX`, and is not before `asserted_at` when both are known |
| K15 | A void version has empty text, no passages, no vectors and no evidence, and its kind has `supersession = true`. K12 and the pack's `text = "required"` do not apply to it |

A reference to an unknown item is reported once, as K2; every other check
skips it. K4 also skips spans into erased or withdrawn versions, whose text
is gone with them.
