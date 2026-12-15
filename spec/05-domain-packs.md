# 05. Domain Packs

A Domain Pack is a TOML document declaring a domain's nodes and edges, the
rules its data must obey, and how its queries rank and attach context. It
contains **data only** (no expressions, scripts or code); every rule is
chosen from a fixed menu defined here. Parsers, extractors, agents and typed
SDKs belong to clients. Two complete examples are in [packs/](../packs/).

## 1. Identity and hashing

```toml
[pack]
id = "legal"
version = "1.0.0"
description = "Legislation and case law"
normadb = "0.1"
```

- `id` and `version` (semantic version) identify the pack.
- The **pack hash** is the SHA-256 of the RFC 8785 canonical JSON of the
  parsed document; comments and formatting do not affect it.
- A pack is stored at `packs/<pack_hash>.toml`. Every manifest names the
  pack in force by ID, version, hash and path.
- Names (kinds, tiers, flags, facets, fields, profiles) match
  `[a-z][a-z0-9_]{0,63}`.

## 2. Tiers, principal classes and flags

```toml
[[tier]]
name = "machine"
rank = 10

[[tier]]
name = "reviewed"
rank = 20

[[principal_class]]
name = "human"

[[principal_class]]
name = "model"

[[flag]]
name = "disputed"
bit = 8
```

- Tiers are ordered by `rank` (`u8`). A rank is never reused or changed.
- Flag bits 8 to 31 are available. `reverify_needed` (bit 0) is built in.

## 3. Node kinds

```toml
[[node_kind]]
name = "section"
class = "authority"        # authority | claim | entity | container
authority = 80             # 0..65535; higher outranks lower
supersession = true        # default true; resolution sets and K9
assertion = "optional"     # optional | required; default optional
text = "required"          # required | optional | none
```

- `authority` is the level used in ranking and in the graph priority order.
- `supersession = true` gives each version key of the kind a resolution set
  ([01](01-data-model.md) §5.6), subject to K9, and allows void versions.
  With `false`, every covering version is effective and void versions are
  rejected (K15).
- `assertion = "required"` makes a known `asserted_at` mandatory for
  versions of the kind (K8), checked on new versions and on state changes
  that modify `asserted_at`; rollbacks and unrelated edits of existing
  undated rows still succeed after a pack is tightened.
- `text = "required"` does not apply to void versions (K15).

```toml
[assertion]
label = "published_at"     # display only
```

The optional `label` (name rule of §1) is a display name for clients only;
requests, responses and canonical files always use `asserted_at`.

## 4. Edge kinds

```toml
[[edge_kind]]
name = "overrules"
id = 12                    # u16; permanent
from = ["judgment"]        # node kinds, or "class:<class>"
to = ["judgment"]
negative = true            # weakens or overrides its target
category = 0               # 0..63; bit in the negative-treatment mask
evidence = "required"      # required | optional
assertion = "optional"     # optional | required; default optional
acyclic = false
```

- `id` is the ordinal stored in graph entries. It never changes.
- `assertion = "required"`: as for node kinds (§3), for edges of the kind.
- `negative` edges produce treatment blocks and pruning hints
  ([04](04-indexes.md) §7). `category` groups negative kinds, for example
  "overruled" versus "questioned".
- `severity` (0 to 255) is supplied by the client. The pack may document it
  with `severity_labels = { "255" = "overruled" }`; the kernel only compares
  the numbers.

## 5. Graph priority order

```toml
[graph]
priority = ["verified_first", "negative_first", "severity_desc",
            "authority_desc", "valid_from_desc"]
```

Entries in every adjacency slice are sorted by this tuple, built from:

| Component | Order |
|---|---|
| `verified_first` | `verified` before every other lifecycle state |
| `tier_desc` | Higher tier rank first |
| `negative_first` | Negative edge kinds first |
| `kind` | Ascending edge kind `id` |
| `severity_desc` | Higher severity first |
| `authority_desc` | Higher neighbour authority first |
| `valid_from_desc`, `valid_from_asc` | By start of validity |
| `asserted_at_desc`, `asserted_at_asc` | By assertion day; unknown sorts last in both (`NULLS LAST`) |

The tuple decides what a bounded prefix read returns; edges a query must
never miss should come first.

## 6. Invariants

Checked by the committer on every commit, in addition to the kernel
invariants. Each is one entry from this menu.

| `type` | Parameters | Rule |
|---|---|---|
| `acyclic` | `edge_kinds`, `max_depth` (default 16) | Adding an edge of these kinds must not close a cycle of length up to `max_depth + 1` |
| `authority_order` | `edge_kind`, `relation` (`src_lt_dst`, `src_le_dst`, `src_ge_dst`, `src_gt_dst`) | The authority levels of the endpoints satisfy the relation |
| `cardinality` | `edge_kind`, `direction`, `max`, `scope` (`any_day` or `ever`) | A node has at most `max` verified edges of this kind |
| `edge_valid_within` | `edge_kind`, `endpoint` (`src`, `dst`, `both`) | The edge's valid interval lies within the hull `[min, max)` of the days on which a non-void verified version of the endpoint is effective at unbounded cutoff |
| `required_edge` | `node_kind`, `edge_kind`, `direction`, `min` | A version of this kind may become verified only if its node has at least `min` such verified edges |
| `required_attr` | `node_kind` or `edge_kind`, `keys` | The listed attributes are present and non-empty |
| `unique_attr` | `node_kind`, `key`, `within` (`scope` or `database`) | No two nodes share the attribute value |

```toml
[[invariant]]
type = "authority_order"
edge_kind = "implements"
relation = "src_lt_dst"
```

`acyclic` is bounded: it excludes short cycles through each new edge, not
every cycle in the graph. Invariants apply to commits made while the pack is
active; activating a stricter pack does not revalidate existing data
(`normad check` reports existing violations).

## 7. Commit triggers

A trigger sets a flag on the one-hop neighbourhood of a change: "when this
happens, those things need another look".

```toml
[[trigger]]
name = "amendment_reopens_interpretations"
event = "edge_verified"        # see below
edge_kind = "amends"
anchor = "dst"                 # the amended node
select = { edge_kind = "interprets", direction = "in",
           when = "started_before_event" }
target = "edges"               # edges | far_versions
set_flag = "reverify_needed"
max_targets = 1000000
```

| Field | Values |
|---|---|
| `event` | `edge_verified`, `edge_retracted` (with `edge_kind`); `version_ended`, `version_retracted` (with `node_kind`) |
| `anchor` | For edge events: `src` or `dst`. For version events the anchor is the version's node |
| `select.direction` | `in` or `out`, relative to the anchor |
| `select.when` | `always`; `started_before_event` (the selected edge's `valid_from` is before the event date); `valid_at_event` |
| `target` | `edges`: the selected edges. `far_versions`: the non-void verified versions of their far endpoints that are effective at unbounded cutoff: on the event date for `started_before_event` and `valid_at_event`; with an effective interval ending at `DAY_MAX` for `always` |
| `set_flag` | Any declared flag |

`version_ended` fires when the set of days on which a version that was
verified and non-void before the commit is effective at unbounded cutoff
([01](01-data-model.md) §5.6) shrinks in the commit. The committer inspects
every such version of every version key the commit touches, not only those
whose state rows it writes. Superseding a void version (a re-enactment)
does not fire it. For a kind with `supersession = false` it fires when a
verified version's valid interval shrinks.

The **event date** is the triggering edge's `valid_from`, the first day
removed from an ended version, or the retracted version's `valid_from`.

Rules:

- Triggers run inside the commit that causes them; their effects are part
  of it.
- Triggers reach one hop; their effects never fire other triggers.
- A firing that would exceed `max_targets` rejects the commit.
- A trigger only sets flags, never lifecycle, validity or ACL.

## 8. Review rules

```toml
[[review_rule]]
entity = "version"             # version | edge | mention
kinds = ["section"]            # node kinds or edge kinds; omit for all
tier = "expert"                # the tier being granted; omit for all
min_approvals = 2
distinct_principals = true
allowed_classes = ["human"]
forbid_self_review = true      # the item's author may not approve
```

A transition into `verified`, or a change of tier, is accepted only if the
approving reviews recorded for the item, in this or earlier commits, satisfy
**every** matching rule; if none matches, one approval by any principal is
required. Any `reject` review made after the item's last state change blocks
verification until the item is resubmitted as a new version or edge.

`forbid_self_review` leaves out approvals by the item's **author**: the
authenticated principal that committed the version, edge or mention, which
the committer records in its `created_by` column ([02](02-storage.md) §5.4,
§5.9, §5.11). `source.producer` is free provenance metadata that a caller
sets on `/mutate`, `/sync` and `/batches`; it never decides who the author
is. Items written before format 3 have no recorded principal (`created_by`
is `null`); for them, and only for them, the author is `source.producer`.

## 9. Facets

```toml
[[facet]]
name = "issuer"
on = "node"                    # node | version
key = "issuer"                 # key in attrs
max_values = 4096
```

A facet turns an attribute into a filter with a bitmap per value. A commit
exceeding `max_values` distinct values is rejected.

## 10. Retrieval configuration

### 10.1 Vector spaces

```toml
[[vector_space]]
name = "default"
dim = 1024
metric = "cosine"              # cosine | dot
clip = "auto"                  # or a positive number
```

`clip = "auto"` means `4 / sqrt(dim)` and requires `metric = "cosine"`.

### 10.2 Analyzers

```toml
[[pattern]]
name = "usc_citation"
regex = '\d+\s+U\.S\.C\.\s+§+\s*\d+[A-Za-z]?(\([A-Za-z0-9]+\))*'
normalize = "collapse_space"   # none | collapse_space | remove_space

[[analyzer]]
name = "en_stem"
tokenizer = "unicode_v1"
atomic = ["usc_citation"]
filters = ["lowercase_v1", "en_porter2_v1"]
```

An analyzer is a tokenizer, optional atomic patterns and a list of filters
from the **built-in registry**. Registry entries are frozen: a named entry's
behaviour never changes; a change ships under a new name. Registry:

| Name | Kind | Behaviour |
|---|---|---|
| `unicode_v1` | Tokenizer | Word boundaries of UAX #29, Unicode 16.0; tokens with no letter or digit are dropped |
| `whitespace_v1` | Tokenizer | Split on Unicode white space |
| `cjk_bigram_v1` | Tokenizer | Overlapping bigrams over Han, Kana and Hangul runs; `unicode_v1` between runs (below) |
| `lowercase_v1` | Filter | Unicode simple case folding |
| `nfkc_v1` | Filter | NFKC normalisation, Unicode 16.0 |
| `strip_marks_v1` | Filter | Remove combining marks after NFD |
| `ascii_fold_v1` | Filter | Fold Latin letters with diacritics to ASCII |
| `ar_normalize_v1` | Filter | Unify alef, yeh and teh marbuta forms; remove tatweel and short vowels |
| `ar_light10_v1` | Filter | Light10 Arabic stemmer |
| `en_porter2_v1`, `fr_snowball_v1`, `de_snowball_v1`, `es_snowball_v1` | Filter | Snowball stemmers, frozen at the registry's reference vectors |
| `da_snowball_v1`, `no_snowball_v1`, `sv_snowball_v1`, `fi_snowball_v1` | Filter | Snowball Danish, Norwegian (Bokmål), Swedish and Finnish stemmers, frozen at the registry's reference vectors |

`ar_light10_v1` applies the Light10 rules (Larkey, Ballesteros and Connell)
as Lucene's `ArabicStemmer` does, and is meant to follow `ar_normalize_v1`.
It is aggressive by design: the `ون` of `قانون` is stripped as if it were a
plural suffix, so `بالقانون` stems to `قان`.

Snowball stemmers expect lowercase input, so they follow `lowercase_v1` (and
usually `nfkc_v1`). The Nordic stemmers read `æ`, `ø`, `å`, `ä` and `ö` as
letters of their alphabets; folding them first (`ascii_fold_v1`,
`strip_marks_v1`) changes the stems.

`cjk_bigram_v1` splits text into extended grapheme clusters (UAX #29,
Unicode 16.0). A cluster is **CJK** when its first character lies in one of
these fixed ranges: Han (U+2E80–2FDF radicals, U+3005–3007, U+3021–3029,
U+3038–303C, U+3400–4DBF, U+4E00–9FFF, U+F900–FAFF, U+20000–2FFFD,
U+30000–3FFFD), Kana (U+3031–3035, U+3041–3096, U+309D–309F, U+30A1–30FA,
U+30FC–30FF, U+31F0–31FF, U+FF66–FF9D, U+1AFF0–1B16F) and Hangul
(U+1100–11FF, U+3131–318E, U+A960–A97F, U+AC00–D7A3, U+D7B0–D7FF,
U+FFA0–FFDC). Combining marks and the halfwidth voiced sound marks stay in
their base's cluster. A maximal run of CJK clusters emits overlapping
bigrams `c0c1, c1c2, …` in order, or its single cluster when the run has
one, so one-character terms still match. Every stretch between runs,
including CJK punctuation such as `、。「」（），；・`, is tokenized exactly
as `unicode_v1`, so Latin words and numbers never merge with CJK:
`第12条 GDPR` → `第`, `12`, `条`, `GDPR`; `東京都` → `東京`, `京都`. The
tokenizer does not normalise: a pack that wants fullwidth and halfwidth
forms unified declares `filters = ["nfkc_v1", "lowercase_v1"]`, which
turns `ＡＢＣ１２３` into `abc123` and `ｶﾀｶﾅ` into `カタ`, `タカ`, `カナ`.
There is no dictionary segmentation.

**Atomic patterns** are matched against the text before tokenization. Each
match becomes one token, not split or filtered further except by its
`normalize` rule, so a statutory citation, drug code or vulnerability
identifier is indexed as a unit. Patterns use RE2 syntax with leftmost-first
matching, no flags other than case-insensitivity, at most 1,024 bytes.
Every registry entry's exact behaviour is fixed by test vectors
([09](09-determinism.md) §9).

### 10.3 Lexical fields

```toml
[[lexical_field]]
name = "body_stem"
source = "passage"             # passage | title
analyzer = "en_stem"
analyzer_by_variant = { ar = "ar_stem", fr = "fr_stem" }
boost = 100

[bm25]
k1_milli = 1200
b_milli = 750
```

Each field is one lexical sidecar. A query is analyzed with the same
analyzer as the field; `analyzer_by_variant` selects by the version's
variant at index time and by the query's `lang` at query time.

### 10.4 Ranking

```toml
[rerank]
rrf_k = 60
vector_weight = 1
lexical_weight = 1

[[rerank.authority]]
level = 100
bonus = 6000000

[[rerank.recency]]
max_age_days = 365
bonus = 1000000

[[rerank.flag]]
flag = "reverify_needed"
penalty = 2000000

[rerank.negative]
penalty = 0
```

All values are integers; the formula is in [06](06-query.md) §5. For scale,
the best rank in one channel contributes about 70,400,000 and the gap
between ranks 1 and 2 is about 1,130,000.

### 10.5 Closure profiles

```toml
[[closure_profile]]
name = "default"
max_nodes = 40
negative_per_seed = 3

[[closure_profile.rule]]
name = "definitions"
seed_kinds = ["section"]
steps = [{ edge_kind = "uses_term", direction = "out" },
         { edge_kind = "defined_by", direction = "out" }]
limit = 5
required = true
excerpt = "target_span"        # target_span | first_passage | full
```

A rule has one or two steps. `required = true` makes the attached context
mandatory: packed with its candidate or reported as omitted, never silently
dropped. Semantics are in [06](06-query.md) §6.

## 11. Changing a pack

A `pack` commit activates a new pack version. Changes fall into three
classes:

| Class | Examples | Effect |
|---|---|---|
| **Online** | Add a node kind, edge kind, tier, flag or principal class; add or change invariants, triggers, review rules, closure profiles, ranking weights; change a kind's `assertion` or the `[assertion]` label | Applies from the commit |
| **Layout** | Change the graph priority tuple, an analyzer, a lexical field, a vector `clip`, an authority level, an edge kind's `negative` or `category`; add or remove a facet | Increments `layout_epoch`; sidecars are rebuilt |
| **Forbidden** | Remove or rename anything in use; change an edge kind `id`, a tier `rank`, a flag `bit`, a node kind's `class` or `supersession`, a vector space's `dim` or `metric` | Rejected |

A `supersession` flip is forbidden even when the kind has no stored
versions: the classifier sees only the two packs, and a flip would change
which existing versions are effective and whether void versions are legal.

A layout change is atomic. The maintainer first rebuilds every sidecar of
every live segment from canonical data under the new epoch, at new paths
(the epoch is in every container header, so all are rewritten), together
with each segment's zone map and lexical statistics. The `pack` commit then
switches the pack, the epoch, every sidecar reference and the lexical
statistics in one manifest, and rewrites every live state patch under the
new pack and epoch. Old-epoch files stay readable by commits that name
them. Readers never see sidecars of mixed epochs.

## 12. Validation

The committer rejects a pack that:

- fails the schema in this document;
- names an unknown registry entry;
- declares more than 65,535 kinds, 64 negative categories, 24 pack flags or
  8 vector spaces;
- has a closure rule with more than two steps or a trigger with more than
  one hop;
- has a pattern that is not valid RE2 or exceeds the size limit.
