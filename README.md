<h1 align="center">NormaDB</h1>

<p align="center">
  <strong>The evidence store for answers that have to be right.</strong><br>
  <sub>Tritemporal · Authority-aware retrieval · Replayable to the byte · Object-storage native</sub>
</p>

<p align="center">
  <a href="#how-to-use-it">Quickstart</a> &nbsp;·&nbsp;
  <a href="sdk/rust/README.md">Rust</a> &nbsp;·&nbsp;
  <a href="sdk/python/README.md">Python</a> &nbsp;·&nbsp;
  <a href="sdk/typescript/README.md">TypeScript</a> &nbsp;·&nbsp;
  <a href="packs">Domain Packs</a> &nbsp;·&nbsp;
  <a href="ARCHITECTURE.md">Architecture</a>
</p>

<hr>

NormaDB is a knowledge and evidence database for domains where a wrong answer
has a cost: law, medicine, regulation and audited operations. You store
authorities and claims (statutes, judgments, drug labels, guidelines,
policies) with their full history. Your search app or AI agent asks for
evidence, and NormaDB returns only what was in force, published and approved
at the moment you ask about, with the context a reader must see attached, and
a record that replays the same answer byte for byte later.

A vector database returns similar chunks and leaves the rest to a prompt.
NormaDB enforces time, authority and context in the database itself.

## Capabilities

| Capability | What it gives you |
|---|---|
| **Three time axes** | Valid time, assertion time and transaction time are separate. A query pinned to a date and a publication cutoff never sees a later amendment, retraction or overruling. |
| **Authority and review** | Tiers, review rules and access labels gate every query stage. Only facts in the requested review state and scope are eligible. |
| **Mandatory context** | Definitions, exceptions, warnings and negative treatment (overruled, questioned) are attached by the database, not by a prompt. |
| **Hybrid retrieval** | Vector, full-text (BM25) and graph search in one query, fused deterministically, with bounded reads on heavily cited nodes. |
| **Replayable audit** | Every answer comes with an audit record. The same request against the same commit returns the same bytes on any hardware. |
| **Open data on object storage** | Canonical data is Parquet on a local disk or S3-compatible storage. Query nodes are stateless, and DuckDB or Polars can read the files directly. |
| **Domain Packs** | A domain's kinds, rules, analyzers and ranking are a declarative TOML file. Law and medicine run on the same kernel. |

## Use cases

| Use case | What NormaDB answers |
|---|---|
| **Legal research** | What did this statute say on a given date, and is this case still good law? |
| **Clinical decision support** | What does the approved label say, with every boxed warning for the substance attached? |
| **Regulatory compliance** | Which rule applied to us on that date, as published at the time? |
| **Grounding AI agents** | Evidence an agent can cite, filtered by review state and permissions, and replayable in an audit. |

## How to use it

NormaDB runs as one server, `normad`, with a JSON API and typed clients for
Rust, Python and TypeScript. You bring the embeddings; the server runs no
models.

**1. Build and create a database** from a Domain Pack (the
[legal](packs/legal.pack.toml) and [clinical](packs/clinical.pack.toml) packs
are included):

```sh
cargo build --release -p normad
./target/release/normad init --storage file:///tmp/ny-law --pack packs/legal.pack.toml
```

**2. Serve it** with a static token file, `tokens.toml`:

```toml
[[tokens]]
token = "dev-admin-token"
principal = "me"
principal_class = "human"
databases = ["*"]
permissions = ["read", "write", "review", "admin", "erase", "audit"]
```

```sh
./target/release/normad serve --listen 127.0.0.1:8080 \
    --db ny-law=file:///tmp/ny-law --auth-file tokens.toml
```

**3. Write and query** with an SDK, here Python (`pip install ./sdk/python`):

```python
from normadb import ChangeSet, NormaClient, chunk_paragraphs

db = NormaClient("http://127.0.0.1:8080", token="dev-admin-token").database("ny-law")

text = "Termination without notice is void unless the employee agreed to it in writing."
cs = ChangeSet(producer="statute-extractor", producer_version="1.0")
cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
cs.version(
    "/us/ny/lab/s201",
    variant="en",
    text=text,
    valid_from="2019-01-01",
    asserted_at="2018-11-20",
    tier="machine",
    source="https://gazette.example/201",
    passages=chunk_paragraphs(text),
)
out = db.mutate(cs)

snap = db.at(
    tx=out.tx,
    as_of="2024-03-01",
    assertion_cutoff="2024-05-01",
    lifecycle=["proposed", "verified"],
)
pack = snap.query("termination without notice")
for item in pack.items:
    print(item.node.uri, item.version.tier, item.version.lifecycle)

assert db.replay(pack.audit_record()).match
```

It prints `/us/ny/lab/s201 machine proposed`. Reads return only `verified`
versions by default, and nobody has reviewed this extraction yet, so the view
asks for `proposed` ones too.

Each SDK README ([Rust](sdk/rust/README.md), [Python](sdk/python/README.md),
[TypeScript](sdk/typescript/README.md)) has a complete example. Check and
maintain a database offline with `normad verify`, `normad compact` and
`normad gc`.

## What NormaDB is not

No branches or merges: history is one linear log. No general reasoning or
open-world inference. No row-level transactions. No embedded models or
plugins. No queries across databases.

## Status

v0.1 is implemented: the engine, the `normad` server, `memory://`, `file://`
and `s3://` storage, a conformance oracle, benchmarks and three SDKs. On-disk
formats are pre-v1 and not yet declared stable; see
[docs/semantics.md](docs/semantics.md#5-compatibility--versioning).

## Documentation

| Where | For |
|---|---|
| [Architecture](ARCHITECTURE.md) | End goals, module map and data flows |
| [Semantics & guarantees](docs/semantics.md) | Tritemporal model, core concepts and system guarantees |
| [Design laws](docs/laws.md) | Whole-system laws and gate matrix |
| [CODE_RULES.md](CODE_RULES.md) | Implementation design laws |
| [SDKs](sdk) | Rust, Python and TypeScript clients, each with its own README |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Setup, checks and pull request rules |
| [.github/SECURITY.md](.github/SECURITY.md) | Reporting a vulnerability privately |

## License

[Apache-2.0](LICENSE).
