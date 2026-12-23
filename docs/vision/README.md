# NormaDB vision

**Goal: build the best modern retrieval database.**

NormaDB is an Apache-2.0, single-binary database that stores typed knowledge graphs, vectors and text together, written in pure Blood. It uses the ontology to find better answers, and returns each one with its source, validity and permissions already checked.

> **Status:** design only. Nothing here is built yet. Numbers marked *target* are goals, not measurements.

**Who it is for first:** teams that build search and question answering over their company's own data, and run it on their own servers. A hosted service may follow.

## 1. Principles

1. **Retrieval quality comes first.** Every retrieval feature must improve a published benchmark, or it doesn't ship.
2. **The ontology works at query time.** Types, relations and aliases shape the search. They do more than validate writes.
3. **Permissions apply before ranking**, at every stage and every graph hop.
4. **Results are explainable.** Each one says which searches found it, which path led to it and which source supports it.
5. **Object storage is the long-term store.** On bare metal, customers run an S3-compatible system next to NormaDB. Local disks and memory are caches, apart from the log in `fast` write mode.
6. **Queries make no outside calls.** Clients supply embeddings. The same snapshot, query, settings and permissions return the same results.

## 2. Data model

| Concept | What it holds |
|---|---|
| **Entity** | A typed node with a stable ID, properties and aliases |
| **Relation** | A typed, directed edge with its own properties |
| **Passage** | Text linked to the entities it mentions and the document it came from |
| **Embedding** | A vector on an entity, passage or relation, tagged with its model and version |
| **Fact metadata** | Source, confidence, `valid_from`, `valid_to` and permissions, on any entity, relation or passage |

### Ontology

The schema is a file kept in Git. It declares:

- entity and relation types, with allowed endpoints
- required properties, required links, uniqueness and cardinality
- **type hierarchies**, so a search for `Organization` also finds `Company`
- **inverse relations**, so `employs` and `works_at` are one stored edge
- **chains**, so that a team in a department also counts as part of its division, if a query asks for it
- **relation weights**, which guide graph expansion

Teams can import an existing ontology from OWL or RDF. The importer lists every rule it can't convert.

Hierarchies compile to compact ID sets when the schema is deployed, so they cost little at query time. There is no general reasoner. Rules look at a record and its direct relations, so a rule that must search the graph, such as "no cycles", isn't supported.

**Entity resolution:** exact aliases and external keys resolve automatically. NormaDB suggests likely duplicates, but a client must approve each merge. Merges are recorded and can be undone.

**Time:** commit snapshots answer "what did the database say then?" `valid_from` and `valid_to` are indexed fields that answer "what was true then?" Together they cover the common cases without a separate bi-temporal engine.

## 3. Retrieval

One request runs the whole pipeline against one snapshot.

| Stage | What happens |
|---|---|
| **1. Scope** | Resolve permissions, types, time and metadata filters into a set of allowed IDs |
| **2. Search** | Run dense vector, sparse vector and BM25 searches in parallel inside that set. Exact alias matches also become starting points |
| **3. Expand** | Only if the query asks for it: follow typed relations from the best hits, or from entities the client names |
| **4. Fuse** | Combine vector, text and graph rankings. Reciprocal rank fusion is the default, with optional weights supplied by the client |
| **5. Rescore** | Rescore the best candidates with higher-precision vectors, and optionally with MaxSim |
| **6. Assemble** | Remove duplicates, add parent and linked context, and attach evidence |

### Vector search

- Vectors are grouped into clusters shared by the whole namespace. Clusters split and merge as data changes, so there is no full rebuild.
- Search runs from coarse to fine: 1-bit codes, then 8-bit codes, then optional full-precision vectors.
- New writes are searched exactly until they are indexed, so they are visible immediately.

### Text search

BM25 with field weights, phrase matching and top-k pruning. Tokenization and language rules are part of the schema.

### Graph search

- **Typed expansion:** one or two hops along chosen relations, with a limit per hop so highly connected nodes can't take over.
- **Personalized PageRank:** spreads relevance outward from the search hits to find multi-hop evidence.
- **Hard scope:** limits results to the neighborhood of named entities.

Expansion is off unless a query asks for it. Published studies find that graph methods help multi-hop questions, while plain retrieval often wins on single-hop ones ([evaluation](https://arxiv.org/html/2502.11371v2), [HippoRAG](https://www.arxiv.org/pdf/2405.14831)).

A query can also name the **types of answer** it wants. In [our test](../spikes/01-ontology-value.md), this and the graph brought most of the gain, while relation weights added less.

### Query planner

The planner estimates how many records pass the filters, then chooses:

- **Few:** scan them all exactly. This is simple and loses no recall.
- **Many:** use the vector index, and search more clusters when filters remove too many hits.

`explain` shows the plan, the candidates at each stage and the time spent.

### Release scope

The first release includes every retrieval feature in this document: dense vectors, learned sparse vectors, BM25, filters, typed expansion, personalized PageRank, rank fusion, precise rescoring, MaxSim reranking and evidence.

Learned fusion weights are supported as optional input. Clients train them outside NormaDB. A dedicated multi-vector index is out, unless spike 6 shows that it adds at least 2 points of nDCG@10 over MaxSim reranking.

### How people use it

- **Search API and SDKs:** JSON over HTTP, with Python and TypeScript SDKs.
- **Files:** import and export of JSON Lines, CSV and Parquet.
- **Helpers in the SDK:** one creates embeddings, and one extracts a graph from text. Both use the customer's own AI model. Extracted facts go to a branch for review.
- **Web interface:** explore the graph, see why a result was found, and review and merge branches.

## 4. Permissions

- Tenants never share a namespace.
- Within a namespace, permissions are ID sets applied before vector and text scoring.
- Graph expansion checks the relation and the destination at every hop. A hidden node can't act as a bridge.
- Counts, facets, `explain` and error messages cover only what the caller may see.

**Known limit:** BM25 uses word statistics from the whole namespace, so rankings can reveal a little about hidden documents. A `strict` mode computes them from permitted documents only, at extra cost. It is on by default in namespaces that use permissions. Data that must be fully isolated belongs in its own namespace.

## 5. Storage

```text
writes → log → in-memory index → immutable segments → object storage
                                                          ↓
                               reads ← RAM cache ← NVMe cache
```

### Write modes

| Mode | Confirmed when | If the node is lost |
|---|---|---|
| **`durable`** (default) | The commit is in object storage | No confirmed write is lost |
| **`fast`** | The commit is synced to the local disk | Writes not yet uploaded can be lost. The same is true if the writer is replaced |

`fast` reports how far uploads are behind. Writes are grouped into shared commits in both modes. A replicated log would offer both speed and safety, but isn't in scope, because `durable` should meet its 500 ms target without one. A test on a real bucket must confirm that.

Bare metal is the main deployment, so RustFS and SeaweedFS are the first storage systems we test, then AWS S3. NormaDB checks at startup that the storage handles conditional writes correctly, and refuses it if not. Google Cloud Storage and Cloudflare R2 limit how often one object can be written, so `durable` commits there take a second or more.

### Segments

Each kind of data needs a different order on disk, so each has its own layout. They share record IDs and a snapshot:

| Part | Ordered by |
|---|---|
| Vectors | Cluster |
| Relations | Entity and relation type, in both directions |
| Text postings | Term |
| Filters and permissions | Field and value, as Roaring bitmaps, plus range indexes for numbers and dates |
| Records | Record ID |

A manifest lists the segments in a snapshot. Commits replace it atomically with a conditional write. Segments carry checksums and a format version. The format is documented so other tools can read the data.

Background compaction merges segments and removes deleted records. If it falls too far behind, writes slow down before queries do.

### Branches

A branch is a new manifest that points to existing segments, so creating one copies no data.

- Agents write to a branch, and people or agents review the diff.
- A three-way merge reports conflicts by entity, relation and property.
- **The merged result is validated again**, because two valid branches can combine into an invalid graph.
- Cleanup removes a segment only when no branch or retained snapshot uses it.
- `purge` permanently removes data from every branch and snapshot, for legal deletion requests.

## 6. Scaling

- **Many namespaces:** the main way to scale. Idle ones live only in object storage.
- **Reads:** any number of stateless readers can serve a namespace.
- **Writes:** each namespace has one active writer. A new writer takes a higher epoch in the manifest, which blocks the old one from committing.
- **Large namespaces:** a namespace can be split into shards. Vector and text search shard easily. Each relation is stored on the shard of the entity it leads to, so graph expansion needs one round trip per hop. A namespace has at most 16 shards of about 10M records, all in one zone.

A replacement writer starts from object storage. In `fast` mode, it never silently replays writes left on a failed node. They are reported for recovery instead.

## 7. Pure Blood

The engine, storage format, S3 client, server and command-line tool are all written in Blood. The SDKs, their helpers and the web interface use the languages of their users. NormaDB links no C, C++ or Rust libraries beyond what the Blood runtime itself needs.

### What Blood gives us

- **Speed:** in a small test on one Intel i5-10500T core, Blood was close to C with AVX2. An 8-bit, 1024-dimension dot product took 60 ns in Blood and 63 ns in C. A 1024-bit Hamming distance took 6.7 ns in Blood and 5.7 ns in C. The data fitted in or near CPU cache, so this does not predict full query speed.
- **No garbage collector pauses.**
- **Realistic failure testing:** `SimFs` models power loss, torn writes and full disks. `SimNet` models delays, resets and partitions. Both replay from a seed.
- **Useful packages:** `bitmap` (Roaring), `kmeans`, `graph`, `http` and `verify`. `kv` is a reference for log and recovery design.

### What we must build or work around

| Gap in Blood 0.0.19 | Our plan |
|---|---|
| Pre-alpha, with breaking changes | Pin the compiler. Upgrade only when all tests and benchmarks pass |
| The ownership checker accepts some unsafe programs | Fuzz every parser and run guarded test builds. Don't claim complete memory safety |
| TLS and cryptography are unaudited | Not for production use directly. Until an audit, a separate TLS proxy handles client and object storage traffic |
| No S3 client found | Write one in Blood: signing, conditional writes, range reads, multipart uploads and retries |
| `io_uring` support covers sockets, not files | Start with positioned reads on a thread pool. Add direct file I/O only if profiling shows a need |
| AVX-512 is chosen at build time | Target AVX2 and ARM NEON first. Offer a separate AVX-512 build if it is measurably faster |
| `requires` and `ensures` are runtime checks, not proofs | Check bounds once per block, and use `blood profile --prove` to see which checks remain in hot loops |

`io_uring` file support would need a small Blood package that calls the kernel through `ffi`. It would stay isolated and reviewed, and would still contain no C.

Storage and commit code must take its files, network, clock and randomness as Blood services, so the simulator can replace them.

## 8. How we measure "best"

The benchmark suite is built before the engine. It is public and reproducible.

| Area | Measure |
|---|---|
| **Vector accuracy** | Recall@10 against exact search, with filters passing 100%, 10%, 1% and 0.1% of records |
| **Retrieval quality** | nDCG@10 and Recall@20 on BEIR-style data, evidence recall on multi-hop sets such as MuSiQue, and typed knowledge base retrieval on STaRK |
| **Ontology value** | The same queries with each ontology feature turned off |
| **Speed** | p50, p95 and p99 latency, warm and cold, at fixed recall |
| **Scale** | Queries and writes per second, index delay, and memory and storage per million records |
| **Correctness** | No permission leaks, no lost `durable` writes and no invalid merges in simulation |

Baselines are plain vector search, BM25, plain hybrid search, HelixDB, Omnigraph and, where its terms allow, Turbopuffer. Every system gets the same embeddings, and speed is compared only on equal hardware.

First targets, for 1 million 1024-dimension vectors on one node with a warm cache:

- *Target:* Recall@10 of at least 0.95 at every filter level
- *Target:* p99 under 10 ms for filtered hybrid search without graph expansion
- *Target:* p99 under 25 ms with two-hop expansion
- *Target:* better multi-hop evidence recall than plain hybrid search, with no loss on single-hop questions

## 9. Delivery

NormaDB is built and released as one complete system. There is no reduced first version and no feature is held back for a later one.

**1. Spikes.** Short, disposable experiments settle the decisions that are expensive to reverse. The [spike plan](../spikes/README.md) has the tests and pass marks:

| Spike | Decides |
|---|---|
| Ontology value | Whether typed expansion beats plain hybrid search, and how it affects ranking |
| Blood server | Whether Blood holds up under sustained multi-core load, and what we must work around |
| Vector index | Clustering, code sizes and filter handling |
| Sparse vectors and MaxSim | Storage layout, cost, and whether a multi-vector index is in scope |
| Object storage commits | Default write mode, and whether a replicated log is in scope |
| IDs, snapshots, branches and shards | Record ID scheme, manifest, merge rules and cross-shard expansion |
| Permissions at scale | How permission sets are stored and checked at each hop |

**2. Design lock.** One specification covers the file format, IDs, query language, APIs and every feature. Later changes to it need a written reason.

**3. Full implementation.** All components are built against the locked specification. They still have a dependency order, but that is a work order, not a series of releases.

**4. Release gate.** NormaDB ships when everything passes together:

- The benchmark targets in section 8 are met
- Simulated crashes, failovers and network faults lose no confirmed `durable` write
- Random branch histories never produce an invalid graph
- Permission tests find no leaks
- Sharded results match a single shard in quality
- Backups, restores and migrations work on real data

## 10. Not planned

- **Embedding or language model calls inside the database.** Clients bring vectors, with help from the SDK if they like, and can rerank results themselves.
- **Semantic answer caching.** It is hard to keep correct when permissions and facts change.
- **General OWL reasoning.** Type hierarchies, inverse relations and chains cover the retrieval needs.
- **A graph query language**, such as Cypher or SPARQL. The search API covers the retrieval needs.
- **Reading PDF or Word files, and connectors** to tools such as SharePoint or Slack. Customers bring text.
- **Storage on local disks only, or replication between NormaDB nodes.** Object storage does both jobs.
- **A custom policy language.** Applications map their own rules to permission sets.
- **Token counting.** Results include byte lengths, and tokenizers vary by model.
- **Transactions across namespaces.**

## 11. Position

Based on each project's public documentation in December 2026:

| | Turbopuffer | HelixDB | Omnigraph | **NormaDB (planned)** |
|---|---|---|---|---|
| **License** | Closed service | Apache 2.0 | MIT | Apache 2.0 |
| **Vector and BM25** | Yes | Yes | Yes | Yes |
| **Graph** | No | Yes | Yes | Yes |
| **Object storage** | Yes | Yes | Yes | Yes |
| **Branches** | Namespace branches | Not in its README | Branches with three-way merge | Branches with validated merge |
| **Ontology** | No | Drafted by its Foundry tool | Typed schema checked on writes | Checked on writes and used in ranking |

These features alone don't set NormaDB apart, because HelixDB and Omnigraph already combine graph, vector and text search. NormaDB has to win on:

1. **Measured retrieval quality**, especially on filtered and multi-hop questions
2. **Ontology-aware ranking**, beyond schema validation
3. **Trustworthy results**, with source, validity, path and permissions on each one
4. **Tested correctness**, with storage, failover and merges run through simulated failures

Sources: [Turbopuffer limits](https://turbopuffer.com/docs/limits) and [architecture](https://turbopuffer.com/docs/architecture), [HelixDB](https://github.com/HelixDB/helix-db), [Omnigraph](https://github.com/ModernRelay/omnigraph), [Blood security notes](https://github.com/anomalyco/blood/blob/HEAD/.github/SECURITY.md).
