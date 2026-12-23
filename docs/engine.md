# Working on the engine

How the code is laid out, built and tested. The [architecture](architecture.md) says what it must do, and the [HTTP API](api.md) what clients see.

> **Status (2026-12-23):** the shared types and interfaces exist, and the areas are being built on them. The file format isn't frozen.

## Set up

Needs Linux x86-64 or arm64, or an Apple Silicon Mac, with Clang 16 or newer.

```sh
tools/install-blood.sh                  # Blood 0.0.19, into ~/.blood
export PATH="$HOME/.blood/bin:$PATH"
blood pkg fetch                         # once per clone, and after package.lock changes
tools/check.sh                          # check everything, then run every test
tools/check.sh engine/core              # check everything, test one package
```

**There is no CI.** Before you merge into `main`, merge the newest `main` into your branch, run `tools/check.sh` without arguments, and merge only if it passes.

While editing, `blood test engine/core` is faster. **Before you trust a result, use `tools/check.sh`:** ordinary rebuilds in this compiler version can keep running old code ([B1](../spikes/02-blood-server/BLOOD-FINDINGS.md)).

- For the language, run `blood guide` and `blood guide list`. The [skill](https://github.com/anomalyco/blood/blob/v0.0.19/skills/blood/SKILL.md) in Blood's repository is a good summary.
- After adding a dependency, run `blood pkg lock` and commit `package.lock`. If a merge conflicts there, take either side and run it again.
- `blood lint` also reports on downloaded packages. Look only at lines that start with `engine/`.

## Layout

One package per area, in `engine/<area>`, with package name and namespace `norma.<area>`.

| Directory | Contents | May use |
|---|---|---|
| `engine/core` | Shared types, contracts and services | Nothing |
| `engine/host` | The real clock and randomness | Clock, randomness |
| `engine/store` | S3 client, simulated bucket, block cache | Network, files |
| `engine/writer` | Commits, failover, `fast` log, request IDs | Files |
| `engine/lifecycle` | Clean-up, purge, branches, snapshots, merges | |
| `engine/lifecycle-model` | Models of purge, clean-up, backups and approvals, with planted bugs | |
| `engine/vector` | Clusters, codes, rescoring, cluster jobs | Threads |
| `engine/text` | Words, sparse vectors, filters, MaxSim | |
| `engine/graph` | Expansion, chains, PageRank | |
| `engine/ontology` | Schema compiler, rules, OWL and RDF import. See [ontology.md](ontology.md) | |
| `engine/ontology-tool` | Command line: import, check and compare schema files | Files |
| `engine/permissions` | Table of access lists, permission parts and their cache, commands that change them | |
| `engine/query` | Snapshots, planner, fusion, shard coordinator | Threads |
| `engine/api` | HTTP and JSON | Network |
| `engine/worker` | Jobs: folding, compaction, splits, resharding. Record parts. The link between engine and worker process | Network, files, for that link |
| `engine/supervisor` | Restarts the other processes | Processes |
| `engine/app` | The program: roles and wiring | Everything |
| `engine/verify` | Reference model, simulator and whole-system tests. Results are in [verification.md](verification.md) | |
| `sdk/`, `web/`, `bench/` | SDKs, web interface, benchmarks | |

Each `package.blood` lists its capabilities, so the compiler refuses an index that opens a file. A minimal one:

```blood
Package {
    name: "norma.vector"
    version: "0.1.0"
    caps: []
    deps: [Dep { name: "norma.core", source: .Path { path: "../core" } }]
    test_deps: [Dep { name: "verify", source: .Blood }]
}
```

`Grant`s for packages such as `http` go in `workspace.blood`.

## Shared types

All in `engine/core`, namespace `norma.core`.

| File | Contents |
|---|---|
| `ids.blood` | Record, cluster, commit and type numbers. Public IDs and their text form |
| `object.blood` | Object names, references, sections, and the checksummed envelope |
| `record.blood` | Records, write operations, and the rows that a commit carries |
| `root.blood`, `manifest.blood` | The root and the snapshot manifest |
| `reach.blood` | Lists everything a root reaches, from stored bytes |
| `limits.blood` | Limits, codecs and tunable settings |
| `record_set.blood` | Record sets |
| `acls.blood`, `today.blood`, `scope.blood` | Access lists per record, what today's lists ask of an older snapshot, and the `Scope` check |
| `fault.blood` | The error codes of the API |
| `timer.blood` | Clock and randomness, simulated clock, deadlines |
| `store_api.blood` | The object storage effect |
| `area_api.blood` | What the areas offer each other |
| `graph_api.blood` | One hop over relations, and the `GraphIndex` service |
| `jobs_api.blood` | Background jobs, as the writer sees them |
| `lifecycle_api.blood` | `PurgeSet`, and what clean-up, purges and merge reviews offer |

`engine/core` belongs to everyone. Change it in a small pull request of its own, and merge that before the code that needs it.

## Rules

1. **Talk to other areas through services** in `area_api.blood`. Implement yours as the layer `Live`, for example `layer norma.core.VectorIndex.Live`. Name the ones you need in `needs`, and don't depend on their packages. Tests can then use fakes, and `engine/app` wires the real ones. There are three exceptions, all plain functions: the ontology's rule check, which the writer and merges call; the graph steps of `norma.graph`, which the query engine calls with its shards; and the access list functions of `norma.permissions`, which the writer, worker and text areas call.
2. **Every effect is a service:** `ObjectStore`, `Timer` for time and randomness, `std.sys.Fs` for files and `std.sys.Net` for sockets. The last two have simulated versions in the standard library. Never use `std.sys.Clock` or `std.sys.Random` directly, because each simulated node needs its own.
3. **State machines advance one step at a time.** Keep the state of the writer, reader, worker and deleter in an ordinary value with a function that takes one step. Loops and tasks go in a thin outer shell. A test can then stop a node anywhere.
4. **Results take a `Seen`, never a bare record number.** Only the check in `engine/core/scope.blood` can make one, so scoring an unchecked record doesn't compile. Ask `scope.folded(rec)` for a row in a folded part, `scope.fresh(rec)` for a row in the tail, `scope.step(…)` along a relation, and `scope.node(rec)` where result filters don't count. Do it before you score, count or follow anything, and never report a number that includes unchecked records, not even in `explain`.
5. **Never trust stored bytes.** Decoders return `Damaged`. A trap ends the whole process, so check every length and index that comes from a file, the network or a client.
6. **Call `deadline.check()?` once per block** in every scan.
7. **Name the codec in your blocks** and read tunable numbers from `Settings`, so that a gate can change them without a new format.

## Contracts

Blood gives us four kinds of checking. Use the strongest that fits:

| Tool | What it does | Use it for |
|---|---|---|
| Refined types: `type U48 = u64 where self <= …` | Checked when made and when decoded. Wrap one in a struct before putting it in `Vec` or `Option`, or the compiler refuses the derives | Numbers with a range |
| `requires`, `ensures` | **Checked while running, and not proved.** A broken one traps | Mistakes of the caller. Never for outside input |
| `verify.property`, `verify.compare` | Random input, shrunk to a small failure | Codecs, sets, and fast code against a simple version |
| `verify.spec(…).explore` | Every state of a small model | Protocols and concurrent jobs. Plant bugs with `verify.breaks`, to show that the model can fail |

## Compiler notes

Beyond the [findings of the spikes](../spikes/02-blood-server/BLOOD-FINDINGS.md):

- `bind.Pack` encodes a struct by position, and refuses bytes that it wouldn't have written. It has no form for `[u8; 16]`, so use two `u64`. Changing a stored struct changes the format.
- Inside `Type.method`, a call to `decode(…)` finds `Type.decode` first. Give free functions other names.
- A `requires` clause may only call functions that can't trap, and a service operation can't have `needs`.
- `s[a..b]` borrows. Write `.clone()` to keep it.
