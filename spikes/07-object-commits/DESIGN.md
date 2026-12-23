# Commit protocol for object storage

Design under test in spike 7. It is a protocol, not engine code. Provider facts and links are in [Provider facts](#provider-facts).

## In one paragraph

Each namespace has one small object, the **head**. Every change to the namespace is one conditional overwrite of the head (`PUT` with `If-Match: <ETag>`). Everything else is written once, under a name that is never reused, before the head refers to it. The head carries the writer's **epoch**. A new writer takes over by overwriting the head with a higher epoch, which changes the ETag, so every conditional write the old writer has sent or will send fails.

## Objects

| Object | Name | Written | Deleted |
|---|---|---|---|
| Head | `<ns>/head` | Created with `If-None-Match: *`, then only with `If-Match` | Never. Dropping a namespace writes a tombstone |
| Data: large batches, segments, manifests | `<ns>/d/<epoch>/<nonce>/<n>` | Once, with `If-None-Match: *` | By clean-up |

The head holds:

- `epoch`, and `owner`, the writer's random nonce
- `seq`, which rises by one per head write, and `commit`, a random ID for this write
- `manifest`: name, length and checksum of the current manifest. Its contents are opaque here
- `tail`: batches newer than the manifest, either inline or as references to data objects
- `floor`: the oldest `seq` for which request IDs are still remembered
- `retired`: data objects this epoch has stopped using

## Commit

1. Collect requests until the interval or the size limit is reached. One head write is in flight at a time, so requests that arrive meanwhile form the next batch.
2. Drop requests whose ID is already committed, and confirm them. Refuse requests older than `floor`. If a head that raises `floor` is in flight, the new `floor` already applies.
3. **Small batch:** put it inline in the new head. **Large batch:** upload it as a data object and wait for success. The next batch may upload while the current head write is in flight.
4. Overwrite the head with `If-Match`. **This is the atomic point.**
5. On `200`, confirm every request in the batch.

A small batch costs one `PUT`, and a large one costs two in sequence. Folding the tail into a new manifest is the same commit with different contents.

## Replies that don't settle the outcome

Any reply to a head write other than `200` is treated as unknown: a timeout, `5xx`, `409`, and also `412`, because an HTTP library or proxy may have retried a write that had already succeeded. The writer then reads the head from the origin, never from a cache:

| The head shows | Meaning | Action |
|---|---|---|
| My `commit` ID | It was applied | Confirm |
| The ETag I based the write on | **Not decided.** The request may still land | Send the identical bytes with the same `If-Match` again |
| Anything else | Someone took over | Stop. Confirm nothing more. Clients retry with the new writer |

While a write is unresolved, the writer starts no other head write and never tells a client that the write failed.

A data `PUT` that returns `412` means that our own earlier attempt landed, since the name is unique to it. That counts as success.

## Request IDs

A client gives each write a random ID and `base`, a committed `seq` it has seen. It sends both unchanged on every retry.

- The ID is stored inside the batch, so the write and the memory of it commit together.
- IDs committed after `floor` are remembered. `floor` moves only as part of a commit, and never past the `base` of a confirmed `fast` write that isn't uploaded yet.
- A request with `base < floor` is refused as **expired, outcome unknown**. It is never applied.

This needs no clock. A write can only commit after its `base`, so if `base >= floor` its ID is still remembered.

## Takeover and recovery

1. Read the head. If there is none, create it with `If-None-Match: *`.
2. Overwrite it with `epoch + 1`, a new `owner` and otherwise the same contents. Resolve lost replies as above. If the head changed but its epoch didn't, start again from the new head. **If another claimant has raised the epoch, stop.**
3. Only then load the state, from the head that this write was based on. Check lengths and checksums.
4. If an object is missing, read the head again. A changed head means that someone else took over and cleaned up, so stop. An unchanged head means real data loss, so raise an alarm.
5. Rebuild the request ID table, then accept writes.

Leases and health checks may decide *when* to take over. Safety never depends on them.

## Clean-up

A data object may be deleted when a read of the head shows that both are true:

- the head doesn't reach it
- its epoch is lower than the head's, **or** it is listed in `retired`

The read may even be old: once an object meets the rule, it meets it forever. An older epoch can never commit again, so its unreachable objects stay unreachable. An unreferenced object of the *current* epoch may be about to be committed by a slow writer, so it is never touched, however old it is. No age limit is needed for safety.

The rule depends on one promise: **a writer only adds references to objects that it created in its current epoch.** Compaction workers use names that the writer gave them, and their output is thrown away if the writer is replaced.

Readers of an old snapshot can find an object gone. They get `404`, never wrong data, and restart from a fresh head. A grace period makes that rare. Snapshots that must stay readable have to be reachable from the head.

## Guarantees

| Mode | Confirmed when | Promise |
|---|---|---|
| `durable` | The head write is known to be applied | The write survives the loss of any or all NormaDB nodes. It is applied once, and every later commit contains it. It is as durable as the bucket |
| `fast` | The write is synced to the local disk, and the writer confirmed its epoch less than `L` ago | It is lost if the node's disk is lost **or the writer is replaced** before the upload. After a takeover, the old writer may go on confirming for up to `L` plus any pause between its check and its reply |

- `L` is measured from when the confirming request was **sent**, not from when its reply arrived.
- A restarted node replays its local log only if nobody took over in between. Otherwise it reports those writes. They can be imported later with their original IDs and `base`.
- `fast` stops confirming when the upload lag passes a set limit.

A replaced writer can still answer reads from its old snapshot. A read that must see the latest commit has to check the head's ETag (one `GET` with `If-None-Match`).

## Invariants

1. The head's `seq` rises by exactly one per head write, and its epoch never falls.
2. After epoch `e` appears in the head, no write from a lower epoch changes it.
3. Every object the head reaches exists, with the stated length and checksum.
4. Committed data only grows: each head's contents start with the previous head's contents.
5. No request ID is applied twice.
6. Every confirmed `durable` write is in the head's contents, from then on.
7. Clean-up never deletes an object that the current head, or any later one, reaches.
8. A confirmed `fast` write is committed, on a surviving local disk, reported, or on a lost disk. It never disappears silently.
9. No `fast` write is confirmed more than `L` after its writer was replaced (not counting a pause between check and reply).
10. Once faults stop, every request is confirmed or refused as expired, and no unreachable object from an older epoch remains.

## Flaws found on paper

These were in the first sketch and were fixed before any code was written.

| # | Flaw | Fix |
|---|---|---|
| P1 | **Clean-up by age deletes a slow writer's data.** It uploads, pauses past the limit, then commits a reference to a deleted object. No takeover happened, so nothing stops it | Decide by epoch and reachability, not age |
| P2 | `412` was read as "I lost". After a hidden retry it can mean "I won" | Read the head on any reply except `200` |
| P3 | After a timeout, an unchanged head was read as "my write failed". It can still land later | Undecided until the ETag changes. Send the same bytes again |
| P4 | S3's ETag is often a hash of the contents, so equal heads have equal ETags and a stale `If-Match` could match again | `seq` and `commit` make every head unique |
| P5 | Forgetting old request IDs allows a very late retry to be applied again | `base` and `floor` |
| P6 | A replaced writer kept confirming `fast` writes that would never be uploaded | Confirm only within `L` of a proven epoch |
| P7 | Starting `L` when the reply arrives overstates it by the round trip | Start it when the request is sent |
| P8 | Loading state before claiming the epoch misses commits made in between | Claim first, and load from the claimed head |
| P9 | A takeover that adopts unfinished uploads from the old epoch races with clean-up | Never adopt them |

## Flaws found by running it

The simulation or the model checker found these in the design above as first written. The text now includes the fixes.

| # | Flaw | Found by | Fix |
|---|---|---|---|
| S1 | **Two claimants could duel forever.** Each saw that the other had won and claimed again, so neither served | Model checker: the state space never ended | A claimant that lost to a higher epoch stops |
| S2 | **A confirmed `fast` write could vanish.** It was accepted against the old `floor` while a fold that raised `floor` was in flight, then refused as expired | Seed 393 of the first long run | Check new requests against the `floor` in flight |
| S3 | A slow recovery read a missing object as data loss, although another writer had taken over and cleaned up | Seed 632 | Read the head again before raising an alarm |

A third way to lose a `fast` write, a fold that raises `floor` past the base of a write still on the local disk, was found while writing the code.

Seed numbers belong to the code at that time. The seeds shift when the code changes.

## Alternatives

| Option | How it commits | Why not |
|---|---|---|
| **B. Numbered log** (Delta, SlateDB, Turbopuffer) | Create `log/<n+1>` with `If-None-Match: *` | The strongest alternative. Large batches also need only one `PUT`, and the log itself holds no growing object. But create-if-absent protects only names that *exist*: once clean-up deletes slot `n`, a paused writer can create it again and believe it committed. SlateDB describes this bug in [RFC 0026](https://github.com/slatedb/slatedb/blob/main/rfcs/0026-garbage-collector-boundary.md) and adds a boundary file, checked after each write. Fencing needs an extra slot write, and recovery has to find the end of the log |
| **C. Lease and plain overwrite** | The lease holder overwrites the manifest | Unsafe. A paused writer wakes up after its lease expired and overwrites the new state |
| **D. External coordinator** (WarpStream, Iceberg with a catalog) | A database or consensus service orders commits | Safe, but it adds a second system to run. NormaDB is a single binary |
| **E. Replicated log** | A majority of nodes sync the write | Adds speed, at the price of three nodes and network traffic between zones. It can sit in front of this protocol later without changing it |

Large batches are where B wins: they cost us one extra `PUT` in latency. If a real bucket shows that this breaks the target, the head can hold a short run of numbered slots, with the boundary check kept in the head.

## What this needs from spike 4

1. The manifest is an immutable document with a name, length and checksum. This protocol never looks inside it.
2. Something can list every data object that a manifest reaches. Clean-up needs this.
3. **Every root is reachable from the head that clean-up reads**: branches, retained snapshots and shards that share segments. Adding or removing a root is a commit to that same head. If branches have separate heads and writers, a segment could be deleted in one while another starts to refer to it.
4. A new root may only point to something that is already reachable at that commit.
5. Names carry the epoch of the writer that created them. With one writer per branch, they also carry the branch.
6. Request IDs stay readable after a batch is folded into segments, until `floor` passes them.

## How it was tested

| File | What it is |
|---|---|
| `store.blood` | The simulated object store |
| `protocol.blood` | The protocol as a state machine, with 16 deliberate mistakes that can be switched on |
| `sim.blood` | Network, clients, crashes, clean-up and the checker |
| `mistakes.blood` | The mistakes, the rule each must break, and the crash sweep |
| `model.blood` | The core for `pkg/verify`, and a model of alternative B |
| `sigv4.blood` | The request signer |
| `estimate.py` | Latency and cost estimate from published numbers |

```sh
export BLOOD_QUERY_V2_COLD=1                   # rebuilds can run old code without it
~/.blood/bin/blood test                        # about 10 s
./build.sh && S=~/.cache/normadb-spikes/07/sim
$S seeds 0 1000000 700                       # first seed, count, steps
$S mutants 5000 500                          # seeds, steps
$S crashes
$S model 3 3 20000000                        # boots, data objects, state limit
```

**The simulated store models:** atomic conditional writes with `200`, `412` and `404`; `409` and `5xx`; range reads; strongly consistent reads and lists; ETags computed from the contents; requests that are delayed, dropped, duplicated or land after their sender crashed; replies lost after success; errors returned for requests that were applied.

**It doesn't model:** real time and throttling, multipart uploads, lists longer than one page, bucket versioning, expired credentials or clock skew, damaged bodies, bucket policies and lifecycle rules, region failures, or behaviour that differs from the S3 documentation.

**Parts of the design that no test covers:** uploading the next batch while a head write is in flight, importing reported `fast` writes, the upload lag limit, the namespace tombstone, trimming `retired` within one epoch, checking the head's ETag for reads, and every root other than the head itself (branches and snapshots).

## Provider facts

| Fact | Source |
|---|---|
| `If-None-Match: *` and `If-Match` work on `PutObject`, `CompleteMultipartUpload` and `CopyObject`. A failed condition returns `412` | [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) |
| A conflicting concurrent operation returns `409 ConditionalRequestConflict`. After it, fetch the ETag and retry | [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) |
| `If-Match` on a missing object returns `404` | [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) |
| Reads, lists and metadata are strongly consistent after a write, overwrite or delete | [Consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel) |
| Directory buckets (Express One Zone) use random ETags, not MD5 | [Directory bucket differences](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-differences.html) |
| Google Cloud Storage allows one write per second to the same object name. A single head would cap commits at 1 per second there. We found no such limit published for S3 | [Quotas](https://cloud.google.com/storage/quotas) |
| Turbopuffer commits by adding WAL files, at most 1 per second per namespace | [Architecture](https://turbopuffer.com/docs/architecture) |
| SlateDB raises a writer epoch in the manifest, then fences with an empty log object | [RFC 0001](https://github.com/slatedb/slatedb/blob/main/rfcs/0001-manifest.md) |
| Delta commits by adding the next numbered log file, and records `appId` and `version` to make retries safe | [Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) |
| Iceberg swaps one metadata file for another atomically, through a catalog or a rename | [Iceberg spec](https://iceberg.apache.org/spec/) |
| WarpStream writes data to object storage and orders it in a separate replicated metadata store | [Architecture](https://docs.warpstream.com/warpstream/overview/architecture) |
