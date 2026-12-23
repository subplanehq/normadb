# Spike 07: object storage commits

**Date:** 2026-12-23

**Status:** partial. The protocol is designed and tested in simulation. Nothing has run against a real bucket.

**Question:** are commits to object storage fast and safe enough to be the default?

**Setup:** Blood 0.0.19 on an i5-10500T. Code, [design](../../spikes/07-object-commits/DESIGN.md) and [raw results](../../spikes/07-object-commits/results/) are in `spikes/07-object-commits`. Commands are at the end of the design.

## The protocol

Each namespace has one small **head** object. Every commit overwrites it with a conditional write (`If-Match`), and that write is the only atomic point. Small batches travel inside the head and cost one request. Large ones are uploaded first and cost two.

- **Takeover:** a new writer raises the epoch in the head. That changes the head's ETag, so every later write from the old writer fails.
- **Lost replies:** any reply except `200` counts as unknown. The writer reads the head to find out, and repeats the identical write if nothing changed.
- **Retries:** each write carries an ID that is stored in the same commit. Retries too old to check are refused, never applied.
- **Clean-up:** an unused object is deleted only if it comes from an older epoch or the current writer retired it. Age is never a reason.

## Result

| Pass mark | Verdict |
|---|---|
| No confirmed `durable` write is lost and none is applied twice | **Held in simulation.** Real bucket not tested |
| A replaced writer can never commit | **Held in simulation.** Real bucket not tested |
| p99 commit latency under 500 ms from the same region | **Not measured** |
| The TLS proxy adds under 2 ms at p99 | **Not measured** |

These are bounded and random tests, not a proof.

All results below come from cold builds (`BLOOD_QUERY_V2_COLD=1`, old build outputs deleted), because Blood 0.0.19 rebuilds can run old code.

| Test | Extent | Broken rules |
|---|---|---|
| Random schedules with 3 nodes, 10 requests and 700 steps | Seeds 0 to 999,999. They include 1.27M crashes, 2.45M takeovers and 699K head writes that were applied but whose reply never reached the writer | 0 |
| A crash at every step of a fixed script | 384 runs | 0 |
| Model checker, 2 writers and 2 requests | All 2,057,502 states with up to 3 boots and 3 data objects, and all 525,489 with 4 boots and 1 object | 0 |
| 16 deliberate protocol mistakes, 5,000 seeds each | Rarest: 3 seeds in 5,000 | All 16 caught |
| 5 deliberate mistakes in the model | | All 5 caught |
| Request signing against AWS's published examples | 4 of 4 S3 examples and 32 of 38 general cases. The other 6 expect path clean-up, which S3 forbids | 0 |

The tests found three flaws in the first design, now fixed: two new writers could replace each other forever, a confirmed `fast` write could be refused later, and a slow recovery could raise a false alarm.

### Estimate, not a measurement

This uses [Turbopuffer's published S3 write latency](https://turbopuffer.com/docs/architecture) (p50 100 ms, p99 195 ms) and AWS prices of [$0.005](https://aws.amazon.com/s3/pricing/) (Standard) and [$0.00113](https://aws.amazon.com/blogs/aws/up-to-85-price-reductions-for-amazon-s3-express-one-zone/) (Express One Zone) per 1,000 writes. Costs are for one namespace that is written to all month, before storage and Express's per-GB charges.

| Commit interval | Small batch p50 / p99 | Large batch p50 / p99 | Standard, small / large | Express, small / large |
|---|---|---|---|---|
| 100 ms | 159 / 284 ms | 294 / 447 ms | $114 / $245 | $26 / $55 |
| 250 ms | 229 / 392 ms | 333 / 519 ms | $52 / $104 | $12 / $23 |
| 500 ms | 354 / 626 ms | 459 / 749 ms | $26 / $52 | $6 / $12 |
| 1 s | 604 / 1,109 ms | 708 / 1,227 ms | $13 / $26 | $3 / $6 |

The target looks reachable at 100 ms, but large batches have little room. The estimate leaves out the proxy, throttling, retries and body size. It also assumes that large batches upload while the previous commit finishes, which the simulation doesn't cover. AWS promises single-digit millisecond access for Express but publishes no p99, so its latency is not estimated.

## Decision (provisional)

- **Protocol:** the single head with an epoch, as designed.
- **Default write mode:** keep `durable`, with a commit interval of about 100 ms. An idle namespace commits at once.
- **Replicated log:** doesn't look necessary for a 500 ms target. It would be needed if confirmed writes must survive a node loss *and* return in a few milliseconds. It can be added in front of this protocol later.
- **`fast` needs a more honest description.** Its writes can be lost when a writer is *replaced*, not only when its node is lost.

## Rejected

- **Numbered log files** (as in Delta, SlateDB and Turbopuffer): large batches need only one request, but a paused writer can reuse a number that clean-up has freed. [SlateDB documents this](https://github.com/slatedb/slatedb/blob/main/rfcs/0026-garbage-collector-boundary.md), and our model checker found it too. It is the fallback if large batches are too slow.
- **A lease with plain overwrites:** a paused writer can overwrite newer data.
- **An external coordinator:** safe, but a second system to run.

## Reopen if

- A real bucket misses 500 ms at p99, or behaves differently from its documentation
- Google Cloud Storage must be supported at full speed. It allows [one write per second per object](https://cloud.google.com/storage/quotas)
- Spike 4 gives branches or shards their own heads while they share segments. Clean-up is only safe when it can see everything that uses a segment

## To finish

A bucket with credentials, a machine in the same region, a spending limit and a TLS proxy. Then build the HTTP half of the client and measure latency at each interval. Repeat the paused writer and lost reply tests, and check how the bucket handles rapid overwrites of one object, `409`, and late requests.
