# Spike 02: Blood server

**Date:** 2026-12-23

**Question:** can Blood 0.0.19 run a fast, stable, multi-core database server?

**Short answer:** it is fast enough. Blood scans at the speed of C, and a server survived two minutes of load and abuse with no wrong answer. Long-term stability is **not proven**: the 8-hour soak has not been run. The largest risks are Blood's open compiler bugs, and that one trap stops the whole process.

## Setup

- **Hardware:** i5-10500T (6 cores, 12 threads), 15 GB RAM, Linux 7.0.10.
- **Compilers:** Blood 0.0.19 release build; gcc 16.1 and clang 22.1 with `-O3 -march=x86-64-v3`.
- **Data:** random 1024-dimension `u8` vectors from a fixed seed: 1 GB for scans, 64 MB and 1 MB for the server. All of it was in the page cache.
- **Scan runs:** exclusive CPU lock, five interleaved rounds, one worker per physical core (CPUs 0 to 5). Runs with over 0.3 cores of outside load were left out. Tables show medians.
- **Commands:** `bench.py scan OUT`, `bench.py http OUT` and `soak.sh 120` in `spikes/02-blood-server`. Raw results are in `results/`.

## Result

| Pass mark | Verdict | Measured here |
|---|---|---|
| Throughput within 1.5× of C | **Pass** for scans and the search server | Scans: between 6% faster and 3% slower than gcc. Server, 64 MB per search, 12 and 48 connections: C is 1.17× and 1.04× faster. |
| Six cores give at least 4.5× one core, unless memory bandwidth also limits C | **Pass**, narrowly | Eight queries per pass: 4.54× with memory maps, 4.97× with positioned reads. One query: 2.1× and 3.1×, almost the same as C, because memory bandwidth is the limit. |
| Memory stays flat, no crashes, no corrupted results | **Not measured** for 8 hours | Two-minute run: 133,901 answers, all equal to C's. Memory stayed at 3.8 MB. 1,481 broken requests caused no failure. |
| Every blocker has a workaround in pure Blood | **Pass** for the blockers found | See [the findings](../../spikes/02-blood-server/BLOOD-FINDINGS.md). Traps can't be contained inside the process, so that workaround needs a supervisor. |

**Scan speed in GB/s, Blood / gcc:**

| Cores | Map, 1 query | Read, 1 query | Map, 8 queries | Read, 8 queries |
|---|---|---|---|---|
| 1 | 15.2 / 14.9 | 8.7 / 8.7 | 22.7 / 21.7 | 20.3 / 19.4 |
| 2 | 23.4 / 23.8 | 15.7 / 16.1 | 43.4 / 41.8 | 38.3 / 37.6 |
| 4 | 27.5 / 27.8 | 25.9 / 25.9 | 79.2 / 77.3 | 72.6 / 71.9 |
| 6 | 31.5 / 31.8 | 27.4 / 26.9 | 103.3 / 97.9 | 100.7 / 97.9 |

- **The first Blood version was up to 1.6× slower than C.** Bounds checks stayed inside the SIMD loop. Cutting the slices to a fixed length first removed them, and the table shows that version.
- **HTTP overhead, added test:** with only 1 MB per search, C is 2.0× faster at 6 and 12 connections and 1.17× at 48. Blood still answered 35,000 to 80,000 requests per second. The C server does much less checking.
- **Overload, added test:** the server answers 503 above 64 requests in flight, closes connections above 512, and recovers afterwards.
- **Low load:** with one connection the CPU stayed at 800 MHz, so those latencies describe the power settings, not Blood.

**Not run:** the 8-hour soak, data larger than memory, cold reads and direct I/O speed.

## Published by others

- **Memory maps:** once the page cache was full, maps were [2 to 20× slower than direct file I/O](https://www.pdl.cmu.edu/ftp/Database/p13-crotty.pdf) (CIDR 2022). The authors accept maps for read-only data that fits in memory.
- **The other side:** [LMDB's maintainer replies](https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms) that a read-only map avoids the safety problems, and that the paper tested `fio`, not databases. He gives no figures.
- **Reads in parallel matter more than the interface:** [Qdrant measured](https://qdrant.tech/articles/universal-io/) 51 MB/s for both maps and `io_uring` with one cold 4 KiB read at a time, and 595 MB/s for `io_uring` with 16.
- **`io_uring` needs a design built for it:** swapping it in gave [1.06×; a redesigned buffer manager gave 2.05×](https://arxiv.org/abs/2512.04859).
- **Other vector databases differ:** [Milvus](https://milvus.io/docs/mmap.md) offers maps but warns of serious slowdowns when data far exceeds memory. [DiskANN](https://github.com/microsoft/DiskANN/blob/cpp_main/src/linux_aligned_file_reader.cpp) uses direct asynchronous reads.
- **Blood's stability:** we found no published soak result. The [first public release](https://github.com/anomalyco/blood/releases/tag/v0.0.19) came out on 2026-12-22, is labelled early pre-alpha, and had 818 open issues on 2026-12-23. We reproduced four open bugs that `blood check` accepts.

## Decision

- **Use Blood for the engine**, on condition that the soak passes before the design lock.
- **Read files with positioned reads into our own block cache**, on a pool of reader tasks. HTTP handlers can share cached blocks and file handles, but not memory maps. We also keep control of memory, errors and cancellation. The cost is extra copying: 13% at six cores with one query, 3% with eight. Cached blocks avoid that copy.
- **Don't build direct file I/O or `io_uring` now.** Blood can open a file for direct reads, but has no `io_uring` for files. Keep file access behind one interface so either can be added.
- **Structure the engine around Blood's limits:** a scan pool fed by a channel, a cancel check in every block, small import batches, idempotency keys for writes, and a supervisor that restarts the process.

## Rejected

- **Memory maps as the main method:** they are fastest in memory, but handlers can't hold them, and published results show a sharp drop beyond memory.
- **C code for the scan loop:** Blood already matches it.

## Reopen if

- The soak shows memory growth, a crash or a wrong answer.
- Cold reads miss the latency target with enough parallel readers. Then measure direct I/O and `io_uring`.
- A compiler bug has no workaround, or a new Blood release changes these results.
