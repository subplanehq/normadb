# Speed of the permission check

Run on 2026-12-24 with Blood 0.0.19, on a cloud machine with 4 shared cores at 2.3 GHz. One shard of 10M records, one core, objects in memory.

```sh
blood build norma.bench.permissions.main --release -o permissions-bench
./permissions-bench shared   # 200,000 lists, in runs of about 20 records
./permissions-bench limit    # 750,000 lists, the limit in section 13 of the architecture
```

| Step | 200,000 lists | 750,000 lists |
|---|---|---|
| **Permitted set, p99**, caller in 10 groups | 0.06 to 0.07 ms | 0.09 ms |
| 100 groups | 0.17 to 0.21 ms | 0.32 to 0.36 ms |
| **1,000 groups** | 0.58 to 0.88 ms | **1.5 to 2.3 ms** |
| 1,000 groups, most of the largest ones | 0.75 to 0.82 ms | 2.0 to 2.7 ms |
| Listing up to 10,000 permitted records, p99 | under 0.3 ms | under 0.9 ms |
| Checking one random record, mean | 34 to 64 ns | 35 to 46 ns |
| The same for an old snapshot | 35 to 67 ns | 37 to 61 ns |

Permitted sets of 1,000 groups: seven runs at the limit and four with 200,000 lists. The other ranges cover three runs, with 200 callers per run and a flushed CPU cache.

**The mark of 2 ms doesn't hold reliably at the limit.** Three of seven runs missed it, by up to 15%. Callers who are in most of the largest groups took up to 2.7 ms. The machine is noisy: in one busy period, before the last speed-up, p99 at the limit rose to 4 ms. The set is kept per table version and group list, so later queries of the same caller don't pay for it.

These costs come after a change, not with each query:

| Step | After | 200,000 lists | 750,000 lists |
|---|---|---|---|
| Read the table | An edit of the lists | 31 ms | 160 ms |
| Read the column and turn it around | A fold or merge | 156 to 173 ms | 240 to 294 ms |
| Today's lists for an old snapshot, 1% moved | A change on its branch | 49 to 72 ms | 48 to 53 ms |

**So a reader should load these before it switches to a new manifest or table.** Otherwise the first query pays, plus the time to read the objects from storage: 4 to 40 MB for the column.

Not measured: relations of other shards, which cost 256 KB of memory per block that they touch.
