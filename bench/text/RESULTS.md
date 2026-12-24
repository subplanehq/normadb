# Gate B: text search with `strict`

> **Status (2026-12-23): not passed yet.** At 1M passages, p99 is within 5 ms on four cores in every setting tried. At 3M passages, three of four caller sizes are within 5 ms and the largest needs 6.4 ms. **Quality of sparse vectors and MaxSim (the rest of spike 6) hasn't been measured.**

**The mark:** block skipping with `strict`, at 1M passages, within 5 ms p99, then at 3M. If it fails: run terms on several cores.

## Times

p99 in ms for the 10 best results, from the question's text to the sorted results, including the caller's own word statistics. The columns are callers in that many groups, who may see about 10%, 11%, 21% and 68% of the passages.

| Passages | Access lists | Cores | 1 group | 10 | 100 | 1,000 |
|---|---|---|---|---|---|---|
| 1M | shared, about 15 passages each | 1 | 3.8 | 3.5 | 3.7 | 4.6 |
| 1M | shared | 4 | 2.1 | 1.9 | 2.1 | 2.5 |
| 1M | one per passage | 1 | **5.3** | 4.6 | 4.5 | **5.3** |
| 1M | one per passage | 4 | 2.9 | 2.3 | 2.6 | 3.2 |
| 3M | shared | 1 | **10.7** | **9.7** | **10.0** | **12.3** |
| 3M | shared | 4 | 4.7 | 5.0 | 4.8 | **6.4** |

For 100 results instead of 10: 5.0 to 5.6 ms at 1M on one core, and 6.1 to 7.4 ms at 3M on four.

- Bold means over 5 ms. The median at 3M on four cores is 2.4 to 2.8 ms.
- Runs differ by up to 40%, because the machine is shared. An earlier 1M run on one core had one setting at 6.0 ms.
- Splitting a search over cores makes one query faster and doesn't save any work, so it helps less when many queries run at once. **Load from many clients wasn't tested.**

## Setup

- **Passages:** 100-word pieces of the English Wikipedia (DPR), real text, in the order of the source: 102M words at 1M, 305M at 3M. Neighbours are often from one article, which helps skipping.
- **Questions:** 500 to 2,000 per cell from Natural Questions (open). Real questions, with all their common words.
- **Access lists:** drawn like those of spike 5.
- **Machine:** cloud VM, 4 virtual cores of an Intel Xeon at 2.1 GHz, 15 GB of RAM. One query at a time, index in RAM, no tail.
- **Size:** 0.55 GB per million passages, including word positions for phrases.

## Run it

```sh
python3 -I bench/text/fetch.py            # about 2.2 GB of passages from a public bucket
blood build bench.text.main -o tb
./tb build passages.txt 1000000 shared 1m.part
BLOOD_THREADS=4 ./tb run 1m.part shared questions.txt 2000 10
```

`questions.txt` has one question per line. Use `own` for one access list per passage.
