# Blood 0.0.19 findings from spike 2

Limits and bugs that affect how NormaDB is built, each with a workaround in Blood. Everything was reproduced on this machine unless marked otherwise.

Reproductions are in `repro/`. Run each with `blood run` or `blood test` in its folder, unless the table says otherwise.

## Read this first

1. **Set `BLOOD_QUERY_V2_COLD=1` for every build and test that matters.** A normal rebuild can keep running old code (B1).
2. **A trap ends the whole process.** Check every value from a request, file or network before using it (L1).
3. **Run `blood build`, not only `blood check`.** `check` accepts some programs that `build` refuses (L9).
4. **Bind a linear value to a name before the next call that can fail**, and don't change a variable inside the arguments of a call that also reads it (B2, B4).

## Compiler bugs

All four are open upstream. `blood check` accepts all of them.

| # | Bug | Workaround | Reproduction |
|---|---|---|---|
| B1 | After two calls change places, a rebuild still runs them in the old order. Deleting `.blood` doesn't help. Tests are affected too, according to the issue. ([2519](https://github.com/anomalyco/blood/issues/2519)) | Build and test with `BLOOD_QUERY_V2_COLD=1` | `sh repro/stale-build/run.sh` |
| B2 | In `f(v, g(mut v))`, `f` sees the changed `v`. ([917](https://github.com/anomalyco/blood/issues/917)) | Call `g` on its own line first | `repro/silent` |
| B3 | `f(mut if c { a } else { b })` changes a copy, and the change is lost. ([1982](https://github.com/anomalyco/blood/issues/1982)) | Put the `if` outside the call | `repro/silent` |
| B4 | In `Pair { a: open(1)?, b: open(2)? }`, handle 1 leaks when the second call fails. ([957](https://github.com/anomalyco/blood/issues/957)) | One `let` per handle, each with an `errdefer` | `repro/silent` |

## Limits that shape the engine

| # | Limit | What to do in Blood | Reproduction |
|---|---|---|---|
| L1 | **Traps can't be contained.** An overflow, bad index or failed assert in any task exits the process with code 101. HTTP handlers are included, according to issue ([960](https://github.com/anomalyco/blood/issues/960)) | Validate input at the edges, and use `get_view` and checked parsing. Run the engine under a supervisor that restarts it, so crash recovery is a normal path. | `repro/trap` |
| L2 | **Handlers can't hold a memory map.** A layer behind a `shareable service`, which includes HTTP worker handlers, refuses `ReadMap`, `Shared<ReadMap>`, any view, and a borrowed file descriptor. | Hold `Shared<std.os.Fd>` or `Shared<Vec<u8>>`, which are accepted. To use a map, send jobs over a channel to scoped tasks that borrow it: see `scanner` in `scan/main.blood`. | `blood check` in `repro/shared-map`, `repro/shared-fd` |
| L3 | **Cancellation is cooperative.** A timeout doesn't stop a CPU loop that never checks: a 50 ms limit returned after 1,003 ms. With a check in the loop it returned after 50 ms. | Check `token.is_cancelled()` once per block | `repro/cancel` |
| L4 | **A timeout doesn't wake `Channel.recv`.** It returned only when the channel was closed. | Use the `_timeout` variants, or close the channel | `repro/cancel` |
| L5 | **The server doesn't tell a handler that its client has left.** 60 abandoned searches still used about 75% of the CPU of 60 answered ones. | Give each request a deadline and a cancel flag, and check it per block | `disconnect.py` |
| L6 | **Large request bodies stay in memory.** `BodyPlan.Spool` is accepted but still buffers. The limit is the server-wide `max_body`, 1 MiB by default, even if the route allows more. A 60 MB upload raised peak memory to 93 MB. | Split imports into batches, and set `max_body` on purpose | `repro/spool` |
| L7 | **Shutdown can reset a request.** On SIGTERM, requests already read are answered, but one still unread in the socket gets a connection reset. | Clients retry. Writes need an idempotency key, because a reset doesn't say whether the write happened. | `drain.py BSCAN DATA 48 0` |
| L8 | **A waiting handler occupies a worker.** `WorkerHandler` returns its answer, so it must block until the scan is done. | Size `WorkerPool` for waiting requests, and the scan pool for CPU cores | `Search` in `scan/main.blood` |
| L9 | **`blood check` misses some errors.** Calling `std.os.args()` inside a `fork` passes `check`, then `run` refuses it with `worker_violation`. | Run `blood build` in the finish gate | Move `args()` into the `fork` in `repro/trap` |
| L10 | **Bounds checks in SIMD loops can cost up to 1.6×.** They stay when the compiler can't see the slice length. | Cut both slices to a constant length before the loop: `let b = block[off..off + D]`. The checks then disappear and the speed matches C. | `dot` in `scan/main.blood`, `results/scan-first-kernel.jsonl` |
| L11 | **Connections over `max_conns` are closed without an answer.** Too many requests in flight get a 503 instead. | Keep `max_conns` well above the in-flight limit | `overload.py`, 1,000 connections |

## Missing from the standard library

| Missing | Workaround | Evidence |
|---|---|---|
| A direct file I/O option on Linux | `std.os.open(path, O_RDONLY \| 16384, 0)` through `std.os.Libc`. The package needs `ffi: Ffi {}`, but no C code. The read skipped the page cache. | `repro/direct`, checked with `strace` and `fincore` |
| `io_uring` for files. `std.sys.Uring` covers sockets only. | Use positioned reads on a thread pool. Adding file reads means writing our own binding. | Read in `std/sys/uring.blood` |

## Smaller obstacles

- `http` needs its capabilities, and those of `schedule`, `tls` and `tls.io`, listed in `package.blood`. Copy the block from `scan/package.blood`.
- `blood lint` also reports on downloaded packages, so filter its output by file.
- A bound server must be consumed on every error path. Open signals, files and pools before binding the port.

## What worked

- 256-bit SIMD, memory maps with access hints, and positioned reads.
- Scoped tasks and channels. The compiler refuses unsafe sharing between tasks.
- SIGTERM handling, 503 replies when overloaded, and rejection of malformed requests.
