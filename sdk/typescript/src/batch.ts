/**
 * Batches: open, upload change sets as NDJSON, build or commit, and poll
 * until the batch is `committed` or `rejected`.
 */

import type { ChangeSet } from "./changeset.ts";
import { batch_commit_failed, invalid, local_error, NormaBatchRejectedError, NormaTimeoutError } from "./errors.ts";
import { sleep, type CallOptions, type Requester } from "./http.ts";
import { stringify_norma_json } from "./json.ts";
import { utf8_byte_length } from "./spans.ts";
import { INPUT_TABLES, type BatchId, type BatchStatus, type InputPassage, type InputTableName, type MutateVersion } from "./types.ts";

/** Options of a batch session. */
export interface BatchOptions {
  /** Upper bound on the NDJSON body of one upload request. Default 8 MiB. */
  max_upload_bytes?: number;
}

/** Options of `commit()` and `build()`. */
export interface WaitOptions extends CallOptions {
  /** Delay between status polls. Default 500 ms. */
  poll_interval_ms?: number;
  /** Give up waiting after this long (the batch keeps going). Default 10 min. */
  wait_timeout_ms?: number;
}

const COMMIT_TERMINAL = new Set(["committed", "rejected"]);
const BUILD_RUNNING = new Set(["queued", "building"]);

function commit_failed(s: BatchStatus | null): boolean {
  return s !== null && s.state === "open" && s.error != null;
}

/**
 * A batch being written. Change sets are validated against each other and
 * buffered locally until `flush()`, `build()` or `commit()` uploads them.
 */
export class BatchSession {
  /** The batch ID (also the batch's idempotency key). */
  readonly batch_id: BatchId;
  /** The last status received, if any. */
  last_status: BatchStatus | null = null;
  readonly #requester: Requester;
  readonly #path: string;
  readonly #max_upload_bytes: number;
  readonly #pending = new Map<InputTableName, unknown[]>();
  readonly #counts = new Map<InputTableName, number>();
  readonly #known = { versions: new Map<string, { bytes: Uint8Array; void: boolean }>(), edges: new Set<string>(), mentions: new Set<string>() };

  /** @internal Use `db.batch`. */
  constructor(requester: Requester, db_path: string, batch_id: BatchId, opts: BatchOptions = {}) {
    this.#requester = requester;
    this.batch_id = batch_id;
    this.#path = `${db_path}/batches/${encodeURIComponent(batch_id)}`;
    this.#max_upload_bytes = opts.max_upload_bytes ?? 8 * 1024 * 1024;
  }

  /**
   * Validates `cs` against itself and the change sets added before, then
   * buffers its rows. Nothing is added when it is invalid, or when a
   * commit of the batch failed: commit it again or discard it.
   */
  add_changeset(cs: ChangeSet): this {
    if (commit_failed(this.last_status)) throw invalid(`a commit of batch ${this.batch_id} failed; commit it again or discard it`);
    const { details, added } = cs.check(this.#known);
    if (details.length > 0) throw local_error(details);
    const tables = cs.tables();
    const passages: InputPassage[] = [...(tables.passages ?? [])];
    const versions = (tables.versions ?? []).map((v: MutateVersion) => {
      const { passages: inline, ...row } = v;
      if (inline === undefined || inline.length === 0) return row;
      if (row.ref === undefined) throw invalid("a version with passages needs a ref in a batch", "versions.ref");
      inline.forEach((p, seq) => passages.push({ version: { ref: row.ref as string }, seq: p.seq ?? seq, byte_start: p.byte_start ?? 0, byte_len: p.byte_len ?? 0, ...(p.vectors ? { vectors: p.vectors } : {}) }));
      return row;
    });
    for (const t of INPUT_TABLES) {
      const rows: unknown[] = t === "versions" ? versions : t === "passages" ? passages : ((tables[t] as unknown[] | undefined) ?? []);
      if (rows.length === 0) continue;
      let buf = this.#pending.get(t);
      if (!buf) this.#pending.set(t, (buf = []));
      buf.push(...rows);
      this.#counts.set(t, (this.#counts.get(t) ?? 0) + rows.length);
    }
    for (const [ref, v] of added.versions) this.#known.versions.set(ref, v);
    for (const r of added.edges) this.#known.edges.add(r);
    for (const r of added.mentions) this.#known.mentions.add(r);
    return this;
  }

  /** Number of rows added to each table (uploaded or pending). */
  get record_counts(): Readonly<Partial<Record<InputTableName, number>>> {
    return Object.fromEntries(this.#counts);
  }

  /** Number of rows not yet uploaded. */
  get pending_count(): number {
    let n = 0;
    for (const b of this.#pending.values()) n += b.length;
    return n;
  }

  /** Uploads every pending row, one or more NDJSON requests per table, in staging order. */
  async flush(opts: CallOptions = {}): Promise<void> {
    for (const table of INPUT_TABLES) {
      const buf = this.#pending.get(table);
      if (!buf || buf.length === 0) continue;
      await this.#upload(table, buf, opts);
      this.#pending.delete(table);
    }
  }

  async #upload(table: InputTableName, records: unknown[], opts: CallOptions): Promise<void> {
    let chunk: string[] = [];
    let size = 0;
    let sent = 0;
    const send = async (): Promise<void> => {
      if (chunk.length === 0) return;
      const req = { ...opts, method: "PUT", path: `${this.#path}/records/${table}`, body: chunk.join(""), content_type: "application/x-ndjson" };
      await this.#requester.send(req);
      sent += chunk.length;
      chunk = [];
      size = 0;
    };
    try {
      for (const r of records) {
        const line = stringify_norma_json(r) + "\n";
        const n = utf8_byte_length(line);
        if (size + n > this.#max_upload_bytes && chunk.length > 0) await send();
        chunk.push(line);
        size += n;
      }
      await send();
    } catch (e) {
      records.splice(0, sent);
      throw e;
    }
  }

  /** `GET /batches/{id}`. */
  async status(opts: CallOptions = {}): Promise<BatchStatus> {
    const s = await this.#requester.send<BatchStatus>({ ...opts, method: "GET", path: this.#path });
    this.last_status = s;
    return s;
  }

  /**
   * Flushes, then builds the batch without committing it (to read it as
   * an overlay) and waits for the build to finish.
   */
  async build(opts: WaitOptions = {}): Promise<BatchStatus> {
    return this.#run("build", (s) => !BUILD_RUNNING.has(s.state), opts);
  }

  /**
   * Flushes, commits and polls until the batch is `committed`; throws
   * {@link NormaBatchRejectedError} when it is `rejected`. Committing a
   * committed batch returns its result again. A failure that is not the
   * batch's own throws a {@link NormaError} with its code, such as
   * `unavailable`, and keeps the uploaded rows: call `commit()` again, which
   * never writes them twice, or `discard()`.
   */
  async commit(opts: WaitOptions = {}): Promise<BatchStatus> {
    const s = await this.#run("commit", (s) => COMMIT_TERMINAL.has(s.state) || commit_failed(s), opts);
    if (commit_failed(s)) throw batch_commit_failed(s);
    return s;
  }

  /** `DELETE /batches/{id}`: discards an uncommitted batch. */
  async discard(opts: CallOptions = {}): Promise<void> {
    await this.#requester.send({ ...opts, method: "DELETE", path: this.#path });
    this.#pending.clear();
  }

  async #run(action: "build" | "commit", done: (s: BatchStatus) => boolean, opts: WaitOptions): Promise<BatchStatus> {
    const { poll_interval_ms, wait_timeout_ms, ...call } = opts;
    await this.flush(call);
    const first = await this.#requester.send<BatchStatus | null>({ ...call, method: "POST", path: `${this.#path}/${action}`, json: {}, retry: "idempotent" });
    const interval = Math.max(0, poll_interval_ms ?? 500);
    const limit = wait_timeout_ms ?? 600_000;
    const deadline = Date.now() + limit;
    let s = first && typeof first.state === "string" ? first : await this.status(call);
    this.last_status = s;
    while (!done(s)) {
      if (Date.now() + interval > deadline) throw new NormaTimeoutError(`batch ${this.batch_id} still ${s.state} after ${limit} ms`, limit);
      await sleep(interval, call.signal);
      s = await this.status(call);
    }
    if (s.state === "rejected") throw new NormaBatchRejectedError(s);
    return s;
  }
}
