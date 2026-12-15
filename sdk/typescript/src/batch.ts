/**
 * Batches (spec 08 §6): open, upload records as NDJSON, build or commit,
 * poll until the batch is `committed` or `rejected`.
 */

import { NormaBatchRejectedError, NormaTimeoutError, NormaValidationError } from "./errors.ts";
import type { RequestOptions, Transport } from "./http.ts";
import { stringifyNormaJson } from "./json.ts";
import { checkSpan, utf8ByteLength, utf8Encode } from "./spans.ts";
import {
  INPUT_TABLES,
  type BatchId,
  type BatchStatus,
  type InputEdge,
  type InputErasure,
  type InputMention,
  type InputNode,
  type InputPassage,
  type InputRedirect,
  type InputResolution,
  type InputReview,
  type InputSpan,
  type InputStateChange,
  type InputStatePatchSet,
  type InputTableName,
  type InputTables,
  type InputVector,
  type InputVersion,
  type ItemRef,
  type NormaErrorDetail,
  type TargetId,
} from "./types.ts";

/** A void version: no text, passages, vectors or evidence (K15). */
export type InputVoidVersion = Omit<InputVersion, "void" | "text" | "evidence">;

/** Options of a batch client. */
export interface BatchOptions {
  /** Validate records locally (spans against text, refs). Default true. */
  validate?: boolean;
  /** Upper bound on the NDJSON body of one upload request. Default 8 MiB. */
  maxUploadBytes?: number;
}

/** Options of `commit()` and `build()`. */
export interface WaitOptions extends RequestOptions {
  /** Delay between status polls. Default 500 ms. */
  pollIntervalMs?: number;
  /** Give up waiting after this long (the batch keeps going). Default 10 min. */
  waitTimeoutMs?: number;
  /** Throw {@link NormaBatchRejectedError} on `rejected`. Default true. */
  throwOnReject?: boolean;
}

/** States after which a commit will not progress further. */
const COMMIT_TERMINAL = new Set(["committed", "rejected"]);
/** States in which a build is still running. */
const BUILD_RUNNING = new Set(["queued", "building"]);

/** @internal What a batch needs from its database client. */
export interface BatchHost {
  readonly transport: Transport;
  /** `/v1/db/{db}`. */
  readonly dbPath: string;
}

type Deferred = { table: InputTableName; index: number; what: string; span: InputSpan | { version: ItemRef; byte_start: number; byte_len: number } };

/** A batch being written. Records are buffered locally until `flush()`. */
export class BatchClient {
  readonly batchId: BatchId;
  /** The last status received, if any. */
  lastStatus: BatchStatus | null = null;

  private readonly host: BatchHost;
  private readonly validate: boolean;
  private readonly maxUploadBytes: number;
  private readonly pending = new Map<InputTableName, unknown[]>();
  private readonly counts = new Map<InputTableName, number>();
  /** Text of the versions of this batch, by ref. */
  private readonly versionText = new Map<string, Uint8Array>();
  private readonly refs = { versions: new Set<string>(), edges: new Set<string>(), mentions: new Set<string>() };
  /** Refs of the void versions of this batch. */
  private readonly voidRefs = new Set<string>();
  /** Spans whose version ref was not yet known when they were added. */
  private deferred: Deferred[] = [];
  private autoRef = 0;

  /** @internal Use `DatabaseClient.openBatch`. */
  constructor(host: BatchHost, batchId: BatchId, opts: BatchOptions = {}) {
    this.host = host;
    this.batchId = batchId;
    this.validate = opts.validate ?? true;
    this.maxUploadBytes = opts.maxUploadBytes ?? 8 * 1024 * 1024;
  }

  private get path(): string {
    return `${this.host.dbPath}/batches/${encodeURIComponent(this.batchId)}`;
  }


  /** Adds `nodes` rows. */
  addNodes(records: InputNode | readonly InputNode[]): this {
    return this.add("nodes", records);
  }
  /** Adds `versions` rows. */
  addVersions(records: InputVersion | readonly InputVersion[]): this {
    return this.add("versions", records);
  }
  /**
   * Adds one version and returns a reference to it, assigning a ref
   * (`v<n>`) if the record has none.
   */
  addVersion(record: InputVersion): { ref: string } {
    const ref = record.ref ?? this.freshRef("v", this.refs.versions);
    this.add("versions", { ...record, ref });
    return { ref };
  }
  /**
   * Adds one void version (a repeal, annulment or suspension of its version
   * key over its valid interval) and returns a reference to it. A void
   * version has empty text and no passages, vectors or evidence (K15).
   */
  addVoidVersion(record: InputVoidVersion): { ref: string } {
    return this.addVersion({ ...record, void: true });
  }
  /** Adds `passages` rows. */
  addPassages(records: InputPassage | readonly InputPassage[]): this {
    return this.add("passages", records);
  }
  /**
   * Adds `vectors` rows: vectors for passages of versions committed
   * earlier, in spaces where those passages have none yet.
   */
  addVectors(records: InputVector | readonly InputVector[]): this {
    return this.add("vectors", records);
  }
  /** Adds `edges` rows. */
  addEdges(records: InputEdge | readonly InputEdge[]): this {
    return this.add("edges", records);
  }
  /** Adds `mentions` rows. */
  addMentions(records: InputMention | readonly InputMention[]): this {
    return this.add("mentions", records);
  }
  /** Adds `state_changes` rows. */
  addStateChanges(records: InputStateChange | readonly InputStateChange[]): this {
    return this.add("state_changes", records);
  }
  /**
   * Adds one `state_changes` row that changes time coordinates with a
   * `correction` note, as K13 requires on an item whose `asserted_at` is
   * known. Fields of `set` that are `null` are sent as `null`; fields left
   * out keep their value.
   */
  addCorrection(target: TargetId, set: InputStatePatchSet, correction: string, expectTx?: InputStateChange["expect_tx"]): this {
    const row: InputStateChange = { target, set, correction };
    if (expectTx !== undefined) row.expect_tx = expectTx;
    return this.add("state_changes", row);
  }
  /** Adds `reviews` rows. */
  addReviews(records: InputReview | readonly InputReview[]): this {
    return this.add("reviews", records);
  }
  /** Adds `resolutions` rows. */
  addResolutions(records: InputResolution | readonly InputResolution[]): this {
    return this.add("resolutions", records);
  }
  /** Adds `redirects` rows. */
  addRedirects(records: InputRedirect | readonly InputRedirect[]): this {
    return this.add("redirects", records);
  }
  /** Adds `erasures` rows. */
  addErasures(records: InputErasure | readonly InputErasure[]): this {
    return this.add("erasures", records);
  }

  /** Adds rows to any table. Validates them first; nothing is added on error. */
  add<T extends InputTableName>(table: T, records: InputTables[T] | readonly InputTables[T][]): this {
    if (!(INPUT_TABLES as readonly string[]).includes(table)) {
      throw new NormaValidationError("unknown input table", [{ message: `unknown input table ${JSON.stringify(table)}` }]);
    }
    const list = (Array.isArray(records) ? records : [records]) as InputTables[T][];
    if (this.validate) this.check(table, list);
    let buf = this.pending.get(table);
    if (!buf) this.pending.set(table, (buf = []));
    for (const r of list) buf.push(r);
    this.counts.set(table, (this.counts.get(table) ?? 0) + list.length);
    return this;
  }

  /** Number of records added to each table (uploaded or pending). */
  get recordCounts(): Readonly<Partial<Record<InputTableName, number>>> {
    return Object.fromEntries(this.counts);
  }

  /** Number of records not yet uploaded. */
  get pendingCount(): number {
    let n = 0;
    for (const b of this.pending.values()) n += b.length;
    return n;
  }

  private freshRef(prefix: string, used: Set<string>): string {
    let r: string;
    do r = `${prefix}${++this.autoRef}`;
    while (used.has(r));
    return r;
  }


  private check<T extends InputTableName>(table: T, list: InputTables[T][]): void {
    const details: NormaErrorDetail[] = [];
    const base = this.counts.get(table) ?? 0;
    const newRefs: string[] = [];
    const newVoid: string[] = [];
    const newTexts = new Map<string, Uint8Array>();
    const isVoidRef = (v: unknown): string | null => {
      const ref = v !== null && typeof v === "object" ? (v as { ref?: unknown }).ref : undefined;
      return typeof ref === "string" && (this.voidRefs.has(ref) || newVoid.includes(ref)) ? ref : null;
    };
    const dayCheck = (where: string, obj: object | undefined | null, keys: readonly string[]): void => {
      if (!obj || typeof obj !== "object") return;
      for (const k of keys) {
        const v = (obj as Record<string, unknown>)[k];
        if (v !== undefined && v !== null && !isDay(v)) details.push({ message: `${where}.${k} must be a YYYY-MM-DD day or null` });
      }
    };
    const newDeferred: Deferred[] = [];
    const lookup = (ref: string): Uint8Array | undefined => newTexts.get(ref) ?? this.versionText.get(ref);

    const spanCheck = (index: number, what: string, span: { version: unknown; byte_start: number; byte_len: number }, target: NormaErrorDetail["target"]): void => {
      const v = span.version;
      const refErr = itemRefError(v);
      if (refErr) {
        details.push({ rule: "span", target, message: `${table}[${base + index}].${what}: ${refErr}` });
        return;
      }
      const ref = (v as { ref?: string }).ref;
      if (ref === undefined) return;
      const bytes = lookup(ref);
      if (!bytes) {
        newDeferred.push({ table, index: base + index, what, span: span as InputSpan });
        return;
      }
      const err = checkSpan(bytes, span.byte_start, span.byte_len);
      if (err) details.push({ rule: "span", target, message: `${table}[${base + index}].${what} (version ${ref}): ${err}` });
    };

    const refCheck = (index: number, kind: "versions" | "edges" | "mentions", ref: unknown, required: boolean): void => {
      if (ref === undefined || ref === null) {
        if (required) details.push({ message: `${table}[${base + index}]: ref is required` });
        return;
      }
      if (typeof ref !== "string" || ref === "") {
        details.push({ message: `${table}[${base + index}]: ref must be a non-empty string` });
        return;
      }
      if (this.refs[kind].has(ref) || newRefs.includes(`${kind}\0${ref}`)) {
        details.push({ target: { type: kind.slice(0, -1), ref }, message: `${table}[${base + index}]: duplicate ref ${JSON.stringify(ref)}` });
        return;
      }
      newRefs.push(`${kind}\0${ref}`);
    };

    list.forEach((rec, i) => {
      if (rec === null || typeof rec !== "object") {
        details.push({ message: `${table}[${base + i}]: not an object` });
        return;
      }
      switch (table) {
        case "nodes": {
          const r = rec as InputNode;
          if (typeof r.uri !== "string" || r.uri === "") details.push({ message: `nodes[${base + i}]: uri is required` });
          if (typeof r.kind !== "string" || r.kind === "") details.push({ message: `nodes[${base + i}]: kind is required` });
          break;
        }
        case "versions": {
          const r = rec as InputVersion;
          if (typeof r.node !== "string" || r.node === "") details.push({ message: `versions[${base + i}]: node (URI) is required` });
          if (r.text !== undefined && typeof r.text !== "string") details.push({ message: `versions[${base + i}]: text must be a string` });
          if (!r.source || typeof r.source.uri !== "string" || typeof r.source.producer !== "string") {
            details.push({ message: `versions[${base + i}]: source {uri, producer} is required` });
          }
          if (!r.state || typeof r.state.tier !== "string") details.push({ message: `versions[${base + i}]: state.tier is required` });
          dayCheck(`versions[${base + i}].state`, r.state, TIME_KEYS);
          if (r.state && (r.state as { end_asserted_at?: unknown }).end_asserted_at !== undefined) {
            details.push({ message: `versions[${base + i}].state: end_asserted_at is for edges only` });
          }
          if (r.void !== undefined && typeof r.void !== "boolean") details.push({ message: `versions[${base + i}]: void must be a boolean` });
          if (r.void === true) {
            if (r.text !== undefined && r.text !== "") details.push({ rule: "K15", message: `versions[${base + i}]: a void version has empty text` });
            if (r.evidence !== undefined && r.evidence.length > 0) details.push({ rule: "K15", message: `versions[${base + i}]: a void version has no evidence` });
          }
          const before = details.length;
          refCheck(i, "versions", r.ref, false);
          if (typeof r.ref === "string" && details.length === before) {
            newTexts.set(r.ref, utf8Encode(r.text ?? ""));
            if (r.void === true) newVoid.push(r.ref);
          }
          r.evidence?.forEach((s, j) => spanCheck(i, `evidence[${j}]`, s, r.ref ? { type: "version", ref: r.ref } : null));
          break;
        }
        case "passages": {
          const r = rec as InputPassage;
          if (!Number.isInteger(r.seq) || r.seq < 0) details.push({ message: `passages[${base + i}]: seq must be a non-negative integer` });
          const vref = isVoidRef(r.version);
          if (vref !== null) {
            details.push({ rule: "K15", target: { type: "version", ref: vref }, message: `passages[${base + i}]: void version ${JSON.stringify(vref)} has no passages` });
            break;
          }
          spanCheck(i, "span", r, null);
          break;
        }
        case "vectors": {
          const r = rec as InputVector;
          if (!Number.isInteger(r.seq) || r.seq < 0) details.push({ message: `vectors[${base + i}]: seq must be a non-negative integer` });
          if (typeof r.space !== "string" || r.space === "") details.push({ message: `vectors[${base + i}]: space is required` });
          break;
        }
        case "edges": {
          const r = rec as InputEdge;
          if (typeof r.kind !== "string" || r.kind === "") details.push({ message: `edges[${base + i}]: kind is required` });
          if (typeof r.src !== "string" || r.src === "") details.push({ message: `edges[${base + i}]: src (URI) is required` });
          const hasDst = r.dst !== undefined && r.dst !== null;
          const hasMention = r.dst_mention !== undefined && r.dst_mention !== null;
          if (hasDst === hasMention) details.push({ message: `edges[${base + i}]: exactly one of dst and dst_mention is required` });
          if (hasMention) {
            const e = itemRefError(r.dst_mention);
            if (e) details.push({ message: `edges[${base + i}].dst_mention: ${e}` });
          }
          if (!r.source || typeof r.source.uri !== "string" || typeof r.source.producer !== "string") {
            details.push({ message: `edges[${base + i}]: source {uri, producer} is required` });
          }
          if (!r.state || typeof r.state.tier !== "string") details.push({ message: `edges[${base + i}]: state.tier is required` });
          dayCheck(`edges[${base + i}].state`, r.state, EDGE_TIME_KEYS);
          if (r.state && r.state.end_asserted_at !== undefined && r.state.end_asserted_at !== null) {
            if (r.state.valid_to === undefined || r.state.valid_to === null) {
              details.push({ rule: "K14", message: `edges[${base + i}].state: end_asserted_at needs a finite valid_to` });
            } else if (isDay(r.state.asserted_at) && isDay(r.state.end_asserted_at) && r.state.end_asserted_at < r.state.asserted_at) {
              details.push({ rule: "K14", message: `edges[${base + i}].state: end_asserted_at is before asserted_at` });
            }
          }
          refCheck(i, "edges", r.ref, false);
          const target = r.ref ? { type: "edge", ref: r.ref } : null;
          if (r.evidence) spanCheck(i, "evidence", r.evidence, target);
          if (r.target_span) spanCheck(i, "target_span", r.target_span, target);
          break;
        }
        case "mentions": {
          const r = rec as InputMention;
          if (typeof r.surface !== "string") details.push({ message: `mentions[${base + i}]: surface is required` });
          refCheck(i, "mentions", r.ref, false);
          spanCheck(i, "span", r, r.ref ? { type: "mention", ref: r.ref } : null);
          break;
        }
        case "state_changes":
        case "erasures": {
          const r = rec as InputStateChange | InputErasure;
          const e = targetError(r.target, false);
          if (e) details.push({ message: `${table}[${base + i}].target: ${e}` });
          if (table === "state_changes") {
            const c = rec as InputStateChange;
            if (!c.set || typeof c.set !== "object") details.push({ message: `state_changes[${base + i}]: set is required` });
            dayCheck(`state_changes[${base + i}].set`, c.set, EDGE_TIME_KEYS);
            if (c.set?.end_asserted_at !== undefined && (c.target as { type?: unknown } | undefined)?.type !== "edge") {
              details.push({ message: `state_changes[${base + i}].set: end_asserted_at is for edges only` });
            }
            if (c.correction !== undefined && (typeof c.correction !== "string" || c.correction === "")) {
              details.push({ rule: "K13", message: `state_changes[${base + i}]: correction must be a non-empty string` });
            }
          }
          break;
        }
        case "reviews": {
          const r = rec as InputReview;
          const e = targetError(r.target, true);
          if (e) details.push({ message: `reviews[${base + i}].target: ${e}` });
          if (r.verdict !== "approve" && r.verdict !== "reject") details.push({ message: `reviews[${base + i}]: verdict must be approve or reject` });
          break;
        }
        case "resolutions": {
          const r = rec as InputResolution;
          if (!isId(r.mention)) details.push({ message: `resolutions[${base + i}]: mention must be a mention ID` });
          break;
        }
        case "redirects": {
          const r = rec as InputRedirect;
          if (typeof r.node !== "string" || r.node === "") details.push({ message: `redirects[${base + i}]: node (URI) is required` });
          break;
        }
      }
    });

    if (details.length > 0) throw new NormaValidationError(`invalid ${table} records`, details);

    for (const k of newRefs) {
      const [kind, ref] = k.split("\0") as ["versions" | "edges" | "mentions", string];
      this.refs[kind].add(ref);
    }
    for (const [ref, bytes] of newTexts) this.versionText.set(ref, bytes);
    for (const ref of newVoid) this.voidRefs.add(ref);
    this.deferred.push(...newDeferred);
    if (newTexts.size > 0) this.resolveDeferred(false);
  }

  /**
   * Re-checks spans whose version ref was not known when they were added.
   * Spans that check out are dropped from the list; the others stay, and
   * with `final` every remaining problem (bad span or unknown ref) is
   * thrown, so an invalid batch is never uploaded.
   */
  private resolveDeferred(final: boolean): void {
    const details: NormaErrorDetail[] = [];
    const still: Deferred[] = [];
    for (const d of this.deferred) {
      const ref = (d.span.version as { ref: string }).ref;
      const bytes = this.versionText.get(ref);
      const err = bytes
        ? checkSpan(bytes, d.span.byte_start, d.span.byte_len)
        : `unknown version ref ${JSON.stringify(ref)}`;
      if (err === null) continue;
      still.push(d);
      details.push({ rule: "span", message: `${d.table}[${d.index}].${d.what}${bytes ? ` (version ${ref})` : ""}: ${err}` });
    }
    this.deferred = still;
    if (final && details.length > 0) throw new NormaValidationError("invalid spans", details);
  }


  /**
   * Uploads every pending record, one or more NDJSON requests per table,
   * in staging order.
   */
  async flush(opts: RequestOptions = {}): Promise<void> {
    if (this.validate) this.resolveDeferred(true);
    for (const table of INPUT_TABLES) {
      const buf = this.pending.get(table);
      if (!buf || buf.length === 0) continue;
      await this.uploadNdjson(table, buf, opts);
      this.pending.delete(table);
    }
  }

  private async uploadNdjson(table: InputTableName, records: readonly unknown[], opts: RequestOptions): Promise<void> {
    let chunk: string[] = [];
    let size = 0;
    let sent = 0;
    const send = async (): Promise<void> => {
      if (chunk.length === 0) return;
      await this.host.transport.request({
        ...opts,
        method: "PUT",
        path: `${this.path}/records/${table}`,
        body: chunk.join(""),
        contentType: "application/x-ndjson",
      });
      sent += chunk.length;
      chunk = [];
      size = 0;
    };
    try {
      for (const r of records) {
        const line = stringifyNormaJson(r) + "\n";
        const n = utf8ByteLength(line);
        if (size + n > this.maxUploadBytes && chunk.length > 0) await send();
        chunk.push(line);
        size += n;
      }
      await send();
    } catch (e) {
      const buf = this.pending.get(table);
      if (buf === records) buf.splice(0, sent);
      throw e;
    }
  }


  /** `GET /batches/{id}`. */
  async status(opts: RequestOptions = {}): Promise<BatchStatus> {
    const s = await this.host.transport.json<BatchStatus>({ ...opts, method: "GET", path: this.path });
    this.lastStatus = s;
    return s;
  }

  /**
   * Flushes, then builds the batch without committing it (for an overlay,
   * spec 08 §7) and waits for the build to finish.
   */
  async build(opts: WaitOptions = {}): Promise<BatchStatus> {
    await this.flush(opts);
    const first = await this.host.transport.json<BatchStatus>({ ...opts, method: "POST", path: `${this.path}/build`, json: {} });
    return this.waitFor(first, (s) => !BUILD_RUNNING.has(s.state), opts);
  }

  /**
   * Flushes, commits and polls until the batch is `committed` or
   * `rejected`. Committing a committed batch returns its result again.
   */
  async commit(opts: WaitOptions = {}): Promise<BatchStatus> {
    await this.flush(opts);
    const first = await this.host.transport.json<BatchStatus>({ ...opts, method: "POST", path: `${this.path}/commit`, json: {} });
    return this.waitFor(first, (s) => COMMIT_TERMINAL.has(s.state), opts);
  }

  /** `DELETE /batches/{id}`: discards an uncommitted batch. */
  async discard(opts: RequestOptions = {}): Promise<void> {
    await this.host.transport.request({ ...opts, method: "DELETE", path: this.path });
    this.pending.clear();
  }

  private async waitFor(first: BatchStatus | null, done: (s: BatchStatus) => boolean, opts: WaitOptions): Promise<BatchStatus> {
    const interval = Math.max(0, opts.pollIntervalMs ?? 500);
    const limit = opts.waitTimeoutMs ?? 600_000;
    const deadline = Date.now() + limit;
    let s = first && typeof first === "object" && typeof first.state === "string" ? first : await this.status(opts);
    this.lastStatus = s;
    while (!done(s)) {
      if (Date.now() + interval > deadline) {
        throw new NormaTimeoutError(`batch ${this.batchId} still ${s.state} after ${limit} ms`, limit);
      }
      await sleep(interval, opts.signal);
      s = await this.status(opts);
    }
    if (s.state === "rejected" && (opts.throwOnReject ?? true)) throw new NormaBatchRejectedError(s);
    return s;
  }
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = (): void => {
      clearTimeout(t);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

const TIME_KEYS = ["valid_from", "valid_to", "asserted_at"] as const;
const EDGE_TIME_KEYS = [...TIME_KEYS, "end_asserted_at"] as const;
const DAY_RE = /^[0-9]{4}-[0-9]{2}-[0-9]{2}$/;

function isDay(v: unknown): v is string {
  return typeof v === "string" && DAY_RE.test(v);
}

function isId(v: unknown): boolean {
  return (typeof v === "bigint" && v >= 0n) || (typeof v === "number" && Number.isSafeInteger(v) && v >= 0);
}

function itemRefError(v: unknown): string | null {
  if (v === null || typeof v !== "object") return "a reference must be {ref} or {id}";
  const o = v as { ref?: unknown; id?: unknown };
  const hasRef = o.ref !== undefined;
  const hasId = o.id !== undefined;
  if (hasRef === hasId) return "a reference needs exactly one of ref and id";
  if (hasRef && (typeof o.ref !== "string" || o.ref === "")) return "ref must be a non-empty string";
  if (hasId && !isId(o.id)) return "id must be a non-negative integer (bigint or safe number)";
  return null;
}

function targetError(v: unknown, allowRef: boolean): string | null {
  if (v === null || typeof v !== "object") return "a target must be {type, id}";
  const t = (v as { type?: unknown }).type;
  if (t !== "version" && t !== "edge" && t !== "mention") return "type must be version, edge or mention";
  if (!allowRef && (v as { ref?: unknown }).ref !== undefined) return "a target here must be {type, id}";
  const { type: _t, ...rest } = v as Record<string, unknown>;
  return itemRefError(rest);
}
