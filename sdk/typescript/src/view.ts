/**
 * `ReadView`: the core reads under a read context. Views are pure values;
 * deriving one never touches the network, and a view has no write or
 * admin methods.
 */

import { invalid } from "./errors.ts";
import { to_pack, type EvidencePack, type ReplayResult } from "./evidence.ts";
import { split_call, type CallOptions, type RawMethods, type Requester } from "./http.ts";
import type { ScanEdgeRow, ScanMentionRow, ScanRequest, ScanResponse, ScanRow } from "./scan.ts";
import type {
  AttrSelection,
  AuditRecord,
  BatchId,
  BudgetConfig,
  ChangeRow,
  ChangesResponse,
  ClosureRef,
  Day,
  Direction,
  IdInput,
  Lifecycle,
  LocalSpan,
  LookupCurrentVersion,
  LookupHistoryVersion,
  LookupItem,
  LookupRequest,
  LookupResult,
  NodeId,
  QueryFilter,
  QueryRequest,
  ReadParams,
  ReplayRequest,
  RetrievalConfig,
  TextResult,
  TraverseRequest,
  TraverseResult,
  Vector,
  VersionProjection,
} from "./types.ts";
import { check_lookup, check_query, check_read, check_scan, check_traverse } from "./validate.ts";

/** Marks an option left out: the derived view keeps the parent's value. */
export const UNSET: unique symbol = Symbol("normadb.UNSET");

/** A view option: a value, `null` to widen back to the server default, or {@link UNSET}. */
export type Settable<T> = T | null | typeof UNSET;

/** The read context of a view; members left out take the server defaults. */
export interface ReadContext {
  tx?: IdInput;
  as_of?: Day;
  assertion_cutoff?: Day;
  as_of_tx_time?: IdInput;
  min_tier?: string;
  lifecycle?: Lifecycle[];
  labels?: string[];
  overlay?: BatchId;
}

/**
 * Options of `at`. A member left out (or {@link UNSET}) keeps the parent
 * view's value; `null` clears it: the head commit, today, no cutoff, no
 * minimum tier, the default lifecycle filter, every label.
 */
export interface AtOptions {
  tx?: Settable<IdInput>;
  as_of?: Settable<Day>;
  assertion_cutoff?: Settable<Day>;
  min_tier?: Settable<string>;
  lifecycle?: Settable<Lifecycle[]>;
  labels?: Settable<string[]>;
}

const READ_KEYS = ["tx", "as_of", "assertion_cutoff", "as_of_tx_time", "min_tier", "lifecycle", "labels", "overlay"] as const;

/** @internal Applies `patch` to `base`: `undefined`/`UNSET` keep, `null` clears. */
export function merge_context(base: ReadContext, patch: Record<string, unknown>): ReadContext {
  const out: Record<string, unknown> = { ...base };
  for (const k of READ_KEYS) {
    const v = patch[k];
    if (v === undefined || v === UNSET) continue;
    if (v === null) delete out[k];
    else out[k] = v;
  }
  return out as ReadContext;
}

function with_context<T extends object>(context: ReadContext, opts: T): Record<string, unknown> {
  const body: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(opts)) if (!(READ_KEYS as readonly string[]).includes(k) && v !== undefined) body[k] = v;
  return { ...body, ...merge_context(context, opts as Record<string, unknown>) };
}

/** Options of `query`: flat shortcuts beside the full nested request. */
export interface QueryOptions extends ReadParams, VersionProjection, CallOptions {
  /** Enables the lexical channel. */
  text?: string;
  /**
   * Phrase mode of the lexical channel, instead of `text`: only passages where the analysed phrase occurs as
   * consecutive tokens of a lexical field with `positions = true` match. A pack without one answers 400 with rule
   * `phrase_positions`.
   */
  phrase?: string;
  lang?: string;
  /** A query vector in the `default` space. */
  vector?: Vector;
  /** One query vector per space. */
  vectors?: Record<string, Vector>;
  /** Shortcut for `filter.scope`. */
  scope?: string | string[];
  filter?: QueryFilter;
  /** Shortcut for `retrieval.top_k`. */
  top_k?: number;
  retrieval?: RetrievalConfig;
  /** Absent: the pack's `default` profile; `null`: no closure. */
  closure?: ClosureRef | null;
  /** Shortcut for `budget.max_tokens`. */
  max_tokens?: number;
  budget?: BudgetConfig;
  /** Attach per-stage counts as `pack.explain`. */
  explain?: boolean;
}

function put<T extends object>(obj: T | undefined, key: keyof T, value: unknown, what: string): T {
  const o = { ...(obj ?? {}) } as T;
  if (o[key] !== undefined) throw invalid(`${what} is given twice`, what);
  (o as Record<keyof T, unknown>)[key] = value;
  return o;
}

/** @internal Builds the wire query request from `query`'s arguments. */
export function query_request(text_or_opts: string | QueryOptions, more: QueryOptions, context: ReadContext): [CallOptions, QueryRequest] {
  const opts = typeof text_or_opts === "string" ? { ...more, text: text_or_opts } : { ...text_or_opts, ...more };
  const [call, all] = split_call(opts);
  const { text, phrase, lang, vector, vectors, scope, top_k, max_tokens, ...rest } = all;
  const query: QueryRequest["query"] = {};
  if (text !== undefined) query.text = text;
  if (phrase !== undefined) query.phrase = phrase;
  if (lang !== undefined) query.lang = lang;
  if (vectors !== undefined) query.vectors = { ...vectors };
  if (vector !== undefined) query.vectors = put(query.vectors, "default", vector, "vector");
  const req = with_context(context, { query, ...rest }) as unknown as QueryRequest;
  if (scope !== undefined) req.filter = put(req.filter, "scope", Array.isArray(scope) ? scope : [scope], "scope");
  if (top_k !== undefined) req.retrieval = put(req.retrieval, "top_k", top_k, "top_k");
  if (max_tokens !== undefined) req.budget = put(req.budget, "max_tokens", max_tokens, "max_tokens");
  check_query(req);
  return [call, req];
}

/** Options of `get`. */
export interface GetOptions extends ReadParams, VersionProjection, CallOptions {
  /** Every version asserted at or before the cutoff, void versions included. */
  history?: boolean;
  /** Return each version's full text. */
  include_text?: boolean;
  /** Restrict to these variants. */
  variants?: string[];
}

/** Options of `lookup`. */
export interface LookupOptions extends GetOptions {
  /** Node IDs to resolve after the URIs. */
  node_ids?: NodeId[];
}

/** Options of `traverse`. */
export interface TraverseOptions extends ReadParams, CallOptions {
  direction: Direction;
  /** Edge kinds; all when left out. */
  kinds?: string[];
  /** Page size, at most 1,000; default 100. */
  limit?: number | null;
  /** The previous page's `next_cursor`. */
  cursor?: string | null;
  /** The page's byte budget: entries count toward `max_bytes` at their JCS length, attrs included; default 4 MiB. */
  budget?: { max_bytes?: number | null };
  /** Include each edge's `attrs` on its entry: every key or the listed keys. */
  include_attrs?: AttrSelection;
  /** Include each edge's `source` on its entry. */
  include_source?: boolean;
  /** Include each edge's canonical reviews on its entry. */
  include_reviews?: boolean;
  /** Include each edge's committing principal on its entry. */
  include_created_by?: boolean;
  /** Include the commit time of each edge's `created_tx` (and of each returned review's `tx`). */
  include_committed_at?: boolean;
  /** Include the batch that created each edge. */
  include_batch_id?: boolean;
}

/** Options of `scan`. */
export interface ScanOptions extends Omit<ScanRequest, "target">, CallOptions {
  target?: ScanRequest["target"];
}

/** Options of `changes`. */
export interface ChangesOptions extends CallOptions {
  /** List changes after this commit. */
  from_tx: IdInput;
  /** Stop after this commit; default the view's `tx`, if pinned. */
  to_tx?: IdInput;
  /** Page size. */
  limit?: number;
  /** Add each row's `created_by`. */
  include_created_by?: boolean;
}

/** A lazy, auto-paging sequence: each iteration fetches pages as it goes. */
export class Pager<T> implements AsyncIterable<T> {
  readonly #items: () => AsyncGenerator<T, void, undefined>;

  /** @internal */
  constructor(items: () => AsyncGenerator<T, void, undefined>) {
    this.#items = items;
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this.#items();
  }

  /** Every item of every page. */
  async collect_all(): Promise<T[]> {
    const out: T[] = [];
    for await (const x of this) out.push(x);
    return out;
  }
}

/** The core reads of a database under one read context. */
export class ReadView {
  /** The database name. */
  readonly database: string;
  /** The read context every request of this view carries. */
  readonly context: Readonly<ReadContext>;
  protected readonly requester: Requester;
  protected readonly path: string;

  /** @internal Use `db.at`, `db.snapshot` or `db.with_overlay`. */
  constructor(requester: Requester, database: string, context: ReadContext = {}) {
    if (!database) throw new TypeError("database name is required");
    this.requester = requester;
    this.database = database;
    this.context = Object.freeze({ ...context });
    this.path = `/v1/db/${encodeURIComponent(database)}`;
  }

  /** A view of the same database with `opts` applied to this view's context. No request is made. */
  at(opts: AtOptions = {}): ReadView {
    return new ReadView(this.requester, this.database, merge_context(this.context, opts as Record<string, unknown>));
  }

  /** The same reads, each resolving to its response with the HTTP metadata. */
  get with_raw_response(): RawMethods<ReadView> {
    return new ReadView(this.requester.as_raw(), this.database, this.context) as unknown as RawMethods<ReadView>;
  }

  protected async read<T>(path: string, json: unknown, call: CallOptions, decode?: (body: unknown) => T): Promise<T> {
    return this.requester.send({ ...call, method: "POST", path: this.path + path, json, retry: "idempotent" }, decode);
  }

  /** `POST /query`: runs a query and returns its EvidencePack. */
  query(text: string, opts?: QueryOptions): Promise<EvidencePack>;
  query(opts: QueryOptions): Promise<EvidencePack>;
  query(text_or_opts: string | QueryOptions, opts?: QueryOptions): Promise<EvidencePack>;
  async query(text_or_opts: string | QueryOptions, opts: QueryOptions = {}): Promise<EvidencePack> {
    const [call, req] = query_request(text_or_opts, opts, this.context);
    return this.read("/query", req, call, (b) => to_pack(b, req));
  }

  /** The node at `uri` with its versions under this view, or `null`. */
  get(uri: string, opts: GetOptions & { history: true }): Promise<LookupItem<LookupHistoryVersion> | null>;
  get(uri: string, opts?: GetOptions & { history?: false }): Promise<LookupItem<LookupCurrentVersion> | null>;
  get(uri: string, opts?: GetOptions): Promise<LookupItem | null>;
  async get(uri: string, opts: GetOptions = {}): Promise<LookupItem | null> {
    return this.lookup_at([uri], opts, (r) => r.results[0] ?? null);
  }

  /** `POST /lookup`: resolves URIs (then `node_ids`), one result each. */
  lookup(uris: string[], opts: LookupOptions & { history: true }): Promise<LookupResult<LookupHistoryVersion>>;
  lookup(uris: string[], opts?: LookupOptions & { history?: false }): Promise<LookupResult<LookupCurrentVersion>>;
  lookup(uris: string[], opts?: LookupOptions): Promise<LookupResult>;
  async lookup(uris: string[], opts: LookupOptions = {}): Promise<LookupResult> {
    return this.lookup_at(uris, opts, (r) => r);
  }

  private async lookup_at<T>(uris: string[], opts: LookupOptions, pick: (r: LookupResult) => T): Promise<T> {
    const [call, rest] = split_call(opts);
    const req = with_context(this.context, { uris, ...rest }) as LookupRequest;
    check_lookup(req);
    return this.read("/lookup", req, call, (b) => pick(b as LookupResult));
  }

  /** `POST /text`: the exact text of a span of a version. */
  async text(version_id: IdInput, span: LocalSpan, opts: ReadParams & CallOptions = {}): Promise<TextResult> {
    const [call, rest] = split_call(opts);
    const req = with_context(this.context, { spans: [{ version_id, byte_start: span.byte_start, byte_len: span.byte_len }], ...rest });
    check_read(req);
    return this.read("/text", req, call);
  }

  /** `POST /traverse`: one page of the edges at the node `uri`. */
  async traverse(uri: string, opts: TraverseOptions): Promise<TraverseResult> {
    const [call, { kinds, ...rest }] = split_call(opts);
    const req = with_context(this.context, { node: uri, ...rest, ...(kinds !== undefined ? { edge_kinds: kinds } : {}) }) as unknown as TraverseRequest;
    check_traverse(req);
    return this.read("/traverse", req, call);
  }

  /** `POST /scan`, lazily: every version, edge or mention row, page by page. */
  scan(opts: ScanOptions & { target: "edges" }): Pager<ScanEdgeRow>;
  scan(opts: ScanOptions & { target: "mentions" }): Pager<ScanMentionRow>;
  scan(opts?: ScanOptions & { target?: "versions" }): Pager<ScanRow>;
  scan(opts?: ScanOptions): Pager<ScanRow | ScanEdgeRow | ScanMentionRow>;
  scan(opts: ScanOptions = {}): Pager<ScanRow | ScanEdgeRow | ScanMentionRow> {
    const [call, rest] = split_call(opts);
    const base = with_context(this.context, rest) as ScanRequest;
    check_scan(base);
    const requester = this.requester.plain();
    const path = this.path;
    return new Pager(async function* () {
      let cursor = base.page?.cursor ?? null;
      for (;;) {
        const req = { ...base, page: { ...base.page, cursor } };
        const page = await requester.send<ScanResponse>({ ...call, method: "POST", path: `${path}/scan`, json: req, retry: "idempotent" });
        yield* base.target === "edges" ? (page.edges ?? []) : base.target === "mentions" ? (page.mentions ?? []) : page.rows;
        if (!page.next_cursor || page.next_cursor === cursor) return;
        cursor = page.next_cursor;
      }
    });
  }

  /** `GET /changes`, lazily: every change-log row after `from_tx`, up to `to_tx`. */
  changes(opts: ChangesOptions): Pager<ChangeRow> {
    const [call, { from_tx, to_tx, limit, include_created_by }] = split_call(opts);
    const last = to_tx ?? this.context.tx;
    const stop = last === undefined ? undefined : BigInt(last);
    const requester = this.requester.plain();
    const path = this.path;
    return new Pager(async function* () {
      let from = BigInt(from_tx);
      for (;;) {
        const query = { from_tx: from, limit, ...(include_created_by === true ? { include_created_by: "true" } : {}) };
        const page = await requester.send<ChangesResponse>({ ...call, method: "GET", path: `${path}/changes`, query });
        for (const row of page.changes) {
          if (stop !== undefined && row.tx > stop) return;
          yield row;
        }
        const next = page.next_from_tx;
        if (next === null || next === undefined || page.changes.length === 0 || next === from) return;
        from = next;
      }
    });
  }

  /** `POST /replay`: replays an audit record; `match` is set when it carries `expect_result_sha256`. */
  async replay(record: AuditRecord | ReplayRequest, opts: CallOptions = {}): Promise<ReplayResult> {
    const body: ReplayRequest = { request: record.request, token: record.token };
    if (record.labels !== undefined) body.labels = record.labels;
    if (record.expect_result_sha256 !== undefined) body.expect_result_sha256 = record.expect_result_sha256;
    return this.read("/replay", body, split_call(opts)[0], (b) => {
      const m = (b as Record<string, unknown> | null)?.["match"];
      return { pack: to_pack(b, record.request), match: typeof m === "boolean" ? m : null };
    });
  }
}
