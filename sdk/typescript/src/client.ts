import { ImportFailed } from "./errors.js";
import {
  DEFAULT_RETRY, parse, toJson, Transport, type Call, type Caller, type RetryPolicy,
} from "./http.js";
import { newRequestId } from "./records.js";
import type * as t from "./types.js";

const IMPORT_BYTES = 8 * 1024 * 1024;
const IMPORT_LINES = 10_000;

export interface ClientOptions {
  /** A key of the engine. Leave it out in a browser, where the proxy signs people in. */
  key?: string;
  /** For each attempt. Must be longer than the longest query deadline in use. Default 40 s. */
  timeoutMs?: number;
  retry?: Partial<RetryPolicy>;
  fetch?: typeof fetch;
}

/** For every request. */
export interface CallOptions { signal?: AbortSignal }
/** For every request that changes something. */
export interface ChangeOptions extends CallOptions {
  /** To repeat a failed change, pass the error's `requestId` and the same content. */
  requestId?: string;
}
export interface WriteOptions extends ChangeOptions {
  branch?: string;
  mode?: "durable" | "fast";
  /** Default: the newest commit that this `Namespace` has seen. */
  base?: number;
}
export interface ImportOptions extends CallOptions {
  branch?: string;
  mode?: "durable" | "fast";
  /** `skip` leaves bad lines out and lists them. Default `reject`. */
  onError?: "reject" | "skip";
  importId?: string;
  /** The first part to send, from `ImportFailed.part`. */
  resumeFrom?: number;
  maxLines?: number;
}
export interface ImportReport {
  importId: string;
  parts: number;
  lines: number;
  seq: number | null;
  /** With the line numbers of the whole input, from 1. */
  rejected: t.Rejected[];
  warnings: t.Warning[];
}

const segment = (name: string): string => {
  if (name === "" || name === "." || name === "..") {
    throw new TypeError(`not a name: ${JSON.stringify(name)}`);
  }
  return encodeURIComponent(name);
};

/**
 * A connection to NormaDB.
 *
 * ```ts
 * const db = new Client("https://norma.example", { key });
 * const ns = db.namespace("acme");
 * const { results } = await ns.search({ text: "supplier contract", limit: 5 });
 * ```
 */
export class Client {
  readonly #http: Transport;
  readonly #caller: Caller | undefined;

  constructor(url: string, options?: ClientOptions);
  /** @internal */
  constructor(http: Transport, options: undefined, caller: Caller);
  constructor(url: string | Transport, options: ClientOptions = {}, caller?: Caller) {
    this.#http = url instanceof Transport ? url : new Transport({
      url,
      key: options.key,
      timeoutMs: options.timeoutMs ?? 40_000,
      retry: { ...DEFAULT_RETRY, ...options.retry },
      fetch: options.fetch ?? fetch,
    });
    this.#caller = caller;
  }

  /**
   * The same connection, acting for one person. Always pass that person's
   * complete group list.
   */
  asCaller(caller: Caller): Client {
    return new Client(this.#http, undefined, structuredClone(caller) as Caller);
  }

  namespace(name: string): Namespace {
    return new Namespace(this, name);
  }

  async namespaces(options?: CallOptions): Promise<string[]> {
    return (await this.call<{ namespaces: string[] }>("GET", "/v1/ns", options)).namespaces;
  }

  async createNamespace(
    name: string, settings: t.NamespaceSettings, options: ChangeOptions = {},
  ): Promise<Namespace> {
    const requestId = options.requestId ?? newRequestId();
    await this.call("PUT", `/v1/ns/${segment(name)}`, {
      signal: options.signal, requestId, json: { request_id: requestId, ...settings },
    });
    return this.namespace(name);
  }

  me(options?: CallOptions): Promise<t.Me> {
    return this.call("GET", "/v1/me", options);
  }

  version(options?: CallOptions): Promise<{ version: string; api: number }> {
    return this.call("GET", "/v1/version", options);
  }

  /** Call any endpoint, with the same retries as everything else. */
  async call<T = unknown>(
    method: string, path: string, options: Omit<Call, "caller" | "body"> & { json?: unknown } = {},
  ): Promise<T> {
    const { json, ...rest } = options;
    return parse(await this.send(
      method, path, json === undefined ? rest : { ...rest, body: toJson(json) },
    )) as T;
  }

  /** @internal */
  send(method: string, path: string, call: Call) {
    return this.#http.request(method, path, { ...call, caller: this.#caller });
  }
}

/**
 * One namespace. Keep the object: it remembers the newest commit it has seen,
 * and sends it along with each write as `base`. The engine uses that to refuse
 * writes that would bring purged records back. If a write fails with
 * `base_too_old`, read the data behind it again, and only then send a new write.
 */
export class Namespace {
  readonly client: Client;
  readonly name: string;
  readonly #path: string;
  #seen: number | undefined;

  constructor(client: Client, name: string) {
    this.client = client;
    this.name = name;
    this.#path = `/v1/ns/${segment(name)}`;
  }

  /** The newest commit seen. Pass it as `min_seq` to read your own writes. */
  get lastSeq(): number | undefined {
    return this.#seen;
  }

  /**
   * Look up the newest commit, and use it as the `base` of later writes. Call
   * this only when no data read before will be written back.
   */
  async refresh(options?: CallOptions): Promise<number> {
    return (await this.info(options)).seq;
  }

  #note<T>(answer: T): T {
    const { seq, snapshot } = (answer ?? {}) as { seq?: unknown; snapshot?: { seq?: unknown } };
    for (const s of [seq, snapshot?.seq]) {
      if (typeof s === "number") this.#seen = Math.max(this.#seen ?? 0, s);
    }
    return answer;
  }

  async #get<T>(path: string, options: CallOptions = {}, query: Call["query"] = {}): Promise<T> {
    return this.#note(
      await this.client.call<T>("GET", this.#path + path, { signal: options.signal, query }),
    );
  }

  async #read<T>(path: string, json: object, options: CallOptions = {}): Promise<T> {
    return this.#note(
      await this.client.call<T>("POST", this.#path + path, { signal: options.signal, json }),
    );
  }

  async #change<T>(
    method: string, path: string, body: object, options: ChangeOptions = {},
  ): Promise<T> {
    const requestId = options.requestId ?? newRequestId();
    return this.#note(await this.client.call<T>(method, this.#path + path, {
      signal: options.signal, requestId, json: { request_id: requestId, ...body },
    }));
  }

  async #delete(path: string, options: ChangeOptions = {}): Promise<void> {
    const requestId = options.requestId ?? newRequestId();
    await this.client.call("DELETE", this.#path + path, {
      signal: options.signal, requestId, query: { request_id: requestId },
    });
  }

  async *#pages<T>(path: string, name: string, body: object, options?: CallOptions) {
    let cursor: string | null | undefined;
    do {
      const page: { [key: string]: unknown } & { next_cursor?: string | null } =
        await this.#read(path, { ...body, cursor }, options);
      yield* page[name] as T[];
      cursor = page.next_cursor;
    } while (cursor);
  }

  async *#getPages<T>(path: string, name: string, options?: CallOptions) {
    let cursor: string | null | undefined;
    do {
      const page: { [key: string]: unknown } & { next_cursor?: string | null } =
        await this.#get(path, options, { cursor: cursor ?? undefined });
      yield* page[name] as T[];
      cursor = page.next_cursor;
    } while (cursor);
  }

  // Reading

  info(options?: CallOptions): Promise<t.NamespaceInfo> {
    return this.#get("", options);
  }

  search(request: t.SearchRequest, options?: CallOptions): Promise<t.SearchResponse> {
    return this.#read("/search", request, options);
  }

  /**
   * Records by ID, in the same order. Null means missing or not visible. Each
   * 1,000 IDs are one request, and later ones may see a newer commit. Pass
   * `snapshot` if all must come from the same one.
   */
  async get(
    ids: readonly string[], request: t.ReadAt & { include?: t.Include } = {},
    options?: CallOptions,
  ): Promise<(t.Stored | null)[]> {
    const found: (t.Stored | null)[] = [];
    for (let i = 0; i < ids.length; i += 1000) {
      const answer = await this.#read<{ records: (t.Stored | null)[] }>(
        "/records/get", { ...request, ids: ids.slice(i, i + 1000) }, options,
      );
      found.push(...answer.records);
    }
    return found;
  }

  /** Every matching record, page by page, from one snapshot. */
  records(request: t.ListRequest = {}, options?: CallOptions): AsyncGenerator<t.Stored> {
    return this.#pages("/records/list", "records", request, options);
  }

  neighbors(request: t.NeighborsRequest, options?: CallOptions): Promise<t.NeighborsResponse> {
    return this.#read("/neighbors", request, options);
  }

  count(request: t.CountRequest = {}, options?: CallOptions): Promise<t.CountResponse> {
    return this.#read("/count", request, options);
  }

  /** Pairs of entities that may be the same. */
  duplicates(
    request: t.ReadAt & { type?: string; limit?: number } = {}, options?: CallOptions,
  ): AsyncGenerator<t.DuplicatePair> {
    return this.#pages("/duplicates", "pairs", request, options);
  }

  // Writing

  /** Apply up to 10,000 operations, all or none. */
  write(operations: readonly t.Operation[], options: WriteOptions = {}): Promise<t.WriteResponse> {
    const { branch, mode, base = this.#seen } = options;
    return this.#change("POST", "/write", { branch, mode, base, operations }, options);
  }

  /** Create the records, or replace them completely. */
  put(records: readonly t.NormaRecord[], options?: WriteOptions): Promise<t.WriteResponse> {
    return this.write(records.map((record) => ({ op: "put", record })), options);
  }

  /** Delete records and their relations. History keeps them. See also `purge`. */
  delete(ids: readonly string[], options?: WriteOptions): Promise<t.WriteResponse> {
    return this.write(ids.map((id) => ({ op: "delete", id })), options);
  }

  requestStatus(
    requestId: string, options?: CallOptions,
  ): Promise<{ status: "committed" | "pending" | "unknown"; seq?: number }> {
    return this.#get(`/requests/${segment(requestId)}`, options);
  }

  // Import and export

  /**
   * Import records or operations of any number, in parts. Each part is applied
   * completely or not at all, but the whole import isn't. Entities must come in
   * the same part as the relations that need them, or in an earlier one.
   */
  async importRecords(
    records:
      | Iterable<t.NormaRecord | t.Operation>
      | AsyncIterable<t.NormaRecord | t.Operation>,
    options: ImportOptions = {},
  ): Promise<ImportReport> {
    const { maxLines = IMPORT_LINES, resumeFrom = 0, signal } = options;
    if (!(maxLines >= 1 && maxLines <= IMPORT_LINES)) {
      throw new RangeError(`maxLines is 1 to ${IMPORT_LINES}`);
    }
    const report: ImportReport = {
      importId: options.importId ?? newRequestId(),
      parts: 0, lines: 0, seq: null, rejected: [], warnings: [],
    };
    let part = 0;
    let firstLine = 1;
    try {
      for await (const { lines, body } of split(records, maxLines)) {
        if (part >= resumeFrom) {
          const requestId = `${report.importId}-${String(part).padStart(6, "0")}`;
          const answer = this.#note(parse(await this.client.send("POST", `${this.#path}/import`, {
            query: {
              request_id: requestId, branch: options.branch, mode: options.mode, base: this.#seen,
              on_error: options.onError,
            },
            body, contentType: "application/x-ndjson", requestId, signal,
          })) as t.WriteResponse & { rejected?: t.Rejected[] });
          report.parts++;
          report.lines += lines;
          report.seq = answer.seq ?? report.seq;
          for (const w of answer.warnings ?? []) report.warnings.push(w);
          for (const r of answer.rejected ?? []) {
            report.rejected.push({ ...r, line: r.line + firstLine - 1 });
          }
        }
        part++;
        firstLine += lines;
      }
    } catch (e) {
      throw new ImportFailed(report.importId, part, e);
    }
    return report;
  }

  /** Every record from one snapshot, however long it takes. */
  async *export(request: t.ExportRequest = {}, options?: CallOptions): AsyncGenerator<t.Stored> {
    const started = await this.#read<{ export: string; cursor: string }>(
      "/exports", request, options,
    );
    const path = `${this.#path}/exports/${segment(started.export)}`;
    try {
      let cursor: string | null = started.cursor;
      while (cursor !== null) {
        const page = await this.client.send("GET", path, {
          query: { cursor }, signal: options?.signal,
        });
        for (const line of page.text.split("\n")) {
          if (line.trim() !== "") yield JSON.parse(line) as t.Stored;
        }
        cursor = page.headers.get("x-norma-next-cursor");
      }
    } finally {
      // It expires by itself, so a failure here must not hide an earlier error.
      await this.client.call("DELETE", path).catch(() => undefined);
    }
  }

  // Branches and merges

  async branches(options?: CallOptions): Promise<t.Branch[]> {
    return (await this.#get<{ branches: t.Branch[] }>("/branches", options)).branches;
  }

  branch(name: string, options?: CallOptions): Promise<t.Branch> {
    return this.#get(`/branches/${segment(name)}`, options);
  }

  createBranch(name: string, options: ChangeOptions & { from?: t.ReadAt } = {}): Promise<t.Branch> {
    return this.#change("POST", "/branches", { name, from: options.from }, options);
  }

  deleteBranch(name: string, options?: ChangeOptions): Promise<void> {
    return this.#delete(`/branches/${segment(name)}`, options);
  }

  /** One page of changes between a branch and its parent. */
  diff(branch: string, request: t.DiffRequest = {}, options?: CallOptions): Promise<t.Diff> {
    return this.#read(`/branches/${segment(branch)}/diff`, request, options);
  }

  checkMerge(
    branch: string, request: t.MergeRequest, options?: CallOptions,
  ): Promise<t.MergeCheck> {
    return this.#read(`/branches/${segment(branch)}/merge/check`, request, options);
  }

  /** Merge exactly the two versions that were reviewed. This is the approval. */
  merge(
    branch: string, request: t.MergeRequest, options?: ChangeOptions,
  ): Promise<t.Changed & { applied: t.Counts | null }> {
    return this.#change("POST", `/branches/${segment(branch)}/merge`, request, options);
  }

  // Retained snapshots

  async snapshots(options?: CallOptions): Promise<t.RetainedSnapshot[]> {
    return (await this.#get<{ snapshots: t.RetainedSnapshot[] }>("/snapshots", options)).snapshots;
  }

  createSnapshot(
    name: string, options: ChangeOptions & { branch?: string; expiresInS?: number } = {},
  ): Promise<t.RetainedSnapshot> {
    const { branch, expiresInS } = options;
    return this.#change("POST", "/snapshots", { name, branch, expires_in_s: expiresInS }, options);
  }

  deleteSnapshot(name: string, options?: ChangeOptions): Promise<void> {
    return this.#delete(`/snapshots/${segment(name)}`, options);
  }

  // Permissions and purges

  acls(options?: CallOptions): AsyncGenerator<t.Acl> {
    return this.#getPages("/acls", "acls", options);
  }

  acl(name: string, options?: CallOptions): Promise<t.Acl> {
    return this.#get(`/acls/${segment(name)}`, options);
  }

  putAcl(
    name: string, rule: { allow: string[]; deny?: string[] }, options?: ChangeOptions,
  ): Promise<t.Changed & { acl: t.Acl }> {
    return this.#change("PUT", `/acls/${segment(name)}`, rule, options);
  }

  putAcls(
    acls: { name: string; allow: string[]; deny?: string[] }[], options?: ChangeOptions,
  ): Promise<t.Changed> {
    return this.#change("POST", "/acls/batch", { acls }, options);
  }

  restrictions(options?: CallOptions): AsyncGenerator<string> {
    return this.#getPages("/restrictions", "ids", options);
  }

  /** Hide records from everyone, on every branch and snapshot, without deleting them. */
  restrict(
    change: { add?: string[]; remove?: string[] }, options?: ChangeOptions,
  ): Promise<t.Changed> {
    return this.#change("POST", "/restrictions", change, options);
  }

  /** Remove records for good, from every branch and snapshot. **This can't be undone.** */
  purge(ids: string[], options: ChangeOptions & { reason?: string } = {}): Promise<t.Purge> {
    return this.#change("POST", "/purges", { ids, reason: options.reason }, options);
  }

  async purges(options?: CallOptions): Promise<t.Purge[]> {
    return (await this.#get<{ purges: t.Purge[] }>("/purges", options)).purges;
  }

  purgeStatus(id: string, options?: CallOptions): Promise<t.Purge> {
    return this.#get(`/purges/${segment(id)}`, options);
  }

  // Ontology and operations

  ontology(request: { branch?: string } = {}, options?: CallOptions): Promise<t.Ontology> {
    return this.#get("/ontology", options, { branch: request.branch });
  }

  checkOntology(
    source: string, options: CallOptions & { branch?: string } = {},
  ): Promise<t.OntologyCheck> {
    return this.#read("/ontology/check", { source, branch: options.branch }, options);
  }

  putOntology(
    source: string, baseVersion: number, options: ChangeOptions & { branch?: string } = {},
  ): Promise<t.Changed & { version: number }> {
    return this.#change(
      "PUT", "/ontology", { source, base_version: baseVersion, branch: options.branch }, options,
    );
  }

  updateSettings(
    settings: Partial<Omit<t.NamespaceSettings, "permissions" | "ontology">>,
    options?: ChangeOptions,
  ): Promise<t.NamespaceInfo> {
    return this.#change("PATCH", "", settings, options);
  }

  status(options?: CallOptions): Promise<t.NamespaceStatus> {
    return this.#get("/status", options);
  }

  usage(options?: CallOptions): Promise<t.Usage> {
    return this.#get("/usage", options);
  }
}

async function* split(
  records: Iterable<unknown> | AsyncIterable<unknown>, maxLines: number,
): AsyncGenerator<{ lines: number; body: string }> {
  const utf8 = new TextEncoder();
  let lines: string[] = [];
  let size = 0;
  let index = 0;
  for await (const record of records) {
    index++;
    const line = `${toJson(record)}\n`;
    const bytes = utf8.encode(line).length;
    if (bytes > IMPORT_BYTES) {
      throw new RangeError(`record ${index} is larger than ${IMPORT_BYTES} bytes`);
    }
    if (lines.length > 0 && (size + bytes > IMPORT_BYTES || lines.length === maxLines)) {
      yield { lines: lines.length, body: lines.join("") };
      lines = [];
      size = 0;
    }
    lines.push(line);
    size += bytes;
  }
  if (lines.length > 0) yield { lines: lines.length, body: lines.join("") };
}
