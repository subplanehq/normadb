/**
 * The NormaDB client (spec 08 §10).
 *
 * ```ts
 * const db = new NormaClient({ baseUrl, token }).database("ny-law");
 * const pack = await db.query({
 *   query: { text: "termination without notice", vectors: { default: vec } },
 *   as_of: "2024-03-01",
 *   retrieval: { top_k: 10 },
 *   budget: { max_tokens: 6000 },
 * });
 * ```
 */

import { rememberRequest, toAuditRecord, type AuditRecordOptions } from "./audit.ts";
import { BatchClient, type BatchOptions, type WaitOptions } from "./batch.ts";
import { NormaApiError } from "./errors.ts";
import { attachMeta, responseMeta, Transport, type FetchLike, type RequestOptions, type TokenSource } from "./http.ts";
import { parseNormaJson } from "./json.ts";
import { INPUT_TABLES } from "./types.ts";
import { encodeRequestVectors } from "./vectors.ts";
import type {
  AuditRecord,
  BatchStatus,
  ChangeRow,
  ChangesOptions,
  ChangesResponse,
  CommitResult,
  CompactRequest,
  CreateDatabaseRequest,
  CreateDraftRequest,
  CreatePinRequest,
  CreateVersionRequest,
  DatabaseDeleted,
  DatabaseEntry,
  DatabaseInfo,
  DatabaseList,
  DatabaseMounted,
  DatabaseUnmounted,
  Draft,
  DraftCreated,
  DraftDeleted,
  DraftPreview,
  DraftSummary,
  EraseRequest,
  EvidencePack,
  ExplainReport,
  HeadResponse,
  HealthStatus,
  LookupCurrentRequest,
  LookupCurrentVersion,
  LookupHistoryRequest,
  LookupHistoryVersion,
  LookupRequest,
  LookupResponse,
  ListDatabasesOptions,
  Manifest,
  MountDatabaseRequest,
  MutateRequest,
  MutationOutcome,
  OpenBatchRequest,
  OpenBatchResponse,
  Pin,
  QueryRequest,
  QueryResult,
  ReplayRequest,
  ReplayResponse,
  RetractRequest,
  ReviewsOutcome,
  ReviewsRequest,
  RollbackRequest,
  SaveDraftRequest,
  StatePatchRequest,
  SyncOutcome,
  SyncRequest,
  TextRequest,
  TextResponse,
  TraverseEntry,
  TraverseRequest,
  TraverseResponse,
  IdInput,
  VerifyCheck,
  VerifyReport,
  ViewResponse,
  WriteOptions,
} from "./types.ts";
import type {
  ScanEdgeRow,
  ScanMentionRow,
  ScanRequest,
  ScanResponse,
  ScanRow,
} from "./scan.ts";

export const IDEMPOTENCY_HEADER = "Idempotency-Key";
export const MAX_IDEMPOTENCY_KEY = 128;

export function validateIdempotencyKey(key: string): string {
  if (typeof key !== "string" || key.length < 1 || key.length > MAX_IDEMPOTENCY_KEY || !/^[\x20-\x7e]+$/.test(key)) {
    throw new TypeError(`idempotency key must be 1..=${MAX_IDEMPOTENCY_KEY} printable ASCII characters`);
  }
  return key;
}

function keyed(opts: WriteOptions, bodyKey: string | undefined, what: string): RequestOptions {
  const { idempotencyKey, ...rest } = opts;
  if (idempotencyKey !== undefined && bodyKey !== undefined && idempotencyKey !== bodyKey) {
    throw new TypeError(`${what}: idempotencyKey differs from the body's idempotency_key`);
  }
  const key = idempotencyKey ?? bodyKey;
  if (key === undefined) return rest;
  return { ...rest, headers: { ...(rest.headers ?? {}), [IDEMPOTENCY_HEADER]: validateIdempotencyKey(key) } };
}

/**
 * The least timeout of {@link NormaClient.deleteDatabase} with `deleteData`:
 * the server waits out its write fence (75 s by default) before it deletes
 * anything.
 */
export const DELETE_DATA_TIMEOUT_MS = 300_000;

function databasePath(name: string, suffix = ""): string {
  if (!name) throw new TypeError("database name is required");
  return `/v1/databases/${encodeURIComponent(name)}${suffix}`;
}

/** Options of {@link NormaClient}. */
export interface NormaClientOptions {
  /** The `normad` base URL, e.g. `https://normad.example.org`. */
  baseUrl: string;
  /** Bearer token, or a function returning one. */
  token?: TokenSource;
  /** A `fetch` implementation; default `globalThis.fetch`. */
  fetch?: FetchLike;
  /** Default per-request timeout; `0` disables it. Default 60 s. */
  timeoutMs?: number;
  /** Headers sent with every request. */
  headers?: Record<string, string>;
}

/** A client for one `normad` deployment. */
export class NormaClient {
  /** @internal */
  readonly transport: Transport;

  constructor(opts: NormaClientOptions) {
    this.transport = new Transport(opts);
  }

  /** A client for the database `name`. */
  database(name: string): DatabaseClient {
    return new DatabaseClient(this.transport, name);
  }

  /** `GET /v1/healthz`. Never throws on an HTTP error status. */
  healthz(opts?: RequestOptions): Promise<HealthStatus> {
    return this.health("/v1/healthz", opts);
  }

  /** `GET /v1/readyz`. Never throws on an HTTP error status. */
  readyz(opts?: RequestOptions): Promise<HealthStatus> {
    return this.health("/v1/readyz", opts);
  }

  private async health(path: string, opts: RequestOptions = {}): Promise<HealthStatus> {
    try {
      const res = await this.transport.request({ ...opts, method: "GET", path });
      return { ok: true, status: res.status, body: parseLoose(res.text) };
    } catch (e) {
      if (e instanceof NormaApiError) return { ok: false, status: e.status, body: e.body };
      throw e;
    }
  }

  /** `POST /v1/databases`: creates a database with a pack. */
  createDatabase(req: CreateDatabaseRequest, opts: RequestOptions = {}): Promise<Record<string, unknown>> {
    const { pack, pack_toml, ...rest } = req;
    const toml = pack_toml ?? pack;
    if (typeof toml !== "string" || toml === "") throw new TypeError("createDatabase: pack_toml is required");
    return this.transport.json({ ...opts, method: "POST", path: "/v1/databases", json: { ...rest, pack_toml: toml } });
  }

  listDatabases(o: ListDatabasesOptions = {}, opts: RequestOptions = {}): Promise<DatabaseList> {
    return this.transport.json({
      ...opts,
      method: "GET",
      path: "/v1/databases",
      query: { prefix: o.prefix, cursor: o.cursor, limit: o.limit, scan_root: o.scan_root ? "true" : undefined },
    });
  }

  async *listAllDatabases(
    o: Omit<ListDatabasesOptions, "cursor"> = {},
    opts?: RequestOptions,
  ): AsyncGenerator<DatabaseEntry, void, undefined> {
    let cursor: string | undefined;
    for (;;) {
      const page = await this.listDatabases({ ...o, cursor }, opts);
      yield* page.databases;
      if (!page.next_cursor || page.next_cursor === cursor) return;
      cursor = page.next_cursor;
    }
  }

  getDatabase(name: string, opts: RequestOptions = {}): Promise<DatabaseInfo> {
    return this.transport.json({ ...opts, method: "GET", path: databasePath(name) });
  }

  /**
   * `DELETE /v1/databases/{db}`: unmounts the database and, with
   * `deleteData`, deletes its data. Deleting data waits out the server's
   * write fence first, so the call waits at least
   * {@link DELETE_DATA_TIMEOUT_MS} unless `opts.timeoutMs` is given. It is
   * never retried: sending it again after an ambiguous failure resumes the
   * deletion, and a `404` then means it had already finished.
   */
  deleteDatabase(name: string, deleteData = false, opts: RequestOptions = {}): Promise<DatabaseDeleted> {
    return this.transport.json({
      ...opts,
      method: "DELETE",
      path: databasePath(name),
      json: { confirm_database: name, delete_data: deleteData },
      minTimeoutMs: deleteData ? DELETE_DATA_TIMEOUT_MS : undefined,
    });
  }

  mountDatabase(name: string, req: MountDatabaseRequest | string, opts: RequestOptions = {}): Promise<DatabaseMounted> {
    const body = typeof req === "string" ? { storage: req } : req;
    if (!body || typeof body.storage !== "string" || body.storage === "") {
      throw new TypeError("mountDatabase: storage must be a non-empty URL");
    }
    return this.transport.json({ ...opts, method: "POST", path: databasePath(name, "/mount"), json: body });
  }

  unmountDatabase(name: string, opts: RequestOptions = {}): Promise<DatabaseUnmounted> {
    return this.transport.json({ ...opts, method: "POST", path: databasePath(name, "/unmount"), json: {} });
  }
}

function parseLoose(text: string): unknown {
  if (text.trim() === "") return null;
  try {
    return parseNormaJson(text);
  } catch {
    return text;
  }
}

function idString(v: IdInput, what: string): string {
  if (typeof v === "bigint") {
    if (v < 0n) throw new RangeError(`${what} must be non-negative`);
    return v.toString();
  }
  if (!Number.isSafeInteger(v) || v < 0) throw new RangeError(`${what} must be a non-negative safe integer or a bigint`);
  return String(v);
}

/** A client for one database. */
export class DatabaseClient {
  /** @internal */
  readonly transport: Transport;
  /** The database name. */
  readonly name: string;
  /** @internal `/v1/db/{db}`. */
  readonly dbPath: string;

  /** @internal Use `NormaClient.database`. */
  constructor(transport: Transport, name: string) {
    if (!name) throw new TypeError("database name is required");
    this.transport = transport;
    this.name = name;
    this.dbPath = `/v1/db/${encodeURIComponent(name)}`;
  }

  private post<T>(path: string, json: unknown, opts: RequestOptions = {}): Promise<T> {
    return this.transport.json<T>({ ...opts, method: "POST", path: this.dbPath + path, json });
  }

  private get<T>(path: string, opts: RequestOptions = {}, query?: Record<string, string | number | undefined>): Promise<T> {
    return this.transport.json<T>({ ...opts, method: "GET", path: this.dbPath + path, query });
  }


  /** `GET /head`: head commit, pack, settings. */
  head(opts?: RequestOptions): Promise<HeadResponse> {
    return this.get("/head", opts);
  }

  /** `POST /query`: runs a query and returns its EvidencePack. */
  async query(req: QueryRequest, opts?: RequestOptions): Promise<EvidencePack> {
    return (await this.queryWithExplain(req, opts)).pack;
  }

  /**
   * `POST /query`, returning the explain report too when `explain` is set.
   * The report is outside `result_sha256` and is never part of the pack.
   */
  async queryWithExplain(req: QueryRequest, opts?: RequestOptions): Promise<QueryResult> {
    if (!req || typeof req !== "object" || !req.query || (req.query.text === undefined && req.query.vectors === undefined)) {
      throw new TypeError("query: at least one of query.text and query.vectors is required");
    }
    const body = await this.post<Record<string, unknown>>("/query", req, opts);
    const result = splitPack(body);
    rememberRequest(result.pack, req);
    return result;
  }

  /** The audit record of a pack returned by {@link query}. */
  auditRecord(pack: EvidencePack, request?: QueryRequest, opts?: AuditRecordOptions): AuditRecord {
    return toAuditRecord(pack, request, opts);
  }

  /**
   * `POST /lookup`: resolves URIs or node IDs under the read context
   * (`as_of`, `assertion_cutoff`, …). With `history: true` every version
   * asserted at or before the cutoff is returned, void versions included,
   * as {@link LookupHistoryVersion}; otherwise the effective versions, as
   * {@link LookupCurrentVersion}.
   */
  lookup(req: LookupHistoryRequest, opts?: RequestOptions): Promise<LookupResponse<LookupHistoryVersion>>;
  lookup(req: LookupCurrentRequest, opts?: RequestOptions): Promise<LookupResponse<LookupCurrentVersion>>;
  lookup(req: LookupRequest, opts?: RequestOptions): Promise<LookupResponse>;
  lookup(req: LookupRequest, opts?: RequestOptions): Promise<LookupResponse> {
    return this.post("/lookup", req, opts);
  }

  /** `POST /text`: fetches exact spans (honours `assertion_cutoff`). */
  text(req: TextRequest, opts?: RequestOptions): Promise<TextResponse> {
    return this.post("/text", req, opts);
  }

  /** `POST /traverse`: one hop of adjacency (honours `assertion_cutoff`). */
  traverse(req: TraverseRequest, opts?: RequestOptions): Promise<TraverseResponse> {
    return this.post("/traverse", req, opts);
  }

  /** Every traverse entry, following `next_cursor` page by page. */
  async *traverseAll(req: TraverseRequest, opts?: RequestOptions): AsyncGenerator<TraverseEntry, void, undefined> {
    let cursor = req.cursor ?? null;
    for (;;) {
      const page = await this.traverse({ ...req, cursor }, opts);
      yield* page.entries;
      if (!page.next_cursor) return;
      cursor = page.next_cursor;
    }
  }

  scan(req: ScanRequest, opts?: RequestOptions): Promise<ScanResponse> {
    return this.post("/scan", req, opts);
  }

  async *scanAll(req: ScanRequest, opts?: RequestOptions): AsyncGenerator<ScanRow, void, undefined> {
    for await (const page of this.scanPages({ ...req, target: undefined }, opts)) yield* page.rows;
  }

  async *scanAllEdges(req: ScanRequest, opts?: RequestOptions): AsyncGenerator<ScanEdgeRow, void, undefined> {
    for await (const page of this.scanPages({ ...req, target: "edges" }, opts)) yield* page.edges ?? [];
  }

  async *scanAllMentions(req: ScanRequest, opts?: RequestOptions): AsyncGenerator<ScanMentionRow, void, undefined> {
    for await (const page of this.scanPages({ ...req, target: "mentions" }, opts)) yield* page.mentions ?? [];
  }

  private async *scanPages(req: ScanRequest, opts?: RequestOptions): AsyncGenerator<ScanResponse, void, undefined> {
    let cursor = req.page?.cursor ?? null;
    for (;;) {
      const page = await this.scan({ ...req, page: { ...req.page, cursor } }, opts);
      yield page;
      if (!page.next_cursor || page.next_cursor === cursor) return;
      cursor = page.next_cursor;
    }
  }

  /**
   * `POST /replay`: replays a recorded query. Accepts a replay request or
   * an {@link AuditRecord}. `match` is set when `expect_result_sha256` is.
   */
  async replay(req: ReplayRequest | AuditRecord, opts?: RequestOptions): Promise<ReplayResponse> {
    const body: ReplayRequest = { request: req.request, token: req.token };
    if (req.labels !== undefined) body.labels = req.labels;
    if (req.expect_result_sha256 !== undefined) body.expect_result_sha256 = req.expect_result_sha256;
    const res = await this.post<Record<string, unknown>>("/replay", body, opts);
    const { pack } = splitPack(res);
    const match = typeof res["match"] === "boolean" ? (res["match"] as boolean) : null;

    rememberRequest(pack, req.request);
    return attachMetaFrom(res, { pack, match });
  }

  /** `GET /changes`: change-log rows after `from_tx`. */
  async changes(opts: ChangesOptions & RequestOptions = {}): Promise<ChangesResponse> {
    const { from_tx, limit, ...rest } = opts;
    return this.get("/changes", rest, {
      from_tx: from_tx === undefined ? undefined : idString(from_tx, "from_tx"),
      limit,
    });
  }

  /** Every change-log row after `from_tx`, following the cursor until caught up. */
  async *changesAll(opts: ChangesOptions & RequestOptions = {}): AsyncGenerator<ChangeRow, void, undefined> {
    let from: IdInput | undefined = opts.from_tx;
    for (;;) {
      const page = await this.changes({ ...opts, from_tx: from });
      yield* page.changes;
      if (page.next_from_tx === null || page.next_from_tx === undefined || page.changes.length === 0) return;
      if (from !== undefined && BigInt(from) === page.next_from_tx) return;
      from = page.next_from_tx;
    }
  }

  /** `GET /manifests/{tx}` (audit). */
  async manifest(tx: IdInput, opts?: RequestOptions): Promise<Manifest> {
    return this.get(`/manifests/${idString(tx, "tx")}`, opts);
  }

  /** `GET /views/{tx}` (audit): canonical file list for external engines. */
  async view(tx: IdInput, opts?: RequestOptions): Promise<ViewResponse> {
    return this.get(`/views/${idString(tx, "tx")}`, opts);
  }


  /** `POST /batches`: opens a batch. */
  async openBatch(req: OpenBatchRequest, opts: RequestOptions & BatchOptions = {}): Promise<BatchClient> {
    if (!req || typeof req.producer !== "string" || req.producer === "") throw new TypeError("openBatch: producer is required");
    const { validate, maxUploadBytes, ...reqOpts } = opts;
    const res = await this.post<OpenBatchResponse>("/batches", req, reqOpts);
    if (!res || typeof res.batch_id !== "string") throw new TypeError("openBatch: the response has no batch_id");
    return new BatchClient(this, res.batch_id, { validate, maxUploadBytes });
  }

  /** A client for an existing batch, e.g. to poll it from another process. */
  batch(batchId: string, opts?: BatchOptions): BatchClient {
    return new BatchClient(this, batchId, opts);
  }

  /**
   * Opens a batch, lets `fill` add records, then commits it and waits for
   * the result. If `fill` throws, the batch is discarded.
   */
  async withBatch(
    req: OpenBatchRequest,
    fill: (batch: BatchClient) => void | Promise<void>,
    opts: WaitOptions & BatchOptions = {},
  ): Promise<BatchStatus> {
    const b = await this.openBatch(req, opts);
    try {
      await fill(b);
    } catch (e) {
      await b.discard().catch(() => undefined);
      throw e;
    }
    return b.commit(opts);
  }

  /** `POST /reviews`: submits reviews and lifecycle changes. */
  reviews(req: ReviewsRequest, opts: WriteOptions = {}): Promise<ReviewsOutcome> {
    return this.post("/reviews", req, keyed(opts, req.idempotency_key, "reviews"));
  }

  /** `POST /rollback`: withdraws batches. */
  rollback(req: RollbackRequest, opts?: RequestOptions): Promise<CommitResult> {
    return this.post("/rollback", req, opts);
  }

  /** `POST /erase`: erases items. */
  erase(req: EraseRequest, opts: WriteOptions = {}): Promise<CommitResult> {
    return this.post("/erase", req, keyed(opts, req.idempotency_key, "erase"));
  }

  private write<T>(method: string, path: string, json: unknown, bodyKey: string | undefined, opts: WriteOptions, what: string): Promise<T> {
    return this.transport.json<T>({ ...keyed(opts, bodyKey, what), method, path: this.dbPath + path, json });
  }

  mutate(req: MutateRequest, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const rows = INPUT_TABLES.some((t) => {
      const v = req?.[t];
      return Array.isArray(v) && v.length > 0;
    });
    if (!rows) throw new TypeError("mutate: the request carries no rows");
    return this.write("POST", "/mutate", encodeRequestVectors(req), req.idempotency_key, opts, "mutate");
  }

  createVersion(req: CreateVersionRequest, opts: WriteOptions = {}): Promise<MutationOutcome> {
    if (!req || (req.node === undefined) === (req.node_uri === undefined)) {
      throw new TypeError("createVersion: exactly one of node and node_uri is required");
    }
    return this.write("POST", "/versions", encodeRequestVectors(req), req.idempotency_key, opts, "createVersion");
  }

  updateVersionState(versionId: IdInput, req: StatePatchRequest, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const path = `/versions/${idString(versionId, "versionId")}/state`;
    return this.write("PATCH", path, req, req.idempotency_key, opts, "updateVersionState");
  }

  updateEdgeState(edgeId: IdInput, req: StatePatchRequest, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const path = `/edges/${idString(edgeId, "edgeId")}/state`;
    return this.write("PATCH", path, req, req.idempotency_key, opts, "updateEdgeState");
  }

  retractVersion(versionId: IdInput, req: RetractRequest = {}, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const path = `/versions/${idString(versionId, "versionId")}/retract`;
    return this.write("POST", path, req, req.idempotency_key, opts, "retractVersion");
  }

  retractEdge(edgeId: IdInput, req: RetractRequest = {}, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const path = `/edges/${idString(edgeId, "edgeId")}/retract`;
    return this.write("POST", path, req, req.idempotency_key, opts, "retractEdge");
  }

  createDraft(req: CreateDraftRequest, opts?: RequestOptions): Promise<DraftCreated> {
    return this.post("/drafts", { ...req, payload: encodeRequestVectors(req.payload) }, opts);
  }

  async listDrafts(opts?: RequestOptions): Promise<DraftSummary[]> {
    const res = await this.get<{ drafts: DraftSummary[] }>("/drafts", opts);
    return attachMetaFrom(res, res?.drafts ?? []);
  }

  getDraft(draftId: string, opts?: RequestOptions): Promise<Draft> {
    return this.get(draftPath(draftId), opts);
  }

  saveDraft(draftId: string, req: SaveDraftRequest, opts: RequestOptions = {}): Promise<DraftSummary> {
    return this.transport.json({ ...opts, method: "PUT", path: this.dbPath + draftPath(draftId), json: { ...req, payload: encodeRequestVectors(req.payload) } });
  }

  deleteDraft(draftId: string, opts: RequestOptions = {}): Promise<DraftDeleted> {
    return this.transport.json({ ...opts, method: "DELETE", path: this.dbPath + draftPath(draftId) });
  }

  previewDraft(draftId: string, opts?: RequestOptions): Promise<DraftPreview> {
    return this.post(draftPath(draftId, "/preview"), {}, opts);
  }

  async previewDraftQuery(draftId: string, query: QueryRequest, opts?: RequestOptions): Promise<EvidencePack> {
    const body = await this.post<Record<string, unknown>>(draftPath(draftId, "/preview"), { query }, opts);
    const { pack } = splitPack(body);
    rememberRequest(pack, query);
    return pack;
  }

  submitDraft(draftId: string, opts: WriteOptions = {}): Promise<MutationOutcome> {
    return this.write("POST", draftPath(draftId, "/submit"), {}, undefined, opts, "submitDraft");
  }

  sync(req: SyncRequest, opts: WriteOptions = {}): Promise<SyncOutcome> {
    return this.write("POST", "/sync", encodeRequestVectors(req), req.idempotency_key, opts, "sync");
  }

  syncBulk(req: SyncRequest, opts: WriteOptions = {}): Promise<SyncOutcome> {
    return this.write("POST", "/sync/bulk", encodeRequestVectors(req), req.idempotency_key, opts, "syncBulk");
  }


  /** `POST /pins`. */
  createPin(req: CreatePinRequest, opts?: RequestOptions): Promise<Pin> {
    return this.post("/pins", req, opts);
  }

  /** `GET /pins`. */
  async listPins(opts?: RequestOptions): Promise<Pin[]> {
    const res = await this.get<Pin[] | { pins: Pin[] }>("/pins", opts);
    return Array.isArray(res) ? res : attachMetaFrom(res, res?.pins ?? []);
  }

  /** `DELETE /pins/{id}`. */
  async deletePin(pinId: string, opts: RequestOptions = {}): Promise<void> {
    await this.transport.request({ ...opts, method: "DELETE", path: `${this.dbPath}/pins/${encodeURIComponent(pinId)}` });
  }

  /** `PUT /pack`: activates a pack version, given its TOML source. */
  updatePack(packToml: string, opts: RequestOptions = {}): Promise<Record<string, unknown>> {
    return this.transport.json({
      ...opts,
      method: "PUT",
      path: `${this.dbPath}/pack`,
      body: packToml,
      contentType: "application/toml",
    });
  }

  /** `PATCH /settings`. */
  updateSettings(patch: Record<string, unknown>, opts: RequestOptions = {}): Promise<Record<string, unknown>> {
    return this.transport.json({ ...opts, method: "PATCH", path: `${this.dbPath}/settings`, json: patch });
  }

  /** `POST /compact`: requests compaction. */
  compact(req: CompactRequest = {}, opts?: RequestOptions): Promise<Record<string, unknown>> {
    const body: { all?: boolean; segment_ids?: string[] } = {};
    const all = req.all ?? req.all_segments;
    if (all !== undefined) body.all = all;
    if (req.segment_ids && req.segment_ids.length > 0) {
      body.segment_ids = req.segment_ids.map((s) =>
        typeof s === "string" ? s : BigInt(s).toString(16).padStart(16, "0"),
      );
    }
    return this.post("/compact", body, opts);
  }

  /** `POST /verify`: runs verification checks (all when omitted). */
  verify(checks?: VerifyCheck[], opts?: RequestOptions): Promise<VerifyReport> {
    return this.post("/verify", checks === undefined ? {} : { checks }, opts);
  }
}

function draftPath(draftId: string, suffix = ""): string {
  if (!draftId) throw new TypeError("draft id is required");
  return `/drafts/${encodeURIComponent(draftId)}${suffix}`;
}

/** Separates the pack from an explain report or a `{pack, …}` envelope. */
function splitPack(body: Record<string, unknown>): QueryResult {
  if (!body || typeof body !== "object") throw new TypeError("expected an EvidencePack");
  let pack: EvidencePack;
  let explain: ExplainReport | undefined;
  if (body["pack"] && typeof body["pack"] === "object" && body["normadb"] === undefined) {
    pack = body["pack"] as EvidencePack;
    explain = (body["explain"] as ExplainReport | undefined) ?? undefined;
  } else {
    const { explain: ex, match: _match, ...rest } = body;
    pack = rest as unknown as EvidencePack;
    explain = (ex as ExplainReport | undefined) ?? undefined;
  }
  attachMetaFrom(body, pack);
  const result: QueryResult = { pack };
  if (explain !== undefined) result.explain = explain;
  return attachMetaFrom(body, result);
}

function attachMetaFrom<T>(from: unknown, to: T): T {
  const m = responseMeta(from);
  return m ? attachMeta(to, m) : to;
}
