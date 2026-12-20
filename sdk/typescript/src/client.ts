/**
 * The NormaDB client.
 *
 * ```ts
 * const db = new NormaClient({ base_url, token }).database("ny-law");
 * const pack = await db.query("termination without notice", { vector, scope: "us/ny", top_k: 10 });
 * ```
 */

import { Database } from "./database.ts";
import { NormaError } from "./errors.ts";
import { Requester, split_call, Transport, type CallOptions, type FetchLike, type TokenSource } from "./http.ts";
import { parse_norma_json } from "./json.ts";
import { Pager } from "./view.ts";
import { name_segment } from "./writes.ts";
import type {
  CreateDatabaseRequest,
  DatabaseDeleted,
  DatabaseEntry,
  DatabaseList,
  DatabaseMounted,
  DatabaseUnmounted,
  HealthStatus,
  MountDatabaseRequest,
} from "./types.ts";

/** The least timeout of `delete_database` with `delete_data`: the server waits out its write fence first. */
const DELETE_DATA_TIMEOUT_MS = 300_000;

/** Options of {@link NormaClient}. */
export interface NormaClientOptions {
  /** The `normad` base URL, e.g. `https://normad.example.org`. */
  base_url: string;
  /** Bearer token, or a function returning one. */
  token?: TokenSource;
  /** A `fetch` implementation; default `globalThis.fetch`. */
  fetch?: FetchLike;
  /** Per-attempt request timeout; `0` disables it. Default 60 s. */
  timeout_ms?: number;
  /** Headers sent with every request. */
  headers?: Record<string, string>;
  /** Retries of a retryable failure (exponential backoff, full jitter); `0` disables them. Default 2. */
  max_retries?: number;
}

function parse_loose(text: string): unknown {
  if (text.trim() === "") return null;
  try {
    return parse_norma_json(text);
  } catch {
    return text;
  }
}

/** A client for one `normad` deployment. */
export class NormaClient {
  readonly #requester: Requester;

  constructor(opts: NormaClientOptions) {
    this.#requester = new Requester(new Transport(opts), false);
  }

  /** The database `name`. No request is made. */
  database(name: string): Database {
    return new Database(this.#requester, name);
  }

  async #probe(path: string, opts: CallOptions): Promise<HealthStatus> {
    try {
      const res = await this.#requester.transport.request({ ...opts, method: "GET", path, retry: "never" });
      return { ok: true, status: res.status, body: parse_loose(res.text) };
    } catch (e) {
      if (e instanceof NormaError && e.status !== null) return { ok: false, status: e.status, body: e.body };
      throw e;
    }
  }

  /** `GET /v1/healthz`: whether the server is alive. Never throws on an HTTP error status. */
  async health(opts: CallOptions = {}): Promise<HealthStatus> {
    return this.#probe("/v1/healthz", opts);
  }

  /** `GET /v1/readyz`: whether the server is ready to serve. Never throws on an HTTP error status. */
  async ready(opts: CallOptions = {}): Promise<HealthStatus> {
    return this.#probe("/v1/readyz", opts);
  }

  /** `GET /v1/metrics`: the Prometheus text exposition. */
  async metrics(opts: CallOptions = {}): Promise<string> {
    return (await this.#requester.transport.request({ ...opts, method: "GET", path: "/v1/metrics" })).text;
  }

  /** `POST /v1/databases`: creates a database with a pack. */
  async create_database(req: CreateDatabaseRequest & CallOptions): Promise<Record<string, unknown>> {
    const [call, body] = split_call(req);
    name_segment(body.name, "name");
    name_segment(body.pack_toml, "pack_toml");
    return this.#requester.send({ ...call, method: "POST", path: "/v1/databases", json: body });
  }

  /** `GET /v1/databases`, lazily: every database, page by page. */
  list_databases(opts: CallOptions & { prefix?: string; limit?: number; scan_root?: boolean } = {}): Pager<DatabaseEntry> {
    const [call, { prefix, limit, scan_root }] = split_call(opts);
    const requester = this.#requester;
    return new Pager(async function* () {
      let cursor: string | undefined;
      for (;;) {
        const query = { prefix, cursor, limit, scan_root: scan_root ? "true" : undefined };
        const page = await requester.send<DatabaseList>({ ...call, method: "GET", path: "/v1/databases", query });
        yield* page.databases;
        if (!page.next_cursor || page.next_cursor === cursor) return;
        cursor = page.next_cursor;
      }
    });
  }

  /**
   * `DELETE /v1/databases/{db}`: unmounts the database and, with
   * `delete_data`, deletes its data, waiting out the server's write fence
   * first. Sending it again after an ambiguous failure resumes the
   * deletion; a `404` then means it had finished.
   */
  async delete_database(name: string, opts: CallOptions & { delete_data?: boolean } = {}): Promise<DatabaseDeleted> {
    const [call, { delete_data = false }] = split_call(opts);
    return this.#requester.send({
      ...call,
      method: "DELETE",
      path: `/v1/databases/${name_segment(name, "name")}`,
      json: { confirm_database: name, delete_data },
      ...(delete_data ? { min_timeout_ms: DELETE_DATA_TIMEOUT_MS } : {}),
    });
  }

  /** `POST /v1/databases/{db}/mount`: mounts a database from its storage URL. */
  async mount_database(name: string, req: MountDatabaseRequest & CallOptions): Promise<DatabaseMounted> {
    const [call, body] = split_call(req);
    name_segment(body.storage, "storage");
    return this.#requester.send({ ...call, method: "POST", path: `/v1/databases/${name_segment(name, "name")}/mount`, json: body });
  }

  /** `POST /v1/databases/{db}/unmount`. */
  async unmount_database(name: string, opts: CallOptions = {}): Promise<DatabaseUnmounted> {
    return this.#requester.send({ ...opts, method: "POST", path: `/v1/databases/${name_segment(name, "name")}/unmount`, json: {} });
  }
}
