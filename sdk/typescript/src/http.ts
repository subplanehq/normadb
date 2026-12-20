/**
 * The HTTP transport: Web-standard `fetch`, `Headers`, `AbortController`
 * and `URL` only.
 */

import { NormaApiError, NormaNetworkError, NormaTimeoutError, codeForStatus } from "./errors.ts";
import { parseNormaJson, stringifyNormaJson } from "./json.ts";
import type { NormaErrorBody, ResponseMeta, Tx } from "./types.ts";

/** A `fetch`-compatible function. */
export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

/** A bearer token, or a function that returns one (e.g. to refresh it). */
export type TokenSource = string | (() => string | Promise<string>);

/** Per-call options. */
export interface RequestOptions {
  /** Aborts the request. */
  signal?: AbortSignal;
  /** Overrides the client's timeout; `0` disables it. */
  timeoutMs?: number;
  /** Extra headers. */
  headers?: Record<string, string>;
}

export interface TransportOptions {
  baseUrl: string;
  token?: TokenSource;
  fetch?: FetchLike;
  timeoutMs?: number;
  headers?: Record<string, string>;
}

export interface RawRequest extends RequestOptions {
  method: string;
  /** Path under the base URL, starting with `/v1/`. */
  path: string;
  query?: Record<string, string | number | bigint | undefined | null>;
  /** A JSON body (serialized losslessly), or a raw body with `contentType`. */
  json?: unknown;
  body?: string | Uint8Array;
  contentType?: string;
  /** The least timeout the client's default may impose on this call. */
  minTimeoutMs?: number;
}

export interface RawResponse {
  status: number;
  meta: ResponseMeta;
  text: string;
}

const metaByValue = new WeakMap<object, ResponseMeta>();

/**
 * The HTTP metadata (`x-normadb-tx`, `x-normadb-request-id`, status) of a
 * value returned by the client, if it came from a response.
 */
export function responseMeta(value: unknown): ResponseMeta | undefined {
  return value !== null && typeof value === "object" ? metaByValue.get(value) : undefined;
}

/** @internal */
export function attachMeta<T>(value: T, meta: ResponseMeta): T {
  if (value !== null && typeof value === "object") metaByValue.set(value, meta);
  return value;
}

function parseTxHeader(v: string | null): Tx | null {
  if (v === null) return null;
  const s = v.trim();
  return /^\d+$/.test(s) ? BigInt(s) : null;
}

function atLeast(timeoutMs: number, least: number | undefined): number {
  return timeoutMs === 0 || least === undefined ? timeoutMs : Math.max(timeoutMs, least);
}

export class Transport {
  readonly baseUrl: string;
  private readonly token: TokenSource | undefined;
  private readonly fetchFn: FetchLike;
  private readonly timeoutMs: number;
  private readonly headers: Record<string, string>;

  constructor(opts: TransportOptions) {
    if (!opts.baseUrl) throw new TypeError("baseUrl is required");
    this.baseUrl = opts.baseUrl.replace(/\/+$/, "");
    this.token = opts.token;
    const f = opts.fetch ?? (globalThis as { fetch?: FetchLike }).fetch;
    if (typeof f !== "function") {
      throw new TypeError("no fetch implementation: pass `fetch` in the client options");
    }
    this.fetchFn = opts.fetch ? f : (input, init) => f.call(globalThis, input, init);
    this.timeoutMs = opts.timeoutMs ?? 60_000;
    this.headers = { ...(opts.headers ?? {}) };
  }

  url(path: string, query?: RawRequest["query"]): string {
    const u = new URL(this.baseUrl + path);
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        if (v !== undefined && v !== null) u.searchParams.set(k, String(v));
      }
    }
    return u.toString();
  }

  /** Sends a request and returns the raw response text, throwing on error. */
  async request(req: RawRequest): Promise<RawResponse> {
    const headers = new Headers(this.headers);
    headers.set("accept", "application/json");
    if (this.token !== undefined) {
      const tok = typeof this.token === "function" ? await this.token() : this.token;
      if (tok) headers.set("authorization", `Bearer ${tok}`);
    }
    let body: string | Uint8Array | undefined;
    if (req.json !== undefined) {
      body = stringifyNormaJson(req.json);
      headers.set("content-type", "application/json");
    } else if (req.body !== undefined) {
      body = req.body;
      headers.set("content-type", req.contentType ?? "application/octet-stream");
    }
    for (const [k, v] of Object.entries(req.headers ?? {})) headers.set(k, v);

    const timeoutMs = req.timeoutMs ?? atLeast(this.timeoutMs, req.minTimeoutMs);
    const ctrl = new AbortController();
    let timedOut = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        timedOut = true;
        ctrl.abort();
      }, timeoutMs);
    }
    const outer = req.signal;
    const onOuterAbort = (): void => ctrl.abort(outer?.reason);
    if (outer) {
      if (outer.aborted) ctrl.abort(outer.reason);
      else outer.addEventListener("abort", onOuterAbort, { once: true });
    }

    const url = this.url(req.path, req.query);
    try {
      let res: Response;
      try {
        res = await this.fetchFn(url, {
          method: req.method,
          headers,
          body: body as BodyInit | undefined,
          signal: ctrl.signal,
        });
      } catch (e) {
        if (timedOut) throw new NormaTimeoutError(`${req.method} ${req.path} timed out after ${timeoutMs} ms`, timeoutMs);
        if (outer?.aborted) throw outer.reason ?? e;
        throw new NormaNetworkError(`${req.method} ${req.path} failed: ${(e as Error)?.message ?? String(e)}`, e);
      }
      let text: string;
      try {
        text = await res.text();
      } catch (e) {
        if (timedOut) throw new NormaTimeoutError(`${req.method} ${req.path} timed out after ${timeoutMs} ms`, timeoutMs);
        if (outer?.aborted) throw outer.reason ?? e;
        throw new NormaNetworkError(`${req.method} ${req.path}: reading the body failed`, e);
      }
      const meta: ResponseMeta = {
        status: res.status,
        tx: parseTxHeader(res.headers.get("x-normadb-tx")),
        requestId: res.headers.get("x-normadb-request-id"),
      };
      if (!res.ok) throw toApiError(res.status, text, meta);
      return { status: res.status, meta, text };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      outer?.removeEventListener("abort", onOuterAbort);
    }
  }

  /** Sends a request and parses its JSON body losslessly. */
  async json<T>(req: RawRequest): Promise<T> {
    const res = await this.request(req);
    const value: unknown = res.text.trim() === "" ? null : parseNormaJson(res.text);
    return attachMeta(value as T, res.meta);
  }
}

function toApiError(status: number, text: string, meta: ResponseMeta): NormaApiError {
  let body: unknown = text;
  let code = codeForStatus(status);
  let message = text.trim() || `HTTP ${status}`;
  let details: NormaApiError["details"] = [];
  try {
    body = parseNormaJson(text);
    const e = (body as Partial<NormaErrorBody>)?.error;
    if (e && typeof e === "object") {
      if (typeof e.code === "string") code = e.code;
      if (typeof e.message === "string") message = e.message;
      if (Array.isArray(e.details)) details = e.details;
    }
  } catch {
  }
  return new NormaApiError({ status, code, message, details, requestId: meta.requestId, tx: meta.tx, body });
}
