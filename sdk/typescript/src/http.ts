/**
 * The HTTP transport: Web-standard `fetch`, `Headers`, `AbortController`
 * and `URL` only, with automatic retries of safe requests.
 */

import { NormaError, NormaNetworkError, NormaTimeoutError, code_for_status } from "./errors.ts";
import { parse_norma_json, stringify_norma_json } from "./json.ts";
import type { NormaErrorBody, Tx } from "./types.ts";

/** A `fetch`-compatible function. */
export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

/** A bearer token, or a function that returns one (e.g. to refresh it). */
export type TokenSource = string | (() => string | Promise<string>);

/** Per-call transport options, accepted by every method's options. */
export interface CallOptions {
  /** Aborts the request, including any retry wait. */
  signal?: AbortSignal;
  /** Overrides the client's per-attempt timeout; `0` disables it. */
  timeout_ms?: number;
  /** Extra headers. */
  headers?: Record<string, string>;
}

/** A response with its HTTP metadata, from `with_raw_response`. */
export interface RawResponse<T> {
  /** `x-normadb-tx`: the commit served or written. */
  tx: Tx | null;
  /** `x-normadb-request-id`. */
  request_id: string | null;
  /** Every response header. */
  headers: Headers;
  /** The value the method returns without `with_raw_response`. */
  data: T;
}

/** The header carrying a write's idempotency key. */
export const IDEMPOTENCY_HEADER = "Idempotency-Key";

export interface TransportOptions {
  base_url: string;
  token?: TokenSource;
  fetch?: FetchLike;
  timeout_ms?: number;
  headers?: Record<string, string>;
  max_retries?: number;
}

export interface HttpRequest extends CallOptions {
  method: string;
  path: string;
  query?: Record<string, string | number | bigint | undefined | null>;
  json?: unknown;
  body?: string | Uint8Array;
  content_type?: string;
  min_timeout_ms?: number;
  idempotent?: boolean;
}

export interface HttpResponse {
  status: number;
  headers: Headers;
  text: string;
  tx: Tx | null;
  request_id: string | null;
}

const BASE_DELAY_MS = 500;
const MAX_DELAY_MS = 8_000;
const MAX_RETRY_AFTER_S = 30;

function parse_tx(v: string | null): Tx | null {
  const s = v?.trim() ?? "";
  return /^\d+$/.test(s) ? BigInt(s) : null;
}

function at_least(timeout_ms: number, least: number | undefined): number {
  return timeout_ms === 0 || least === undefined ? timeout_ms : Math.max(timeout_ms, least);
}

/** Waits `ms`, rejecting with the signal's reason when it aborts first. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const onAbort = (): void => {
      clearTimeout(t);
      reject(signal?.reason);
    };
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function api_error(res: HttpResponse): NormaError {
  let body: unknown = res.text;
  let e: Partial<NormaErrorBody["error"]> = {};
  try {
    body = parse_norma_json(res.text);
    const inner = (body as Partial<NormaErrorBody> | null)?.error;
    if (inner && typeof inner === "object") e = inner;
  } catch {
    body = res.text;
  }
  const text = (v: unknown): string | null => (typeof v === "string" ? v : null);
  return new NormaError({
    status: res.status,
    code: text(e.code) ?? code_for_status(res.status),
    message: text(e.message) ?? (res.text.trim() || `HTTP ${res.status}`),
    rule: text(e.rule),
    param: text(e.param),
    hint: text(e.hint),
    details: Array.isArray(e.details) ? e.details : [],
    request_id: res.request_id,
    tx: res.tx,
    body,
  });
}

function retry_delay_ms(failure: NormaError, retry_after: string | null, safe: boolean, attempt: number): number | null {
  const s = failure.status;
  const refused = s === 429 || (s === 503 && failure.rule === "wal_backpressure");
  const transient = s === null || s === 502 || s === 503 || s === 504;
  if (!refused && !(safe && transient)) return null;
  const seconds = retry_after !== null && /^\d+$/.test(retry_after.trim()) ? Number(retry_after.trim()) : null;
  if (seconds !== null) return Math.min(seconds, MAX_RETRY_AFTER_S) * 1000;
  return Math.random() * Math.min(MAX_DELAY_MS, BASE_DELAY_MS * 2 ** attempt);
}

export class Transport {
  readonly base_url: string;
  private readonly token: TokenSource | undefined;
  private readonly fetch_fn: FetchLike;
  private readonly timeout_ms: number;
  private readonly headers: Record<string, string>;
  private readonly max_retries: number;

  constructor(opts: TransportOptions) {
    if (!opts.base_url) throw new TypeError("base_url is required");
    const max = opts.max_retries ?? 2;
    if (!Number.isInteger(max) || max < 0) throw new TypeError("max_retries must be a non-negative integer");
    this.base_url = opts.base_url.replace(/\/+$/, "");
    this.token = opts.token;
    const f = opts.fetch ?? (globalThis as { fetch?: FetchLike }).fetch;
    if (typeof f !== "function") throw new TypeError("no fetch implementation: pass `fetch` in the client options");
    this.fetch_fn = opts.fetch ? f : (input, init) => f.call(globalThis, input, init);
    this.timeout_ms = opts.timeout_ms ?? 60_000;
    this.headers = { ...(opts.headers ?? {}) };
    this.max_retries = max;
  }

  url(path: string, query?: HttpRequest["query"]): string {
    const u = new URL(this.base_url + path);
    for (const [k, v] of Object.entries(query ?? {})) {
      if (v !== undefined && v !== null) u.searchParams.set(k, String(v));
    }
    return u.toString();
  }

  /**
   * Sends a request, retrying retryable outcomes: a safe request (a GET, a
   * read POST, or one carrying an idempotency key) on transport errors,
   * timeouts, 429, 502, 503 and 504; any other on 429 and on 503
   * `wal_backpressure` only.
   */
  async request(req: HttpRequest): Promise<HttpResponse> {
    const headers = new Headers(this.headers);
    headers.set("accept", "application/json");
    let body: string | Uint8Array | undefined;
    if (req.json !== undefined) {
      body = stringify_norma_json(req.json);
      headers.set("content-type", "application/json");
    } else if (req.body !== undefined) {
      body = req.body;
      headers.set("content-type", req.content_type ?? "application/octet-stream");
    }
    for (const [k, v] of Object.entries(req.headers ?? {})) headers.set(k, v);
    const safe = req.method === "GET" || req.idempotent === true || headers.has(IDEMPOTENCY_HEADER);
    for (let attempt = 0; ; attempt++) {
      let failure: NormaError;
      let retry_after: string | null = null;
      try {
        const res = await this.attempt(req, headers, body);
        if (res.status >= 200 && res.status < 300) return res;
        failure = api_error(res);
        retry_after = res.headers.get("retry-after");
      } catch (e) {
        if (!(e instanceof NormaNetworkError || e instanceof NormaTimeoutError)) throw e;
        failure = e;
      }
      const wait = attempt < this.max_retries ? retry_delay_ms(failure, retry_after, safe, attempt) : null;
      if (wait === null) throw failure;
      await sleep(wait, req.signal);
    }
  }

  private async attempt(req: HttpRequest, headers: Headers, body: string | Uint8Array | undefined): Promise<HttpResponse> {
    if (this.token !== undefined) {
      const tok = typeof this.token === "function" ? await this.token() : this.token;
      if (tok) headers.set("authorization", `Bearer ${tok}`);
    }
    const timeout_ms = req.timeout_ms ?? at_least(this.timeout_ms, req.min_timeout_ms);
    const ctrl = new AbortController();
    let timed_out = false;
    const timer =
      timeout_ms > 0
        ? setTimeout(() => {
            timed_out = true;
            ctrl.abort();
          }, timeout_ms)
        : undefined;
    const outer = req.signal;
    const onOuterAbort = (): void => ctrl.abort(outer?.reason);
    if (outer?.aborted) ctrl.abort(outer.reason);
    else outer?.addEventListener("abort", onOuterAbort, { once: true });
    const what = `${req.method} ${req.path}`;
    const fail = (e: unknown, doing: string): never => {
      if (timed_out) throw new NormaTimeoutError(`${what} timed out after ${timeout_ms} ms`, timeout_ms);
      if (outer?.aborted) throw outer.reason ?? e;
      throw new NormaNetworkError(`${what}: ${doing} failed: ${(e as Error)?.message ?? String(e)}`, e);
    };
    try {
      const res = await this.fetch_fn(this.url(req.path, req.query), {
        method: req.method,
        headers,
        body: body as BodyInit | undefined,
        signal: ctrl.signal,
      }).catch((e: unknown) => fail(e, "the request"));
      const text = await res.text().catch((e: unknown) => fail(e, "reading the body"));
      return {
        status: res.status,
        headers: res.headers,
        text,
        tx: parse_tx(res.headers.get("x-normadb-tx")),
        request_id: res.headers.get("x-normadb-request-id"),
      };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      outer?.removeEventListener("abort", onOuterAbort);
    }
  }
}

/**
 * Sends requests and decodes their JSON bodies. In raw mode every call
 * resolves to a {@link RawResponse} around the decoded value instead.
 */
export class Requester {
  readonly transport: Transport;
  readonly raw: boolean;

  constructor(transport: Transport, raw: boolean) {
    this.transport = transport;
    this.raw = raw;
  }

  /** The same transport in raw mode. */
  as_raw(): Requester {
    return new Requester(this.transport, true);
  }

  /** The same transport, never raw: for calls made of several requests. */
  plain(): Requester {
    return this.raw ? new Requester(this.transport, false) : this;
  }

  async send<T>(req: HttpRequest, decode: (body: unknown) => T = (b) => b as T): Promise<T> {
    const res = await this.transport.request(req);
    const data = decode(res.text.trim() === "" ? null : parse_norma_json(res.text));
    if (!this.raw) return data;
    const raw: RawResponse<T> = { tx: res.tx, request_id: res.request_id, headers: res.headers, data };
    return raw as unknown as T;
  }
}

/** Splits the transport options off a method's options. */
export function split_call<T extends CallOptions>(opts: T): [CallOptions, Omit<T, keyof CallOptions>] {
  const { signal, timeout_ms, headers, ...rest } = opts;
  const call: CallOptions = {};
  if (signal !== undefined) call.signal = signal;
  if (timeout_ms !== undefined) call.timeout_ms = timeout_ms;
  if (headers !== undefined) call.headers = headers;
  return [call, rest];
}

/** Methods of `T` that resolve to a value, each resolving to a {@link RawResponse} instead. */
export type RawMethods<T, Skip extends PropertyKey = never> = {
  [K in keyof T as K extends Skip | "with_raw_response" ? never : T[K] extends (...args: never[]) => Promise<unknown> ? K : never]: T[K] extends (
    ...args: infer A
  ) => Promise<infer R>
    ? (...args: A) => Promise<RawResponse<R>>
    : never;
};
