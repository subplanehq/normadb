import { RequestFailed } from "./errors.js";
import type { Right } from "./types.js";

const HEADER_BYTES_FOR_GROUPS = 4096; // the engine allows 8 KiB for all headers

/** How long to keep trying. Waits double from `firstWaitMs` up to `maxWaitMs`. */
export interface RetryPolicy {
  attempts: number;
  firstWaitMs: number;
  maxWaitMs: number;
  totalMs: number;
}
export const DEFAULT_RETRY: RetryPolicy = {
  attempts: 6, firstWaitMs: 100, maxWaitMs: 5_000, totalMs: 60_000,
};

/** The person on whose behalf an application calls. */
export interface Caller {
  user?: string;
  /** The complete list. `[]` means "in no group", and leaving it out sends no list. */
  groups?: readonly string[];
  /** Can only reduce what the key allows. */
  rights?: readonly Right[];
}

export interface TransportOptions {
  url: string;
  key?: string | undefined;
  timeoutMs: number;
  retry: RetryPolicy;
  fetch: typeof fetch;
}

export interface Call {
  query?: { [name: string]: string | number | boolean | undefined };
  body?: string;
  contentType?: string;
  /** Only for error reports. It is already in `query` or `body`. */
  requestId?: string | undefined;
  caller?: Caller | undefined;
  signal?: AbortSignal | undefined;
}

export interface Answer { status: number; headers: Headers; text: string }

export function toJson(value: unknown): string {
  return JSON.stringify(value, (key, v: unknown) => {
    // JSON.stringify would send null, which means something else.
    if (typeof v === "number" && !Number.isFinite(v)) throw new TypeError(`${key} is ${v}`);
    return v;
  });
}

export class Transport {
  readonly #options: TransportOptions;
  readonly #base: string;
  readonly #callers = new Map<string, string>();

  constructor(options: TransportOptions) {
    const url = new URL(options.url);
    if (url.protocol !== "http:" && url.protocol !== "https:") {
      throw new TypeError(`not an http(s) address: ${options.url}`);
    }
    if (url.username || url.password || url.search || url.hash) {
      throw new TypeError("the address must not contain credentials, a query or a fragment");
    }
    this.#options = options;
    this.#base = url.origin + url.pathname.replace(/\/+$/, "");
  }

  /** Send a request, repeating the same bytes while that is safe and useful. */
  async request(method: string, path: string, call: Call = {}): Promise<Answer> {
    const { retry } = this.#options;
    let target = this.#base + path;
    const query = Object.entries(call.query ?? {}).filter(([, v]) => v !== undefined);
    if (query.length > 0) {
      target += `?${query.map(([k, v]) => `${k}=${encodeURIComponent(String(v))}`).join("&")}`;
    }
    const started = performance.now();
    let unknown = false; // an earlier attempt may have been applied

    for (let attempt = 1; ; attempt++) {
      let error: RequestFailed;
      let retryAfter: number | undefined;
      const headers: { [name: string]: string } = {
        Accept: "application/json, application/x-ndjson",
        ...(await this.#callerHeaders(call)),
      };
      if (this.#options.key) headers["Authorization"] = `Bearer ${this.#options.key}`;
      if (call.body !== undefined) headers["Content-Type"] = call.contentType ?? "application/json";
      try {
        const answer = await this.#sendOnce(method, target, headers, call);
        if (answer.status >= 200 && answer.status < 300) return answer;
        error = errorFrom(answer);
        if (answer.status >= 500 && call.requestId !== undefined) unknown = true;
        if (error.code === "request_expired") unknown = true;
        if (error.code === "unknown_caller" && call.caller) {
          this.#callers.delete(toJson(call.caller));
          error.retry = "same";
          if (attempt === 1) retryAfter = 0;
        } else {
          retryAfter = milliseconds(answer.headers.get("retry-after"));
        }
      } catch (e) {
        call.signal?.throwIfAborted(); // the application gave up, so don't try again
        if (call.requestId !== undefined) unknown = true;
        error = new RequestFailed(`no answer from the server: ${reason(e)}`, {
          status: 0, code: "connection", retry: "same", cause: e,
        });
      }

      error.requestId = call.requestId;
      error.outcomeUnknown = unknown;
      error.attempts = attempt;
      if (error.retry !== "same" || attempt >= retry.attempts) throw error;
      const full = Math.min(retry.maxWaitMs, retry.firstWaitMs * 2 ** (attempt - 1));
      const wait = retryAfter ?? full * (0.5 + Math.random() / 2);
      if (performance.now() - started + wait > retry.totalMs) throw error;
      await pause(wait, call.signal);
    }
  }

  async #sendOnce(
    method: string, target: string, headers: { [name: string]: string }, call: Call,
  ): Promise<Answer> {
    const timeout = AbortSignal.timeout(this.#options.timeoutMs);
    const response = await this.#options.fetch.call(globalThis, target, {
      method,
      headers,
      ...(call.body === undefined ? {} : { body: call.body }),
      signal: call.signal ? AbortSignal.any([call.signal, timeout]) : timeout,
      redirect: "manual", // a redirect would send the key to another address
    });
    return { status: response.status, headers: response.headers, text: await response.text() };
  }

  async #callerHeaders(call: Call): Promise<{ [name: string]: string }> {
    const caller = call.caller;
    if (!caller) return {};
    const headers: { [name: string]: string } = {};
    if (caller.groups) {
      const groups = caller.groups.map(encodeURIComponent).join(",");
      if (groups.length > HEADER_BYTES_FOR_GROUPS) {
        return { "X-Norma-Caller": await this.#registered(caller, call.signal) };
      }
      headers["X-Norma-Groups"] = groups;
      headers["X-Norma-Groups-Count"] = String(caller.groups.length);
    }
    if (caller.user !== undefined) headers["X-Norma-User"] = encodeURIComponent(caller.user);
    if (caller.rights) headers["X-Norma-Rights"] = caller.rights.join(",");
    return headers;
  }

  async #registered(caller: Caller, signal: AbortSignal | undefined): Promise<string> {
    const body = toJson(caller);
    const known = this.#callers.get(body);
    if (known !== undefined) return known;
    const answer = parse(await this.request("POST", "/v1/callers", { body, signal }));
    const id = (answer as { caller: string }).caller;
    this.#callers.set(body, id);
    return id;
  }
}

export function parse(answer: Answer): unknown {
  if (answer.text === "") return undefined;
  try {
    return JSON.parse(answer.text);
  } catch (cause) {
    throw new RequestFailed("the answer is not JSON", {
      status: answer.status, code: "bad_answer", cause,
      trace: answer.headers.get("x-norma-trace") ?? undefined,
    });
  }
}

function errorFrom(answer: Answer): RequestFailed {
  const trace = answer.headers.get("x-norma-trace") ?? undefined;
  try {
    const { error } = JSON.parse(answer.text);
    if (typeof error.code === "string") {
      return new RequestFailed(String(error.message ?? ""), {
        status: answer.status, code: error.code, retry: error.retry, field: error.field,
        details: error.details, trace,
      });
    }
  } catch {
    // Not from the engine, most likely from a proxy in front of it.
  }
  return new RequestFailed("an answer without a NormaDB error body", {
    status: answer.status, code: `http_${answer.status}`, trace,
    retry: [429, 500, 502, 503, 504].includes(answer.status) ? "same" : "no",
  });
}

function milliseconds(retryAfter: string | null): number | undefined {
  // An HTTP date gives undefined, and then our own wait is used.
  return retryAfter !== null && /^\d+(\.\d+)?$/.test(retryAfter)
    ? Number(retryAfter) * 1000
    : undefined;
}

function reason(e: unknown): string {
  // fetch() hides the useful part, such as ECONNREFUSED, in the cause.
  const cause = e instanceof Error && e.cause instanceof Error ? e.cause : e;
  return cause instanceof Error ? cause.message || cause.name : String(cause);
}

function pause(ms: number, signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve, reject) => {
    const stop = () => {
      clearTimeout(timer);
      reject(signal!.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", stop);
      resolve();
    }, ms);
    if (signal?.aborted) stop();
    else signal?.addEventListener("abort", stop, { once: true });
  });
}
