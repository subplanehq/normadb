import type { BatchStatus, NormaErrorCode, NormaErrorDetail, Tx } from "./types.ts";

/** What a {@link NormaError} carries. */
export interface NormaErrorInit {
  status?: number | null;
  code: NormaErrorCode;
  message: string;
  rule?: string | null;
  param?: string | null;
  hint?: string | null;
  details?: NormaErrorDetail[];
  request_id?: string | null;
  tx?: Tx | null;
  retry_after?: number | null;
  body?: unknown;
  cause?: unknown;
}

/**
 * Every error the SDK throws: API error responses, requests rejected
 * locally before upload (`status` null), timeouts and network failures.
 */
export class NormaError extends Error {
  /** HTTP status; `null` when no response was received or the check was local. */
  readonly status: number | null;
  /** Error code, e.g. `invariant_violation`. */
  readonly code: NormaErrorCode;
  /** The violated rule, e.g. `K13`, when known. */
  readonly rule: string | null;
  /** The offending request field, e.g. `state_changes[0].correction`, when known. */
  readonly param: string | null;
  /** How to fix the request, when known. */
  readonly hint: string | null;
  /** Every violation found, not only the first. */
  readonly details: NormaErrorDetail[];
  /** `x-normadb-request-id` of the response. */
  readonly request_id: string | null;
  /** `x-normadb-tx` of the response. */
  readonly tx: Tx | null;
  /** The integer `Retry-After` of the response in seconds, capped at 30, when present. */
  readonly retry_after: number | null;
  /** The parsed response body, or its raw text when it was not JSON. */
  readonly body: unknown;

  constructor(init: NormaErrorInit) {
    super(init.message, init.cause === undefined ? undefined : { cause: init.cause });
    this.name = new.target.name;
    this.status = init.status ?? null;
    this.code = init.code;
    this.rule = init.rule ?? null;
    this.param = init.param ?? null;
    this.hint = init.hint ?? null;
    this.details = init.details ?? [];
    this.request_id = init.request_id ?? null;
    this.tx = init.tx ?? null;
    this.retry_after = init.retry_after ?? null;
    this.body = init.body;
  }
}

/** A request that did not complete within its timeout. */
export class NormaTimeoutError extends NormaError {
  /** The timeout that expired. */
  readonly timeout_ms: number;
  constructor(message: string, timeout_ms: number) {
    super({ code: "timeout", message });
    this.timeout_ms = timeout_ms;
  }
}

/** A request that failed before an HTTP response was received. */
export class NormaNetworkError extends NormaError {
  constructor(message: string, cause: unknown) {
    super({ code: "network_error", message, cause });
  }
}

/** A batch the committer rejected; `batch` is its final status. */
export class NormaBatchRejectedError extends NormaError {
  /** The rejected batch's status. */
  readonly batch: BatchStatus;
  constructor(batch: BatchStatus) {
    super(batch_error_init(batch, "rejected"));
    this.batch = batch;
  }
}

function batch_error_init(batch: BatchStatus, outcome: string): NormaErrorInit {
  const e = batch.error;
  return {
    code: e?.code ?? "rejected",
    message: `batch ${batch.batch_id} ${outcome}: ${e ? e.message : "no error reported"}`,
    rule: e?.rule,
    param: e?.param,
    hint: e?.hint,
    details: e?.details,
  };
}

/** The error of a batch left open by a commit that failed. */
export function batch_commit_failed(batch: BatchStatus): NormaError {
  return new NormaError(batch_error_init(batch, "not committed"));
}

/**
 * The error for a request rejected locally: `invariant_violation` when a
 * K rule is broken, `invalid_request` otherwise. `rule` and `param` are
 * those of the first violation.
 */
export function local_error(details: NormaErrorDetail[]): NormaError {
  const first = details[0];
  const invariant = details.some((d) => typeof d.rule === "string" && /^K\d+$/.test(d.rule));
  return new NormaError({
    code: invariant ? "invariant_violation" : "invalid_request",
    message: details.map((d) => (d.param ? `${d.param}: ${d.message}` : d.message)).join("; "),
    rule: first?.rule,
    param: first?.param,
    details,
  });
}

/** A single local `invalid_request` error. */
export function invalid(message: string, param?: string): NormaError {
  return local_error([param === undefined ? { message } : { param, message }]);
}

/** Default code for an HTTP status whose body carries none. */
export function code_for_status(status: number): NormaErrorCode {
  switch (status) {
    case 400:
      return "invalid_request";
    case 401:
      return "unauthenticated";
    case 403:
      return "forbidden";
    case 404:
      return "not_found";
    case 409:
      return "conflict";
    case 410:
      return "replay_unavailable";
    case 421:
      return "not_committer";
    case 422:
      return "invariant_violation";
    case 429:
      return "rate_limited";
    case 503:
      return "unavailable";
    default:
      return status >= 500 ? "internal" : "http_error";
  }
}
