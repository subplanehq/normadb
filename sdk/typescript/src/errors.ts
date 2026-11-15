import type { BatchStatus, NormaErrorCode, NormaErrorDetail, Tx } from "./types.ts";

/** Base class of every error thrown by the SDK. */
export class NormaError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "NormaError";
  }
}

/** An error response of the API (spec 08 §8). */
export class NormaApiError extends NormaError {
  /** HTTP status. */
  readonly status: number;
  /** Error code, e.g. `invariant_violation`. */
  readonly code: NormaErrorCode;
  /** Every violation found, not only the first. */
  readonly details: NormaErrorDetail[];
  /** `x-normadb-request-id` of the response. */
  readonly requestId: string | null;
  /** `x-normadb-tx` of the response. */
  readonly tx: Tx | null;
  /** The parsed body, or its raw text when it was not JSON. */
  readonly body: unknown;

  constructor(init: {
    status: number;
    code: NormaErrorCode;
    message: string;
    details?: NormaErrorDetail[];
    requestId?: string | null;
    tx?: Tx | null;
    body?: unknown;
  }) {
    super(`${init.code} (${init.status}): ${init.message}`);
    this.name = "NormaApiError";
    this.status = init.status;
    this.code = init.code;
    this.details = init.details ?? [];
    this.requestId = init.requestId ?? null;
    this.tx = init.tx ?? null;
    this.body = init.body;
  }
}

/** A request that did not complete within its timeout. */
export class NormaTimeoutError extends NormaError {
  readonly timeoutMs: number;
  constructor(message: string, timeoutMs: number) {
    super(message);
    this.name = "NormaTimeoutError";
    this.timeoutMs = timeoutMs;
  }
}

/** A request that failed before an HTTP response was received. */
export class NormaNetworkError extends NormaError {
  constructor(message: string, cause: unknown) {
    super(message, { cause });
    this.name = "NormaNetworkError";
  }
}

/** Records rejected locally, before upload. */
export class NormaValidationError extends NormaError {
  readonly details: NormaErrorDetail[];
  constructor(message: string, details: NormaErrorDetail[]) {
    super(details.length > 0 ? `${message}: ${details.map((d) => d.message).join("; ")}` : message);
    this.name = "NormaValidationError";
    this.details = details;
  }
}

/** A batch the committer rejected (spec 08 §6.1). */
export class NormaBatchRejectedError extends NormaError {
  readonly status: BatchStatus;
  readonly code: NormaErrorCode;
  readonly details: NormaErrorDetail[];
  constructor(status: BatchStatus) {
    const e = status.error;
    super(`batch ${status.batch_id} rejected: ${e ? `${e.code}: ${e.message}` : "no error reported"}`);
    this.name = "NormaBatchRejectedError";
    this.status = status;
    this.code = e?.code ?? "rejected";
    this.details = e?.details ?? [];
  }
}

/** Default code for an HTTP status whose body carries none. */
export function codeForStatus(status: number): NormaErrorCode {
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
    case 503:
      return "unavailable";
    default:
      return status >= 500 ? "internal" : "http_error";
  }
}
