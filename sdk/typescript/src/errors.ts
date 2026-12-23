import type { ErrorCode, Violation } from "./types.js";

/** Base class of every error this package throws on purpose. */
export class NormaError extends Error {
  override name = "NormaError";
}

export interface FailureInfo {
  status: number;
  code: ErrorCode;
  retry?: "no" | "same" | "changed";
  field?: string;
  details?: unknown;
  trace?: string;
  cause?: unknown;
}

/**
 * A request failed for good, after any retries.
 *
 * `status` is 0 and `code` is `"connection"` if no answer arrived. Decide by
 * `code`, never by the message.
 */
export class RequestFailed extends NormaError {
  override name = "RequestFailed";
  readonly status: number;
  readonly code: ErrorCode;
  readonly field: string | undefined;
  readonly details: unknown;
  /** Quote this in a bug report. */
  readonly trace: string | undefined;
  /** To try a failed write again later, pass this with the same content. */
  requestId: string | undefined;
  /** True if this was a write that may have been applied. */
  outcomeUnknown = false;
  attempts = 1;
  /** @internal */
  retry: "no" | "same" | "changed";

  constructor(message: string, info: FailureInfo) {
    super(`${info.code}: ${message}`, { cause: info.cause });
    this.status = info.status;
    this.code = info.code;
    this.retry = info.retry ?? "no";
    this.field = info.field;
    this.details = info.details;
    this.trace = info.trace;
  }

  /** The broken ontology rules, if `code` is `"rule_violation"`. */
  get violations(): Violation[] {
    return this.code === "rule_violation" && Array.isArray(this.details)
      ? (this.details as Violation[])
      : [];
  }
}

/**
 * An import stopped at `part`. All earlier parts are committed. Run the same
 * import again with `importId` and `resumeFrom: part`.
 */
export class ImportFailed extends NormaError {
  override name = "ImportFailed";
  readonly importId: string;
  readonly part: number;

  constructor(importId: string, part: number, cause: unknown) {
    super(`import ${importId} stopped at part ${part}: ${String(cause)}`, { cause });
    this.importId = importId;
    this.part = part;
  }
}

/** The customer's model failed, or gave something unusable. */
export class ModelError extends NormaError {
  override name = "ModelError";
}
