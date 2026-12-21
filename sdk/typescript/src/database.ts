/** `Database`: the core reads, the writes and the `drafts` / `admin` namespaces of one database. */

import { BatchSession, type BatchOptions } from "./batch.ts";
import { MutationOutcome, type ChangeSet } from "./changeset.ts";
import { invalid, local_error } from "./errors.ts";
import { split_call, type CallOptions, type HttpRequest, type RawMethods, type Requester } from "./http.ts";
import { Admin, Drafts } from "./namespaces.ts";
import { PinnedSnapshot, type PinOptions } from "./pin.ts";
import { merge_context, ReadView, type AtOptions, type Settable } from "./view.ts";
import { id_segment, keyed, rows_of, type WriteOptions } from "./writes.ts";
import { encode_request_vectors } from "./vectors.ts";
import type {
  BatchId,
  CommitResult,
  Day,
  EraseTarget,
  HeadResponse,
  IdInput,
  InputAcl,
  Lifecycle,
  MutateRequest,
  MutationOutcomeData,
  OpenBatchRequest,
  OpenBatchResponse,
  ReviewsOutcome,
  Sha256,
  SyncItem,
  SyncOutcome,
  SyncRequest,
  TargetRef,
  Verdict,
} from "./types.ts";

/** Preconditions shared by the state writes. */
export interface Preconditions extends WriteOptions {
  /** The `tx` of the state row the caller last saw. */
  expect_tx?: IdInput;
  /** The state hash the caller last saw (from `out.version(ref)` or a lookup). */
  expect_state_hash?: Sha256;
  /** Fail unless the head commit is still this one. */
  expected_head_tx?: IdInput;
}

/**
 * Options of `update_version_state`. A field left out (or `UNSET`) keeps
 * its value; `null` clears it.
 */
export interface StateUpdate extends Preconditions {
  valid_from?: Settable<Day>;
  valid_to?: Settable<Day>;
  asserted_at?: Settable<Day>;
  lifecycle?: Lifecycle;
  tier?: string;
  acl?: InputAcl;
  flags_set?: string[];
  flags_clear?: string[];
  /** Explains a change to a time coordinate of a dated item (K13). */
  correction?: string;
  state_note?: string;
}

/** Options of `update_edge_state`. */
export interface EdgeStateUpdate extends StateUpdate {
  /** The day the edge's end became known (K14). */
  end_asserted_at?: Settable<Day>;
}

/** Options of `retract_version` / `retract_edge` and `withdraw_version` / `withdraw_edge`. */
export interface RetractOptions extends Preconditions {
  note?: string;
}

/** Options of `review`. */
export interface ReviewOptions extends Preconditions {
  verdict: Verdict;
  tier?: string | null;
  note?: string | null;
  /** Move the target to `verified` when the review rules are satisfied. */
  apply?: boolean;
}

/** Options of `sync`. */
export interface SyncOptions extends Omit<SyncRequest, "items" | "idempotency_key">, WriteOptions {
  mode: NonNullable<SyncRequest["mode"]>;
  /** Use the bulk endpoint. */
  bulk?: boolean;
}

/** Options of `batch`: open a new batch, or resume one by ID. */
export type BatchArgs = (OpenBatchRequest & BatchOptions & CallOptions) | ({ batch_id: BatchId } & BatchOptions);

const SET_KEYS = ["valid_from", "valid_to", "asserted_at", "end_asserted_at", "lifecycle", "tier", "acl", "flags_set", "flags_clear"] as const;
const PRECONDITION_KEYS = ["correction", "state_note", "note", "expect_tx", "expect_state_hash", "expected_head_tx"] as const;

function present<T extends object>(from: T, keys: readonly string[]): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const k of keys) {
    const v = (from as Record<string, unknown>)[k];
    if (v !== undefined && typeof v !== "symbol") out[k] = v;
  }
  return out;
}

/** Every reads of {@link ReadView}, plus the writes, `drafts` and `admin`, each resolving to a raw response. */
export type RawDatabase = RawMethods<Database, "snapshot" | "pin" | "batch"> & {
  drafts: RawMethods<Drafts>;
  admin: RawMethods<Admin>;
};

/** One database: the core reads (unscoped), the writes, and the `drafts` / `admin` namespaces. */
export class Database extends ReadView {
  /** Draft payloads: create, edit, preview, submit. */
  readonly drafts: Drafts;
  /** Administration: info, compaction, verification, rollback, settings, pack. */
  readonly admin: Admin;

  /** @internal Use `NormaClient.database`. */
  constructor(requester: Requester, name: string) {
    super(requester, name);
    this.drafts = new Drafts(requester, this.path);
    this.admin = new Admin(requester, name, this.path);
  }

  /** The same reads and writes, each resolving to its response with the HTTP metadata. */
  override get with_raw_response(): RawDatabase {
    return new Database(this.requester.as_raw(), this.database) as unknown as RawDatabase;
  }

  /** A view that evaluates the built, uncommitted batch `batch_id` on top of the commit read. */
  with_overlay(batch_id: BatchId): ReadView {
    return new ReadView(this.requester, this.database, merge_context(this.context, { overlay: batch_id }));
  }

  /** A view pinned to the head commit, read once now, so later reads never skew. */
  async snapshot(opts: Omit<AtOptions, "tx"> & CallOptions = {}): Promise<ReadView> {
    const [call, at] = split_call(opts);
    const head = await this.requester.plain().send<HeadResponse>({ ...call, method: "GET", path: `${this.path}/head` });
    return this.at({ ...at, tx: head.tx });
  }

  private async write<T>(req: HttpRequest, decode?: (body: unknown) => T): Promise<T> {
    return this.requester.send({ ...req, path: this.path + req.path }, decode);
  }

  private async outcome(req: HttpRequest): Promise<MutationOutcome> {
    return this.write(req, (b) => new MutationOutcome(b as MutationOutcomeData));
  }

  /**
   * `POST /mutate`: validates the change set locally, then commits it
   * synchronously. Without `idempotency_key` a random key is sent, so
   * retries never commit twice.
   */
  async mutate(changes: ChangeSet | MutateRequest, opts: WriteOptions & { expected_head_tx?: IdInput } = {}): Promise<MutationOutcome> {
    const [call, { idempotency_key, expected_head_tx }] = split_call(opts);
    const req = rows_of(changes);
    if (expected_head_tx !== undefined) req.expected_head_tx = expected_head_tx;
    return this.outcome({ ...keyed(call, idempotency_key, req.idempotency_key, true), method: "POST", path: "/mutate", json: req });
  }

  /** `POST /sync` (or `/sync/bulk`): upserts or reconciles items, keyed like `mutate`. */
  async sync(items: SyncItem[], opts: SyncOptions): Promise<SyncOutcome> {
    const [call, { idempotency_key, bulk, ...rest }] = split_call(opts);
    const req: SyncRequest = encode_request_vectors({ ...rest, items });
    return this.write({ ...keyed(call, idempotency_key, undefined, true), method: "POST", path: bulk ? "/sync/bulk" : "/sync", json: req });
  }

  /** Opens a batch (or resumes `batch_id`) to upload change sets as NDJSON and commit them. */
  async batch(args: BatchArgs): Promise<BatchSession> {
    const { max_upload_bytes, ...rest } = args;
    const opts = max_upload_bytes === undefined ? {} : { max_upload_bytes };
    if ("batch_id" in rest) return new BatchSession(this.requester.plain(), this.path, rest.batch_id, opts);
    const [call, open] = split_call(rest as OpenBatchRequest & CallOptions);
    if (typeof open.producer !== "string" || open.producer === "") throw invalid("producer is required", "producer");
    const res = await this.requester.plain().send<OpenBatchResponse>({ ...call, method: "POST", path: `${this.path}/batches`, json: open });
    if (!res || typeof res.batch_id !== "string") throw invalid("the response has no batch_id");
    return new BatchSession(this.requester.plain(), this.path, res.batch_id, opts);
  }

  private async patch_state(kind: "versions" | "edges", id: IdInput, upd: EdgeStateUpdate): Promise<MutationOutcome> {
    const [call, { idempotency_key, ...rest }] = split_call(upd);
    if (rest.correction !== undefined && (typeof rest.correction !== "string" || rest.correction.trim() === "")) {
      throw local_error([{ rule: "K13", param: "correction", message: "correction must be a non-empty string" }]);
    }
    const body = { set: present(rest, SET_KEYS), ...present(rest, PRECONDITION_KEYS) };
    const path = `/${kind}/${id_segment(id, `${kind.slice(0, -1)}_id`)}/state`;
    return this.outcome({ ...keyed(call, idempotency_key, undefined, false), method: "PATCH", path, json: body });
  }

  /** `PATCH /versions/{id}/state`: changes a version's state. */
  async update_version_state(version_id: IdInput, upd: StateUpdate): Promise<MutationOutcome> {
    return this.patch_state("versions", version_id, upd);
  }

  /** `PATCH /edges/{id}/state`: changes an edge's state. */
  async update_edge_state(edge_id: IdInput, upd: EdgeStateUpdate): Promise<MutationOutcome> {
    return this.patch_state("edges", edge_id, upd);
  }

  private async retract(kind: "versions" | "edges", id: IdInput, opts: RetractOptions): Promise<MutationOutcome> {
    const [call, { idempotency_key, ...rest }] = split_call(opts);
    const path = `/${kind}/${id_segment(id, `${kind.slice(0, -1)}_id`)}/retract`;
    return this.outcome({ ...keyed(call, idempotency_key, undefined, false), method: "POST", path, json: present(rest, PRECONDITION_KEYS) });
  }

  /**
   * `POST /versions/{id}/retract`: retracts a verified version; withdraw a `proposed` one with
   * `withdraw_version`. Retracting a version the caller created needs only the `write` permission
   * and records no review; retracting another principal's version needs the `review` permission
   * (else `forbidden` with rule `reject_needs_review`) and records a `reject` review.
   */
  async retract_version(version_id: IdInput, opts: RetractOptions = {}): Promise<MutationOutcome> {
    return this.retract("versions", version_id, opts);
  }

  /** `POST /edges/{id}/retract`, under the same rule as `retract_version`. */
  async retract_edge(edge_id: IdInput, opts: RetractOptions = {}): Promise<MutationOutcome> {
    return this.retract("edges", edge_id, opts);
  }

  private async withdraw(kind: "versions" | "edges", id: IdInput, opts: RetractOptions): Promise<MutationOutcome> {
    const { note, ...rest } = opts;
    return this.patch_state(kind, id, { ...rest, lifecycle: "rejected", ...(note === undefined ? {} : { state_note: note }) });
  }

  /**
   * `PATCH /versions/{id}/state` setting `lifecycle = rejected`, with `note` as the `state_note`:
   * withdraws a `proposed` version the caller created, which needs only the `write` permission and
   * records no review. On a version another principal created the same request is a rejection: it
   * needs the `review` permission (else `forbidden` with rule `reject_needs_review`) and records a
   * `reject` review.
   */
  async withdraw_version(version_id: IdInput, opts: RetractOptions = {}): Promise<MutationOutcome> {
    return this.withdraw("versions", version_id, opts);
  }

  /** `PATCH /edges/{id}/state` setting `lifecycle = rejected`: as `withdraw_version`, for an edge. */
  async withdraw_edge(edge_id: IdInput, opts: RetractOptions = {}): Promise<MutationOutcome> {
    return this.withdraw("edges", edge_id, opts);
  }

  /** `POST /reviews`: reviews one version, edge or mention. */
  async review(target: TargetRef, opts: ReviewOptions): Promise<ReviewsOutcome> {
    const [call, { idempotency_key, apply, expected_head_tx, ...rest }] = split_call(opts);
    const review = { target, ...present(rest, ["verdict", "tier", "note", "expect_tx", "expect_state_hash"]) };
    const body = { reviews: [review], ...present({ apply, expected_head_tx }, ["apply", "expected_head_tx"]) };
    return this.write({ ...keyed(call, idempotency_key, undefined, false), method: "POST", path: "/reviews", json: body });
  }

  /** Resolves the mention `mention_id` to the node `node_uri` (or unresolves it with `null`). */
  async resolve_mention(mention_id: IdInput, opts: WriteOptions & { node_uri: string | null; confidence?: number; lifecycle?: Lifecycle }): Promise<MutationOutcome> {
    const [call, { idempotency_key, node_uri, ...rest }] = split_call(opts);
    return this.mutate({ resolutions: [{ mention: mention_id, node: node_uri, ...rest }] }, { ...call, ...present({ idempotency_key }, ["idempotency_key"]) });
  }

  /** Redirects the node `from_uri` to `to_uri`, merging its identity into the survivor. */
  async redirect_node(from_uri: string, opts: WriteOptions & { to_uri: string | null }): Promise<MutationOutcome> {
    const [call, { idempotency_key, to_uri }] = split_call(opts);
    return this.mutate({ redirects: [{ node: from_uri, to: to_uri }] }, { ...call, ...present({ idempotency_key }, ["idempotency_key"]) });
  }

  /** `POST /erase`: erases an item's content for a stated reason. */
  async erase(target: EraseTarget, opts: WriteOptions & { reason: string; immediate?: boolean }): Promise<CommitResult> {
    const [call, { idempotency_key, reason, immediate }] = split_call(opts);
    const body = { targets: [target], reason, ...present({ immediate }, ["immediate"]) };
    return this.write({ ...keyed(call, idempotency_key, undefined, false), method: "POST", path: "/erase", json: body });
  }

  /**
   * Pins a commit (the head by default) so its canonical files stay
   * readable by external engines until `release()`.
   */
  async pin(opts: PinOptions = {}): Promise<PinnedSnapshot> {
    return PinnedSnapshot.create(this.requester.plain(), this.path, opts);
  }
}
