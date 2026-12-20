/** The secondary namespaces of a database: `db.drafts` and `db.admin`. */

import { MutationOutcome, type ChangeSet } from "./changeset.ts";
import { to_pack, type EvidencePack } from "./evidence.ts";
import { split_call, type CallOptions, type HttpRequest, type Requester } from "./http.ts";
import { query_request, type QueryOptions } from "./view.ts";
import { id_segment, keyed, name_segment, payload_of, type WriteOptions } from "./writes.ts";
import type {
  BatchId,
  CommitResult,
  CompactRequest,
  DatabaseInfo,
  Draft,
  DraftCreated,
  DraftDeleted,
  DraftPreview,
  DraftSummary,
  HeadResponse,
  IdInput,
  InputAcl,
  Manifest,
  MutateRequest,
  MutationOutcomeData,
  Pin,
  VerifyCheck,
  VerifyReport,
  ViewResponse,
} from "./types.ts";

/** Drafts: server-side, editable payloads to preview and submit later. */
export class Drafts {
  readonly #requester: Requester;
  readonly #path: string;

  /** @internal */
  constructor(requester: Requester, db_path: string) {
    this.#requester = requester;
    this.#path = `${db_path}/drafts`;
  }

  async #send<T>(req: HttpRequest, decode?: (body: unknown) => T): Promise<T> {
    return this.#requester.send({ ...req, path: this.#path + req.path }, decode);
  }

  /** `POST /drafts`: stores a validated change set as a new draft. */
  async create(changes: ChangeSet | MutateRequest, opts: CallOptions & { acl?: InputAcl | null } = {}): Promise<DraftCreated> {
    const [call, rest] = split_call(opts);
    return this.#send({ ...call, method: "POST", path: "", json: { ...rest, payload: payload_of(changes) } });
  }

  /** `GET /drafts/{id}`. */
  async get(draft_id: string, opts: CallOptions = {}): Promise<Draft> {
    return this.#send({ ...opts, method: "GET", path: `/${name_segment(draft_id, "draft_id")}` });
  }

  /** `PUT /drafts/{id}`: replaces a draft's payload if it is still at `expect_rev`. */
  async update(draft_id: string, changes: ChangeSet | MutateRequest, opts: CallOptions & { expect_rev: number; acl?: InputAcl | null }): Promise<DraftSummary> {
    const [call, rest] = split_call(opts);
    return this.#send({ ...call, method: "PUT", path: `/${name_segment(draft_id, "draft_id")}`, json: { ...rest, payload: payload_of(changes) } });
  }

  /** `POST /drafts/{id}/preview`: validates the draft against the head; with a query, answers it over the draft. */
  preview(draft_id: string, opts?: CallOptions): Promise<DraftPreview>;
  preview(draft_id: string, text: string, opts?: QueryOptions): Promise<EvidencePack>;
  preview(draft_id: string, query: QueryOptions): Promise<EvidencePack>;
  preview(draft_id: string, text_or_opts?: string | QueryOptions, opts?: QueryOptions): Promise<DraftPreview | EvidencePack>;
  async preview(draft_id: string, text_or_opts: string | QueryOptions = {}, opts: QueryOptions = {}): Promise<DraftPreview | EvidencePack> {
    const path = `/${name_segment(draft_id, "draft_id")}/preview`;
    const merged = typeof text_or_opts === "string" ? { ...opts, text: text_or_opts } : { ...text_or_opts, ...opts };
    const [call, rest] = split_call(merged);
    if (Object.keys(rest).length === 0) return this.#send({ ...call, method: "POST", path, json: {}, retry: "idempotent" });
    const [, query] = query_request(merged, {}, {});
    return this.#send({ ...call, method: "POST", path, json: { query }, retry: "idempotent" }, (b) => to_pack(b, query));
  }

  /** `POST /drafts/{id}/submit`: commits the draft, keyed like `mutate`. */
  async submit(draft_id: string, opts: WriteOptions = {}): Promise<MutationOutcome> {
    const [call, { idempotency_key }] = split_call(opts);
    const path = `/${name_segment(draft_id, "draft_id")}/submit`;
    return this.#send({ ...keyed(call, idempotency_key, undefined, true), method: "POST", path, json: {} }, (b) => new MutationOutcome(b as MutationOutcomeData));
  }

  /** `DELETE /drafts/{id}`. */
  async delete(draft_id: string, opts: CallOptions = {}): Promise<DraftDeleted> {
    return this.#send({ ...opts, method: "DELETE", path: `/${name_segment(draft_id, "draft_id")}` });
  }

  /** `GET /drafts`: the drafts the caller can see. */
  async list(opts: CallOptions = {}): Promise<DraftSummary[]> {
    return this.#send({ ...opts, method: "GET", path: "" }, (b) => (b as { drafts?: DraftSummary[] } | null)?.drafts ?? []);
  }
}

/** Administration of one database. */
export class Admin {
  readonly #requester: Requester;
  readonly #name: string;
  readonly #path: string;

  /** @internal */
  constructor(requester: Requester, name: string, db_path: string) {
    this.#requester = requester;
    this.#name = name;
    this.#path = db_path;
  }

  async #send<T>(req: HttpRequest, decode?: (body: unknown) => T): Promise<T> {
    return this.#requester.send({ ...req, path: this.#path + req.path }, decode);
  }

  /** `GET /v1/databases/{db}`: head commit, mount and committer state, pack and settings. */
  async info(opts: CallOptions = {}): Promise<DatabaseInfo> {
    return this.#requester.send({ ...opts, method: "GET", path: `/v1/databases/${encodeURIComponent(this.#name)}` });
  }

  /** `POST /compact`: requests compaction (every segment with `all`, or the given ones). */
  async compact(req: CompactRequest & CallOptions = {}): Promise<Record<string, unknown>> {
    const [call, { all, segment_ids }] = split_call(req);
    const body: { all?: boolean; segment_ids?: string[] } = {};
    if (all !== undefined) body.all = all;
    if (segment_ids && segment_ids.length > 0) {
      body.segment_ids = segment_ids.map((s) => (typeof s === "string" ? s : BigInt(s).toString(16).padStart(16, "0")));
    }
    return this.#send({ ...call, method: "POST", path: "/compact", json: body });
  }

  /** `POST /verify`: runs verification checks (all when omitted). */
  async verify(checks?: VerifyCheck[], opts: CallOptions = {}): Promise<VerifyReport> {
    return this.#send({ ...opts, method: "POST", path: "/verify", json: checks === undefined ? {} : { checks } });
  }

  /** `POST /rollback`: withdraws committed batches. */
  async rollback(batch_ids: BatchId[], opts: CallOptions & { reason: string; purge?: boolean }): Promise<CommitResult> {
    const [call, rest] = split_call(opts);
    return this.#send({ ...call, method: "POST", path: "/rollback", json: { batch_ids, ...rest } });
  }

  /** The database's settings, from `GET /head`. */
  async settings(opts: CallOptions = {}): Promise<Record<string, unknown>> {
    return this.#send({ ...opts, method: "GET", path: "/head" }, (b) => (b as HeadResponse | null)?.settings ?? {});
  }

  /** `PATCH /settings`. */
  async update_settings(patch: Record<string, unknown>, opts: CallOptions = {}): Promise<Record<string, unknown>> {
    return this.#send({ ...opts, method: "PATCH", path: "/settings", json: patch });
  }

  /** `PUT /pack`: activates a pack version, given its TOML source. */
  async update_pack(pack_toml: string, opts: CallOptions = {}): Promise<Record<string, unknown>> {
    return this.#send({ ...opts, method: "PUT", path: "/pack", body: pack_toml, content_type: "application/toml" });
  }

  /** `GET /manifests/{tx}` (audit). */
  async manifest(tx: IdInput, opts: CallOptions = {}): Promise<Manifest> {
    return this.#send({ ...opts, method: "GET", path: `/manifests/${id_segment(tx, "tx")}` });
  }

  /** `GET /views/{tx}` (audit): the canonical files live at a commit, per table. */
  async view(tx: IdInput, opts: CallOptions = {}): Promise<ViewResponse> {
    return this.#send({ ...opts, method: "GET", path: `/views/${id_segment(tx, "tx")}` });
  }

  /** `GET /pins`: every pin. */
  async pins(opts: CallOptions = {}): Promise<Pin[]> {
    return this.#send({ ...opts, method: "GET", path: "/pins" }, (b) => (Array.isArray(b) ? (b as Pin[]) : ((b as { pins?: Pin[] } | null)?.pins ?? [])));
  }

  /** `DELETE /pins/{id}`: releases a pin left behind. */
  async delete_pin(pin_id: string, opts: CallOptions = {}): Promise<null> {
    return this.#send({ ...opts, method: "DELETE", path: `/pins/${name_segment(pin_id, "pin_id")}` }, () => null);
  }
}
