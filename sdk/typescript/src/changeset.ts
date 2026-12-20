/**
 * `ChangeSet`: the pure write builder behind `mutate`, `drafts.create`,
 * `drafts.update` and `batch.add_changeset`, and the outcome of a write.
 */

import { invalid, local_error } from "./errors.ts";
import { utf8_byte_length } from "./spans.ts";
import { check_tables, NO_REFS, type KnownRefs } from "./validate.ts";
import {
  INPUT_TABLES,
  type AssignedIds,
  type BatchId,
  type Day,
  type EdgeId,
  type IdInput,
  type InputAcl,
  type InputEdge,
  type InputMentionResolution,
  type InputSpan,
  type InputTableName,
  type InputTables,
  type Lifecycle,
  type MutateRequest,
  type MutateVersion,
  type MutationOutcomeData,
  type NormaErrorDetail,
  type Sha256,
  type SourceInput,
  type StateHashes,
  type Tx,
  type Vector,
  type VersionId,
} from "./types.ts";

/** A version added to a {@link ChangeSet}, by its batch-local ref. */
export interface VersionRef {
  readonly ref: string;
}
/** An edge added to a {@link ChangeSet}, by its batch-local ref. */
export interface EdgeRef {
  readonly ref: string;
}
/** A mention added to a {@link ChangeSet}, by its batch-local ref. */
export interface MentionRef {
  readonly ref: string;
}

/** A source: its URI (attributed to the change set's producer), or the full record. */
export type SourceArg = string | (Omit<SourceInput, "producer"> & { producer?: string });

/** The state of a new version or edge, flattened. */
export interface StateArgs {
  valid_from?: Day | null;
  valid_to?: Day | null;
  /** When the outside authority published the item; `null` when unknown. */
  asserted_at?: Day | null;
  lifecycle?: Lifecycle;
  tier: string;
  flags?: string[];
  acl?: InputAcl;
}

/** A passage of a new version; the whole text when the span is left out. */
export interface PassageArg {
  byte_start?: number;
  byte_len?: number;
  vectors?: Record<string, Vector | string>;
}

/** Options of {@link ChangeSet.version}. */
export interface VersionArgs extends StateArgs {
  ref?: string;
  variant?: string;
  title?: string | null;
  text: string;
  attrs?: Record<string, string>;
  evidence?: InputSpan[];
  source: SourceArg;
  passages?: PassageArg[];
}

/** Options of {@link ChangeSet.void_version}: no text, passages or evidence (K15). */
export interface VoidVersionArgs extends StateArgs {
  ref?: string;
  variant?: string;
  title?: string | null;
  attrs?: Record<string, string>;
  source: SourceArg;
}

/** Options of {@link ChangeSet.edge}. */
export interface EdgeArgs extends StateArgs {
  ref?: string;
  /** The day the edge's end became known (K14). */
  end_asserted_at?: Day | null;
  severity?: number;
  evidence?: InputSpan | null;
  target_span?: InputSpan | null;
  attrs?: Record<string, string>;
  source: SourceArg;
}

/** Options of {@link ChangeSet.mention}. */
export interface MentionArgs {
  ref?: string;
  byte_start: number;
  byte_len: number;
  surface: string;
  expected_kind?: string | null;
  source: SourceArg;
  resolution?: InputMentionResolution | null;
}

/** Options of {@link ChangeSet}. */
export interface ChangeSetOptions {
  /** Attributed to every source given as a bare URI, and sent with the write. */
  producer: string;
  producer_version?: string;
}

type Rows = { [T in InputTableName]: InputTables[T][] } & { versions: MutateVersion[] };

const AUTO_REF = "~";
let ref_counter = 0;

function state_of(a: StateArgs & { end_asserted_at?: Day | null }): InputEdge["state"] {
  const st: InputEdge["state"] = { tier: a.tier };
  for (const k of ["valid_from", "valid_to", "asserted_at", "lifecycle", "flags", "acl", "end_asserted_at"] as const) {
    if (a[k] !== undefined) (st as unknown as Record<string, unknown>)[k] = a[k];
  }
  return st;
}

function pick<T extends object, K extends keyof T>(from: T, keys: readonly K[]): Partial<Pick<T, K>> {
  const out: Partial<Pick<T, K>> = {};
  for (const k of keys) if (from[k] !== undefined) out[k] = from[k];
  return out;
}

/**
 * A pure, in-memory set of rows to write. It assigns each version, edge
 * and mention a batch-local ref (generated refs start with `~`, a prefix
 * reserved for them) and validates every row locally (UTF-8
 * spans, correction notes, edge end bounds, void versions) before upload.
 */
export class ChangeSet {
  readonly producer: string;
  readonly producer_version: string | undefined;
  readonly #rows: Rows = Object.fromEntries(INPUT_TABLES.map((t) => [t, []])) as unknown as Rows;

  constructor(opts: ChangeSetOptions) {
    if (!opts || typeof opts.producer !== "string" || opts.producer === "") throw invalid("producer is required", "producer");
    this.producer = opts.producer;
    this.producer_version = opts.producer_version;
  }

  private source(s: SourceArg): SourceInput {
    const base = typeof s === "string" ? { uri: s } : s;
    const out: SourceInput = { producer: this.producer, ...base } as SourceInput;
    if (out.producer_version === undefined && this.producer_version !== undefined && out.producer === this.producer) {
      out.producer_version = this.producer_version;
    }
    return out;
  }

  private fresh_ref(prefix: string, given: string | undefined): string {
    if (given === undefined) return `${AUTO_REF}${prefix}${++ref_counter}`;
    if (given.startsWith(AUTO_REF)) throw invalid(`refs starting with "${AUTO_REF}" are reserved for generated refs`, "ref");
    return given;
  }

  /** Adds a node. Returns its URI. */
  node(uri: string, args: { kind: string; scope?: string; attrs?: Record<string, string>; aliases?: string[] }): string {
    this.#rows.nodes.push({ uri, ...args });
    return uri;
  }

  /** Adds a version of the node `node_uri`, with its passages, and returns its ref. */
  version(node_uri: string, args: VersionArgs): VersionRef {
    const ref = this.fresh_ref("v", args.ref);
    const len = utf8_byte_length(typeof args.text === "string" ? args.text : "");
    const row: MutateVersion = {
      ref,
      node: node_uri,
      ...pick(args, ["variant", "title", "text", "attrs", "evidence"] as const),
      source: this.source(args.source),
      state: state_of(args),
    };
    if (args.passages !== undefined) {
      row.passages = args.passages.map((p, seq) => {
        const byte_start = p.byte_start ?? 0;
        const out: { seq: number; byte_start: number; byte_len: number; vectors?: Record<string, Vector | string> } = {
          seq,
          byte_start,
          byte_len: p.byte_len ?? len - byte_start,
        };
        if (p.vectors !== undefined) out.vectors = p.vectors;
        return out;
      });
    }
    this.#rows.versions.push(row);
    return { ref };
  }

  /**
   * Adds a void version: the version key has no content over its valid
   * interval (a repeal, annulment or suspension). Returns its ref.
   */
  void_version(node_uri: string, args: VoidVersionArgs): VersionRef {
    const ref = this.fresh_ref("v", args.ref);
    this.#rows.versions.push({
      ref,
      node: node_uri,
      ...pick(args, ["variant", "title", "attrs"] as const),
      void: true,
      source: this.source(args.source),
      state: state_of(args),
    });
    return { ref };
  }

  /** Adds an edge from node `src` to node `dst` (a URI) or to a mention. Returns its ref. */
  edge(kind: string, src: string, dst: string | MentionRef | { id: IdInput }, args: EdgeArgs): EdgeRef {
    const ref = this.fresh_ref("e", args.ref);
    this.#rows.edges.push({
      ref,
      kind,
      src,
      ...(typeof dst === "string" ? { dst } : { dst_mention: dst as InputEdge["dst_mention"] }),
      ...pick(args, ["severity", "evidence", "target_span", "attrs"] as const),
      source: this.source(args.source),
      state: state_of(args),
    });
    return { ref };
  }

  /** Adds a mention over a span of `version`. Returns its ref. */
  mention(version: VersionRef | { id: IdInput }, args: MentionArgs): MentionRef {
    const ref = this.fresh_ref("m", args.ref);
    this.#rows.mentions.push({
      ref,
      version: version as InputSpan["version"],
      byte_start: args.byte_start,
      byte_len: args.byte_len,
      surface: args.surface,
      ...pick(args, ["expected_kind", "resolution"] as const),
      source: this.source(args.source),
    });
    return { ref };
  }

  /** Adds raw rows to any table, in their wire form. */
  add<T extends InputTableName>(table: T, rows: InputTables[T] | readonly InputTables[T][]): this {
    if (!(INPUT_TABLES as readonly string[]).includes(table)) throw invalid(`unknown input table ${JSON.stringify(table)}`);
    const list = (Array.isArray(rows) ? rows : [rows]) as InputTables[T][];
    (this.#rows[table] as InputTables[T][]).push(...list);
    return this;
  }

  /** True when no row was added. */
  get is_empty(): boolean {
    return INPUT_TABLES.every((t) => this.#rows[t].length === 0);
  }

  /** Every violation of the rows, checked against each other and `known` refs. */
  check(known: KnownRefs = NO_REFS): { details: NormaErrorDetail[]; added: KnownRefs } {
    return check_tables(this.#rows, known);
  }

  /** Throws the local `invalid_request` / `invariant_violation` error of the first problems found. */
  validate(): void {
    const { details } = this.check();
    if (details.length > 0) throw local_error(details);
  }

  /** The rows of each non-empty table, in staging order. */
  tables(): Partial<Rows> {
    const out: Partial<Rows> = {};
    for (const t of INPUT_TABLES) if (this.#rows[t].length > 0) (out as Record<string, unknown>)[t] = [...this.#rows[t]];
    return out;
  }

  /** The `mutate` payload. */
  to_request(): MutateRequest {
    const req: MutateRequest = { producer: this.producer, ...this.tables() };
    if (this.producer_version !== undefined) req.producer_version = this.producer_version;
    return req;
  }
}

/** A written version or edge: its permanent ID and current state hash. */
export interface ItemHandle<I> {
  id: I;
  state_hash: Sha256;
}

/** The outcome of an interactive write. */
export class MutationOutcome implements MutationOutcomeData {
  declare tx: Tx;
  declare manifest_sha256: Sha256;
  declare batch_id: BatchId;
  declare kind: string;
  declare idempotent_replay: boolean;
  declare assigned: AssignedIds;
  declare state_hashes: StateHashes;
  declare triggered: number;
  declare version_id?: VersionId;
  declare draft_id?: string;
  declare draft_deleted?: boolean;
  [extra: string]: unknown;

  /** @internal */
  constructor(data: MutationOutcomeData) {
    Object.assign(this, data);
  }

  /** The version written for `ref`, with its state hash. */
  version(ref: VersionRef | string): ItemHandle<VersionId> {
    return handle(this.assigned?.versions, this.state_hashes?.versions, ref, "version");
  }

  /** The edge written for `ref`, with its state hash. */
  edge(ref: EdgeRef | string): ItemHandle<EdgeId> {
    return handle(this.assigned?.edges, this.state_hashes?.edges, ref, "edge");
  }
}

function handle(
  ids: Record<string, bigint> | undefined,
  hashes: Record<string, Sha256> | undefined,
  ref: { ref: string } | string,
  what: string,
): ItemHandle<bigint> {
  const r = typeof ref === "string" ? ref : ref.ref;
  const id = ids?.[r];
  const state_hash = id === undefined ? undefined : hashes?.[String(id)];
  if (id === undefined || state_hash === undefined) throw invalid(`no ${what} was written for ref ${JSON.stringify(r)}`, "ref");
  return { id, state_hash };
}
