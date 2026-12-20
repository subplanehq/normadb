/** EvidencePacks, their audit records and their prompt rendering. */

import { parse_norma_json } from "./json.ts";
import type {
  AttachedItem,
  AuditRecord,
  BudgetReport,
  EvidenceContext,
  EvidenceItem,
  EvidencePackData,
  ExplainReport,
  IdInput,
  OmittedInfo,
  PassageOut,
  QueryRequest,
  ReplayInfo,
  ReplayToken,
  Sha256,
  TreatmentItem,
  VersionOut,
} from "./types.ts";

/**
 * A query's EvidencePack: the wire document's members, plus pure helpers.
 * It remembers the request it answered, so {@link audit_record} needs no
 * arguments.
 */
export class EvidencePack implements EvidencePackData {
  declare normadb: string;
  declare context: EvidenceContext;
  declare request_sha256: Sha256;
  declare replay: ReplayInfo;
  declare items: EvidenceItem[];
  declare attached: AttachedItem[];
  declare omitted: OmittedInfo;
  declare budget: BudgetReport;
  declare result_sha256: Sha256;
  readonly #request: QueryRequest;
  readonly #explain: ExplainReport | undefined;

  /** @internal Packs come from `query`, `replay` and `drafts.preview`. */
  constructor(data: EvidencePackData, request: QueryRequest, explain?: ExplainReport) {
    Object.assign(this, data);
    this.#request = request;
    this.#explain = explain;
  }

  /** The per-stage counts when the query set `explain` (outside `result_sha256`), else `null`. */
  get explain(): ExplainReport | null {
    return this.#explain ?? null;
  }

  /**
   * What to store to prove later what the database returned: the request
   * with `tx` and `as_of` pinned to the resolved values, `replay.token` and
   * `result_sha256`. Pass it to `replay`.
   */
  audit_record(): AuditRecord {
    const request: QueryRequest = { ...this.#request };
    if (request.tx === undefined && request.as_of_tx_time === undefined) request.tx = this.context.tx;
    if (request.as_of === undefined) request.as_of = this.context.as_of;
    return { request, token: this.replay.token, expect_result_sha256: this.result_sha256 };
  }

  /** True when an item or attached entry carries a negative treatment. */
  get has_warnings(): boolean {
    return [...this.items, ...this.attached].some((e) => e.treatment.length > 0);
  }

  /** True when ranked items, closure context or undated versions were left out. */
  get has_omissions(): boolean {
    return (
      this.omitted.items.length > 0 ||
      this.omitted.closure.length > 0 ||
      this.omitted.undated_versions > 0
    );
  }

  /** True when an item or attached entry needs verification. */
  get needs_verification(): boolean {
    return [...this.items, ...this.attached].some((e) => e.verification_required);
  }

  /** True when an item or attached entry is `uri`, at `version_id` when given. */
  contains(uri: string, version_id?: IdInput): boolean {
    const want = version_id === undefined ? undefined : BigInt(version_id);
    return [...this.items, ...this.attached].some((e) => e.node.uri === uri && (want === undefined || e.version.version_id === want));
  }

  /**
   * The pack as prompt context: the resolved read context, then each item
   * and attached entry with its citation, intervals, treatments,
   * verification needs and passages, then what was omitted.
   */
  format_context(): string {
    const c = this.context;
    const blocks = [
      `NormaDB evidence | tx ${c.tx} | as_of ${c.as_of ?? "now"} | assertion_cutoff ${c.assertion_cutoff ?? "none"} | pack ${c.pack.id}@${c.pack.version}`,
      ...[...this.items].sort((a, b) => a.rank - b.rank).map((i) => entry_block(String(i.rank), i, i.passages, i.restricted_context_omitted)),
      ...this.attached.map((a, n) => entry_block(`A${n + 1}`, a, [a.excerpt], false)),
    ];
    if (this.has_omissions) {
      const o = this.omitted;
      blocks.push(
        [
          `OMITTED: ${o.items.length} ranked, ${o.closure.length} closure, ${o.undated_versions} undated`,
          ...o.closure.filter((x) => x.required).map((x) => `- ${x.uri}: ${x.reason}`),
        ].join("\n"),
      );
    }
    return blocks.join("\n\n");
  }
}

function show(v: string | number | null | undefined, missing = "-"): string {
  return v === null || v === undefined ? missing : String(v);
}

interface Entry {
  node: { uri: string };
  version: VersionOut;
  treatment: TreatmentItem[];
  verification_required: boolean;
  reasons: string[];
}

function entry_block(label: string, e: Entry, passages: Pick<PassageOut, "text" | "truncated">[], restricted: boolean): string {
  const v = e.version;
  const lines = [
    `[${label}] ${e.node.uri} | version ${v.version_id} | ${show(v.variant)} | valid ${show(v.valid_from)}..${show(v.valid_to, "open")} | effective ${show(v.effective_from)}..${show(v.effective_to, "open")} | tier ${show(v.tier)} | ${show(v.lifecycle)}`,
    `source: ${v.source.uri}${v.source.locator ? ` (${v.source.locator})` : ""}`,
    ...e.treatment.map((t) => `WARNING: ${t.category} by ${t.from.uri} (${t.kind}, ${show(t.severity)})`),
  ];
  if (e.verification_required) lines.push(`VERIFICATION REQUIRED: ${e.reasons.length > 0 ? e.reasons.join("; ") : "-"}`);
  if (restricted) lines.push("NOTE: restricted context omitted");
  const ordered = [...passages].sort((a, b) => ((a as { seq?: number }).seq ?? 0) - ((b as { seq?: number }).seq ?? 0));
  for (const p of ordered) {
    for (const line of p.text.split("\n")) lines.push(`> ${line}`);
    if (p.truncated) lines.push("> [truncated]");
  }
  return lines.join("\n");
}

/** The result of `replay`. */
export interface ReplayResult {
  pack: EvidencePack;
  /** Set when the record carried `expect_result_sha256`. */
  match: boolean | null;
}

/** Decodes a `replay.token` (base64url of canonical JSON). */
export function decode_replay_token(token: string): ReplayToken {
  let b64 = token.replace(/-/g, "+").replace(/_/g, "/");
  while (b64.length % 4 !== 0) b64 += "=";
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return parse_norma_json<ReplayToken>(new TextDecoder().decode(bytes));
}

/**
 * @internal Separates the pack from an explain report, a replay `match`
 * or a `{pack, …}` envelope.
 */
export function to_pack(body: unknown, request: QueryRequest): EvidencePack {
  const doc = (body ?? {}) as Record<string, unknown>;
  const enveloped = doc["pack"] !== null && typeof doc["pack"] === "object" && doc["normadb"] === undefined;
  const { explain, match: _match, ...rest } = enveloped ? { ...(doc["pack"] as object), explain: doc["explain"] } : doc;
  return new EvidencePack(rest as unknown as EvidencePackData, request, (explain as ExplainReport | undefined) ?? undefined);
}
