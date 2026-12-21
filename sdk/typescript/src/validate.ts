/**
 * Local validation before upload: write payloads (shapes, UTF-8 spans
 * (K4), correction notes (K13), edge end bounds (K14) and void versions
 * (K15)), and the read refusals every SDK makes, each naming the wire
 * member at fault. Pure: takes requests, returns violations or throws.
 */

import { invalid } from "./errors.ts";
import type { ScanRequest } from "./scan.ts";
import { check_span, utf8_encode } from "./spans.ts";
import type { AttrSelection, LookupRequest, MutateRequest, NormaErrorDetail, QueryRequest, ReadParams, TraverseRequest } from "./types.ts";

/** Batch-local refs already known, with each version's text. */
export interface KnownRefs {
  versions: ReadonlyMap<string, { bytes: Uint8Array; void: boolean }>;
  edges: ReadonlySet<string>;
  mentions: ReadonlySet<string>;
}

/** No refs known yet. */
export const NO_REFS: KnownRefs = { versions: new Map(), edges: new Set(), mentions: new Set() };

type Row = Record<string, unknown>;
type Tables = Pick<
  MutateRequest,
  "nodes" | "versions" | "passages" | "vectors" | "edges" | "mentions" | "state_changes" | "reviews" | "resolutions" | "redirects" | "erasures"
>;

const TIME_KEYS = ["valid_from", "valid_to", "asserted_at"] as const;
const EDGE_TIME_KEYS = [...TIME_KEYS, "end_asserted_at"] as const;
const DAY_RE = /^[0-9]{4}-[0-9]{2}-[0-9]{2}$/;

function is_day(v: unknown): v is string {
  return typeof v === "string" && DAY_RE.test(v);
}

function is_id(v: unknown): boolean {
  return (typeof v === "bigint" && v >= 0n) || (typeof v === "number" && Number.isSafeInteger(v) && v >= 0);
}

function is_row(v: unknown): v is Row {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function non_empty(v: unknown): boolean {
  return typeof v === "string" && v !== "";
}

function item_ref_error(v: unknown): string | null {
  if (!is_row(v)) return "a reference must be {ref} or {id}";
  const has_ref = v["ref"] !== undefined;
  if (has_ref === (v["id"] !== undefined)) return "a reference needs exactly one of ref and id";
  if (has_ref && !non_empty(v["ref"])) return "ref must be a non-empty string";
  if (!has_ref && !is_id(v["id"])) return "id must be a non-negative integer (bigint or safe number)";
  return null;
}

function target_error(v: unknown, allow_ref: boolean): string | null {
  if (!is_row(v)) return "a target must be {type, id}";
  if (v["type"] !== "version" && v["type"] !== "edge" && v["type"] !== "mention") return "type must be version, edge or mention";
  if (!allow_ref && v["ref"] !== undefined) return "a target here must be {type, id}";
  const { type: _type, ...rest } = v;
  return item_ref_error(rest);
}

class Checker {
  readonly details: NormaErrorDetail[] = [];
  readonly versions = new Map<string, { bytes: Uint8Array; void: boolean }>();
  readonly edges = new Set<string>();
  readonly mentions = new Set<string>();

  private readonly known: KnownRefs;

  constructor(known: KnownRefs) {
    this.known = known;
  }

  add(param: string, message: string, rule?: string): void {
    this.details.push(rule === undefined ? { param, message } : { rule, param, message });
  }

  require(cond: boolean, param: string, message: string): void {
    if (!cond) this.add(param, message);
  }

  days(param: string, obj: unknown, keys: readonly string[]): void {
    if (!is_row(obj)) return;
    for (const k of keys) {
      const v = obj[k];
      if (v !== undefined && v !== null && !is_day(v)) this.add(`${param}.${k}`, "must be a YYYY-MM-DD day or null");
    }
  }

  source(param: string, v: unknown): void {
    this.require(is_row(v) && typeof v["uri"] === "string" && typeof v["producer"] === "string", param, "source {uri, producer} is required");
  }

  state(param: string, v: unknown, keys: readonly string[]): void {
    this.require(is_row(v) && typeof v["tier"] === "string", `${param}.tier`, "state.tier is required");
    this.days(param, v, keys);
  }

  ref(param: string, kind: "versions" | "edges" | "mentions", ref: unknown): boolean {
    if (ref === undefined || ref === null) return false;
    if (!non_empty(ref)) {
      this.add(`${param}.ref`, "ref must be a non-empty string");
      return false;
    }
    const r = ref as string;
    const taken = kind === "versions" ? this.known.versions.has(r) || this.versions.has(r) : this.known[kind].has(r) || this[kind].has(r);
    if (taken) {
      this.add(`${param}.ref`, `duplicate ref ${JSON.stringify(r)}`);
      return false;
    }
    if (kind !== "versions") this[kind].add(r);
    return true;
  }

  version_of(v: unknown): { ref: string; bytes: Uint8Array; void: boolean } | null | "unknown" {
    const ref = is_row(v) ? v["ref"] : undefined;
    if (typeof ref !== "string") return null;
    const known = this.versions.get(ref) ?? this.known.versions.get(ref);
    return known ? { ref, ...known } : "unknown";
  }

  span(param: string, span: unknown): void {
    const s = (is_row(span) ? span : {}) as Row;
    const err = item_ref_error(s["version"]);
    if (err) return this.add(`${param}.version`, err);
    const v = this.version_of(s["version"]);
    if (v === "unknown") return this.add(`${param}.version`, `unknown version ref ${JSON.stringify((s["version"] as Row)["ref"])}`);
    if (v === null) return;
    const problem = check_span(v.bytes, s["byte_start"], s["byte_len"]);
    if (problem) this.add(param, `${problem} (version ${JSON.stringify(v.ref)})`, "K4");
  }

  not_void(param: string, version: unknown, what: string): boolean {
    const v = this.version_of(version);
    if (v === null || v === "unknown" || !v.void) return true;
    this.add(param, `void version ${JSON.stringify(v.ref)} has no ${what}`, "K15");
    return false;
  }

  seq(param: string, v: unknown): void {
    this.require(Number.isInteger(v) && (v as number) >= 0, `${param}.seq`, "seq must be a non-negative integer");
  }
}

function rows(t: Tables, name: keyof Tables): Row[] {
  const v = t[name];
  return Array.isArray(v) ? (v as unknown[]).map((r) => (is_row(r) ? r : {})) : [];
}

function check_versions(c: Checker, t: Tables): void {
  rows(t, "versions").forEach((r, i) => {
    const p = `versions[${i}]`;
    c.require(non_empty(r["node"]), `${p}.node`, "node (URI) is required");
    c.require(r["text"] === undefined || typeof r["text"] === "string", `${p}.text`, "text must be a string");
    c.require(r["void"] === undefined || typeof r["void"] === "boolean", `${p}.void`, "void must be a boolean");
    c.source(`${p}.source`, r["source"]);
    c.state(`${p}.state`, r["state"], TIME_KEYS);
    if (is_row(r["state"]) && r["state"]["end_asserted_at"] !== undefined) c.add(`${p}.state.end_asserted_at`, "end_asserted_at is for edges only", "K14");
    const is_void = r["void"] === true;
    if (is_void && r["text"] !== undefined && r["text"] !== "") c.add(`${p}.text`, "a void version has empty text", "K15");
    if (is_void && Array.isArray(r["evidence"]) && r["evidence"].length > 0) c.add(`${p}.evidence`, "a void version has no evidence", "K15");
    if (is_void && Array.isArray(r["passages"]) && r["passages"].length > 0) c.add(`${p}.passages`, "a void version has no passages", "K15");
    if (c.ref(p, "versions", r["ref"])) {
      c.versions.set(r["ref"] as string, { bytes: utf8_encode(typeof r["text"] === "string" ? r["text"] : ""), void: is_void });
    }
  });
  rows(t, "versions").forEach((r, i) => {
    const p = `versions[${i}]`;
    const own = typeof r["text"] === "string" ? utf8_encode(r["text"]) : new Uint8Array();
    (Array.isArray(r["evidence"]) ? r["evidence"] : []).forEach((s: unknown, j: number) => c.span(`${p}.evidence[${j}]`, s));
    (Array.isArray(r["passages"]) ? r["passages"] : []).forEach((s: unknown, j: number) => {
      const q = (is_row(s) ? s : {}) as Row;
      const param = `${p}.passages[${j}]`;
      if (q["seq"] !== undefined) c.seq(param, q["seq"]);
      if (q["byte_start"] === undefined && q["byte_len"] === undefined) return;
      const problem = check_span(own, q["byte_start"], q["byte_len"]);
      if (problem) c.add(param, problem, "K4");
    });
  });
}

function check_edges(c: Checker, t: Tables): void {
  rows(t, "edges").forEach((r, i) => {
    const p = `edges[${i}]`;
    c.require(non_empty(r["kind"]), `${p}.kind`, "kind is required");
    c.require(non_empty(r["src"]), `${p}.src`, "src (URI) is required");
    const has_dst = r["dst"] !== undefined && r["dst"] !== null;
    const has_mention = r["dst_mention"] !== undefined && r["dst_mention"] !== null;
    c.require(has_dst !== has_mention, `${p}.dst`, "exactly one of dst and dst_mention is required");
    const mention_err = has_mention ? item_ref_error(r["dst_mention"]) : null;
    if (mention_err) c.add(`${p}.dst_mention`, mention_err);
    c.source(`${p}.source`, r["source"]);
    c.state(`${p}.state`, r["state"], EDGE_TIME_KEYS);
    const st = is_row(r["state"]) ? r["state"] : {};
    if (st["end_asserted_at"] !== undefined && st["end_asserted_at"] !== null) {
      if (st["valid_to"] === undefined || st["valid_to"] === null) c.add(`${p}.state.end_asserted_at`, "end_asserted_at needs a finite valid_to", "K14");
      else if (is_day(st["asserted_at"]) && is_day(st["end_asserted_at"]) && st["end_asserted_at"] < st["asserted_at"]) {
        c.add(`${p}.state.end_asserted_at`, "end_asserted_at is before asserted_at", "K14");
      }
    }
    c.ref(p, "edges", r["ref"]);
    if (r["evidence"]) c.span(`${p}.evidence`, r["evidence"]);
    if (r["target_span"]) c.span(`${p}.target_span`, r["target_span"]);
  });
}

function check_other(c: Checker, t: Tables): void {
  rows(t, "nodes").forEach((r, i) => {
    c.require(non_empty(r["uri"]), `nodes[${i}].uri`, "uri is required");
    c.require(non_empty(r["kind"]), `nodes[${i}].kind`, "kind is required");
  });
  rows(t, "passages").forEach((r, i) => {
    c.seq(`passages[${i}]`, r["seq"]);
    if (c.not_void(`passages[${i}]`, r["version"], "passages")) c.span(`passages[${i}]`, r);
  });
  rows(t, "vectors").forEach((r, i) => {
    c.seq(`vectors[${i}]`, r["seq"]);
    c.require(non_empty(r["space"]), `vectors[${i}].space`, "space is required");
  });
  rows(t, "mentions").forEach((r, i) => {
    c.require(typeof r["surface"] === "string", `mentions[${i}].surface`, "surface is required");
    c.ref(`mentions[${i}]`, "mentions", r["ref"]);
    c.span(`mentions[${i}]`, r);
  });
  rows(t, "state_changes").forEach((r, i) => {
    const p = `state_changes[${i}]`;
    const err = target_error(r["target"], false);
    if (err) c.add(`${p}.target`, err);
    c.require(is_row(r["set"]), `${p}.set`, "set is required");
    c.days(`${p}.set`, r["set"], EDGE_TIME_KEYS);
    if (is_row(r["set"]) && r["set"]["end_asserted_at"] !== undefined && (r["target"] as Row | undefined)?.["type"] !== "edge") {
      c.add(`${p}.set.end_asserted_at`, "end_asserted_at is for edges only", "K14");
    }
    if (r["correction"] !== undefined && !(typeof r["correction"] === "string" && r["correction"].trim() !== "")) c.add(`${p}.correction`, "correction must be a non-empty string", "K13");
  });
  rows(t, "erasures").forEach((r, i) => {
    const err = target_error(r["target"], false);
    if (err) c.add(`erasures[${i}].target`, err);
  });
  rows(t, "reviews").forEach((r, i) => {
    const err = target_error(r["target"], true);
    if (err) c.add(`reviews[${i}].target`, err);
    c.require(r["verdict"] === "approve" || r["verdict"] === "reject", `reviews[${i}].verdict`, "verdict must be approve or reject");
  });
  rows(t, "resolutions").forEach((r, i) => c.require(is_id(r["mention"]), `resolutions[${i}].mention`, "mention must be a mention ID"));
  rows(t, "redirects").forEach((r, i) => c.require(non_empty(r["node"]), `redirects[${i}].node`, "node (URI) is required"));
}

/**
 * Checks the rows of a write payload against each other and against
 * `known` refs. Returns every violation, and the refs the rows add.
 */
export function check_tables(t: Tables, known: KnownRefs = NO_REFS): { details: NormaErrorDetail[]; added: KnownRefs } {
  const c = new Checker(known);
  check_versions(c, t);
  check_edges(c, t);
  check_other(c, t);
  return { details: c.details, added: { versions: c.versions, edges: c.edges, mentions: c.mentions } };
}

const MAX_TOP_K = 100;
const MAX_PAGE = 1_000;
const MAX_SCAN_TEXT_BYTES = 65_536;
const MAX_ENDPOINT_URIS = 100;
const MAX_INCLUDE_ATTR_KEYS = 100;
const PROJECTIONS = [
  "include_attrs",
  "include_facets",
  "include_reviews",
  "include_created_by",
  "include_created_tx",
  "include_committed_at",
  "include_batch_id",
] as const;

function ensure(ok: boolean, param: string, message: string): void {
  if (!ok) throw invalid(message, param);
}

function check_day(param: string, v: unknown): void {
  ensure(v === undefined || v === null || is_day(v), param, `${param} must be a YYYY-MM-DD day`);
}

function in_range(v: number | null | undefined, max: number): boolean {
  return v === undefined || v === null || (Number.isInteger(v) && v >= 1 && v <= max);
}

/** Checks a read's context days locally. */
export function check_read(read: ReadParams): void {
  check_day("as_of", read.as_of);
  check_day("assertion_cutoff", read.assertion_cutoff);
}

function requested(v: AttrSelection | undefined): boolean {
  return v === true || Array.isArray(v);
}

function check_attrs(v: AttrSelection | undefined): void {
  ensure(!Array.isArray(v) || v.length <= MAX_INCLUDE_ATTR_KEYS, "include_attrs", "include_attrs takes at most 100 keys");
}

/** Checks a query locally: text, a phrase or a vector (text and phrase exclusive), and `retrieval.top_k`. */
export function check_query(req: QueryRequest): void {
  check_read(req);
  const has_vector = Object.keys(req.query.vectors ?? {}).length > 0;
  const has_text = non_empty(req.query.text);
  ensure(!(has_text && non_empty(req.query.phrase)), "query.phrase", "give text or phrase, not both");
  ensure(has_text || non_empty(req.query.phrase) || has_vector, "query.text", "a query needs text, a phrase or a vector");
  ensure(in_range(req.retrieval?.top_k, MAX_TOP_K), "retrieval.top_k", "retrieval.top_k must be 1 to 100");
  check_attrs(req.include_attrs);
}

/** Checks a lookup locally: at least one URI or node ID. */
export function check_lookup(req: LookupRequest): void {
  check_read(req);
  ensure((req.uris?.length ?? 0) + (req.node_ids?.length ?? 0) > 0, "uris", "a lookup needs at least one URI or node ID");
  check_attrs(req.include_attrs);
}

/** Checks a traverse locally: its page `limit` and byte budget. */
export function check_traverse(req: TraverseRequest): void {
  check_read(req);
  ensure(in_range(req.limit, MAX_PAGE), "limit", "limit must be 1 to 1000");
  ensure(req.budget?.max_bytes !== 0, "budget.max_bytes", "budget.max_bytes must be at least 1");
  check_attrs(req.include_attrs);
}

/** Checks a scan locally: page, mode, bounds, budgets and the members that only some targets take. */
export function check_scan(req: ScanRequest): void {
  check_read(req);
  ensure(in_range(req.page?.limit, MAX_PAGE), "page.limit", "page.limit must be 1 to 1000");
  const timeline = req.mode === "timeline";
  ensure(timeline || (!req.include_superseded && (req.window ?? null) === null), "mode", "window and include_superseded need mode timeline");
  const w = req.window;
  if (w) {
    check_day("window.from", w.from);
    check_day("window.to", w.to);
    if (is_day(w.from) && is_day(w.to)) ensure(w.from < w.to, "window", "window.from must be before window.to");
  }
  const r = req.valid_from;
  if (r) {
    for (const k of ["gte", "gt", "lte", "lt"] as const) check_day(`valid_from.${k}`, r[k]);
    const both = (a: unknown, b: unknown): boolean => a !== undefined && b !== undefined;
    ensure(!both(r.gte, r.gt) && !both(r.lte, r.lt), "valid_from", "valid_from takes one lower and one upper bound");
  }
  if (req.text !== undefined) {
    const max = req.text === null ? 0 : req.text.max_bytes_per_row;
    ensure(in_range(max, MAX_SCAN_TEXT_BYTES), "text.max_bytes_per_row", "text.max_bytes_per_row must be 1 to 65536");
  }
  ensure(req.budget?.max_bytes !== 0, "budget.max_bytes", "budget.max_bytes must be at least 1");
  const target = req.target ?? "versions";
  const versions_only =
    req.include_superseded === true || req.text !== undefined || (req.order ?? "valid_from_asc") !== "valid_from_asc" || req.include_facets === true;
  ensure(target === "versions" || !versions_only, "target", "include_superseded, text, order and include_facets apply to target versions only");
  ensure(
    target !== "mentions" || (!timeline && (req.valid_from ?? null) === null && !PROJECTIONS.some((k) => requested(req[k]))),
    "target",
    "target mentions takes mode in_force, no valid_from and no include_* projection",
  );
  check_attrs(req.include_attrs);
  const f = req.filter;
  if (f) {
    const ends = [
      [f.src_uri, f.src_uris, f.src_uri_prefix, "filter.src_uris", "filter.src_uri_prefix"],
      [f.dst_uri, f.dst_uris, f.dst_uri_prefix, "filter.dst_uris", "filter.dst_uri_prefix"],
    ] as const;
    const endpoints = ends.some(([one, many, prefix]) => one !== undefined || (many?.length ?? 0) > 0 || prefix !== undefined);
    ensure(!endpoints || target === "edges", "filter", "filter.src_uri(s), filter.dst_uri(s) and their _prefix forms need target edges");
    for (const [one, many, prefix, param, prefix_param] of ends) {
      ensure((many?.length ?? 0) <= MAX_ENDPOINT_URIS, param, "an endpoint list takes at most 100 URIs");
      const forms = Number(one !== undefined) + Number((many?.length ?? 0) > 0) + Number(prefix !== undefined);
      ensure(forms <= 1, prefix === undefined ? param : prefix_param, "give one endpoint URI, a list or a prefix, not more");
      ensure(prefix === undefined || prefix.length > 0, prefix_param, "an endpoint URI prefix must not be empty");
    }
  }
}
