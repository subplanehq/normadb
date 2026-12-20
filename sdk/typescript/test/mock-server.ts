/**
 * A local HTTP server for tests (Node's `http`; only tests use Node APIs).
 * Each route returns a status, a raw JSON body and optional headers; every
 * request is recorded.
 */

import { createServer, type IncomingMessage, type Server } from "node:http";
import type { AddressInfo } from "node:net";

export interface Recorded {
  method: string;
  path: string;
  query: URLSearchParams;
  headers: IncomingMessage["headers"];
  body: string;
}

export interface Reply {
  status?: number;
  /** Raw body text (lets tests send integers above 2^53 verbatim). */
  body?: string;
  headers?: Record<string, string>;
  /** Delay before replying, in ms. */
  delayMs?: number;
}

export type Handler = (req: Recorded) => Reply | Promise<Reply>;

export class MockServer {
  readonly requests: Recorded[] = [];
  private readonly routes = new Map<string, Handler>();
  private server: Server | null = null;
  baseUrl = "";
  txHeader = "43";
  private nextId = 0;

  /** Registers a handler for `"METHOD /path"`. */
  on(route: string, handler: Handler | Reply): this {
    this.routes.set(route, typeof handler === "function" ? handler : () => handler);
    return this;
  }

  reset(): void {
    this.requests.length = 0;
    this.routes.clear();
  }

  last(): Recorded {
    const r = this.requests[this.requests.length - 1];
    if (!r) throw new Error("no request recorded");
    return r;
  }

  async start(): Promise<void> {
    this.server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", async () => {
        const url = new URL(req.url ?? "/", "http://localhost");
        const rec: Recorded = {
          method: req.method ?? "GET",
          path: url.pathname,
          query: url.searchParams,
          headers: req.headers,
          body: Buffer.concat(chunks).toString("utf8"),
        };
        this.requests.push(rec);
        const h = this.routes.get(`${rec.method} ${rec.path}`);
        let reply: Reply;
        try {
          reply = h
            ? await h(rec)
            : { status: 404, body: JSON.stringify({ error: { code: "not_found", message: `no route ${rec.method} ${rec.path}` } }) };
        } catch (e) {
          reply = { status: 500, body: String(e) };
        }
        if (reply.delayMs) await new Promise((r) => setTimeout(r, reply.delayMs));
        const headers: Record<string, string> = {
          "content-type": "application/json",
          "x-normadb-tx": this.txHeader,
          "x-normadb-request-id": `req-${++this.nextId}`,
          ...(reply.headers ?? {}),
        };
        res.writeHead(reply.status ?? 200, headers);
        res.end(reply.body ?? "");
      });
    });
    await new Promise<void>((resolve) => this.server!.listen(0, "127.0.0.1", resolve));
    const { port } = this.server.address() as AddressInfo;
    this.baseUrl = `http://127.0.0.1:${port}`;
  }

  async stop(): Promise<void> {
    const s = this.server;
    if (!s) return;
    (s as Server & { closeAllConnections?: () => void }).closeAllConnections?.();
    await new Promise<void>((resolve) => s.close(() => resolve()));
    this.server = null;
  }
}

/** An EvidencePack in wire form, with 64-bit values above 2^53. */
export const PACK_JSON = `{
  "normadb": "0.1",
  "context": {
    "db_id": "6f1c", "tx": 9007199254740993, "manifest_sha256": "aa",
    "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb"},
    "as_of": "2024-03-01", "assertion_cutoff": "2024-05-01", "lifecycle": ["verified"], "min_tier": "reviewed",
    "labels_sha256": "cc", "overlay": null
  },
  "request_sha256": "dd",
  "replay": {"level": "exact", "token": "eyJ0eCI6OTAwNzE5OTI1NDc0MDk5MywiZGJfaWQiOiI2ZjFjIiwibWFuaWZlc3Rfc2hhMjU2IjoiYWEiLCJyZXF1ZXN0X3NoYTI1NiI6ImRkIiwibGFiZWxzX3NoYTI1NiI6ImNjIn0"},
  "items": [
    {
      "rank": 1,
      "node": {"uri": "/us/ny/lab/s201", "node_id": 8812, "kind": "statute_section",
               "scope": "us/ny", "authority": 80, "redirected_from": []},
      "version": {"version_id": 9007199254740995, "variant": "en", "title": "§ 201",
                  "valid_from": "2019-01-01", "valid_to": null, "asserted_at": "2018-11-20",
                  "effective_from": "2019-01-01", "effective_to": "2024-01-01",
                  "lifecycle": "verified", "tier": "counsel", "flags": [],
                  "text_sha256": "ee", "source": {"uri": "gazette", "locator": "p. 14", "producer": "x", "retrieved_at": 1733961600000001}},
      "passages": [{"seq": 0, "span": {"byte_start": 0, "byte_len": 612}, "text": "tx 9007199254740993", "truncated": false}],
      "scores": {"final": -9223372036854775808, "base": 141812345, "rrf": 138312345,
                 "channels": {"vector:default": {"rank": 1, "score": 9120},
                              "lexical": {"rank": 3, "score": 51234567890123456789}}},
      "verification_required": true,
      "reasons": ["negative_treatment"],
      "treatment": [
        {"edge_id": 18446744073709551615, "kind": "invalidates", "category": 3, "severity": 255,
         "valid_from": "2023-06-30", "valid_to": null, "asserted_at": "2023-06-30", "end_asserted_at": null,
         "from": {"uri": "/us/ny/ca/2023/45", "kind": "judgment", "version_id": 300881},
         "excerpt": {"span": {"version_id": 300881, "byte_start": 9040, "byte_len": 380}, "text": "…", "truncated": false}}
      ],
      "closure": [{"rule": "definitions", "ref": "a1", "required": true, "via": [9007199254740993, 650990]}],
      "variants": [{"version_id": 9007199254740997, "variant": "es", "final": 12}],
      "restricted_context_omitted": false
    }
  ],
  "attached": [],
  "omitted": {"items": [], "closure": [], "undated_versions": 3},
  "budget": {"max_bytes": 24000, "used_bytes": 1232},
  "result_sha256": "ff"
}`;

/** A read context in wire form. */
export const CTX_JSON = `{"db_id": "6f1c", "tx": 9007199254740993, "manifest_sha256": "aa", "pack": {"id": "legal", "version": "1.0.0", "sha256": "bb"}, "as_of": "2024-03-01", "assertion_cutoff": null, "lifecycle": ["verified"], "min_tier": null, "labels_sha256": "cc", "overlay": null}`;
