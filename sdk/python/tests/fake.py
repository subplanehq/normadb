"""A small in-memory NormaDB that follows docs/api.md closely enough to test the SDKs.

It refuses unknown fields, remembers request IDs, and can lose replies on command.
The TypeScript tests use it too: ``python fake.py`` prints its port. Faults are set with
``POST /_faults``, a list such as ``["lose_reply", {"status": 503, "code": "not_ready"}]``.
Each request to the API takes the next one.
"""

import base64
import copy
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlsplit

COMMON = {"id", "kind", "type", "properties", "source", "confidence", "valid_from", "valid_to",
          "acl", "vectors", "sparse", "tokens"}
FIELDS = {
    "entity": COMMON | {"key", "aliases"},
    "passage": COMMON | {"key", "text", "document", "position", "mentions"},
    "relation": COMMON | {"from", "to", "qualifier"},
}
READ_AT = {"branch", "snapshot", "at_seq", "min_seq", "latest"}
SEARCH = READ_AT | {
    "text", "vectors", "sparse", "aliases", "start", "kinds", "types", "filter", "valid_at",
    "min_confidence", "within", "expand", "follow_chains", "relation_weights", "answer_types",
    "answer_types_only", "fusion", "maxsim", "exact", "effort", "limit", "include", "explain",
    "deadline_ms",
}

ONTOLOGY = {
    "entities": [
        {"name": "Organization", "parents": [], "subtypes": ["Company"], "properties": [
            {"name": "name", "type": "string", "list": False, "required": False}]},
        {"name": "Company", "parents": ["Organization"], "subtypes": [], "properties": [
            {"name": "founded", "type": "int", "list": False, "required": False}]},
        {"name": "Person", "parents": [], "subtypes": [], "properties": [
            {"name": "name", "type": "string", "list": False, "required": True}]},
        {"name": "Contract", "parents": [], "subtypes": [], "properties": [
            {"name": "number", "type": "string", "list": False, "required": True}]},
    ],
    "passages": [{"name": "Passage", "parents": [], "properties": []}],
    "relations": [
        {"name": "works_at", "parents": [], "from": ["Person"], "to": ["Organization"],
         "inverse": "employs", "chain": False, "weight": 1, "properties": []},
        {"name": "mentions", "parents": [], "from": ["Passage"], "to": ["Organization", "Person"],
         "chain": False, "weight": 1, "properties": []},
    ],
}


class Fail(Exception):
    def __init__(self, status, code, retry="no", message="", details=None, headers=None):
        super().__init__(code)
        self.status, self.code, self.retry = status, code, retry
        self.message, self.details, self.headers = message, details, headers or {}


def enc(s):
    return quote(s, safe="").replace("~", "%7E")


def check(body, allowed):
    for k in body:
        if k not in allowed:
            raise Fail(400, "unknown_field", message=k)


class Engine:
    def __init__(self):
        self.lock = threading.RLock()
        self.seq = 0
        self.branches = {"main": {"records": {}, "version": 1, "base": {}, "parent": None}}
        self.done = {}
        self.callers = {}
        self.exports = {}
        self.faults = []
        self.log = []
        self.applied = 0
        self.need_groups = False
        self.export_page = 200

    def rows(self, name):
        if name not in self.branches:
            raise Fail(404, "branch_not_found")
        return self.branches[name]["records"]

    def once(self, rid, content, action):
        if not rid or not 16 <= len(rid) <= 64:
            raise Fail(400, "bad_request", message="request_id")
        if rid in self.done:
            old, answer = self.done[rid]
            if old != content:
                raise Fail(409, "request_id_reused", "changed")
            return {**answer, "replayed": True} if isinstance(answer, dict) else answer
        answer = action()
        self.applied += 1
        self.done[rid] = (content, answer)
        return answer

    def commit(self, branch=None):
        self.seq += 1
        if branch:
            self.branches[branch]["version"] += 1
        return self.seq

    def write(self, rid, branch, mode, ops, skip=False):
        new = copy.deepcopy(self.rows(branch))
        ids, rejected = [], []
        for n, op in enumerate(ops):
            try:
                ids.append(self.apply(new, rid, n, op))
            except Fail as e:
                if not skip:
                    raise
                rejected.append({"line": n + 1, "code": e.code, "message": e.message})
        self.branches[branch]["records"] = new
        seq = self.commit(branch)
        fast = mode == "fast"
        return {"request_id": rid, "status": "confirmed" if fast else "committed",
                "seq": None if fast else seq, "ids": ids, "replayed": False, "warnings": [],
                **({"rejected": rejected} if skip else {}),
                **({"upload_lag_ms": 5} if fast else {})}

    def apply(self, rows, rid, n, op):
        kind = op["op"]
        if kind == "delete":
            rows.pop(op["id"], None)
            for i in [i for i, r in rows.items() if op["id"] in (r.get("from"), r.get("to"))]:
                del rows[i]
            return op["id"]
        r = dict(op["record"])
        check(r, FIELDS[r["kind"]])
        for v in (r.get("vectors") or {}).values():
            if isinstance(v["values"], str) and len(base64.b64decode(v["values"])) % 4:
                raise Fail(400, "bad_vector")
        if r["kind"] == "relation":
            id_ = f"~{r['type']}/{enc(r['from'])}/{enc(r['to'])}"
            if r.get("qualifier"):
                id_ += "/" + enc(r["qualifier"])
            for end in ("from", "to"):
                if r[end] not in rows:
                    raise Fail(422, "rule_violation", message="endpoint_missing", details=[
                        {"operation": n, "id": id_, "rule": "endpoint_missing", "message": r[end]}])
        else:
            r.setdefault("key", f"{rid}-{n}")
            id_ = f"{r['type']}/{r['key']}"
        if r.setdefault("id", id_) != id_:
            raise Fail(400, "bad_id")
        if kind == "create" and id_ in rows:
            raise Fail(409, "already_exists", "changed")
        rows[id_] = r
        return id_

    def diff(self, name):
        b = self.branches.get(name) or self.rows(name)
        base, now = b["base"], b["records"]
        parent = self.rows(b["parent"])
        out = []
        for i in sorted(base.keys() | now.keys()):
            if base.get(i) != now.get(i):
                change = ("created" if i not in base else
                          "deleted" if i not in now else "changed")
                out.append({"id": i, "change": change, "base": base.get(i),
                            "source": now.get(i), "target": parent.get(i), "fields": [],
                            "conflicts": [], "widens_access": False})
        return out


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *_):
        pass

    def handle_any(self):
        e = self.server.engine
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        url = urlsplit(self.path)
        if url.path == "/_faults":
            e.faults = json.loads(raw)
            return self.reply(200, {})
        if url.path == "/_state":
            return self.reply(200, {
                "applied": e.applied, "log": e.log, "main": e.branches["main"]["records"]})
        if url.path == "/_set":
            for k, v in json.loads(raw).items():
                setattr(e, k, v)
            return self.reply(200, {})
        fault = e.faults.pop(0) if e.faults else None
        e.log.append([self.command, self.path, raw.decode("utf-8", "replace"),
                      dict(self.headers.items())])
        if fault == "reset":
            return self.hang_up()
        if isinstance(fault, dict):
            if "raw" in fault:
                return self.reply(fault["status"], fault["raw"].encode(), {}, "text/html")
            return self.fail(Fail(fault["status"], fault["code"], fault.get("retry", "same"),
                                  headers=fault.get("headers")))
        try:
            with e.lock:
                answer = self.route(e, url, raw)
        except Fail as f:
            return self.fail(f)
        if fault == "lose_reply":
            return self.hang_up()
        self.reply(*answer)

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = handle_any

    def hang_up(self):
        self.close_connection = True
        self.connection.shutdown(2)

    def fail(self, f):
        self.reply(f.status, {"error": {"code": f.code, "message": f.message or f.code,
                                        "retry": f.retry, "details": f.details}}, f.headers)

    def reply(self, status, body, headers=None, kind="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        if status == 204:
            data = b""
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Norma-Trace", "t-1")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def groups(self, e):
        caller = self.headers.get("X-Norma-Caller")
        if caller:
            if caller not in e.callers:
                raise Fail(401, "unknown_caller", "changed")
            return e.callers[caller]
        value = self.headers.get("X-Norma-Groups")
        if value is None:
            if e.need_groups:
                raise Fail(400, "groups_required")
            return None
        found = [unquote(g) for g in value.split(",")] if value else []
        if str(len(found)) != self.headers.get("X-Norma-Groups-Count"):
            raise Fail(400, "groups_mismatch")
        return found

    def route(self, e, url, raw):
        q = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        parts = [unquote(p) for p in url.path.strip("/").split("/")]
        method = self.command
        if self.headers.get("Authorization") != "Bearer secret":
            raise Fail(401, "bad_key")
        if parts == ["v1", "callers"]:
            body = json.loads(raw)
            check(body, {"user", "groups", "rights"})
            name = f"c{abs(hash(raw))}"
            e.callers[name] = body["groups"]
            return 200, {"caller": name, "expires_in_s": 600}
        groups = self.groups(e)
        if parts == ["v1", "me"]:
            user = self.headers.get("X-Norma-User")
            return 200, {"user": unquote(user) if user else None, "groups": groups,
                         "groups_count": None if groups is None else len(groups)}
        if parts[:3] != ["v1", "ns", "acme"]:
            raise Fail(404, "namespace_not_found")
        rest = parts[3:]
        if rest == ["import"]:
            check(q, {"request_id", "branch", "mode", "base", "on_error"})
            lines = [json.loads(x) for x in raw.split(b"\n") if x.strip()]
            if len(raw) > 8 << 20 or len(lines) > 10_000:
                raise Fail(413, "too_large")
            ops = [x if "op" in x else {"op": "put", "record": x} for x in lines]
            answer = e.once(q["request_id"], raw, lambda: {
                **e.write(q["request_id"], q.get("branch", "main"), q.get("mode"), ops,
                          q.get("on_error") == "skip"), "lines": len(lines)})
            return 200, answer
        body = json.loads(raw) if raw else {}
        snap = {"branch": body.get("branch", "main"), "seq": e.seq}
        if rest == [] and method == "GET":
            return 200, {"name": "acme", "seq": e.seq, "vector_spaces": [
                {"name": "text", "kind": "dense", "dimensions": 2}]}
        if rest == ["write"]:
            check(body, {"request_id", "branch", "mode", "base", "operations"})
            return 200, e.once(body["request_id"], raw, lambda: e.write(
                body["request_id"], body.get("branch", "main"), body.get("mode"),
                body["operations"]))
        if rest == ["records", "get"]:
            check(body, READ_AT | {"ids", "include"})
            if len(body["ids"]) > 1000:
                raise Fail(400, "limit_exceeded")
            rows = e.rows(snap["branch"])
            return 200, {"snapshot": snap, "records": [rows.get(i) for i in body["ids"]]}
        if rest == ["records", "list"]:
            check(body, READ_AT | {"types", "kinds", "filter", "valid_at", "limit", "cursor",
                                   "include"})
            rows = [r for r in e.rows(snap["branch"]).values()
                    if r["kind"] in body.get("kinds", FIELDS)]
            at, n = int(body.get("cursor", 0)), body.get("limit", 100)
            more = at + n < len(rows)
            return 200, {"snapshot": snap, "records": rows[at:at + n],
                         "next_cursor": str(at + n) if more else None}
        if rest == ["search"]:
            check(body, SEARCH)
            hits = [{"id": i, "score": 1, "record": r,
                     "evidence": {"found_by": [{"search": "alias", "rank": 1}], "paths": []}}
                    for i, r in e.rows(snap["branch"]).items()
                    if body.get("text") in r.get("aliases", ())
                    and r["type"] in body.get("types", [r["type"]])]
            return 200, {"snapshot": snap, "results": hits, "complete": True, "warnings": [],
                         "took_ms": 1}
        if rest == ["ontology"]:
            return 200, {"snapshot": snap, "version": 1, "source": "", "compiled": ONTOLOGY}
        if rest == ["branches"] and method == "POST":
            check(body, {"request_id", "name", "from"})

            def create():
                if body["name"] in e.branches:
                    raise Fail(409, "already_exists", "changed")
                rows = e.rows("main")
                e.branches[body["name"]] = {"records": copy.deepcopy(rows), "version": 1,
                                            "base": copy.deepcopy(rows), "parent": "main"}
                return {"name": body["name"], "parent": "main", "seq": e.commit(), "version": 1}
            return 201, e.once(body["request_id"], raw, create)
        if rest[:1] == ["branches"] and len(rest) == 2:
            if method == "DELETE":
                check(q, {"request_id"})

                def drop():
                    e.rows(rest[1])
                    del e.branches[rest[1]]
                e.once(q["request_id"], rest[1], drop)
                return 204, {}
            e.rows(rest[1])
            b = e.branches[rest[1]]
            return 200, {"name": rest[1], "parent": b["parent"], "seq": e.seq,
                         "version": b["version"]}
        if rest[:1] == ["branches"] and rest[2:] == ["diff"]:
            check(body, {"direction", "types", "kinds", "changes", "only_conflicts", "limit",
                         "cursor", "min_seq"})
            changes = e.diff(rest[1])
            at, n = int(body.get("cursor", 0)), min(body.get("limit", 100), 7)
            return 200, {"source_version": e.branches[rest[1]]["version"],
                         "target_version": e.branches["main"]["version"], "counts": {},
                         "conflicts": 0, "changes": changes[at:at + n],
                         "next_cursor": str(at + n) if at + n < len(changes) else None}
        if rest[:1] == ["branches"] and rest[2:] == ["merge"]:
            check(body, {"request_id", "direction", "source_version", "target_version",
                         "resolutions", "message"})

            def merge():
                b, main = e.branches[rest[1]], e.branches["main"]
                if (b["version"], main["version"]) != (
                        body["source_version"], body["target_version"]):
                    raise Fail(409, "version_changed", "changed")
                for c in e.diff(rest[1]):
                    if c["source"] is None:
                        main["records"].pop(c["id"], None)
                    else:
                        main["records"][c["id"]] = c["source"]
                return {"request_id": body["request_id"], "seq": e.commit("main"),
                        "replayed": False, "applied": {}}
            return 200, e.once(body["request_id"], raw, merge)
        if rest == ["exports"]:
            check(body, {"branch", "snapshot", "kinds", "types", "filter", "include_vectors",
                         "expires_in_s"})
            name = f"x{len(e.exports)}"
            e.exports[name] = [json.dumps(r, ensure_ascii=False)
                               for r in e.rows(snap["branch"]).values()]
            return 201, {"export": name, "snapshot": snap, "cursor": "0", "expires_at": ""}
        if rest[:1] == ["exports"]:
            if rest[1] not in e.exports:
                raise Fail(404, "not_found")
            if method == "DELETE":
                del e.exports[rest[1]]
                return 204, {}
            rows, at = e.exports[rest[1]], int(q["cursor"])
            page = "".join(r + "\n" for r in rows[at:at + e.export_page]).encode()
            at += e.export_page
            return (200, page, {"X-Norma-Next-Cursor": str(at)} if at < len(rows) else {},
                    "application/x-ndjson")
        raise Fail(404, "no_route")


def serve():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    server.engine = Engine()
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    return server


if __name__ == "__main__":
    print(serve().server_address[1], flush=True)
    sys.stdin.read()  # ends with the process that started it
