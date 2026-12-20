"""Endpoints, auth, headers, errors and 64-bit losslessness."""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from typing import Any

from _support import BIG_ID, TOKEN, Reply, ServerTestCase, context, evidence_pack, node, version

import normadb
from normadb import (
    ConflictError,
    ForbiddenError,
    InvalidRequestError,
    ItemHandle,
    LocalRef,
    NormaClient,
    NormaConnectionError,
    NormaError,
    NotFoundError,
    ReplayUnavailableError,
    Transport,
    TransportResponse,
    UnavailableError,
)


class ReadMetadata(ServerTestCase):
    def test_edge_reads_send_and_parse_the_edge_metadata(self) -> None:
        review = {"review_id": BIG_ID, "principal": "bob", "principal_class": "human", "verdict": "approve",
                  "tier": None, "note": None, "tx": BIG_ID, "committed_at": 1_700_000_000_000_001}
        meta = {"reviews": [review], "created_by": "alice", "committed_at": 1_700_000_000_000_000,
                "batch_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"}
        entry = {"edge_id": BIG_ID, "kind": "interprets", "severity": 0, "far": node("/us/ny/ca/1", 9),
                 "state": {"lifecycle": "verified"}, "evidence": None, "created_tx": BIG_ID, **meta}
        self.server.route(
            "POST", "/v1/db/ny-law/traverse", {"context": context(), "node": node(), "entries": [entry], "next_cursor": None}
        )
        flags = dict(include_reviews=True, include_created_by=True, include_committed_at=True, include_batch_id=True)
        res = self.db.traverse("/us/ny/lab/s201", direction="out", **flags)
        sent = self.last().json
        for key in flags:
            self.assertIs(sent[key], True)
        e = res.entries[0]
        self.assertEqual((e.created_by, e.committed_at, e.batch_id), ("alice", 1_700_000_000_000_000, meta["batch_id"]))
        assert e.reviews is not None
        self.assertEqual((e.reviews[0].principal, e.reviews[0].committed_at), ("bob", 1_700_000_000_000_001))
        self.db.traverse("/us/ny/lab/s201", direction="out")
        for key in flags:
            self.assertNotIn(key, self.last().json)

        edge = {"edge_id": BIG_ID, "kind": "interprets", "src_node": 1, "dst_node": 2, "dst_mention": None,
                "severity": 0, "evidence": None, "target_span": None, "attrs": {"k": "v"},
                "source": {"uri": "u", "producer": "p"}, "created_tx": BIG_ID, "state": {"lifecycle": "verified"},
                **meta}
        page = {"normadb": "0.1", "context": context(), "request_sha256": "cc" * 32,
                "replay": {"level": "exact", "token": "t"}, "mode": "in_force", "order": "valid_from_asc",
                "target": "edges", "rows": [], "edges": [{"edge": edge, "src": node(), "dst": None}],
                "total_count": None, "next_cursor": None, "budget": {"max_bytes": 1, "used_bytes": 1},
                "result_sha256": "dd" * 32}
        self.server.route("POST", "/v1/db/ny-law/scan", page)
        rows = list(self.db.scan(target="edges", include_attrs=True, **flags))
        sent = self.last().json
        for key in ("include_attrs", *flags):
            self.assertIs(sent[key], True)
        row = rows[0]
        assert isinstance(row, normadb.ScanEdgeRow)
        self.assertEqual((row.edge.created_by, row.edge.batch_id), ("alice", meta["batch_id"]))
        self.assertEqual(row.edge.attrs, {"k": "v"})

    def test_changes_ask_for_created_by_only_when_set(self) -> None:
        def reply(r: Any, _m: Any) -> dict[str, Any]:
            row = {"tx": 1, "seq": 0, "op": "add", "entity": "version", "id": 5, "batch_id": "b", "cause": "request"}
            if r.query.get("include_created_by") == ["true"]:
                row["created_by"] = "alice"
            return {"changes": [row], "next_from_tx": 1, "head_tx": 1}

        self.server.route("GET", "/v1/db/ny-law/changes", reply)
        self.assertEqual([c.created_by for c in self.db.changes()], [None])
        self.assertNotIn("include_created_by", self.last().query)
        self.assertEqual([c.created_by for c in self.db.changes(include_created_by=True)], ["alice"])

    def test_batch_ids_of_keyed_writes_match_the_shared_vectors(self) -> None:
        path = Path(__file__).resolve().parents[3] / "conformance" / "http-contract" / "batch-ids.json"
        vectors = json.loads(path.read_text())
        for c in vectors["idempotency"]:
            self.assertEqual(normadb.idempotency_batch_id(c["principal"], c["key"]), c["batch_id"], c)
        for c in vectors["sync"]:
            self.assertEqual(normadb.sync_batch_id(c["key"]), c["batch_id"], c)


class ClientBasics(ServerTestCase):
    def test_base_url_and_auth_headers(self) -> None:
        self.server.route("GET", "/v1/readyz", {"status": "ready", "databases": ["ny-law"]})
        self.assertEqual(self.client.health(), {"status": "ready", "databases": ["ny-law"]})
        r = self.last()
        self.assertEqual(r.path, "/v1/readyz")
        self.assertEqual(r.headers["authorization"], f"Bearer {TOKEN}")
        self.assertEqual(r.headers["accept"], "application/json")
        self.assertTrue(r.headers["user-agent"].startswith("normadb-python/"))
        c = NormaClient(self.server.url + "/v1/", token=TOKEN)
        self.assertEqual(c.base_url, self.server.url + "/v1")

    def test_health_raises_when_not_ready(self) -> None:
        self.server.route("GET", "/v1/readyz", Reply(503, {"error": {"code": "unavailable", "message": "warming"}}))
        with self.assertRaises(UnavailableError):
            self.client.health()

    def test_metrics_text(self) -> None:
        self.server.route("GET", "/v1/metrics", Reply(body="normad_up 1\n"))
        self.assertEqual(self.client.metrics(), "normad_up 1\n")

    def test_no_token_sends_no_authorization(self) -> None:
        self.server.route("GET", "/v1/readyz", {})
        NormaClient(self.server.url, max_retries=0).health()
        self.assertNotIn("authorization", self.last().headers)

    def test_token_is_redacted_from_repr(self) -> None:
        self.assertNotIn(TOKEN, repr(self.client))
        self.assertNotIn(TOKEN, repr(self.client._rt.cfg))

    def test_create_database(self) -> None:
        self.server.route("POST", "/v1/databases", Reply(201, {"name": "ny-law", "tx": 1}))
        db = self.client.create_database("ny-law", "[pack]\nid='legal'\n", storage_url="s3://b/p", settings={"x": 1})
        self.assertEqual(db.name, "ny-law")
        self.assertEqual(db.created, {"name": "ny-law", "tx": 1})
        self.assertEqual(
            self.last().json,
            {"name": "ny-law", "pack_toml": "[pack]\nid='legal'\n", "storage_url": "s3://b/p", "settings": {"x": 1}},
        )
        self.assertEqual(self.last().headers["content-type"], "application/json")

    def test_database_name_is_percent_encoded(self) -> None:
        self.server.route("GET", r"/v1/db/.+/head", {"tx": 1})
        self.client.database("a b/c").admin.head()
        self.assertEqual(self.last().path, "/v1/db/a%20b%2Fc/head")

    def test_database_handle_sends_nothing(self) -> None:
        db = self.client.database("ny-law")
        db.at(tx=3)
        self.assertEqual(self.server.requests, [])
        with self.assertRaises(InvalidRequestError):
            self.client.database("")

    def test_list_databases_follows_cursor(self) -> None:
        def page(rec, _m):
            if rec.query.get("cursor") == ["c1"]:
                return {"databases": [{"name": "b", "open": False}], "next_cursor": None}
            return {"databases": [{"name": "a", "open": True}], "next_cursor": "c1"}

        self.server.route("GET", "/v1/databases", page)
        it = self.client.list_databases(prefix="ny", limit=1)
        self.assertEqual(self.server.requests, [])
        self.assertEqual([(d.name, d.open) for d in it], [("a", True), ("b", False)])
        self.assertEqual([r.query for r in self.server.requests], [{"prefix": ["ny"], "limit": ["1"]}, {"prefix": ["ny"], "limit": ["1"], "cursor": ["c1"]}])
        first = self.client.with_raw_response.list_databases(scan_root=True)
        self.assertEqual([d.name for d in first.data.databases], ["a"])
        self.assertEqual(self.last().query, {"scan_root": ["true"]})

    def test_mount_and_unmount(self) -> None:
        self.server.route("POST", "/v1/databases/ny-law/mount", {"database": "ny-law", "mounted": True, "tx": 5})
        self.server.route("POST", "/v1/databases/ny-law/unmount", {"database": "ny-law", "unmounted": True})
        m = self.client.mount_database("ny-law", "file:///data/ny", max_cached_commits=4)
        self.assertEqual(self.last().json, {"storage": "file:///data/ny", "max_cached_commits": 4})
        self.assertEqual((m.mounted, m.tx), (True, 5))
        self.assertTrue(self.client.unmount_database("ny-law").unmounted)
        with self.assertRaises(InvalidRequestError):
            self.client.mount_database("ny-law", "")


class ResponseHeaders(ServerTestCase):
    def test_tx_and_request_id_extracted(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"tx": 43, "pack": {"id": "legal"}, "settings": {"a": 1}}, tx=43))
        head = self.db.admin.head()
        self.assertEqual(head.tx, 43)
        self.assertEqual(head.pack, {"id": "legal"})
        self.assertEqual(head.settings, {"a": 1})
        raw = self.db.with_raw_response.admin.head()
        self.assertEqual(raw.tx, 43)
        self.assertTrue(raw.request_id and raw.request_id.startswith("req-"))
        self.assertEqual(raw.headers["x-normadb-tx"], "43")
        self.assertEqual(raw.data.tx, 43)
        self.assertEqual(self.db.admin.settings(), {"a": 1})

    def test_head_tx_falls_back_to_header(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"pack": {}}, tx=77))
        self.assertEqual(self.db.admin.head().tx, 77)


class Errors(ServerTestCase):
    def _err(self, status: int, code: str, details: object = None) -> Reply:
        e: dict = {"code": code, "message": f"{code} happened"}
        if details is not None:
            e["details"] = details
        return Reply(status, {"error": e}, tx=9)

    def test_typed_errors_by_code(self) -> None:
        cases = [
            (400, "invalid_request", InvalidRequestError),
            (403, "forbidden", ForbiddenError),
            (404, "not_found", NotFoundError),
            (409, "conflict", ConflictError),
            (410, "replay_unavailable", ReplayUnavailableError),
            (503, "unavailable", UnavailableError),
        ]
        for status, code, cls in cases:
            with self.subTest(code=code):
                self.server.route("GET", "/v1/db/ny-law/head", self._err(status, code))
                with self.assertRaises(cls) as cm:
                    self.db.admin.head()
                e = cm.exception
                self.assertIsInstance(e, NormaError)
                self.assertEqual(e.status, status)
                self.assertEqual(e.code, code)
                self.assertEqual(e.message, f"{code} happened")
                self.assertEqual(e.tx, 9)
                self.assertIsNone(e.rule)
                self.assertIsNone(e.param)
                self.assertIsNone(e.hint)
                self.assertTrue(e.request_id and e.request_id.startswith("req-"))

    def test_enriched_error_fields(self) -> None:
        body = {
            "error": {
                "code": "invariant_violation",
                "rule": "K13",
                "param": "state_changes[0].correction",
                "message": "changing valid_to on a dated version requires a non-empty correction note",
                "hint": "pass a non-empty `correction` string",
                "details": [],
            }
        }
        self.server.route("PATCH", r"/v1/db/ny-law/versions/7/state", Reply(422, body))
        with self.assertRaises(normadb.InvariantViolationError) as cm:
            self.db.update_version_state(7, lifecycle="verified")
        e = cm.exception
        self.assertEqual((e.status, e.code, e.rule), (422, "invariant_violation", "K13"))
        self.assertEqual(e.param, "state_changes[0].correction")
        self.assertEqual(e.hint, "pass a non-empty `correction` string")
        self.assertIn("[422 invariant_violation K13]", str(e))
        self.assertIn("(param: state_changes[0].correction)", str(e))

    def test_invariant_details_are_kept(self) -> None:
        details = [
            {"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlaps version 220101"},
            {"rule": "K3", "target": {"type": "edge", "ref": "e1"}, "message": "dangling"},
        ]
        self.server.route("POST", "/v1/db/ny-law/rollback", self._err(422, "invariant_violation", details))
        with self.assertRaises(normadb.InvariantViolationError) as cm:
            self.db.admin.rollback("01J")
        self.assertEqual(cm.exception.details, details)
        self.assertIn("K9: overlaps version 220101", str(cm.exception))

    def test_unknown_code_falls_back_to_status(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(409, {"error": {"code": "brand_new", "message": "x"}}))
        with self.assertRaises(ConflictError) as cm:
            self.db.admin.head()
        self.assertEqual(cm.exception.code, "brand_new")

    def test_non_json_error_body(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(502, "bad gateway"))
        with self.assertRaises(NormaError) as cm:
            self.db.admin.head()
        self.assertEqual(cm.exception.status, 502)
        self.assertIn("bad gateway", cm.exception.message)

    def test_connection_error(self) -> None:
        c = NormaClient("http://127.0.0.1:1", token="t", timeout=2, max_retries=0)
        with self.assertRaises(NormaConnectionError) as cm:
            c.database("x").admin.head()
        self.assertIsNone(cm.exception.status)


class ReadEndpoints(ServerTestCase):
    def test_lookup(self) -> None:
        body = {
            "context": context(),
            "results": [{"node": node(), "versions": [dict(version(), text="Full text")]}, None],
        }
        self.server.route("POST", "/v1/db/ny-law/lookup", body)
        res = self.db.lookup(["/us/ny/lab/s201", "/nope"], as_of="2024-03-01", variants=["en"], labels=["public"],
                             include_text=True)
        self.assertEqual(
            self.last().json,
            {
                "as_of": "2024-03-01",
                "labels": ["public"],
                "uris": ["/us/ny/lab/s201", "/nope"],
                "variants": ["en"],
                "history": False,
                "include_text": True,
            },
        )
        self.assertEqual(res.context.tx, 42)
        entry = res.results[0]
        assert entry is not None
        self.assertEqual(entry.node.uri, "/us/ny/lab/s201")
        self.assertEqual(entry.versions[0].version_id, BIG_ID)
        self.assertEqual(entry.versions[0].text, "Full text")
        self.assertIsNone(res.results[1])

    def test_get_returns_one_item_or_none(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": [version()]}]})
        item = self.db.get("/us/ny/lab/s201", history=True)
        assert item is not None
        self.assertEqual(item.node.uri, "/us/ny/lab/s201")
        self.assertEqual(self.last().json, {"uris": ["/us/ny/lab/s201"], "history": True, "include_text": False})
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [None]})
        self.assertIsNone(self.db.get("/nope"))

    def test_version_projections(self) -> None:
        detail = {
            "attrs": {"population": "100"},
            "facets": {"regulator": "fda"},
            "created_by": "alice",
            "created_tx": BIG_ID,
            "reviews": [
                {
                    "review_id": BIG_ID,
                    "principal": "bob",
                    "principal_class": "human",
                    "verdict": "approve",
                    "tier": "reviewed",
                    "note": "checked",
                    "tx": 43,
                }
            ],
        }
        v = dict(version(), **detail)
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": [v]}]})
        res = self.db.lookup(
            ["/u"],
            include_attrs=True,
            include_facets=True,
            include_reviews=True,
            include_created_by=True,
            include_created_tx=True,
        )
        sent = self.last().json
        self.assertIs(sent["include_attrs"], True)
        self.assertIs(sent["include_facets"], True)
        self.assertIs(sent["include_reviews"], True)
        self.assertIs(sent["include_created_by"], True)
        self.assertIs(sent["include_created_tx"], True)
        entry = res.results[0]
        assert entry is not None
        lv = entry.versions[0]
        self.assertEqual(lv.attrs, {"population": "100"})
        self.assertEqual(lv.facets, {"regulator": "fda"})
        self.assertEqual(lv.created_by, "alice")
        self.assertEqual(lv.created_tx, BIG_ID)
        assert lv.reviews is not None
        self.assertEqual(len(lv.reviews), 1)
        self.assertEqual((lv.reviews[0].review_id, lv.reviews[0].principal, lv.reviews[0].verdict), (BIG_ID, "bob", "approve"))
        self.assertEqual((lv.reviews[0].tier, lv.reviews[0].note, lv.reviews[0].tx), ("reviewed", "checked", 43))

        self.db.lookup(["/u"])
        default = self.last().json
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertNotIn(key, default)
        plain = dict(v)
        for key in detail:
            plain.pop(key)
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": [plain]}]})
        plain_entry = self.db.lookup(["/u"]).results[0]
        assert plain_entry is not None
        plain_v = plain_entry.versions[0]
        self.assertIsNone(plain_v.attrs)
        self.assertIsNone(plain_v.facets)
        self.assertIsNone(plain_v.created_by)
        self.assertIsNone(plain_v.created_tx)
        self.assertIsNone(plain_v.reviews)

        pack = evidence_pack()
        pack["items"][0]["version"].update(detail)
        self.server.route("POST", "/v1/db/ny-law/query", pack)
        out = self.db.query(
            "x",
            include_attrs=True,
            include_facets=True,
            include_reviews=True,
            include_created_by=True,
            include_created_tx=True,
        )
        qsent = self.last().json
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertIs(qsent[key], True)
        qv = out.items[0].version
        self.assertEqual((qv.attrs, qv.facets, qv.created_by), ({"population": "100"}, {"regulator": "fda"}, "alice"))
        assert qv.reviews is not None
        self.assertEqual(qv.reviews[0].review_id, BIG_ID)
        self.assertEqual(qv.created_tx, BIG_ID)
        self.db.query("x")
        self.assertNotIn("include_attrs", self.last().json)
        self.db.query("x", include_attrs=["population", "regulator"])
        self.assertEqual(self.last().json["include_attrs"], ["population", "regulator"])
        self.db.query("x", include_attrs="population")
        self.assertEqual(self.last().json["include_attrs"], ["population"])
        self.db.query("x", include_attrs=[])
        self.assertEqual(self.last().json["include_attrs"], [])

        page = {
            "normadb": "0.1",
            "context": context(),
            "request_sha256": "cc" * 32,
            "replay": {"level": "exact", "token": "t"},
            "mode": "in_force",
            "order": "valid_from_asc",
            "rows": [
                {
                    "node": node(),
                    "version": {
                        **{k: val for k, val in detail.items()},
                        **version(BIG_ID),
                        "node_id": 8812,
                        "effective": [{"from": "2019-01-01", "to": None}],
                        "superseded": False,
                    },
                }
            ],
            "total_count": 1,
            "next_cursor": None,
            "budget": {"max_bytes": 100, "used_bytes": 60},
            "result_sha256": "dd" * 32,
        }
        self.server.route("POST", "/v1/db/ny-law/scan", page)
        scanned = list(
            self.db.scan(
                include_attrs=True,
                include_facets=True,
                include_reviews=True,
                include_created_by=True,
                include_created_tx=True,
            )
        )
        ssent = self.last().json
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertIs(ssent[key], True)
        row = scanned[0]
        assert isinstance(row, normadb.ScanRow)
        sv = row.version
        self.assertEqual((sv.attrs, sv.facets, sv.created_by), ({"population": "100"}, {"regulator": "fda"}, "alice"))
        assert sv.reviews is not None
        self.assertEqual(sv.reviews[0].principal, "bob")
        self.assertEqual(sv.created_tx, BIG_ID)
        list(self.db.scan())
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertNotIn(key, self.last().json)
        with self.assertRaises(InvalidRequestError):
            self.db.scan(target="edges", include_facets=True)
        with self.assertRaises(InvalidRequestError):
            self.db.scan(target="mentions", include_batch_id=True)

    def test_lookup_requires_target(self) -> None:
        with self.assertRaises(InvalidRequestError):
            self.db.lookup([])
        with self.assertRaises(InvalidRequestError) as cm:
            self.db.lookup("/us/ny/lab/s201")
        self.assertEqual(cm.exception.param, "uris")
        self.assertIsNone(cm.exception.status)
        self.assertEqual(self.server.requests, [])

    def test_text(self) -> None:
        span = {"version_id": BIG_ID, "byte_start": 0, "byte_len": 400}
        self.server.route("POST", "/v1/db/ny-law/text", {"context": context(), "spans": [{"span": span, "text": "abc"}, None]})
        res = self.db.text(BIG_ID, span=[(0, 400), normadb.LocalSpan(2, 3)], as_of="2024-03-01", tx=42)
        sent = self.last().json
        self.assertEqual(
            sent["spans"],
            [span, {"version_id": BIG_ID, "byte_start": 2, "byte_len": 3}],
        )
        self.assertEqual(sent["tx"], 42)
        self.assertEqual(sent["as_of"], "2024-03-01")
        assert res.spans[0] is not None
        self.assertEqual(res.spans[0].span.version_id, BIG_ID)
        self.assertEqual(res.spans[0].text, "abc")
        self.assertIsNone(res.spans[1])
        self.db.text(5, span=(1, 2))
        self.assertEqual(self.last().json, {"spans": [{"version_id": 5, "byte_start": 1, "byte_len": 2}]})
        with self.assertRaises(InvalidRequestError):
            self.db.text(5, span=(1,))

    def test_traverse(self) -> None:
        entry = {
            "edge_id": BIG_ID,
            "kind": "interprets",
            "severity": 0,
            "far": node("/us/ny/ca/1", 9),
            "state": {"valid_from": None, "valid_to": None, "lifecycle": "verified", "tier": "counsel", "flags": []},
            "evidence": {"version_id": 5, "byte_start": 1, "byte_len": 2},
            "created_tx": BIG_ID,
            "source": {"uri": "https://example.org/e", "producer": "p"},
        }
        self.server.route(
            "POST", "/v1/db/ny-law/traverse", {"context": context(), "node": node(), "entries": [entry], "next_cursor": "c2"}
        )
        res = self.db.traverse("/us/ny/lab/s201", direction="in", kinds=["interprets"], as_of="2024-03-01")
        self.assertEqual(
            self.last().json,
            {
                "as_of": "2024-03-01",
                "node": "/us/ny/lab/s201",
                "direction": "in",
                "edge_kinds": ["interprets"],
                "limit": 100,
            },
        )
        self.assertEqual(res.entries[0].edge_id, BIG_ID)
        self.assertEqual(res.entries[0].far.uri, "/us/ny/ca/1")
        self.assertEqual(res.entries[0].state.tier, "counsel")
        self.assertEqual(res.entries[0].created_tx, BIG_ID)
        source = res.entries[0].source
        assert source is not None
        self.assertEqual((source.uri, source.producer), ("https://example.org/e", "p"))
        self.assertEqual(res.next_cursor, "c2")
        self.db.traverse("/us/ny/lab/s201", direction="in", include_source=True)
        self.assertIs(self.last().json["include_source"], True)
        self.assertNotIn("include_attrs", self.last().json)
        self.db.traverse("/us/ny/lab/s201", direction="out", cursor="c2", include_attrs=True)
        self.assertEqual(self.last().json["cursor"], "c2")
        self.assertIs(self.last().json["include_attrs"], True)
        self.assertNotIn("include_source", self.last().json)
        self.db.traverse("/us/ny/lab/s201", direction="out", include_attrs=["note"])
        self.assertEqual(self.last().json["include_attrs"], ["note"])
        with self.assertRaises(InvalidRequestError):
            self.db.traverse("/x", direction="out", include_attrs=[f"k{i}" for i in range(101)])
        with self.assertRaises(InvalidRequestError):
            self.db.traverse("/x", direction="sideways")

    def test_changes(self) -> None:
        row = {"tx": 43, "seq": 0, "op": "add", "entity": "version", "id": BIG_ID, "uri": "/u", "batch_id": "01J", "cause": "request"}
        self.server.route("GET", "/v1/db/ny-law/changes", {"changes": [row], "next_from_tx": 43, "head_tx": 43})
        res = list(self.db.changes(from_tx=42, limit=10))
        self.assertEqual(self.last().query, {"from_tx": ["42"], "limit": ["10"]})
        self.assertEqual(len(self.server.requests), 1)
        self.assertEqual(res[0].id, BIG_ID)
        raw = self.db.with_raw_response.changes(from_tx=42)
        self.assertEqual((raw.data.next_from_tx, raw.data.head_tx), (43, 43))

    def test_manifest_and_view(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/manifests/42", {"tx": 42, "segments": []})
        self.server.route("GET", "/v1/db/ny-law/views/42", {"tx": 42, "tables": {}})
        self.assertEqual(self.db.admin.manifest(42), {"tx": 42, "segments": []})
        view = self.db.admin.view(42)
        self.assertEqual((view.tx, view.tables), (42, {}))


class AdminAndWriteEndpoints(ServerTestCase):
    def test_review(self) -> None:
        out = {
            "tx": 50,
            "manifest_sha256": "aa",
            "batch_id": "01JREV",
            "review_ids": [BIG_ID],
            "targets": [{"target_type": "version", "target_id": BIG_ID, "verified": True, "remaining_approvals": 0, "blocked_by_reject": False}],
            "triggered": 1,
        }
        self.server.route("POST", "/v1/db/ny-law/reviews", out)
        res = self.db.review(("version", BIG_ID), verdict="approve", tier="counsel", note="checked")
        self.assertEqual(
            self.last().json,
            {
                "reviews": [{"target": {"type": "version", "id": BIG_ID}, "verdict": "approve", "tier": "counsel", "note": "checked"}],
                "apply": True,
            },
        )
        self.assertNotIn("idempotency-key", self.last().headers)
        self.assertEqual(res.tx, 50)
        self.assertEqual(res.review_ids, [BIG_ID])
        self.assertTrue(res.targets[0].verified)
        self.assertEqual(res.targets[0].target_id, BIG_ID)
        self.db.review(ItemHandle("edge", 9, "h"), verdict="reject", apply=False)
        self.assertEqual(self.last().json, {"reviews": [{"target": {"type": "edge", "id": 9}, "verdict": "reject"}], "apply": False})
        self.db.review(("version", 3), verdict="approve", expect_tx=40, expect_state_hash="sh", expected_head_tx=49)
        self.assertEqual(
            self.last().json,
            {
                "reviews": [{"target": {"type": "version", "id": 3}, "verdict": "approve", "expect_tx": 40, "expect_state_hash": "sh"}],
                "apply": True,
                "expected_head_tx": 49,
            },
        )
        with self.assertRaises(InvalidRequestError):
            self.db.review(("version", 1), verdict="maybe")

    def test_rollback_and_erase(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/rollback", Reply(body={"tx": 51, "batch_id": "01JRB"}, tx=51))
        self.server.route("POST", "/v1/db/ny-law/erase", Reply(body={}, tx=52))
        rb = self.db.admin.rollback(["01JEXAMPLEBATCH"], purge=True, reason="extractor bug")
        self.assertEqual(self.last().json, {"batch_ids": ["01JEXAMPLEBATCH"], "purge": True, "reason": "extractor bug"})
        self.assertEqual(rb.tx, 51)
        er = self.db.erase({"type": "version", "id": BIG_ID}, reason="court order")
        self.assertEqual(
            self.last().json, {"targets": [{"type": "version", "id": BIG_ID}], "reason": "court order", "immediate": False}
        )
        self.assertEqual(er.tx, 52)
        self.db.erase(("node_attrs", 8812), reason="privacy", immediate=True)
        self.assertEqual(self.last().json["targets"], [{"type": "node_attrs", "id": 8812}])
        with self.assertRaises(InvalidRequestError):
            self.db.erase(LocalRef("version", "~v1"), reason="x")
        with self.assertRaises(InvalidRequestError):
            self.db.erase(("version", 1), reason="")

    def test_pack_settings_compact_verify(self) -> None:
        self.server.route("PUT", "/v1/db/ny-law/pack", {"version": "1.1.0"})
        self.server.route("PATCH", "/v1/db/ny-law/settings", {"ok": True})
        self.server.route("POST", "/v1/db/ny-law/compact", {"queued": 2})
        self.server.route(
            "POST",
            "/v1/db/ny-law/verify",
            {"passed": False, "tx": 42, "checks": [{"check": "chain", "passed": False, "checked": 3, "issues": [{"rule": "prev_sha256", "target": "manifest 2", "message": "bad"}],
                         "warnings": [{"rule": "bucket_versioning", "target": None, "message": "versioned"}]}]},
        )
        admin = self.db.admin
        self.assertEqual(admin.update_pack("toml"), {"version": "1.1.0"})
        self.assertEqual(self.last().json, {"pack_toml": "toml"})
        self.assertEqual(admin.update_settings({"state_history": 100}), {"ok": True})
        self.assertEqual(self.last().json, {"state_history": 100})
        self.assertEqual(admin.compact(segment_ids=[1, 2]), {"queued": 2})
        self.assertEqual(self.last().json, {"all": False, "segment_ids": ["0000000000000001", "0000000000000002"]})
        admin.compact(all=True)
        self.assertEqual(self.last().json, {"all": True})
        rep = admin.verify(["chain"])
        self.assertEqual(self.last().json, {"checks": ["chain"]})
        self.assertFalse(rep.passed)
        chain = rep.check("chain")
        assert chain is not None
        self.assertEqual(chain.issues[0].rule, "prev_sha256")
        self.assertEqual(chain.warnings[0].rule, "bucket_versioning")

    def test_info(self) -> None:
        self.server.route("GET", "/v1/databases/ny-law", {"database": "ny-law", "tx": 42, "open": True, "segments": 3})
        info = self.db.admin.info()
        self.assertEqual((info.database, info.tx, info.open, info.segments), ("ny-law", 42, True, 3))

    def test_pins_crud(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/pins", lambda r, m: dict(r.json, created_at=1))
        self.server.route("GET", "/v1/db/ny-law/pins", {"pins": [{"pin_id": "audit-2026-q4", "tx": 1021, "reason": "r", "expires_at": None}]})
        self.server.route("DELETE", "/v1/db/ny-law/pins/audit-2026-q4", Reply(204, None))
        admin = self.db.admin
        pin = admin.create_pin("regulatory audit", tx=1021, pin_id="audit-2026-q4")
        self.assertEqual(self.last().json, {"pin_id": "audit-2026-q4", "tx": 1021, "reason": "regulatory audit"})
        self.assertEqual((pin.pin_id, pin.tx), ("audit-2026-q4", 1021))
        self.assertEqual([p.pin_id for p in admin.list_pins()], ["audit-2026-q4"])
        self.assertIsNone(admin.delete_pin("audit-2026-q4"))
        self.assertEqual(self.server.calls()[-1], ("DELETE", "/v1/db/ny-law/pins/audit-2026-q4"))


class LosslessIntegers(unittest.TestCase):
    def test_ids_above_2_53_survive(self) -> None:
        raw = json.dumps({"version_id": BIG_ID})
        self.assertEqual(json.loads(raw)["version_id"], BIG_ID)
        self.assertNotEqual(int(float(BIG_ID)), BIG_ID)
        v = normadb.models.Version.from_dict(json.loads(json.dumps(version(BIG_ID))))
        self.assertEqual(v.version_id, 9007199254753337)
        self.assertIsInstance(v.version_id, int)


class CustomTransport(unittest.TestCase):
    def test_pluggable_transport(self) -> None:
        seen: list[tuple[str, str, dict, bytes | None]] = []

        class Fake:
            def request(self, method, url, *, headers, body, timeout):
                seen.append((method, url, dict(headers), body))
                return TransportResponse(200, {"X-NormaDB-Tx": "7", "x-normadb-request-id": "r1"}, b'{"tx": 7}')

        fake = Fake()
        self.assertIsInstance(fake, Transport)
        db = NormaClient("https://normad.example.org", token="t", transport=fake).database("d")
        head = db.admin.head()
        self.assertEqual(head.tx, 7)
        raw = db.with_raw_response.admin.head()
        self.assertEqual((raw.request_id, raw.tx), ("r1", 7))
        self.assertEqual(seen[0][:2], ("GET", "https://normad.example.org/v1/db/d/head"))

    def test_deleting_data_waits_out_the_server_fence(self) -> None:
        timeouts: list[float | None] = []

        class Fake:
            def request(self, method, url, *, headers, body, timeout):
                timeouts.append(timeout)
                return TransportResponse(200, {}, b'{"database": "d", "deleted": true}')

        c = NormaClient("https://normad.example.org", token="t", timeout=30, transport=Fake())
        self.assertTrue(c.delete_database("d").deleted)
        c.delete_database("d", delete_data=True)
        c.delete_database("d", delete_data=True, timeout=5)
        self.assertEqual(timeouts, [30, normadb.client.DELETE_DATA_TIMEOUT, 5])


if __name__ == "__main__":
    unittest.main()
