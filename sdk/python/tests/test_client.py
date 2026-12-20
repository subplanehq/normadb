"""Endpoints, auth, headers, errors and 64-bit losslessness."""

from __future__ import annotations

import json
import unittest

from _support import BIG_ID, TOKEN, Reply, ServerTestCase, context, evidence_pack, node, version

import normadb
from normadb import (
    Client,
    ConflictError,
    ForbiddenError,
    InvalidRequestError,
    NormaApiError,
    NormaConnectionError,
    NormaValidationError,
    NotFoundError,
    ReplayUnavailableError,
    Transport,
    TransportResponse,
    UnavailableError,
)


class ClientBasics(ServerTestCase):
    def test_base_url_and_auth_headers(self) -> None:
        self.server.route("GET", "/v1/healthz", {})
        self.assertTrue(self.client.healthz())
        r = self.last()
        self.assertEqual(r.path, "/v1/healthz")
        self.assertEqual(r.headers["authorization"], f"Bearer {TOKEN}")
        self.assertEqual(r.headers["accept"], "application/json")
        self.assertTrue(r.headers["user-agent"].startswith("normadb-python/"))
        c = Client(self.server.url + "/v1/", token=TOKEN)
        self.assertEqual(c.base_url, self.server.url + "/v1")

    def test_readyz_false_on_503(self) -> None:
        self.server.route("GET", "/v1/readyz", Reply(503, {"error": {"code": "unavailable", "message": "warming"}}))
        self.assertFalse(self.client.readyz())

    def test_no_token_sends_no_authorization(self) -> None:
        self.server.route("GET", "/v1/healthz", {})
        Client(self.server.url).healthz()
        self.assertNotIn("authorization", self.last().headers)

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
        self.client.database("a b/c").head()
        self.assertEqual(self.last().path, "/v1/db/a%20b%2Fc/head")


class ResponseHeaders(ServerTestCase):
    def test_tx_and_request_id_extracted(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"tx": 43, "pack": {"id": "legal"}, "settings": {"a": 1}}, tx=43))
        head = self.db.head()
        self.assertEqual(head.tx, 43)
        self.assertEqual(head.pack, {"id": "legal"})
        self.assertEqual(head.settings, {"a": 1})
        assert head.meta is not None
        self.assertEqual(head.meta.tx, 43)
        self.assertEqual(head.meta.status, 200)
        self.assertTrue(head.meta.request_id and head.meta.request_id.startswith("req-"))
        self.assertEqual(self.client.last_meta, head.meta)

    def test_head_tx_falls_back_to_header(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"pack": {}}, tx=77))
        self.assertEqual(self.db.head().tx, 77)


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
                    self.db.head()
                e = cm.exception
                self.assertIsInstance(e, NormaApiError)
                self.assertEqual(e.status, status)
                self.assertEqual(e.code, code)
                self.assertEqual(e.message, f"{code} happened")
                self.assertEqual(e.tx, 9)
                self.assertTrue(e.request_id and e.request_id.startswith("req-"))

    def test_invariant_details_are_kept(self) -> None:
        details = [
            {"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlaps version 220101"},
            {"rule": "K3", "target": {"type": "edge", "ref": "e1"}, "message": "dangling"},
        ]
        self.server.route("POST", "/v1/db/ny-law/rollback", self._err(422, "invariant_violation", details))
        with self.assertRaises(normadb.InvariantViolationError) as cm:
            self.db.rollback("01J")
        self.assertEqual(cm.exception.details, details)
        self.assertIn("K9: overlaps version 220101", str(cm.exception))

    def test_unknown_code_falls_back_to_status(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(409, {"error": {"code": "brand_new", "message": "x"}}))
        with self.assertRaises(ConflictError) as cm:
            self.db.head()
        self.assertEqual(cm.exception.code, "brand_new")

    def test_non_json_error_body(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/head", Reply(502, "bad gateway"))
        with self.assertRaises(NormaApiError) as cm:
            self.db.head()
        self.assertEqual(cm.exception.status, 502)
        self.assertIn("bad gateway", cm.exception.message)

    def test_connection_error(self) -> None:
        c = Client("http://127.0.0.1:1", token="t", timeout=2)
        with self.assertRaises(NormaConnectionError):
            c.database("x").head()


class ReadEndpoints(ServerTestCase):
    def test_lookup(self) -> None:
        body = {
            "context": context(),
            "results": [{"node": node(), "versions": [dict(version(), text="Full text")]}, None],
        }
        self.server.route("POST", "/v1/db/ny-law/lookup", body)
        res = self.db.lookup(uris=["/us/ny/lab/s201", "/nope"], as_of="2024-03-01", variants=["en"], labels=["public"])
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
        lv = res.results[0].versions[0]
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
        plain_v = self.db.lookup(["/u"]).results[0].versions[0]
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
        self.assertNotIn("include_attrs", normadb.build_query_request("x"))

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
        scanned = self.db.scan(
            include_attrs=True,
            include_facets=True,
            include_reviews=True,
            include_created_by=True,
            include_created_tx=True,
        )
        ssent = self.last().json
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertIs(ssent[key], True)
        sv = scanned.rows[0].version
        self.assertEqual((sv.attrs, sv.facets, sv.created_by), ({"population": "100"}, {"regulator": "fda"}, "alice"))
        assert sv.reviews is not None
        self.assertEqual(sv.reviews[0].principal, "bob")
        self.assertEqual(sv.created_tx, BIG_ID)
        self.db.scan()
        for key in ("include_attrs", "include_facets", "include_reviews", "include_created_by", "include_created_tx"):
            self.assertNotIn(key, self.last().json)
        with self.assertRaises(NormaValidationError):
            self.db.scan(target="edges", include_attrs=True)
        with self.assertRaises(NormaValidationError):
            self.db.scan(target="edges", include_created_tx=True)

    def test_lookup_requires_target(self) -> None:
        with self.assertRaises(NormaValidationError):
            self.db.lookup()

    def test_text(self) -> None:
        span = {"version_id": BIG_ID, "byte_start": 0, "byte_len": 400}
        self.server.route("POST", "/v1/db/ny-law/text", {"context": context(), "spans": [{"span": span, "text": "abc"}, None]})
        res = self.db.text([span, normadb.Span(1, 2, 3)], as_of="2024-03-01", tx=42)
        sent = self.last().json
        self.assertEqual(sent["spans"][0]["version_id"], BIG_ID)
        self.assertEqual(sent["spans"][1], {"version_id": 1, "byte_start": 2, "byte_len": 3})
        self.assertEqual(sent["tx"], 42)
        assert res.spans[0] is not None
        self.assertEqual(res.spans[0].span.version_id, BIG_ID)
        self.assertEqual(res.spans[0].text, "abc")
        self.assertIsNone(res.spans[1])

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
        res = self.db.traverse("/us/ny/lab/s201", "in", edge_kinds=["interprets"], as_of="2024-03-01")
        self.assertEqual(
            self.last().json,
            {
                "as_of": "2024-03-01",
                "node": "/us/ny/lab/s201",
                "direction": "in",
                "edge_kinds": ["interprets"],
                "limit": 100,
                "cursor": None,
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
        self.db.traverse("/us/ny/lab/s201", "in", include_source=True)
        self.assertIs(self.last().json["include_source"], True)
        with self.assertRaises(NormaValidationError):
            self.db.traverse("/x", "sideways")

    def test_changes(self) -> None:
        row = {"tx": 43, "seq": 0, "op": "add", "entity": "version", "id": BIG_ID, "uri": "/u", "batch_id": "01J", "cause": "request"}
        self.server.route("GET", "/v1/db/ny-law/changes", {"changes": [row], "next_from_tx": 43})
        res = self.db.changes(from_tx=42, limit=10)
        self.assertEqual(self.last().query, {"from_tx": ["42"], "limit": ["10"]})
        self.assertEqual(res.changes[0].id, BIG_ID)
        self.assertEqual(res.next_from_tx, 43)

    def test_manifest_and_view(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/manifests/42", {"tx": 42, "segments": []})
        self.server.route("GET", "/v1/db/ny-law/views/42", {"tx": 42, "tables": {}})
        self.assertEqual(self.db.manifest(42), {"tx": 42, "segments": []})
        self.assertEqual(self.db.view(42), {"tx": 42, "tables": {}})


class AdminAndWriteEndpoints(ServerTestCase):
    def test_reviews(self) -> None:
        out = {
            "tx": 50,
            "manifest_sha256": "aa",
            "batch_id": "01JREV",
            "review_ids": [BIG_ID],
            "targets": [{"target_type": "version", "target_id": BIG_ID, "verified": True, "remaining_approvals": 0, "blocked_by_reject": False}],
            "triggered": 1,
        }
        self.server.route("POST", "/v1/db/ny-law/reviews", out)
        res = self.db.reviews(
            [{"target": ("version", BIG_ID), "verdict": "approve", "tier": "counsel", "note": "checked"}], apply=True
        )
        self.assertEqual(
            self.last().json,
            {
                "reviews": [{"target": {"type": "version", "id": BIG_ID}, "verdict": "approve", "tier": "counsel", "note": "checked"}],
                "apply": True,
            },
        )
        self.assertEqual(res.tx, 50)
        self.assertEqual(res.review_ids, [BIG_ID])
        self.assertTrue(res.targets[0].verified)
        self.assertEqual(res.targets[0].target_id, BIG_ID)

    def test_rollback_and_erase(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/rollback", Reply(body={"tx": 51, "batch_id": "01JRB"}, tx=51))
        self.server.route("POST", "/v1/db/ny-law/erase", Reply(body={}, tx=52))
        rb = self.db.rollback(["01JEXAMPLEBATCH"], purge=True, reason="extractor bug")
        self.assertEqual(self.last().json, {"batch_ids": ["01JEXAMPLEBATCH"], "purge": True, "reason": "extractor bug"})
        self.assertEqual(rb.tx, 51)
        er = self.db.erase([{"type": "version", "id": BIG_ID}], reason="court order")
        self.assertEqual(
            self.last().json, {"targets": [{"type": "version", "id": BIG_ID}], "reason": "court order", "immediate": False}
        )
        self.assertEqual(er.tx, 52)
        with self.assertRaises(NormaValidationError):
            self.db.erase([normadb.LocalRef("v1")], reason="x")

    def test_pack_settings_compact_verify(self) -> None:
        self.server.route("PUT", "/v1/db/ny-law/pack", {"version": "1.1.0"})
        self.server.route("PATCH", "/v1/db/ny-law/settings", {"ok": True})
        self.server.route("POST", "/v1/db/ny-law/compact", {"queued": 2})
        self.server.route(
            "POST",
            "/v1/db/ny-law/verify",
            {"passed": False, "tx": 42, "checks": [{"check": "chain", "passed": False, "checked": 3, "issues": [{"rule": "prev_sha256", "target": "manifest 2", "message": "bad"}]}]},
        )
        self.assertEqual(self.db.update_pack("toml"), {"version": "1.1.0"})
        self.assertEqual(self.last().json, {"pack_toml": "toml"})
        self.assertEqual(self.db.update_settings({"state_history": 100}), {"ok": True})
        self.assertEqual(self.last().json, {"state_history": 100})
        self.assertEqual(self.db.compact(segment_ids=[1, 2]), {"queued": 2})
        self.assertEqual(self.last().json, {"all": False, "segment_ids": ["0000000000000001", "0000000000000002"]})
        self.db.compact(all_segments=True)
        self.assertEqual(self.last().json, {"all": True})
        rep = self.db.verify(["chain"])
        self.assertEqual(self.last().json, {"checks": ["chain"]})
        self.assertFalse(rep.passed)
        chain = rep.check("chain")
        assert chain is not None
        self.assertEqual(chain.issues[0].rule, "prev_sha256")

    def test_pins_crud(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/pins", lambda r, m: dict(r.json, created_at=1))
        self.server.route("GET", "/v1/db/ny-law/pins", {"pins": [{"pin_id": "audit-2026-q4", "tx": 1021, "reason": "r", "expires_at": None}]})
        self.server.route("DELETE", "/v1/db/ny-law/pins/audit-2026-q4", Reply(204, None))
        pin = self.db.create_pin(reason="regulatory audit", tx=1021, pin_id="audit-2026-q4")
        self.assertEqual(self.last().json, {"pin_id": "audit-2026-q4", "tx": 1021, "reason": "regulatory audit", "expires_at": None})
        self.assertEqual((pin.pin_id, pin.tx), ("audit-2026-q4", 1021))
        self.assertEqual([p.pin_id for p in self.db.list_pins()], ["audit-2026-q4"])
        self.db.delete_pin("audit-2026-q4")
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
        db = Client("https://normad.example.org", token="t", transport=fake).database("d")
        head = db.head()
        self.assertEqual(head.tx, 7)
        assert head.meta is not None
        self.assertEqual(head.meta.request_id, "r1")
        self.assertEqual(seen[0][:2], ("GET", "https://normad.example.org/v1/db/d/head"))

    def test_deleting_data_waits_out_the_server_fence(self) -> None:
        timeouts: list[float | None] = []

        class Fake:
            def request(self, method, url, *, headers, body, timeout):
                timeouts.append(timeout)
                return TransportResponse(200, {}, b'{"database": "d", "deleted": true}')

        c = Client("https://normad.example.org", token="t", timeout=30, transport=Fake())
        c.delete_database("d")
        c.delete_database("d", delete_data=True)
        c.delete_database("d", delete_data=True, timeout=5)
        self.assertEqual(timeouts, [30, normadb.client.DELETE_DATA_TIMEOUT, 5])


if __name__ == "__main__":
    unittest.main()
