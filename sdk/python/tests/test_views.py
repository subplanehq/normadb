"""ReadView scoping, UNSET widening, get/lookup and lazy auto-paging."""

from __future__ import annotations

import asyncio
import importlib.util
import unittest
from typing import Any

from _support import Recorded, Reply, ServerTestCase, context, evidence_pack, node

from _support import TOKEN

from normadb import UNSET, AsyncNormaClient, Database, InvalidRequestError, LookupResult, NotFoundError, ReadView, ScanEdgeRow

WRITES = (
    "mutate",
    "sync",
    "sync_bulk",
    "batch",
    "update_version_state",
    "update_edge_state",
    "retract_version",
    "retract_edge",
    "review",
    "resolve_mention",
    "redirect_node",
    "erase",
    "pin",
    "drafts",
    "admin",
    "snapshot",
    "with_overlay",
)
READS = ("query", "get", "lookup", "text", "traverse", "scan", "changes", "replay", "at", "with_raw_response")


def _lookup_reply(r: Recorded, _m: Any) -> dict[str, Any]:
    uris = r.json.get("uris", [])
    return {"context": context(), "results": [{"node": node(u), "versions": []} for u in uris] or [None]}


class ReadViewTests(ServerTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.server.route("POST", "/v1/db/ny-law/query", Reply(body=evidence_pack()))
        self.server.route("POST", "/v1/db/ny-law/lookup", _lookup_reply)
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"tx": 77}, tx=77))

    def test_a_view_has_the_core_reads_and_no_writes(self) -> None:
        view = self.db.at(tx=3)
        self.assertIs(type(view), ReadView)
        self.assertIsInstance(self.db, ReadView)
        for name in READS:
            self.assertTrue(hasattr(view, name), name)
        for name in WRITES:
            with self.subTest(name=name):
                self.assertFalse(hasattr(view, name))
                self.assertFalse(hasattr(view.with_raw_response, name))
                self.assertFalse(hasattr(view.at(as_of="2024-01-01"), name))
                self.assertTrue(hasattr(self.db, name))
        self.assertIs(type(self.db.with_overlay("b-1")), ReadView)

    def test_at_is_pure_and_merges(self) -> None:
        view = self.db.at(tx=10, as_of="2024-03-01", assertion_cutoff="2024-05-01", min_tier="reviewed")
        derived = view.at(lifecycle="verified", labels=["eu"])
        self.assertEqual(self.server.requests, [])
        c = derived.context
        self.assertEqual((c.tx, c.as_of, c.assertion_cutoff, c.min_tier, c.lifecycle, c.labels),
                         (10, "2024-03-01", "2024-05-01", "reviewed", ("verified",), ("eu",)))
        self.assertEqual(view.at().context, view.context)

    def test_none_widens_and_unset_keeps(self) -> None:
        view = self.db.at(tx=10, as_of="2024-03-01", assertion_cutoff="2024-05-01")
        wide = view.at(assertion_cutoff=None, tx=UNSET)
        self.assertEqual((wide.context.tx, wide.context.as_of, wide.context.assertion_cutoff), (10, "2024-03-01", None))
        wide.query("x")
        body = self.last().json
        self.assertEqual(body["tx"], 10)
        self.assertNotIn("assertion_cutoff", body)
        view.query("x")
        self.assertEqual(self.last().json["assertion_cutoff"], "2024-05-01")

    def test_per_call_context_overrides(self) -> None:
        view = self.db.at(tx=10, as_of="2024-03-01", min_tier="reviewed")
        view.query("x", as_of="2020-01-01", min_tier=None)
        body = self.last().json
        self.assertEqual((body["tx"], body["as_of"]), (10, "2020-01-01"))
        self.assertNotIn("min_tier", body)
        self.assertEqual(view.context.as_of, "2024-03-01")

    def test_bad_context_values_are_refused_locally(self) -> None:
        with self.assertRaises(InvalidRequestError) as cm:
            self.db.at(as_of="03/01/2024")
        self.assertEqual(cm.exception.param, "as_of")
        self.assertIsNone(cm.exception.status)
        self.assertEqual(self.server.requests, [])

    def test_snapshot_pins_head_with_one_request(self) -> None:
        snap = self.db.snapshot(as_of="2024-03-01")
        self.assertEqual(self.server.calls(), [("GET", "/v1/db/ny-law/head")])
        self.assertEqual((snap.context.tx, snap.context.as_of), (77, "2024-03-01"))
        snap.query("a")
        snap.at(as_of="2025-01-01").query("b")
        self.assertEqual([r.json["tx"] for r in self.server.find("POST", "/v1/db/ny-law/query")], [77, 77])

    def test_with_overlay_sets_the_overlay(self) -> None:
        self.db.with_overlay("batch-9").at(tx=4).query("x")
        self.assertEqual(self.last().json["overlay"], "batch-9")
        with self.assertRaises(InvalidRequestError):
            self.db.with_overlay(self.db.batch(producer="p"))

    def test_get_returns_one_item_or_none(self) -> None:
        item = self.db.get("/us/ny/lab/s201", history=True)
        self.assertIsNotNone(item)
        self.assertEqual(item.node.uri if item else None, "/us/ny/lab/s201")
        self.assertEqual((self.last().json["uris"], self.last().json["history"]), (["/us/ny/lab/s201"], True))
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [None]})
        self.assertIsNone(self.db.get("/missing"))

    def test_lookup_always_returns_the_result(self) -> None:
        res = self.db.lookup(["/a", "/b"])
        self.assertIsInstance(res, LookupResult)
        self.assertEqual([r.node.uri for r in res.results if r], ["/a", "/b"])
        with self.assertRaises(InvalidRequestError):
            self.db.lookup("/a")

    def test_with_raw_response(self) -> None:
        raw = self.db.at(tx=3).with_raw_response.lookup(["/a"])
        self.assertEqual(raw.tx, 42)
        self.assertTrue(raw.request_id and raw.request_id.startswith("req-"))
        self.assertEqual(raw.headers["x-normadb-tx"], "42")
        self.assertIsInstance(raw.data, LookupResult)
        raw_pack = self.db.with_raw_response.query("x")
        self.assertEqual(raw_pack.data.audit_record().request, self.last().json)


def _paged_scan(pages: int, target: str = "versions") -> Any:
    def reply(r: Recorded, _m: Any) -> dict[str, Any]:
        cursor = r.json["page"].get("cursor")
        n = 0 if cursor is None else int(cursor)
        nxt = str(n + 1) if n + 1 < pages else None
        if target == "edges":
            edge = {"edge_id": 100 + n, "kind": "cites", "src_node": 1, "state": {}}
            return {"target": "edges", "edges": [{"edge": edge, "src": node()}], "next_cursor": nxt}
        return {"target": "versions", "rows": [{"node": node(), "version": {"version_id": 10 + n}}], "next_cursor": nxt}

    return reply


class LocalReadRefusalTests(ServerTestCase):
    def test_local_read_refusals_name_the_wire_member_and_send_nothing(self) -> None:
        db = self.db
        many = [f"/n{i}" for i in range(101)]
        cases: list[tuple[str, Any]] = [
            ("uris", lambda: db.lookup([])),
            ("limit", lambda: db.traverse("/a", direction="out", limit=0)),
            ("limit", lambda: db.traverse("/a", direction="out", limit=1001)),
            ("query.text", lambda: db.query("")),
            ("query.text", lambda: db.query(vectors={})),
            ("retrieval.top_k", lambda: db.query("x", top_k=0)),
            ("retrieval.top_k", lambda: db.query("x", retrieval={"top_k": 101})),
            ("as_of", lambda: db.at(as_of="2024-5-1").get("/a")),
            ("assertion_cutoff", lambda: db.query("x", assertion_cutoff="x")),
            ("page.limit", lambda: list(db.scan(limit=0))),
            ("page.limit", lambda: list(db.scan(limit=1001))),
            ("mode", lambda: list(db.scan(include_superseded=True))),
            ("window", lambda: list(db.scan(mode="timeline", window={"from": "2024-01-01", "to": "2023-01-01"}))),
            ("window.from", lambda: list(db.scan(mode="timeline", window={"from": "2024-1-01"}))),
            ("valid_from", lambda: list(db.scan(valid_from={"gte": "2020-01-01", "gt": "2020-01-01"}))),
            ("text.max_bytes_per_row", lambda: list(db.scan(text_max_bytes=0))),
            ("budget.max_bytes", lambda: list(db.scan(max_bytes=0))),
            ("target", lambda: list(db.scan(target="edges", text_max_bytes=64))),
            ("target", lambda: list(db.scan(target="mentions", mode="timeline"))),
            ("filter", lambda: list(db.scan(filter={"src_uri": "/a"}))),
            ("filter.src_uris", lambda: list(db.scan(target="edges", filter={"src_uri": "/a", "src_uris": ["/b"]}))),
            ("filter.dst_uris", lambda: list(db.scan(target="edges", filter={"dst_uris": many}))),
        ]
        for param, call in cases:
            with self.subTest(param=param):
                with self.assertRaises(InvalidRequestError) as cm:
                    call()
                self.assertEqual((cm.exception.status, cm.exception.code, cm.exception.param),
                                 (None, "invalid_request", param))
        self.assertEqual(self.server.requests, [])


class PagingTests(ServerTestCase):
    def test_scan_is_lazy_and_follows_the_cursor(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(3))
        rows = self.db.at(tx=5).scan(limit=1)
        self.assertEqual(self.server.requests, [])
        self.assertEqual([r.version.version_id for r in rows], [10, 11, 12])
        pages = [r.json["page"] for r in self.server.requests]
        self.assertEqual(pages, [{"limit": 1}, {"limit": 1, "cursor": "1"}, {"limit": 1, "cursor": "2"}])
        self.assertEqual({r.json["tx"] for r in self.server.requests}, {5})

    def test_scan_stops_early_when_the_caller_stops(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(50))
        it = iter(self.db.scan(limit=1))
        next(it)
        next(it)
        self.assertEqual(len(self.server.requests), 2)

    def test_scan_stops_on_a_repeated_cursor(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan",
                          {"target": "versions", "rows": [{"version": {"version_id": 1}}], "next_cursor": "same"})
        self.assertEqual(len(list(self.db.scan(cursor="same"))), 1)
        self.assertEqual(len(self.server.requests), 1)

    def test_scan_edges_rows(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(2, "edges"))
        rows = list(self.db.scan(target="edges", lifecycle=["proposed"]))
        self.assertTrue(all(isinstance(r, ScanEdgeRow) for r in rows))
        self.assertEqual([(r.edge_id, r.kind) for r in rows if isinstance(r, ScanEdgeRow)], [(100, "cites"), (101, "cites")])
        self.assertEqual(self.server.requests[0].json["lifecycle"], ["proposed"])
        self.assertEqual(self.server.requests[0].json["target"], "edges")

    def test_raw_scan_returns_the_first_page(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(3))
        raw = self.db.with_raw_response.scan(limit=1)
        self.assertEqual(raw.data.next_cursor, "1")
        self.assertEqual(len(self.server.requests), 1)

    def test_changes_pages_until_caught_up(self) -> None:
        def reply(r: Recorded, _m: Any) -> dict[str, Any]:
            frm = int(r.query["from_tx"][0])
            nxt = min(frm + 2, 5)
            rows = [{"tx": t, "seq": 0, "op": "insert", "entity": "version", "id": t} for t in range(frm + 1, nxt + 1)]
            return {"changes": rows, "next_from_tx": nxt, "head_tx": 5}

        self.server.route("GET", "/v1/db/ny-law/changes", reply)
        self.assertEqual([c.tx for c in self.db.changes(from_tx=0, limit=2)], [1, 2, 3, 4, 5])
        self.assertEqual([r.query["from_tx"] for r in self.server.requests], [["0"], ["2"], ["4"]])
        self.server.requests.clear()
        self.assertEqual([c.tx for c in self.db.at(tx=3).changes()], [1, 2, 3])
        self.assertEqual([c.tx for c in self.db.at(tx=3).changes(to_tx=None)], [1, 2, 3, 4, 5])

    def test_list_databases_pages(self) -> None:
        def reply(r: Recorded, _m: Any) -> dict[str, Any]:
            cur = r.query.get("cursor", [None])[0]
            return {"databases": [{"name": "a" if cur is None else "b"}], "next_cursor": None if cur else "c"}

        self.server.route("GET", "/v1/databases", reply)
        self.assertEqual([d.name for d in self.client.list_databases(prefix="")], ["a", "b"])

    def test_async_pagers_and_reads(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(2))
        self.server.route("POST", "/v1/db/ny-law/query", Reply(body=evidence_pack()))
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"tx": 8}, tx=8))

        async def go() -> None:
            async with self.async_client() as client:
                db: Database[Any] = client.database("ny-law")
                snap = await db.snapshot()
                rows = [r async for r in snap.scan(limit=1)]
                self.assertEqual(len(rows), 2)
                pack = await snap.query("x")
                self.assertEqual(pack.audit_record().request["tx"], 8)
                raw = await snap.with_raw_response.query("y")
                self.assertEqual(raw.tx, 42)

        asyncio.run(go())


    @unittest.skipUnless(importlib.util.find_spec("httpx"), "needs httpx (normadb[async])")
    def test_default_httpx_transport(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/scan", _paged_scan(2))

        async def go() -> None:
            async with AsyncNormaClient(self.server.url, token=TOKEN, max_retries=0) as client:
                rows = [r async for r in client.database("ny-law").scan(limit=1)]
                self.assertEqual(len(rows), 2)
                with self.assertRaises(NotFoundError) as cm:
                    await client.database("ny-law").admin.info()
                self.assertTrue((cm.exception.request_id or "").startswith("req-"))

        asyncio.run(go())
        self.assertEqual(self.server.requests[0].headers["authorization"], f"Bearer {TOKEN}")


if __name__ == "__main__":
    unittest.main()
