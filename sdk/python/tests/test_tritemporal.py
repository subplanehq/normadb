"""Assertion time (tritemporal) surface of the SDK, against the mock server:
``assertion_cutoff`` on every read (view context and per-call overrides),
the new response members, void versions, ``asserted_at``/``end_asserted_at``
on writes, and ``state_changes`` with ``correction`` and the ``UNSET``/``None``
distinction."""

from __future__ import annotations

import datetime
import unittest
from typing import Any

from _support import BIG_ID, Reply, ServerTestCase, context, evidence_pack, node, version

import normadb
from normadb import (
    UNSET,
    ChangeSet,
    EffectiveInterval,
    InvalidRequestError,
    InvariantViolationError,
    LookupVersion,
    PassageSpec,
    ReadContext,
    ScanEdgeRow,
    ScanMentionRow,
    ScanRow,
)

CUTOFF = "2024-05-01"
P = "/v1/db/ny-law/batches"
BATCH = "01JBATCHTRITEMPORAL"


def history_version(version_id: int, *, void: bool = False, effective: Any = None, **kw: Any) -> dict[str, Any]:
    v = version(version_id)
    for k in ("effective_from", "effective_to"):
        v.pop(k)
    v.update(void=void, effective=effective if effective is not None else [], **kw)
    return v


class RequestBuilding(unittest.TestCase):
    def test_cutoff_present_only_when_bounded(self) -> None:
        self.assertNotIn("assertion_cutoff", ReadContext().body())
        self.assertNotIn("assertion_cutoff", ReadContext().merge(assertion_cutoff=None).body())
        self.assertEqual(ReadContext().merge(assertion_cutoff=CUTOFF).body()["assertion_cutoff"], CUTOFF)
        self.assertEqual(
            ReadContext().merge(assertion_cutoff=datetime.date(2024, 5, 1)).body()["assertion_cutoff"], CUTOFF
        )

    def test_unset_keeps_and_none_widens(self) -> None:
        bounded = ReadContext().merge(assertion_cutoff=CUTOFF, as_of="2024-03-01")
        self.assertIs(bounded.merge(), bounded)
        self.assertEqual(bounded.merge(assertion_cutoff=UNSET).assertion_cutoff, CUTOFF)
        widened = bounded.merge(assertion_cutoff=None)
        self.assertIsNone(widened.assertion_cutoff)
        self.assertEqual(widened.as_of, "2024-03-01")
        self.assertEqual(bounded.assertion_cutoff, CUTOFF, "merging never mutates the source context")

    def test_invalid_cutoff_rejected_locally(self) -> None:
        bad_values: list[Any] = ["2024-5-1", "May 2024", 20240501, "2024-05-01T00:00"]
        for bad in bad_values:
            with self.assertRaises(InvalidRequestError, msg=repr(bad)) as cm:
                ReadContext().merge(assertion_cutoff=bad)
            self.assertEqual(cm.exception.param, "assertion_cutoff")


class ReadsCarryCutoff(ServerTestCase):
    def test_query_and_response_members(self) -> None:
        body = evidence_pack()
        body["context"]["assertion_cutoff"] = CUTOFF
        body["omitted"]["undated_versions"] = 3
        self.server.route("POST", "/v1/db/ny-law/query", Reply(body=body))
        pack = self.db.query("x", as_of="2024-03-01", assertion_cutoff=CUTOFF)
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)
        self.assertEqual(pack.request["assertion_cutoff"], CUTOFF)
        self.assertEqual(pack.context.assertion_cutoff, CUTOFF)
        self.assertEqual(pack.omitted.undated_versions, 3)
        self.assertTrue(pack.has_omissions)
        v = pack.items[0].version
        self.assertEqual((v.asserted_at, v.effective_from, v.effective_to), ("2018-11-20", "2019-01-01", None))
        t = pack.items[0].treatment[0]
        self.assertEqual((t.valid_to, t.asserted_at, t.end_asserted_at), (None, "2023-07-02", None))
        self.assertEqual(pack.attached[0].version.asserted_at, "2018-11-20")
        self.assertEqual(pack.audit_record().request["assertion_cutoff"], CUTOFF)
        self.db.at(assertion_cutoff=CUTOFF).query("x")
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)
        self.db.at(assertion_cutoff=CUTOFF).query("x", assertion_cutoff=None)
        self.assertNotIn("assertion_cutoff", self.last().json)

    def test_missing_new_members_default(self) -> None:
        body = evidence_pack()
        del body["omitted"]["undated_versions"]
        del body["context"]["assertion_cutoff"]
        pack = normadb.EvidencePack.from_dict(body)
        self.assertEqual(pack.omitted.undated_versions, 0)
        self.assertFalse(pack.has_omissions)
        self.assertIsNone(pack.context.assertion_cutoff)

    def test_replay_sends_the_recorded_cutoff(self) -> None:
        body = dict(evidence_pack(token="tok"), match=True)
        self.server.route("POST", "/v1/db/ny-law/replay", body)
        rec = normadb.AuditRecord(request={"query": {"text": "x"}, "assertion_cutoff": CUTOFF}, token="tok", result_sha256="")
        result = self.db.replay(rec)
        self.assertEqual(self.last().json, {"request": {"query": {"text": "x"}, "assertion_cutoff": CUTOFF}, "token": "tok"})
        self.assertIs(result.match, True)
        self.assertEqual(result.pack.request["assertion_cutoff"], CUTOFF)
        self.db.at(assertion_cutoff="2020-01-01").replay(rec)
        self.assertEqual(self.last().json["request"]["assertion_cutoff"], CUTOFF, "replayed as recorded, not as the view")
        self.assertNotIn("assertion_cutoff", self.last().json)
        self.assertEqual(rec.request["assertion_cutoff"], CUTOFF, "the record is not mutated")

    def test_lookup_current_shape(self) -> None:
        ctx = dict(context(), assertion_cutoff=CUTOFF)
        v = dict(version(), effective_to="2024-01-01", text="t")
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": ctx, "results": [{"node": node(), "versions": [v]}]})
        res = self.db.lookup(["/u"], as_of="2023-06-01", assertion_cutoff=CUTOFF)
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)
        self.assertEqual(res.context.assertion_cutoff, CUTOFF)
        entry = res.results[0]
        assert entry is not None
        lv = entry.versions[0]
        self.assertIsInstance(lv, LookupVersion)
        self.assertFalse(lv.is_history)
        self.assertIsNone(lv.effective)
        self.assertFalse(lv.void)
        self.assertEqual((lv.asserted_at, lv.effective_from, lv.effective_to), ("2018-11-20", "2019-01-01", "2024-01-01"))
        self.assertTrue(lv.effective_on("2023-06-01"))
        self.assertFalse(lv.effective_on("2024-01-01"))

    def test_lookup_history_shape(self) -> None:
        vs = [
            history_version(1, asserted_at="2019-12-01", effective=[{"from": "2020-01-01", "to": "2023-01-01"},
                                                                   {"from": "2024-01-01", "to": None}]),
            history_version(2, void=True, asserted_at="2022-12-01", text_sha256="00" * 32,
                            effective=[{"from": "2023-01-01", "to": "2024-01-01"}]),
            history_version(3, asserted_at=None, effective=[]),
        ]
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": vs}]})
        item = self.db.get("/u", history=True)
        self.assertIs(self.last().json["history"], True)
        assert item is not None
        a, b, c = item.versions
        self.assertTrue(a.is_history and b.is_history and c.is_history)
        self.assertEqual((a.effective_from, a.effective_to), (None, None))
        self.assertEqual(a.effective, [EffectiveInterval("2020-01-01", "2023-01-01"), EffectiveInterval("2024-01-01", None)])
        self.assertEqual([e.to_dict() for e in a.effective or []][1], {"from": "2024-01-01", "to": None})
        self.assertTrue(a.effective_on("2020-01-01"))
        self.assertFalse(a.effective_on("2023-06-01"))
        self.assertTrue(a.effective_on("2030-01-01"))
        self.assertTrue(b.void)
        self.assertFalse(b.effective_on("2023-06-01"), "void versions are never effective content")
        self.assertEqual(c.effective, [])
        self.assertIsNone(c.asserted_at)
        self.assertFalse(c.effective_on("2023-06-01"))

    def test_text_and_traverse(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/text", {"context": context(), "spans": [None]})
        res_text = self.db.text(BIG_ID, span=(0, 4), as_of="2024-03-01", assertion_cutoff=CUTOFF)
        self.assertEqual(
            self.last().json,
            {"as_of": "2024-03-01", "assertion_cutoff": CUTOFF,
             "spans": [{"version_id": BIG_ID, "byte_start": 0, "byte_len": 4}]},
        )
        self.assertEqual(res_text.spans, [None])
        entry = {
            "edge_id": 7, "kind": "overrules", "severity": 255, "far": node("/j/1", 9),
            "state": {"valid_from": "2020-01-01", "valid_to": "2022-01-01", "asserted_at": "2019-12-01",
                      "end_asserted_at": "2024-06-01", "lifecycle": "verified", "tier": None, "flags": []},
            "evidence": None,
        }
        self.server.route("POST", "/v1/db/ny-law/traverse",
                          {"context": context(), "node": node(), "entries": [entry], "next_cursor": None})
        res = self.db.traverse("/u", direction="in", as_of="2023-06-01", assertion_cutoff=CUTOFF)
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)
        self.assertIsNone(res.entries[0].attrs)
        st = res.entries[0].state
        self.assertEqual((st.valid_to, st.asserted_at, st.end_asserted_at), ("2022-01-01", "2019-12-01", "2024-06-01"))
        with_attrs = dict(entry, attrs={"note": "ratio"})
        self.server.route("POST", "/v1/db/ny-law/traverse",
                          {"context": context(), "node": node(), "entries": [with_attrs], "next_cursor": None})
        res = self.db.traverse("/u", direction="in", include_attrs=True)
        self.assertEqual(self.last().json["include_attrs"], True)
        self.assertEqual(res.entries[0].attrs, {"note": "ratio"})

    def test_unbounded_reads_omit_the_member(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": []})
        self.db.lookup(["/u"])
        self.assertNotIn("assertion_cutoff", self.last().json)
        bounded = self.db.at(assertion_cutoff=CUTOFF)
        bounded.at(assertion_cutoff=None).lookup(["/u"])
        self.assertNotIn("assertion_cutoff", self.last().json)
        bounded.lookup(["/u"])
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)


def scan_version(version_id: int, superseded: bool = False) -> dict[str, Any]:
    v = version(version_id)
    for k in ("effective_from", "effective_to"):
        v.pop(k)
    v.update(node_id=8812, effective=[{"from": "2019-01-01", "to": None}], superseded=superseded)
    return v


def scan_page(rows: list[dict[str, Any]], next_cursor: Any) -> dict[str, Any]:
    return {
        "normadb": "0.1",
        "context": context(),
        "request_sha256": "cc" * 32,
        "replay": {"level": "exact", "token": "t"},
        "mode": "timeline",
        "order": "valid_from_desc",
        "rows": rows,
        "total_count": 2,
        "next_cursor": next_cursor,
        "budget": {"max_bytes": 100, "used_bytes": 60},
        "result_sha256": "dd" * 32,
    }


class Scans(ServerTestCase):
    def test_scan_request_and_response(self) -> None:
        row = {"node": node(), "version": scan_version(BIG_ID, True), "text": {"text": "§ 2", "truncated": True}}
        self.server.route("POST", "/v1/db/ny-law/scan", scan_page([row], "c1"))
        res = self.db.with_raw_response.scan(
            mode="timeline",
            window={"from": "2020-01-01", "to": None},
            valid_from={"gte": "2010-01-01"},
            include_superseded=True,
            order="valid_from_desc",
            filter={"kinds": ["statute_section"]},
            limit=1,
            count=True,
            text_max_bytes=4,
            max_bytes=100,
            assertion_cutoff=CUTOFF,
        ).data
        self.assertEqual(len(self.server.requests), 1, "the raw form sends the first page only")
        self.assertEqual(
            self.last().json,
            {
                "mode": "timeline",
                "order": "valid_from_desc",
                "page": {"limit": 1},
                "window": {"from": "2020-01-01"},
                "valid_from": {"gte": "2010-01-01"},
                "include_superseded": True,
                "filter": {"kinds": ["statute_section"]},
                "count": True,
                "text": {"max_bytes_per_row": 4},
                "budget": {"max_bytes": 100},
                "assertion_cutoff": CUTOFF,
            },
        )
        self.assertEqual((res.total_count, res.next_cursor, res.mode), (2, "c1", "timeline"))
        v = res.rows[0].version
        self.assertEqual((v.version_id, v.node_id, v.superseded), (BIG_ID, 8812, True))
        self.assertEqual(v.effective, [EffectiveInterval("2019-01-01", None)])
        text = res.rows[0].text
        self.assertIsNotNone(text)
        assert text is not None
        self.assertEqual((text.text, text.truncated), ("§ 2", True))

    def test_scan_follows_cursors_lazily(self) -> None:
        def handler(rec: Any, _m: Any) -> Any:
            if "cursor" in rec.json["page"]:
                return scan_page([{"node": node(), "version": scan_version(7)}], None)
            return scan_page([{"node": node(), "version": scan_version(BIG_ID)}], "c1")

        self.server.route("POST", "/v1/db/ny-law/scan", handler)
        it = self.db.at(assertion_cutoff=CUTOFF).scan(mode="timeline", limit=1)
        self.assertEqual(self.server.requests, [], "nothing is sent before iterating")
        rows = list(it)
        self.assertTrue(all(isinstance(r, ScanRow) for r in rows))
        self.assertEqual([r.version.version_id for r in rows if isinstance(r, ScanRow)], [BIG_ID, 7])
        self.assertEqual(len(self.server.requests), 2)
        self.assertEqual(self.last().json["page"], {"limit": 1, "cursor": "c1"})
        self.assertEqual(self.last().json["assertion_cutoff"], CUTOFF)
        first = rows[0]
        assert isinstance(first, ScanRow)
        self.assertIsNone(first.text)

    def test_scan_validates_locally(self) -> None:
        bad: list[dict[str, Any]] = [
            {"mode": "history"},
            {"order": "uri"},
            {"include_superseded": True},
            {"window": {"from": "2020-01-01"}},
            {"mode": "timeline", "window": {"from": "2021-01-01", "to": "2020-01-01"}},
            {"mode": "timeline", "window": {"since": "2020-01-01"}},
            {"valid_from": {"gte": "2020-01-01", "gt": "2019-01-01"}},
            {"valid_from": {"eq": "2020-01-01"}},
            {"filter": {"attrs": {}}},
            {"target": "versions", "filter": {"src_uri": "/a"}},
            {"target": "mentions", "filter": {"dst_uri": "/b"}},
            {"target": "versions", "filter": {"src_uris": ["/a"]}},
            {"target": "mentions", "filter": {"dst_uris": ["/b"]}},
            {"target": "edges", "filter": {"src_uri": "/a", "src_uris": ["/b"]}},
            {"target": "edges", "filter": {"dst_uri": "/a", "dst_uris": ["/b"]}},
            {"target": "edges", "filter": {"src_uris": [f"/n/{i}" for i in range(101)]}},
            {"target": "versions", "filter": {"src_uri_prefix": "/a"}},
            {"target": "mentions", "filter": {"dst_uri_prefix": "/a"}},
            {"target": "edges", "filter": {"src_uri": "/a", "src_uri_prefix": "/b"}},
            {"target": "edges", "filter": {"dst_uris": ["/a"], "dst_uri_prefix": "/b"}},
            {"target": "edges", "filter": {"src_uri_prefix": ""}},
            {"target": "edges", "filter": {"dst_uri_prefix": ["/a"]}},
            {"target": "edges", "include_attrs": [f"k{i}" for i in range(101)]},
            {"include_attrs": [f"k{i}" for i in range(101)]},
            {"limit": 0},
            {"limit": 1001},
            {"text_max_bytes": 0},
            {"max_bytes": 0},
            {"assertion_cutoff": "2024-5-1"},
        ]
        for kw in bad:
            with self.assertRaises(InvalidRequestError, msg=repr(kw)):
                self.db.scan(**kw)
        self.assertEqual(self.server.requests, [])

    def test_edge_and_mention_scans_carry_the_target(self) -> None:
        state = {
            "valid_from": None,
            "valid_to": None,
            "asserted_at": "2024-01-01",
            "end_asserted_at": None,
            "lifecycle": "proposed",
            "tier": None,
            "flags": [],
        }
        edge = {
            "edge_id": BIG_ID,
            "kind": "amends",
            "src_node": 8812,
            "dst_node": None,
            "dst_mention": BIG_ID,
            "severity": 3,
            "evidence": {"version_id": 7, "byte_start": 0, "byte_len": 4},
            "target_span": None,
            "attrs": {"note": "x"},
            "source": {"uri": "s"},
            "created_tx": 4,
            "state": state,
        }

        def handler(rec: Any, _m: Any) -> Any:
            body = scan_page([], "c1" if "cursor" not in rec.json["page"] else None)
            body.pop("order")
            body.pop("mode")
            body["target"] = rec.json["target"]
            if rec.json["target"] == "edges":
                body["edges"] = [{"edge": edge, "src": node(), "dst": None}]
            else:
                mention = {
                    "mention_id": BIG_ID,
                    "span": {"version_id": 7, "byte_start": 2, "byte_len": 4},
                    "surface": "wage",
                    "expected_kind": "defined_term",
                    "source": {"uri": "s"},
                    "created_tx": 5,
                    "state": {"node_id": 8812, "lifecycle": "proposed", "confidence": 9000},
                }
                body["mentions"] = [{"mention": mention, "node": node()}]
            return body

        self.server.route("POST", "/v1/db/ny-law/scan", handler)
        flt = {"kinds": ["amends"], "src_uri": "/a", "dst_uri": "/b"}
        res = self.db.with_raw_response.scan(target="edges", mode="timeline", filter=flt, limit=1, count=True).data
        self.assertEqual(
            self.last().json,
            {
                "target": "edges",
                "mode": "timeline",
                "order": "valid_from_asc",
                "page": {"limit": 1},
                "filter": flt,
                "count": True,
            },
        )
        self.assertEqual((res.target, res.rows, res.next_cursor), ("edges", [], "c1"))
        e = res.edges[0].edge
        self.assertEqual((e.edge_id, e.dst_node, e.dst_mention, e.attrs), (BIG_ID, None, BIG_ID, {"note": "x"}))
        self.assertEqual((e.state.lifecycle, e.state.asserted_at), ("proposed", "2024-01-01"))
        self.assertIsNone(res.edges[0].dst)
        edges = list(self.db.scan(target="edges", limit=1))
        self.assertTrue(all(isinstance(r, ScanEdgeRow) for r in edges))
        self.assertEqual([r.edge_id for r in edges if isinstance(r, ScanEdgeRow)], [BIG_ID, BIG_ID])
        self.assertEqual(self.last().json["page"], {"limit": 1, "cursor": "c1"})
        self.db.with_raw_response.scan(target="edges", filter={"src_uris": ["/a", "/b"], "dst_uris": "/c"})
        self.assertEqual(self.last().json["filter"], {"src_uris": ["/a", "/b"], "dst_uris": ["/c"]})
        self.db.with_raw_response.scan(target="edges", filter={"src_uris": [f"/n/{i}" for i in range(100)]})
        self.assertEqual(len(self.last().json["filter"]["src_uris"]), 100)
        self.db.with_raw_response.scan(target="edges", filter={"src_uri_prefix": "/us/", "dst_uri_prefix": "/eu/"})
        self.assertEqual(self.last().json["filter"], {"src_uri_prefix": "/us/", "dst_uri_prefix": "/eu/"})
        mentions = [m for m in self.db.scan(target="mentions", limit=5) if isinstance(m, ScanMentionRow)]
        self.assertEqual([m.mention.state.confidence for m in mentions], [9000, 9000])
        self.assertEqual(self.last().json["target"], "mentions")
        self.assertEqual(mentions[0].mention.expected_kind, "defined_term")

    def test_item_scans_validate_locally(self) -> None:
        bad: list[dict[str, Any]] = [
            {"target": "nodes"},
            {"target": "edges", "order": "valid_from_desc"},
            {"target": "edges", "mode": "timeline", "include_superseded": True},
            {"target": "edges", "text_max_bytes": 4},
            {"target": "edges", "include_facets": True},
            {"target": "mentions", "include_reviews": True},
            {"target": "mentions", "mode": "timeline"},
            {"target": "mentions", "valid_from": {"gte": "2020-01-01"}},
        ]
        for kw in bad:
            with self.assertRaises(InvalidRequestError, msg=repr(kw)):
                self.db.scan(**kw)
        self.assertEqual(self.server.requests, [])


class BatchServer(ServerTestCase):
    """Scripts the batch endpoints: commit returns 202 ``queued``, then the
    status poll reports ``committed``."""

    def setUp(self) -> None:
        super().setUp()
        self.server.route("POST", P, Reply(201, {"batch_id": BATCH}))
        self.server.route("PUT", P + r"/(\w+)/records/(\w+)", Reply(200, {"rows": 1}))
        self.server.route("POST", P + r"/(\w+)/commit", Reply(202, {"batch_id": BATCH, "state": "queued"}))
        self.server.route("DELETE", P + r"/(\w+)", Reply(204, None))
        self.server.route("GET", P + r"/(\w+)", {"batch_id": BATCH, "state": "committed", "tx": 43, "assigned": {},
                                                 "triggered": 0, "error": None})

    def uploads(self, table: str) -> list[Any]:
        rows: list[Any] = []
        for r in self.server.find("PUT", f"{P}/{BATCH}/records/{table}"):
            rows.extend(r.ndjson)
        return rows


class TritemporalWrites(BatchServer):
    def test_versions_asserted_at_and_void(self) -> None:
        with self.db.batch(producer="p") as b:
            b.poll_interval = 0.01
            cs = b.changeset()
            cs.version("/u", text="text", variant="en", tier="machine", source="s", valid_from="2020-01-01",
                       asserted_at="2019-12-01")
            cs.version("/u", text="text", variant="en", tier="machine", source="s", valid_from="2020-01-01",
                       asserted_at=None)
            cs.version("/u", text="text", variant="en", tier="machine", source="s", valid_from="2020-01-01")
            cs.version("/u", variant="en", tier="machine", source="s", void=True, valid_from="2023-01-01",
                       asserted_at=datetime.date(2022, 11, 1))
            b.add_changeset(cs)
        self.assertEqual(b.state, "committed")
        rows = self.uploads("versions")
        self.assertEqual(rows, cs.rows("versions"))
        self.assertEqual([r["ref"] for r in rows], ["~v1", "~v2", "~v3", "~v4"])
        self.assertEqual(rows[0]["state"]["asserted_at"], "2019-12-01")
        self.assertNotIn("void", rows[0])
        self.assertNotIn("asserted_at", rows[1]["state"], "None is an unknown assertion day: the member is omitted")
        self.assertNotIn("asserted_at", rows[2]["state"])
        self.assertEqual((rows[3]["void"], rows[3]["text"], rows[3]["state"]["asserted_at"]), (True, "", "2022-11-01"))

    def test_void_rejects_content(self) -> None:
        cs = ChangeSet(producer="p")
        with self.assertRaisesRegex(InvariantViolationError, "K15") as cm:
            cs.version("/u", text="some text", tier="machine", source="s", void=True)
        self.assertEqual(cm.exception.rule, "K15")
        with self.assertRaisesRegex(InvariantViolationError, "K15"):
            cs.version("/u", tier="machine", source="s", void=True, passages=[PassageSpec(0, 0)])
        with self.assertRaisesRegex(InvariantViolationError, "K15"):
            cs.version("/u", tier="machine", source="s", void=True, evidence=[(7, 0, 1)])
        v = cs.version("/u", tier="machine", source="s", void=True)
        with self.assertRaisesRegex(InvariantViolationError, "void"):
            cs.passage(v, seq=0, byte_start=0, byte_len=0)
        not_a_bool: Any = "yes"
        with self.assertRaises(InvalidRequestError):
            cs.version("/u", tier="machine", source="s", void=not_a_bool)
        self.assertEqual(len(cs), 1)
        self.assertEqual(cs.rows("versions")[0]["ref"], "~v1", "refused rows consume no ref")

    def test_edges_assertion_days(self) -> None:
        with self.db.batch(producer="p") as b:
            b.poll_interval = 0.01
            cs = b.changeset()
            cs.edge("overrules", "/j/1", "/h/1", tier="machine", source="s", valid_from="2020-03-01",
                    asserted_at="2020-03-01")
            cs.edge("cites", "/a", "/b", tier="machine", source="s", valid_from="2020-01-01", valid_to="2022-01-01",
                    asserted_at="2019-12-01", end_asserted_at="2024-06-01")
            b.add_changeset(cs)
        rows = self.uploads("edges")
        self.assertEqual(rows[0]["state"], {"tier": "machine", "valid_from": "2020-03-01", "asserted_at": "2020-03-01"})
        self.assertEqual(rows[1]["state"]["end_asserted_at"], "2024-06-01")
        self.assertEqual([r["ref"] for r in rows], ["~e1", "~e2"])

    def test_edges_k14_checked_locally(self) -> None:
        cs = ChangeSet(producer="p")
        with self.assertRaisesRegex(InvariantViolationError, "K14"):
            cs.edge("cites", "/a", "/b", tier="machine", source="s", asserted_at="2020-01-01",
                    end_asserted_at="2024-01-01")
        with self.assertRaisesRegex(InvariantViolationError, "K14"):
            cs.edge("cites", "/a", "/b", tier="machine", source="s", valid_to="2022-01-01", asserted_at="2020-01-01",
                    end_asserted_at="2019-01-01")
        with self.assertRaisesRegex(InvariantViolationError, "K14"):
            cs.state_change(("edge", 9), asserted_at="2020-01-01", end_asserted_at="2019-01-01", correction="c")
        self.assertEqual(len(cs), 0)
        self.assertEqual(self.server.requests, [])

    def test_state_changes_correction_and_unset(self) -> None:
        self.assertIs(UNSET, normadb.UNSET)
        self.assertEqual(repr(UNSET), "UNSET")
        self.assertFalse(UNSET)
        with self.db.batch(producer="p") as b:
            b.poll_interval = 0.01
            cs = b.changeset()
            cs.state_change(("version", 5), valid_to="2025-01-01", asserted_at="2024-11-15",
                            correction="gazette date fixed", expect_tx=40)
            cs.state_change(("version", 6), asserted_at=None)
            cs.state_change(("version", 7), lifecycle="verified")
            cs.state_change(("edge", 8), valid_to="2024-01-01", end_asserted_at="2023-12-01")
            cs.state_change(("edge", 9), end_asserted_at=None, correction="end was never announced")
            cs.state_change(("version", 10), asserted_at=UNSET, valid_from=None)
            b.add_changeset(cs)
        rows = self.uploads("state_changes")
        self.assertEqual(rows[0], {
            "target": {"type": "version", "id": 5},
            "set": {"valid_to": "2025-01-01", "asserted_at": "2024-11-15"},
            "expect_tx": 40,
            "correction": "gazette date fixed",
        })
        self.assertEqual(rows[1]["set"], {"asserted_at": None})
        self.assertNotIn("correction", rows[1])
        self.assertEqual(rows[2]["set"], {"lifecycle": "verified"})
        self.assertEqual(rows[3]["set"], {"valid_to": "2024-01-01", "end_asserted_at": "2023-12-01"})
        self.assertNotIn("correction", rows[3], "closing an open edge with its end day needs no correction")
        self.assertEqual(rows[4]["set"], {"end_asserted_at": None})
        self.assertEqual(rows[4]["correction"], "end was never announced")
        self.assertEqual(rows[5]["set"], {"valid_from": None}, "UNSET members are left out, None is sent as null")

    def test_state_changes_validation(self) -> None:
        cs = ChangeSet()
        with self.assertRaisesRegex(InvariantViolationError, "correction") as cm:
            cs.state_change(("version", 5), asserted_at="2024-01-01", correction="")
        self.assertEqual(cm.exception.rule, "K13")
        with self.assertRaises(InvariantViolationError) as cm:
            cs.state_change(("version", 5), valid_to="2025-01-01", correction=" ")
        self.assertEqual((cm.exception.rule, cm.exception.param), ("K13", "state_changes[0].correction"))
        with self.assertRaisesRegex(InvalidRequestError, "asserted_at"):
            cs.state_change(("version", 5), asserted_at="01/02/2024")
        with self.assertRaises(InvalidRequestError):
            cs.state_change(("version", 5), correction="a note alone sets nothing")
        with self.assertRaises(InvalidRequestError):
            cs.state_change(("mention", 5), lifecycle="verified")
        self.assertEqual(len(cs), 0)
        cs.state_change(("version", 5), lifecycle="verified", expect_state_hash="ab" * 32, state_note="n")
        with self.assertRaisesRegex(InvalidRequestError, "expect_state_hash"):
            cs.to_tables()
        self.assertEqual(cs.to_mutate()["state_changes"][0]["expect_state_hash"], "ab" * 32)


if __name__ == "__main__":
    unittest.main()
