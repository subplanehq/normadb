"""Batch builder: NDJSON upload, refs, local span validation, commit/poll,
rejection, discard on exception, overlays and pyarrow uploads."""

from __future__ import annotations

import sys
import types
import unittest
from typing import Any

from _support import BIG_ID, Reply, ServerTestCase

import normadb
from normadb import (
    ConflictError,
    InvariantViolationError,
    LocalRef,
    NormaError,
    NormaTimeoutError,
    NormaValidationError,
    validate_span,
)

BATCH = "01JEXAMPLEBATCH"
P = "/v1/db/ny-law/batches"

ARABIC = "المادة ٢٠١: لا يجوز إنهاء العقد"
EMOJI = "Notice 📜 required 👩‍⚖️."


class BatchServerMixin(ServerTestCase):
    """Scripts the batch endpoints: commit returns 202 ``queued``, then
    ``building``, then the final state."""

    final_state = "committed"
    final_error: Any = None

    def setUp(self) -> None:
        super().setUp()
        self.polls = 0
        self.server.route("POST", P, Reply(201, {"batch_id": BATCH}))
        self.server.route("PUT", P + r"/(\w+)/records/(\w+)", Reply(200, {"rows": 1}))
        self.server.route("POST", P + r"/(\w+)/commit", Reply(202, {"batch_id": BATCH, "state": "queued"}))
        self.server.route("DELETE", P + r"/(\w+)", Reply(204, None))
        self.server.route("GET", P + r"/(\w+)", self._status)

    def _status(self, _rec: Any, _m: Any) -> Any:
        self.polls += 1
        if self.polls < 2:
            return {"batch_id": BATCH, "state": "building", "tx": None, "assigned": {}, "triggered": 0, "error": None}
        if self.final_state == "rejected":
            return {"batch_id": BATCH, "state": "rejected", "tx": None, "assigned": {}, "triggered": 0, "error": self.final_error}
        return {
            "batch_id": BATCH,
            "state": "committed",
            "tx": 43,
            "assigned": {"nodes": {"/us/ny/lab/s201": 8812}, "versions": {"v1": BIG_ID}, "edges": {"e1": 771200}},
            "triggered": 3,
            "error": None,
        }

    def uploads(self, table: str) -> list[Any]:
        rows: list[Any] = []
        for r in self.server.find("PUT", f"{P}/{BATCH}/records/{table}"):
            rows.extend(r.ndjson)
        return rows


class BatchHappyPath(BatchServerMixin):
    def test_spec_example_commit_on_exit(self) -> None:
        text = "An employer shall not terminate… " + ARABIC
        vec = [0.1, 0.2, 0.3]
        with self.db.batch(producer="statute-extractor", producer_version="3.1", note="nightly", poll_interval=0.01) as b:
            uri = b.nodes.add(uri="/us/ny/lab/s201", kind="statute_section", scope="us/ny")
            v = b.versions.add(
                node=uri,
                variant="en",
                text=text,
                valid_from="2019-01-01",
                tier="machine",
                source={"uri": "https://gazette.example/201", "locator": "p. 14"},
            )
            b.passages.add(version=v, seq=0, byte_start=0, byte_len=len(text.encode()), vectors={"default": vec})
            e = b.edges.add("interprets", "/us/ny/ca/1", uri, evidence={"version": v, "byte_start": 0, "byte_len": 2}, tier="machine", source="https://x")
        result = b.result
        assert result is not None

        self.assertEqual(v, LocalRef("v1", "versions"))
        self.assertEqual(e, LocalRef("e1", "edges"))
        self.assertEqual(result.tx, 43)
        self.assertEqual(result.state, "committed")
        self.assertEqual(result.id_of(v), BIG_ID)
        self.assertEqual(result.id_of("/us/ny/lab/s201"), 8812)
        self.assertEqual(result.triggered, 3)
        self.assertEqual(b.state, "committed")

        open_req = self.server.find("POST", P)[0]
        self.assertEqual(open_req.json, {"producer": "statute-extractor", "producer_version": "3.1", "note": "nightly"})

        put = self.server.find("PUT", f"{P}/{BATCH}/records/versions")[0]
        self.assertEqual(put.headers["content-type"], "application/x-ndjson")
        self.assertEqual(put.headers["authorization"], "Bearer test-token")
        self.assertEqual(
            self.uploads("versions"),
            [
                {
                    "ref": "v1",
                    "node": "/us/ny/lab/s201",
                    "variant": "en",
                    "text": text,
                    "source": {
                        "uri": "https://gazette.example/201",
                        "locator": "p. 14",
                        "producer": "statute-extractor",
                        "producer_version": "3.1",
                    },
                    "state": {"valid_from": "2019-01-01", "tier": "machine"},
                }
            ],
        )
        self.assertEqual(
            self.uploads("passages"),
            [{"version": {"ref": "v1"}, "seq": 0, "byte_start": 0, "byte_len": len(text.encode()), "vectors": {"default": vec}}],
        )
        self.assertEqual(self.uploads("nodes"), [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny"}])
        edge = self.uploads("edges")[0]
        self.assertEqual(edge["evidence"], {"version": {"ref": "v1"}, "byte_start": 0, "byte_len": 2})
        self.assertEqual(edge["source"], {"uri": "https://x", "producer": "statute-extractor", "producer_version": "3.1"})

        calls = self.server.calls()
        self.assertEqual(calls[0], ("POST", P))
        puts = [c[1].rsplit("/", 1)[1] for c in calls if c[0] == "PUT"]
        self.assertEqual(puts, ["nodes", "versions", "passages", "edges"])
        self.assertIn(("POST", f"{P}/{BATCH}/commit"), calls)
        self.assertEqual(calls[-1], ("GET", f"{P}/{BATCH}"))
        self.assertEqual(self.polls, 2)

    def test_import_batch_opens_in_import_mode(self) -> None:
        with self.db.batch(producer="migration", import_=True, poll_interval=0.01) as b:
            b.nodes.add("/n", "k")
        open_req = self.server.find("POST", P)[0]
        self.assertEqual(open_req.json, {"producer": "migration", "import": True})

    def test_auto_refs_skip_user_refs_and_reject_duplicates(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        self.assertEqual(b.versions.add("/a", "x", ref="v2").ref, "v2")
        self.assertEqual(b.versions.add("/a", "y").ref, "v1")
        self.assertEqual(b.versions.add("/a", "z").ref, "v3")
        self.assertEqual(b.mentions.add(LocalRef("v1"), 0, 1, "y").ref, "m1")
        with self.assertRaises(NormaValidationError):
            b.versions.add("/a", "dup", ref="v1")
        self.assertEqual(len(b.versions), 3)
        self.assertEqual(self.server.requests, [])

    def test_all_eleven_tables(self) -> None:
        with self.db.batch(producer="p", poll_interval=0.01) as b:
            b.nodes.add("/n", "k", attrs={"a": "1"}, aliases=["/alias"])
            v = b.versions.add("/n", "hello world", "en", lifecycle="proposed", tier="machine", flags=["f"], acl={"allow": ["public"]}, valid_to=None)
            b.passages.add(v, 0, 0, 5)
            b.vectors.add(BIG_ID, 0, "default", [0.6, 0.8])
            m = b.mentions.add(v, 6, 5, "world", expected_kind="k", resolution={"node": "/n", "confidence": 9000})
            b.edges.add("cites", "/n", dst_mention=m, severity=10, target_span={"version": v, "byte_start": 0, "byte_len": 5})
            b.state_changes.add(("version", BIG_ID), lifecycle="verified", valid_to=None, flags_set=["x"], expect_tx=40)
            b.reviews.add(v, "approve", tier="counsel", note="ok")
            b.reviews.add({"type": "edge", "id": 7}, "reject")
            b.resolutions.add(BIG_ID, None, confidence=0)
            b.redirects.add("/old", "/n")
            b.redirects.add("/split", None)
            b.erasures.add(("mention", 3), "privacy", immediate=True)
        puts = [r.path.rsplit("/", 1)[1] for r in self.server.requests if r.method == "PUT"]
        self.assertEqual(puts, list(normadb.TABLES))
        self.assertEqual(self.uploads("versions")[0]["state"], {"valid_to": None, "lifecycle": "proposed", "tier": "machine", "flags": ["f"], "acl": {"allow": ["public"]}})
        self.assertEqual(self.uploads("vectors"), [{"version": BIG_ID, "seq": 0, "space": "default", "vector": [0.6, 0.8]}])
        self.assertEqual(self.uploads("edges")[0]["dst_mention"], {"ref": "m1"})
        self.assertEqual(
            self.uploads("state_changes"),
            [{"target": {"type": "version", "id": BIG_ID}, "set": {"valid_to": None, "lifecycle": "verified", "flags_set": ["x"]}, "expect_tx": 40}],
        )
        self.assertEqual(
            self.uploads("reviews"),
            [
                {"target": {"type": "version", "ref": "v1"}, "verdict": "approve", "tier": "counsel", "note": "ok"},
                {"target": {"type": "edge", "id": 7}, "verdict": "reject"},
            ],
        )
        self.assertEqual(self.uploads("resolutions"), [{"mention": BIG_ID, "node": None, "confidence": 0}])
        self.assertEqual(self.uploads("redirects"), [{"node": "/old", "to": "/n"}, {"node": "/split", "to": None}])
        self.assertEqual(self.uploads("erasures"), [{"target": {"type": "mention", "id": 3}, "reason": "privacy", "immediate": True}])

    def test_existing_ids_are_not_validated_locally(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        b.passages.add(BIG_ID, 0, 10_000, 50)
        b.mentions.add({"id": 5}, 3, 4, "abcd")
        self.assertEqual(b.pending_rows, 2)

    def test_commit_is_idempotent(self) -> None:
        b = self.db.batch(producer="p", poll_interval=0.01)
        b.nodes.add("/n", "k")
        first = b.commit()
        n = len(self.server.requests)
        self.assertIs(b.commit(), first)
        self.assertEqual(len(self.server.requests), n)
        with self.assertRaises(NormaError):
            b.nodes.add("/m", "k")

    def test_large_tables_are_split(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        b.max_upload_bytes = 200
        for i in range(20):
            b.nodes.add(f"/n/{i}", "k")
        b.flush()
        puts = self.server.find("PUT", f"{P}/{BATCH}/records/nodes")
        self.assertGreater(len(puts), 1)
        self.assertEqual([r["uri"] for r in self.uploads("nodes")], [f"/n/{i}" for i in range(20)])
        self.assertEqual(b.pending_rows, 0)

    def test_attach_to_existing_batch(self) -> None:
        b = self.db.batch(producer="p", batch_id="01JEXISTING", poll_interval=0.01)
        self.server.route("POST", P + "/01JEXISTING/commit", Reply(200, {"batch_id": "01JEXISTING", "state": "committed", "tx": 9, "assigned": {}}))
        st = b.commit()
        self.assertEqual(st.tx, 9)
        self.assertEqual(self.server.find("POST", P), [])


class SpanValidation(BatchServerMixin):
    def setUp(self) -> None:
        super().setUp()
        self.b = self.db.batch(producer="p", commit_on_exit=False)

    def test_out_of_range(self) -> None:
        v = self.b.versions.add("/a", "hello")
        self.b.passages.add(v, 0, 0, 5)
        self.b.passages.add(v, 1, 5, 0)
        with self.assertRaisesRegex(NormaValidationError, "exceed"):
            self.b.passages.add(v, 2, 3, 3)
        with self.assertRaises(NormaValidationError):
            self.b.passages.add(v, 3, -1, 2)

    def test_arabic_mid_character(self) -> None:
        v = self.b.versions.add("/a", ARABIC, "ar")
        data = ARABIC.encode()
        self.assertEqual(data[0] & 0xE0, 0xC0)
        self.b.passages.add(v, 0, 0, 2)
        with self.assertRaisesRegex(NormaValidationError, "byte_start 1 is inside a UTF-8 character"):
            self.b.passages.add(v, 1, 1, 2)
        with self.assertRaisesRegex(NormaValidationError, "end 3 .* inside a UTF-8 character"):
            self.b.passages.add(v, 1, 0, 3)
        with self.assertRaises(NormaValidationError):
            self.b.mentions.add(v, 0, 1, "ا")

    def test_emoji_mid_character(self) -> None:
        v = self.b.versions.add("/a", EMOJI)
        data = EMOJI.encode()
        start = data.index("📜".encode())
        self.b.mentions.add(v, start, 4, "📜")
        for cut in (1, 2, 3):
            with self.subTest(cut=cut), self.assertRaises(NormaValidationError):
                self.b.mentions.add(v, start, cut, "x")
            with self.subTest(start_cut=cut), self.assertRaises(NormaValidationError):
                self.b.passages.add(v, 0, start + cut, 1)
        judge = data.index("👩‍⚖️".encode())
        self.b.passages.add(v, 1, judge, len("👩‍⚖️".encode()))

    def test_evidence_and_target_span_validated(self) -> None:
        v = self.b.versions.add("/a", ARABIC)
        with self.assertRaises(NormaValidationError):
            self.b.versions.add("/b", "x", evidence=[{"version": v, "byte_start": 1, "byte_len": 2}])
        with self.assertRaises(NormaValidationError):
            self.b.edges.add("cites", "/b", "/a", evidence={"version": v, "byte_start": 0, "byte_len": 1})
        with self.assertRaises(NormaValidationError):
            self.b.edges.add("cites", "/b", "/a", target_span={"version": "v1", "byte_start": 0, "byte_len": 10_000})
        self.b.edges.add("cites", "/b", "/a", target_span={"version": "v1", "byte_start": 0, "byte_len": 2})

    def test_raw_rows_validated_too(self) -> None:
        self.b.versions.add_row({"ref": "vx", "node": "/a", "text": EMOJI, "source": {"uri": "u", "producer": "p"}, "state": {"tier": "t"}})
        with self.assertRaises(NormaValidationError):
            self.b.passages.add_row({"version": {"ref": "vx"}, "seq": 0, "byte_start": 9, "byte_len": 2})

    def test_failed_add_leaves_batch_unchanged(self) -> None:
        v = self.b.versions.add("/a", "abc")
        before = self.b.pending_rows
        with self.assertRaises(NormaValidationError):
            self.b.passages.add(v, 0, 0, 99)
        with self.assertRaises(NormaValidationError):
            self.b.versions.add("/a", "x", evidence=[{"version": v, "byte_start": 0, "byte_len": 99}], ref="vbad")
        self.assertEqual(self.b.pending_rows, before)
        self.b.versions.add("/a", "x", ref="vbad")

    def test_other_local_checks(self) -> None:
        with self.assertRaises(NormaValidationError):
            self.b.passages.add(LocalRef("v9"), 0, 0, 1, vectors={"default": [float("inf")]})
        with self.assertRaises(NormaValidationError):
            self.b.edges.add("k", "/a")
        with self.assertRaises(NormaValidationError):
            self.b.reviews.add(LocalRef("v1"), "maybe")
        with self.assertRaises(NormaValidationError):
            self.b.state_changes.add(LocalRef("v1"), lifecycle="verified")
        with self.assertRaises(NormaValidationError):
            self.b.state_changes.add(("version", 1))
        with self.assertRaises(NormaValidationError):
            self.b.versions.add("/a", "\ud800")

    def test_validate_span_helper(self) -> None:
        validate_span("é", 0, 2)
        with self.assertRaises(NormaValidationError):
            validate_span("é", 1, 1)
        validate_span(b"abc", 3, 0)


class BatchRejection(BatchServerMixin):
    final_state = "rejected"
    final_error = {
        "code": "invariant_violation",
        "message": "2 invariants failed",
        "details": [
            {"rule": "K9", "target": {"type": "version", "ref": "v1"}, "message": "overlaps version 220101 on 2019-01-01..2020-06-30"},
            {"rule": "P2", "target": {"type": "edge", "ref": "e1"}, "message": "kind not allowed"},
        ],
    }

    def test_rejection_raises_with_details(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            with self.db.batch(producer="p", poll_interval=0.01) as b:
                b.nodes.add("/n", "k")
        e = cm.exception
        self.assertEqual(e.status, 422)
        self.assertEqual(e.code, "invariant_violation")
        self.assertEqual(len(e.details), 2)
        self.assertEqual(e.details[0]["rule"], "K9")
        self.assertEqual(b.state, "rejected")
        self.assertIsNone(b.result)
        self.assertEqual(self.server.find("DELETE", f"{P}/{BATCH}"), [])

    def test_conflict_rejection_maps_to_conflict_error(self) -> None:
        self.final_error = {"code": "conflict", "message": "expect_tx mismatch", "details": []}
        b = self.db.batch(producer="p", poll_interval=0.01)
        b.state_changes.add(("edge", 5), lifecycle="retracted", expect_tx=3)
        with self.assertRaises(ConflictError) as cm:
            b.commit()
        self.assertEqual(cm.exception.status, 409)


class BatchDiscardAndTimeouts(BatchServerMixin):
    def test_exception_inside_with_discards(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "extractor crashed"):
            with self.db.batch(producer="p") as b:
                b.nodes.add("/n", "k")
                b.flush()
                raise RuntimeError("extractor crashed")
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"{P}/{BATCH}"))
        self.assertEqual(self.server.find("POST", f"{P}/{BATCH}/commit"), [])
        self.assertEqual(b.state, "discarded")

    def test_exception_before_open_sends_nothing(self) -> None:
        with self.assertRaises(KeyError):
            with self.db.batch(producer="p") as b:
                b.nodes.add("/n", "k")
                raise KeyError("x")
        self.assertEqual(self.server.requests, [])
        self.assertEqual(b.state, "discarded")

    def test_validation_error_inside_with_discards(self) -> None:
        with self.assertRaises(NormaValidationError):
            with self.db.batch(producer="p") as b:
                _ = b.batch_id
                v = b.versions.add("/a", ARABIC)
                b.passages.add(v, 0, 1, 1)
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"{P}/{BATCH}"))

    def test_discard_failure_does_not_mask_original(self) -> None:
        self.server.route("DELETE", P + r"/(\w+)", Reply(500, {"error": {"code": "corrupt", "message": "x"}}))
        with self.assertRaisesRegex(ValueError, "original"):
            with self.db.batch(producer="p") as b:
                _ = b.batch_id
                raise ValueError("original")

    def test_commit_on_exit_false(self) -> None:
        with self.db.batch(producer="p", commit_on_exit=False) as b:
            b.nodes.add("/n", "k")
        self.assertEqual(self.server.requests, [])
        self.assertIsNone(b.result)

    def test_poll_timeout(self) -> None:
        self.server.route("GET", P + r"/(\w+)", {"batch_id": BATCH, "state": "building"})
        b = self.db.batch(producer="p", poll_interval=0.01, poll_timeout=0.05)
        b.nodes.add("/n", "k")
        with self.assertRaises(NormaTimeoutError):
            b.commit()


class Overlay(BatchServerMixin):
    def test_build_then_query_with_overlay(self) -> None:
        self.server.route("POST", P + r"/(\w+)/build", Reply(202, {"batch_id": BATCH, "state": "building"}))
        self.server.route("GET", P + r"/(\w+)", {"batch_id": BATCH, "state": "open"})
        from _support import evidence_pack

        overlay_pack = evidence_pack()
        overlay_pack["replay"]["level"] = "overlay"
        overlay_pack["context"]["overlay"] = BATCH
        self.server.route("POST", "/v1/db/ny-law/query", overlay_pack)
        with self.db.batch(producer="p", poll_interval=0.01) as b:
            b.nodes.add("/n", "k")
            b.build()
            pack = self.db.query(text="x", overlay=b.batch_id)
        self.assertEqual(self.last().json["overlay"], BATCH)
        self.assertEqual(pack.replay.level, "overlay")
        self.assertEqual(pack.context.overlay, BATCH)
        self.assertEqual(b.state, "built")
        self.assertEqual(self.server.find("POST", f"{P}/{BATCH}/commit"), [])


class _FakeTable:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.num_rows = len(rows)

    def to_pylist(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self.rows]


class _FakeRecordBatch(_FakeTable):
    pass


def _fake_pyarrow() -> tuple[types.ModuleType, types.ModuleType]:
    pa = types.ModuleType("pyarrow")
    pq = types.ModuleType("pyarrow.parquet")

    class Table(_FakeTable):
        @staticmethod
        def from_batches(batches: list[_FakeRecordBatch]) -> "Table":
            return Table([r for b in batches for r in b.rows])

    class Buffer:
        def __init__(self, data: bytes) -> None:
            self.data = data

        def to_pybytes(self) -> bytes:
            return self.data

    class BufferOutputStream:
        def __init__(self) -> None:
            self.data = b""

        def getvalue(self) -> Buffer:
            return Buffer(self.data)

    def write_table(table: Any, sink: BufferOutputStream) -> None:
        sink.data = b"PAR1" + repr(table.rows).encode() + b"PAR1"

    pa.Table = Table
    pa.RecordBatch = _FakeRecordBatch
    pa.BufferOutputStream = BufferOutputStream
    pq.write_table = write_table
    pa.parquet = pq
    return pa, pq


class ArrowUpload(BatchServerMixin):
    def setUp(self) -> None:
        super().setUp()
        self._saved = {k: sys.modules.get(k) for k in ("pyarrow", "pyarrow.parquet")}
        pa, pq = _fake_pyarrow()
        sys.modules["pyarrow"], sys.modules["pyarrow.parquet"] = pa, pq
        self.pa = pa
        self.addCleanup(self._restore)

    def _restore(self) -> None:
        for k, v in self._saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    def test_upload_table_as_parquet(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        b.versions.add("/a", "first")
        table = self.pa.Table([{"ref": "va", "node": "/a", "text": ARABIC, "source": {"uri": "u", "producer": "p"}, "state": {"tier": "t"}}])
        b.upload_table("versions", table)
        puts = self.server.find("PUT", f"{P}/{BATCH}/records/versions")
        self.assertEqual([r.headers["content-type"] for r in puts], ["application/x-ndjson", "application/vnd.apache.parquet"])
        self.assertTrue(puts[1].body.startswith(b"PAR1"))
        b.passages.add("va", 0, 0, 2)
        with self.assertRaises(NormaValidationError):
            b.passages.add("va", 0, 1, 2)
        with self.assertRaises(NormaValidationError):
            b.versions.add("/a", "dup", ref="va")

    def test_arrow_spans_validated_before_upload(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        v = b.versions.add("/a", EMOJI)
        bad = self.pa.RecordBatch([{"version": {"ref": v.ref, "id": None}, "seq": 0, "byte_start": 0, "byte_len": 8, "vectors": None}])
        with self.assertRaises(NormaValidationError):
            b.upload_table("passages", bad)
        self.assertEqual(self.server.find("PUT", f"{P}/{BATCH}/records/passages"), [])

    def test_bytes_upload_needs_content_type(self) -> None:
        b = self.db.batch(producer="p", commit_on_exit=False)
        with self.assertRaises(NormaValidationError):
            b.upload_table("nodes", b"{}")
        b.upload_table("nodes", b'{"uri":"/n","kind":"k"}\n', content_type="application/x-ndjson")
        self.assertEqual(self.uploads("nodes"), [{"uri": "/n", "kind": "k"}])
        with self.assertRaises(NormaValidationError):
            b.upload_table("bogus", b"", content_type="application/x-ndjson")


class ArrowMissing(unittest.TestCase):
    def test_clear_import_error(self) -> None:
        saved = {k: sys.modules.get(k) for k in ("pyarrow", "pyarrow.parquet")}
        sys.modules["pyarrow"] = None
        try:
            db = normadb.Client("http://127.0.0.1:1").database("d")
            b = db.batch(producer="p", commit_on_exit=False)
            with self.assertRaisesRegex(ImportError, r"normadb\[arrow\]"):
                b.upload_table("nodes", object())
        finally:
            for k, v in saved.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v


if __name__ == "__main__":
    unittest.main()
