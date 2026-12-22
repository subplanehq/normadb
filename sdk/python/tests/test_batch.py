"""Batch sessions: ChangeSet staging, NDJSON upload, refs, local span
validation, commit/poll, rejection, discard on exception, overlays and
pyarrow uploads."""

from __future__ import annotations

import asyncio
import sys
import types
import unittest
from typing import Any
from unittest import mock

from _support import BIG_ID, Reply, ServerTestCase

import normadb
from normadb import (
    ChangeSet,
    ConflictError,
    InvalidRequestError,
    InvariantViolationError,
    LocalRef,
    NormaClient,
    NormaError,
    NormaTimeoutError,
    UnavailableError,
    encode_vector,
)
from normadb.changeset import TABLES

BATCH = "01JEXAMPLEBATCH"
P = "/v1/db/ny-law/batches"

ARABIC = "المادة ٢٠١: لا يجوز إنهاء العقد"
EMOJI = "Notice 📜 required 👩‍⚖️."


def version(cs: ChangeSet, node: str, text: str, **kw: Any) -> LocalRef:
    """A version with the required tier and source filled in."""
    kw.setdefault("tier", "t")
    kw.setdefault("source", "u")
    return cs.version(node, text=text, **kw)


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
            "assigned": {"nodes": {"/us/ny/lab/s201": 8812}, "versions": {"~v1": BIG_ID}, "edges": {"~e1": 771200}},
            "triggered": 3,
            "error": None,
        }

    def batch(self, **kw: Any) -> Any:
        kw.setdefault("producer", "p")
        b = self.db.batch(**kw)
        b.poll_interval = 0.01
        return b

    def uploads(self, table: str) -> list[Any]:
        rows: list[Any] = []
        for r in self.server.find("PUT", f"{P}/{BATCH}/records/{table}"):
            rows.extend(r.ndjson)
        return rows


class BatchHappyPath(BatchServerMixin):
    def test_reference_example_commits_on_exit(self) -> None:
        text = "An employer shall not terminate… " + ARABIC
        vec = [0.1, 0.2, 0.3]
        with self.batch(producer="statute-extractor", producer_version="3.1", note="nightly") as b:
            cs = b.changeset()
            uri = cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
            v = cs.version(
                uri,
                variant="en",
                text=text,
                valid_from="2019-01-01",
                tier="machine",
                source={"uri": "https://gazette.example/201", "locator": "p. 14"},
                passages=[normadb.PassageSpec(0, len(text.encode()), {"default": vec})],
            )
            e = cs.edge("interprets", "/us/ny/ca/1", uri, evidence=(v, 0, 2), tier="machine", source="https://x")
            b.add_changeset(cs)
        result = b.result
        assert result is not None

        self.assertEqual(v, LocalRef("version", "~v1"))
        self.assertEqual(e, LocalRef("edge", "~e1"))
        self.assertEqual(result.tx, 43)
        self.assertEqual(result.state, "committed")
        self.assertEqual(result.version(v).id, BIG_ID)
        self.assertEqual(result.edge(e).id, 771200)
        self.assertEqual(result.node("/us/ny/lab/s201"), 8812)
        self.assertEqual(result.triggered, 3)
        self.assertEqual(b.state, "committed")
        self.assertIs(b.last_status, result)

        open_req = self.server.find("POST", P)[0]
        self.assertEqual(open_req.json, {"producer": "statute-extractor", "producer_version": "3.1", "note": "nightly"})

        put = self.server.find("PUT", f"{P}/{BATCH}/records/versions")[0]
        self.assertEqual(put.headers["content-type"], "application/x-ndjson")
        self.assertEqual(put.headers["authorization"], "Bearer test-token")
        self.assertEqual(
            self.uploads("versions"),
            [
                {
                    "ref": "~v1",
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
            [
                {
                    "version": {"ref": "~v1"},
                    "seq": 0,
                    "byte_start": 0,
                    "byte_len": len(text.encode()),
                    "vectors": {"default": encode_vector(vec)},
                }
            ],
        )
        self.assertEqual(self.uploads("nodes"), [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny"}])
        edge = self.uploads("edges")[0]
        self.assertEqual(edge["evidence"], {"version": {"ref": "~v1"}, "byte_start": 0, "byte_len": 2})
        self.assertEqual(edge["source"], {"uri": "https://x", "producer": "statute-extractor", "producer_version": "3.1"})

        calls = self.server.calls()
        self.assertEqual(calls[0], ("POST", P))
        puts = [c[1].rsplit("/", 1)[1] for c in calls if c[0] == "PUT"]
        self.assertEqual(puts, ["nodes", "versions", "passages", "edges"])
        self.assertIn(("POST", f"{P}/{BATCH}/commit"), calls)
        self.assertEqual(calls[-1], ("GET", f"{P}/{BATCH}"))
        self.assertEqual(self.polls, 2)

    def test_import_batch_opens_in_import_mode(self) -> None:
        with self.batch(producer="migration", import_=True) as b:
            cs = b.changeset()
            cs.node("/n", kind="k")
            b.add_changeset(cs)
        open_req = self.server.find("POST", P)[0]
        self.assertEqual(open_req.json, {"producer": "migration", "import": True})

    def test_staging_sends_no_request(self) -> None:
        b = self.batch()
        cs = b.changeset()
        cs.node("/n", kind="k")
        version(cs, "/n", "x")
        b.add_changeset(cs)
        self.assertEqual(b.pending_rows, 2)
        self.assertEqual(b.state, "new")
        self.assertEqual(self.server.requests, [])

    def test_auto_refs_skip_user_refs_and_reject_duplicates(self) -> None:
        b = self.batch()
        cs = b.changeset()
        self.assertEqual(version(cs, "/a", "x", ref="v2").ref, "v2")
        self.assertEqual(version(cs, "/a", "y").ref, "~v1")
        self.assertEqual(version(cs, "/a", "z").ref, "~v2")
        self.assertEqual(cs.mention(LocalRef("version", "~v1"), byte_start=0, byte_len=1, surface="y", source="u").ref, "~m1")
        with self.assertRaises(InvalidRequestError) as cm:
            version(cs, "/a", "dup", ref="v2")
        self.assertEqual(cm.exception.param, "ref")
        with self.assertRaises(InvalidRequestError) as cm:
            version(cs, "/a", "reserved", ref="~v9")
        self.assertEqual(cm.exception.param, "ref")
        self.assertEqual(len(cs.rows("versions")), 3)
        self.assertEqual(self.server.requests, [])

    def test_changesets_of_one_batch_share_numbering(self) -> None:
        b = self.batch()
        first, second = b.changeset(), b.changeset()
        self.assertEqual(version(first, "/a", "x").ref, "~v1")
        self.assertEqual(version(second, "/a", "y").ref, "~v2")
        b.add_changeset(first)
        b.add_changeset(second)
        self.assertEqual(b.pending_rows, 2)

    def test_foreign_changeset_ref_clash_is_refused(self) -> None:
        b = self.batch()
        own = b.changeset()
        version(own, "/a", "x")
        b.add_changeset(own)
        foreign = ChangeSet(producer="p")
        version(foreign, "/a", "y")
        with self.assertRaises(InvalidRequestError):
            b.add_changeset(foreign)
        self.assertEqual(b.pending_rows, 1)
        other = ChangeSet(producer="p")
        version(other, "/a", "z", ref="mine")
        b.add_changeset(other)
        self.assertEqual(version(b.changeset(), "/a", "w").ref, "~v2")

    def test_all_eleven_tables(self) -> None:
        with self.batch() as b:
            cs = b.changeset()
            cs.node("/n", kind="k", attrs={"a": "1"}, aliases=["/alias"])
            v = cs.version(
                "/n",
                text="hello world",
                variant="en",
                lifecycle="proposed",
                tier="machine",
                flags=["f"],
                acl={"allow": ["public"]},
                source="u",
                passages=[normadb.PassageSpec(0, 5)],
            )
            cs.vector(BIG_ID, seq=0, space="default", vector=[0.6, 0.8])
            m = cs.mention(v, byte_start=6, byte_len=5, surface="world", source="u", expected_kind="k",
                           resolution={"node": "/n", "confidence": 9000})
            cs.edge("cites", "/n", dst_mention=m, severity=10, target_span={"version": v, "byte_start": 0, "byte_len": 5},
                    tier="machine", source="u")
            cs.state_change(("version", BIG_ID), lifecycle="verified", valid_to=None, flags_set=["x"], expect_tx=40)
            cs.review(v, verdict="approve", tier="counsel", note="ok")
            cs.review({"type": "edge", "id": 7}, verdict="reject")
            cs.resolution(BIG_ID, node=None, confidence=0)
            cs.redirect("/old", to="/n")
            cs.redirect("/split", to=None)
            cs.erasure(("mention", 3), reason="privacy", immediate=True)
            b.add_changeset(cs)
        puts = [r.path.rsplit("/", 1)[1] for r in self.server.requests if r.method == "PUT"]
        self.assertEqual(puts, list(TABLES))
        self.assertEqual(
            self.uploads("versions")[0]["state"],
            {"lifecycle": "proposed", "tier": "machine", "flags": ["f"], "acl": {"allow": ["public"]}},
        )
        self.assertEqual(self.uploads("passages"), [{"version": {"ref": "~v1"}, "seq": 0, "byte_start": 0, "byte_len": 5}])
        self.assertEqual(
            self.uploads("vectors"),
            [{"version": BIG_ID, "seq": 0, "space": "default", "vector": encode_vector([0.6, 0.8])}],
        )
        self.assertEqual(self.uploads("mentions")[0]["resolution"], {"node": "/n", "confidence": 9000})
        self.assertEqual(self.uploads("edges")[0]["dst_mention"], {"ref": "~m1"})
        self.assertEqual(
            self.uploads("state_changes"),
            [{"target": {"type": "version", "id": BIG_ID}, "set": {"valid_to": None, "lifecycle": "verified", "flags_set": ["x"]}, "expect_tx": 40}],
        )
        self.assertEqual(
            self.uploads("reviews"),
            [
                {"target": {"type": "version", "ref": "~v1"}, "verdict": "approve", "tier": "counsel", "note": "ok"},
                {"target": {"type": "edge", "id": 7}, "verdict": "reject"},
            ],
        )
        self.assertEqual(self.uploads("resolutions"), [{"mention": BIG_ID, "node": None, "confidence": 0}])
        self.assertEqual(self.uploads("redirects"), [{"node": "/old", "to": "/n"}, {"node": "/split", "to": None}])
        self.assertEqual(self.uploads("erasures"), [{"target": {"type": "mention", "id": 3}, "reason": "privacy", "immediate": True}])

    def test_mutate_only_members_are_refused_by_batches(self) -> None:
        b = self.batch()
        cs = b.changeset()
        cs.state_change(("version", 1), lifecycle="verified", expect_state_hash="ab")
        with self.assertRaises(InvalidRequestError) as cm:
            b.add_changeset(cs)
        self.assertEqual(cm.exception.param, "state_changes[0].expect_state_hash")
        self.assertEqual(b.pending_rows, 0)

    def test_existing_ids_are_not_validated_locally(self) -> None:
        b = self.batch()
        cs = b.changeset()
        cs.passage(BIG_ID, seq=0, byte_start=10_000, byte_len=50)
        cs.mention({"id": 5}, byte_start=3, byte_len=4, surface="abcd", source="u")
        b.add_changeset(cs)
        self.assertEqual(b.pending_rows, 2)

    def test_commit_is_idempotent(self) -> None:
        b = self.batch()
        cs = b.changeset()
        cs.node("/n", kind="k")
        b.add_changeset(cs)
        first = b.commit()
        n = len(self.server.requests)
        self.assertIs(b.commit(), first)
        self.assertEqual(len(self.server.requests), n)
        late = b.changeset()
        late.node("/m", kind="k")
        with self.assertRaises(NormaError):
            b.add_changeset(late)

    def test_large_tables_are_split(self) -> None:
        b = self.batch()
        cs = b.changeset()
        for i in range(20):
            cs.node(f"/n/{i}", kind="k")
        b.add_changeset(cs)
        with mock.patch("normadb.batch.MAX_UPLOAD_BYTES", 200):
            b.flush()
        puts = self.server.find("PUT", f"{P}/{BATCH}/records/nodes")
        self.assertGreater(len(puts), 1)
        self.assertTrue(all(len(p.body) <= 200 for p in puts))
        self.assertEqual([r["uri"] for r in self.uploads("nodes")], [f"/n/{i}" for i in range(20)])
        self.assertEqual(b.pending_rows, 0)

    def test_attach_to_existing_batch(self) -> None:
        b = self.batch(batch_id="01JEXISTING")
        self.server.route("POST", P + "/01JEXISTING/commit", Reply(200, {"batch_id": "01JEXISTING", "state": "committed", "tx": 9, "assigned": {}}))
        st = b.commit()
        self.assertEqual(st.tx, 9)
        self.assertEqual(self.server.find("POST", P), [])

    def test_status_reads_the_batch(self) -> None:
        b = self.batch()
        self.assertEqual(b.open(), BATCH)
        st = b.status()
        self.assertEqual(st.state, "building")
        self.assertIs(b.last_status, st)
        self.assertEqual(self.server.calls()[-1], ("GET", f"{P}/{BATCH}"))

    def test_async_session_commits_on_exit(self) -> None:
        async def go() -> Any:
            client = self.async_client()
            async with client.database("ny-law").batch(producer="p") as b:
                b.poll_interval = 0.01
                cs = b.changeset()
                cs.node("/us/ny/lab/s201", kind="k")
                b.add_changeset(cs)
            return b

        b = asyncio.run(go())
        self.assertEqual(b.state, "committed")
        self.assertEqual(b.result.node("/us/ny/lab/s201"), 8812)
        self.assertEqual(self.uploads("nodes"), [{"uri": "/us/ny/lab/s201", "kind": "k"}])


class SpanValidation(BatchServerMixin):
    def setUp(self) -> None:
        super().setUp()
        self.b = self.batch()
        self.cs = self.b.changeset()

    def test_out_of_range(self) -> None:
        v = version(self.cs, "/a", "hello")
        self.cs.passage(v, seq=0, byte_start=0, byte_len=5)
        self.cs.passage(v, seq=1, byte_start=5, byte_len=0)
        with self.assertRaisesRegex(InvariantViolationError, "exceed") as cm:
            self.cs.passage(v, seq=2, byte_start=3, byte_len=3)
        self.assertEqual(cm.exception.rule, "K4")
        self.assertEqual(cm.exception.code, "invariant_violation")
        self.assertEqual(cm.exception.param, "passages[2]")
        self.assertIsNone(cm.exception.status)
        with self.assertRaises(InvalidRequestError) as bad:
            self.cs.passage(v, seq=3, byte_start=-1, byte_len=2)
        self.assertEqual(bad.exception.param, "passages[2].byte_start")

    def test_arabic_mid_character(self) -> None:
        v = version(self.cs, "/a", ARABIC, variant="ar")
        data = ARABIC.encode()
        self.assertEqual(data[0] & 0xE0, 0xC0)
        self.cs.passage(v, seq=0, byte_start=0, byte_len=2)
        with self.assertRaisesRegex(InvariantViolationError, "bytes 1..3 split a UTF-8 character"):
            self.cs.passage(v, seq=1, byte_start=1, byte_len=2)
        with self.assertRaisesRegex(InvariantViolationError, "bytes 0..3 split a UTF-8 character"):
            self.cs.passage(v, seq=1, byte_start=0, byte_len=3)
        with self.assertRaises(InvariantViolationError):
            self.cs.mention(v, byte_start=0, byte_len=1, surface="ا", source="u")

    def test_emoji_mid_character(self) -> None:
        v = version(self.cs, "/a", EMOJI)
        data = EMOJI.encode()
        start = data.index("📜".encode())
        self.cs.mention(v, byte_start=start, byte_len=4, surface="📜", source="u")
        for cut in (1, 2, 3):
            with self.subTest(cut=cut), self.assertRaises(InvariantViolationError):
                self.cs.mention(v, byte_start=start, byte_len=cut, surface="x", source="u")
            with self.subTest(start_cut=cut), self.assertRaises(InvariantViolationError):
                self.cs.passage(v, seq=0, byte_start=start + cut, byte_len=1)
        judge = data.index("👩‍⚖️".encode())
        self.cs.passage(v, seq=1, byte_start=judge, byte_len=len("👩‍⚖️".encode()))

    def test_evidence_and_target_span_validated(self) -> None:
        v = version(self.cs, "/a", ARABIC)
        with self.assertRaises(InvariantViolationError) as cm:
            version(self.cs, "/b", "x", evidence=[{"version": v, "byte_start": 1, "byte_len": 2}])
        self.assertEqual(cm.exception.param, "versions[1].evidence[0]")
        with self.assertRaises(InvariantViolationError):
            self.cs.edge("cites", "/b", "/a", evidence=(v, 0, 1), tier="t", source="u")
        with self.assertRaises(InvariantViolationError):
            self.cs.edge("cites", "/b", "/a", target_span={"version": "~v1", "byte_start": 0, "byte_len": 10_000},
                         tier="t", source="u")
        self.cs.edge("cites", "/b", "/a", target_span={"version": "~v1", "byte_start": 0, "byte_len": 2}, tier="t", source="u")

    def test_inline_passages_validated_too(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            version(self.cs, "/a", EMOJI, passages=[{"byte_start": 0, "byte_len": 6}, {"byte_start": 9, "byte_len": 2}])
        self.assertEqual(cm.exception.param, "versions[0].passages[1]")
        self.assertEqual(self.cs.rows("versions"), [])

    def test_failed_add_leaves_batch_unchanged(self) -> None:
        v = version(self.cs, "/a", "abc")
        with self.assertRaises(InvariantViolationError):
            self.cs.passage(v, seq=0, byte_start=0, byte_len=99)
        with self.assertRaises(InvariantViolationError):
            version(self.cs, "/a", "x", evidence=[(LocalRef("version", "vbad"), 0, 99)], ref="vbad")
        self.assertEqual(len(self.cs), 1)
        self.b.add_changeset(self.cs)
        self.assertEqual(self.b.pending_rows, 1)
        self.assertEqual(version(self.cs, "/a", "x", ref="vbad").ref, "vbad")
        self.assertEqual(version(self.cs, "/a", "y").ref, "~v2")

    def test_spans_into_earlier_changesets_are_left_to_the_server(self) -> None:
        v = version(self.cs, "/a", "abc")
        self.b.add_changeset(self.cs)
        later = self.b.changeset()
        later.passage(v, seq=0, byte_start=0, byte_len=99)
        self.b.add_changeset(later)
        self.assertEqual(self.b.pending_rows, 2)

    def test_void_and_edge_end_rules(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            version(self.cs, "/a", "text", void=True)
        self.assertEqual(cm.exception.rule, "K15")
        v = version(self.cs, "/a", "", void=True)
        with self.assertRaises(InvariantViolationError) as cm:
            self.cs.passage(v, seq=0, byte_start=0, byte_len=0)
        self.assertEqual(cm.exception.rule, "K15")
        with self.assertRaises(InvariantViolationError) as cm:
            self.cs.edge("cites", "/a", "/b", tier="t", source="u", end_asserted_at="2020-01-01")
        self.assertEqual(cm.exception.rule, "K14")
        with self.assertRaises(InvariantViolationError) as cm:
            self.cs.edge("cites", "/a", "/b", tier="t", source="u", valid_to="2021-01-01",
                         asserted_at="2020-06-01", end_asserted_at="2020-01-01")
        self.assertEqual(cm.exception.rule, "K14")
        self.cs.edge("cites", "/a", "/b", tier="t", source="u", valid_to="2021-01-01", end_asserted_at="2021-02-01")

    def test_other_local_checks(self) -> None:
        with self.assertRaises(InvalidRequestError):
            self.cs.passage(LocalRef("version", "~v9"), seq=0, byte_start=0, byte_len=1, vectors={"default": [float("inf")]})
        with self.assertRaises(InvalidRequestError):
            self.cs.edge("k", "/a", tier="t", source="u")
        with self.assertRaises(InvalidRequestError):
            self.cs.review(LocalRef("version", "~v1"), verdict="maybe")
        with self.assertRaises(InvalidRequestError):
            self.cs.state_change(LocalRef("version", "~v1"), lifecycle="verified")
        with self.assertRaises(InvalidRequestError):
            self.cs.state_change(("version", 1))
        with self.assertRaises(InvalidRequestError):
            version(self.cs, "/a", "\ud800")
        with self.assertRaises(InvalidRequestError):
            ChangeSet().version("/a", text="x", tier="t", source="u")
        self.assertEqual(len(self.cs), 0)


class BatchRejection(BatchServerMixin):
    final_state = "rejected"
    final_error = {
        "code": "invariant_violation",
        "message": "2 invariants failed",
        "details": [
            {"rule": "K9", "target": {"type": "version", "ref": "~v1"}, "message": "overlaps version 220101 on 2019-01-01..2020-06-30"},
            {"rule": "P2", "target": {"type": "edge", "ref": "~e1"}, "message": "kind not allowed"},
        ],
    }

    def test_rejection_raises_with_details(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            with self.batch() as b:
                cs = b.changeset()
                cs.node("/n", kind="k")
                b.add_changeset(cs)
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
        b = self.batch()
        cs = b.changeset()
        cs.state_change(("edge", 5), lifecycle="retracted", expect_tx=3)
        b.add_changeset(cs)
        with self.assertRaises(ConflictError) as cm:
            b.commit()
        self.assertEqual(cm.exception.status, 409)
        with self.assertRaises(InvalidRequestError):
            b.commit()


class BatchCommitFailure(BatchServerMixin):
    """The first commit fails ``unavailable`` and leaves the batch open; the
    second one lands."""

    def setUp(self) -> None:
        super().setUp()
        self.commits = 0
        self.server.route("POST", P + r"/(\w+)/commit", self._commit)

    def _commit(self, _rec: Any, _m: Any) -> Any:
        self.commits += 1
        self.polls = 0
        return Reply(202, {"batch_id": BATCH, "state": "queued", "error": None})

    def _status(self, rec: Any, m: Any) -> Any:
        if self.commits == 1:
            return {"batch_id": BATCH, "state": "open", "tx": None, "assigned": {}, "triggered": 0,
                    "error": {"code": "unavailable", "message": "timed out", "details": []}}
        return super()._status(rec, m)

    def staged(self, b: Any, uri: str = "/n") -> None:
        cs = b.changeset()
        cs.node(uri, kind="k")
        b.add_changeset(cs)

    def test_commit_raises_at_once_and_can_be_repeated(self) -> None:
        b = self.batch()
        self.staged(b)
        with self.assertRaises(UnavailableError) as cm:
            b.commit()
        self.assertEqual((cm.exception.status, cm.exception.message), (503, "timed out"))
        self.assertEqual(b.state, "open")
        assert b.last_status is not None
        self.assertTrue(b.last_status.commit_failed and b.last_status.done)
        with self.assertRaisesRegex(InvalidRequestError, "commit it again or discard it"):
            self.staged(b, "/late")
        self.assertEqual(b.pending_rows, 0)
        self.assertEqual(b.commit().tx, 43)
        self.assertEqual(b.state, "committed")
        self.assertEqual(len(self.uploads("nodes")), 1)

    def test_leaving_the_block_keeps_the_batch(self) -> None:
        for inside in (True, False):
            with self.subTest(inside=inside):
                self.commits = 0
                with self.assertRaises(UnavailableError):
                    with self.batch() as b:
                        self.staged(b)
                        if inside:
                            b.commit()
                self.assertEqual(self.server.find("DELETE", f"{P}/{BATCH}"), [])
                self.assertEqual(self.commits, 1)
                self.assertEqual(b.commit().tx, 43)

    def test_discard_still_works(self) -> None:
        b = self.batch()
        self.staged(b)
        with self.assertRaises(UnavailableError):
            b.commit()
        b.discard()
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"{P}/{BATCH}"))
        self.assertEqual(b.state, "discarded")


class BatchDiscardAndTimeouts(BatchServerMixin):
    def test_exception_inside_with_discards(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "extractor crashed"):
            with self.batch() as b:
                cs = b.changeset()
                cs.node("/n", kind="k")
                b.add_changeset(cs)
                b.flush()
                raise RuntimeError("extractor crashed")
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"{P}/{BATCH}"))
        self.assertEqual(self.server.find("POST", f"{P}/{BATCH}/commit"), [])
        self.assertEqual(b.state, "discarded")

    def test_exception_before_open_sends_nothing(self) -> None:
        with self.assertRaises(KeyError):
            with self.batch() as b:
                cs = b.changeset()
                cs.node("/n", kind="k")
                b.add_changeset(cs)
                raise KeyError("x")
        self.assertEqual(self.server.requests, [])
        self.assertEqual(b.state, "discarded")
        self.assertEqual(b.pending_rows, 0)

    def test_validation_error_inside_with_discards(self) -> None:
        with self.assertRaises(InvariantViolationError):
            with self.batch() as b:
                b.open()
                cs = b.changeset()
                v = version(cs, "/a", ARABIC)
                cs.passage(v, seq=0, byte_start=1, byte_len=1)
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"{P}/{BATCH}"))

    def test_discard_failure_does_not_mask_original(self) -> None:
        self.server.route("DELETE", P + r"/(\w+)", Reply(500, {"error": {"code": "corrupt", "message": "x"}}))
        with self.assertRaisesRegex(ValueError, "original"):
            with self.batch() as b:
                b.open()
                raise ValueError("original")

    def test_built_batch_is_not_committed_on_exit(self) -> None:
        self.server.route("POST", P + r"/(\w+)/build", Reply(200, {"batch_id": BATCH, "state": "built"}))
        with self.batch() as b:
            b.build()
        self.assertEqual(self.server.find("POST", f"{P}/{BATCH}/commit"), [])
        self.assertIsNone(b.result)

    def test_poll_timeout(self) -> None:
        self.server.route("GET", P + r"/(\w+)", {"batch_id": BATCH, "state": "building"})
        b = self.batch(poll_timeout=0.05)
        cs = b.changeset()
        cs.node("/n", kind="k")
        b.add_changeset(cs)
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
        with self.batch() as b:
            cs = b.changeset()
            cs.node("/n", kind="k")
            b.add_changeset(cs)
            b.build()
            view = self.db.with_overlay(b)
            pack = view.query("x")
        self.assertEqual(self.last().json["overlay"], BATCH)
        self.assertEqual(view.context.overlay, BATCH)
        self.assertEqual(self.db.with_overlay(BATCH).context.overlay, BATCH)
        self.assertEqual(pack.replay.level, "overlay")
        self.assertEqual(pack.context.overlay, BATCH)
        self.assertEqual(b.state, "built")
        self.assertEqual(self.server.find("POST", f"{P}/{BATCH}/commit"), [])
        with self.assertRaises(InvalidRequestError):
            self.db.with_overlay(self.batch())
        self.assertFalse(hasattr(view, "mutate"))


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

    setattr(pa, "Table", Table)
    setattr(pa, "RecordBatch", _FakeRecordBatch)
    setattr(pa, "BufferOutputStream", BufferOutputStream)
    setattr(pq, "write_table", write_table)
    setattr(pa, "parquet", pq)
    return pa, pq


class ArrowUpload(BatchServerMixin):
    def setUp(self) -> None:
        super().setUp()
        self._saved = {k: sys.modules.get(k) for k in ("pyarrow", "pyarrow.parquet")}
        pa, pq = _fake_pyarrow()
        sys.modules["pyarrow"], sys.modules["pyarrow.parquet"] = pa, pq
        self.pa: Any = pa
        self.addCleanup(self._restore)

    def _restore(self) -> None:
        for k, v in self._saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    def test_upload_table_as_parquet(self) -> None:
        b = self.batch()
        cs = b.changeset()
        version(cs, "/a", "first")
        b.add_changeset(cs)
        table = self.pa.Table([{"ref": "va", "node": "/a", "text": ARABIC, "source": {"uri": "u", "producer": "p"}, "state": {"tier": "t"}}])
        b.upload_table("versions", table)
        puts = self.server.find("PUT", f"{P}/{BATCH}/records/versions")
        self.assertEqual([r.headers["content-type"] for r in puts], ["application/x-ndjson", "application/vnd.apache.parquet"])
        self.assertTrue(puts[1].body.startswith(b"PAR1"))
        self.assertIn(ARABIC.encode(), puts[1].body.decode("utf-8").encode())
        self.assertEqual(b.pending_rows, 0)

    def test_record_batch_is_wrapped_and_other_objects_refused(self) -> None:
        b = self.batch()
        b.upload_table("passages", self.pa.RecordBatch([{"version": {"id": 1}, "seq": 0, "byte_start": 0, "byte_len": 1}]))
        puts = self.server.find("PUT", f"{P}/{BATCH}/records/passages")
        self.assertEqual([r.headers["content-type"] for r in puts], ["application/vnd.apache.parquet"])
        with self.assertRaises(InvalidRequestError):
            b.upload_table("passages", object())

    def test_bytes_upload_needs_content_type(self) -> None:
        b = self.batch()
        with self.assertRaises(InvalidRequestError):
            b.upload_table("nodes", b"{}")
        b.upload_table("nodes", b'{"uri":"/n","kind":"k"}\n', content_type="application/x-ndjson")
        self.assertEqual(self.uploads("nodes"), [{"uri": "/n", "kind": "k"}])
        with self.assertRaises(InvalidRequestError):
            b.upload_table("bogus", b"", content_type="application/x-ndjson")


class ArrowMissing(unittest.TestCase):
    def test_clear_import_error(self) -> None:
        saved = {k: sys.modules.get(k) for k in ("pyarrow", "pyarrow.parquet")}
        sys.modules["pyarrow"] = None
        try:
            db = NormaClient("http://127.0.0.1:1", max_retries=0).database("d")
            b = db.batch(producer="p")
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
