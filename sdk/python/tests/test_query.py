"""Query request building, EvidencePack parsing, audit records and replay."""

from __future__ import annotations

import unittest

from _support import BIG_ID, Reply, ServerTestCase, evidence_pack

import normadb
from normadb import AuditRecord, InvalidRequestError, ReplayUnavailableError


class QueryRequestBuilding(ServerTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.server.route("POST", "/v1/db/ny-law/query", evidence_pack())

    def sent(self) -> dict:
        return self.last().json

    def test_reference_example_shape(self) -> None:
        self.db.at(tx=42, lifecycle="verified", min_tier="reviewed").query(
            "termination without notice",
            vectors={"default": [0.013, -0.021]},
            as_of="2024-03-01",
            filter={"scope": ["us/ny"], "kinds": "holding", "facets": {"issuer": "legislature"}},
            top_k=10,
            max_tokens=6000,
        )
        self.assertEqual(
            self.sent(),
            {
                "tx": 42,
                "as_of": "2024-03-01",
                "lifecycle": ["verified"],
                "min_tier": "reviewed",
                "query": {"text": "termination without notice", "vectors": {"default": [0.013, -0.021]}},
                "filter": {"scope": ["us/ny"], "kinds": ["holding"], "facets": {"issuer": ["legislature"]}},
                "retrieval": {"top_k": 10},
                "budget": {"max_tokens": 6000},
            },
        )

    def test_flat_shorthands_merge_into_nested_knobs(self) -> None:
        self.db.query("x", vector=[0.5, 0.25], scope="us/ny", top_k=5, max_bytes=900)
        self.assertEqual(
            self.sent(),
            {
                "query": {"text": "x", "vectors": {"default": [0.5, 0.25]}},
                "filter": {"scope": ["us/ny"]},
                "retrieval": {"top_k": 5},
                "budget": {"max_bytes": 900},
            },
        )
        self.db.query(vector=[1.0], vectors={"other": [2.0]})
        self.assertEqual(self.sent()["query"], {"vectors": {"other": [2.0], "default": [1.0]}})
        self.db.query("x", top_k=5, retrieval={"top_k": 5, "candidates": 50})
        self.assertEqual(self.sent()["retrieval"], {"top_k": 5, "candidates": 50})
        conflicts = [
            dict(top_k=5, retrieval={"top_k": 6}),
            dict(scope="us/ny", filter={"scope": ["us/ca"]}),
            dict(max_tokens=10, budget={"max_tokens": 20}),
            dict(vector=[1.0], vectors={"default": [2.0]}),
        ]
        for kw in conflicts:
            with self.subTest(kw=kw), self.assertRaises(InvalidRequestError):
                self.db.query("x", **kw)

    def test_phrase(self) -> None:
        self.db.query(phrase="minimum wage", lang="en", top_k=3)
        self.assertEqual(
            self.sent(),
            {"query": {"phrase": "minimum wage", "lang": "en"}, "retrieval": {"top_k": 3}},
        )
        self.db.query(phrase="minimum wage", vector=[0.5])
        self.assertEqual(self.sent()["query"], {"phrase": "minimum wage", "vectors": {"default": [0.5]}})

    def test_defaults_leave_server_defaults(self) -> None:
        self.db.query("x")
        self.assertEqual(self.sent(), {"query": {"text": "x"}})

    def test_closure_variants(self) -> None:
        self.db.query("x")
        self.assertNotIn("closure", self.sent())
        self.db.query("x", closure=None)
        self.assertIsNone(self.sent()["closure"])
        self.db.query("x", closure="strict")
        self.assertEqual(self.sent()["closure"], {"profile": "strict"})

    def test_optional_members(self) -> None:
        self.db.at(labels=["public"]).query(
            "x",
            lang="en",
            retrieval={"nprobe": 16, "vector_mode": "exact"},
            budget={"max_bytes": 100, "bytes_per_token_milli": 3500},
            explain=True,
        )
        req = self.sent()
        self.assertEqual(req["query"]["lang"], "en")
        self.assertEqual(req["labels"], ["public"])
        self.assertEqual(req["retrieval"], {"nprobe": 16, "vector_mode": "exact"})
        self.assertEqual(req["budget"], {"max_bytes": 100, "bytes_per_token_milli": 3500})
        self.assertIs(req["explain"], True)

    def test_validation(self) -> None:
        bad = [
            dict(),
            dict(text="x", top_k=0),
            dict(text="x", top_k=101),
            dict(text="x", filter={"scopes": ["typo"]}),
            dict(vectors={"default": [float("nan")]}),
            dict(vector=[]),
            dict(text="x", as_of="2024-3-1"),
            dict(text="x", assertion_cutoff="soon"),
            dict(text="x", phrase="x y"),
            dict(phrase=""),
        ]
        for kw in bad:
            with self.subTest(kw=kw), self.assertRaises(InvalidRequestError) as cm:
                self.db.query(**kw)
            self.assertIsNone(cm.exception.status)
        self.assertEqual(self.server.requests, [])


class QueryAndReplay(ServerTestCase):
    def test_query_parses_pack_and_audit_record_replays(self) -> None:
        pack_body = evidence_pack(result_sha256="ab" * 32, token="tok-123")
        self.server.route("POST", "/v1/db/ny-law/query", Reply(body=pack_body, tx=42))

        def replay(rec, _m):
            body = rec.json
            ok = body["expect_result_sha256"] == pack_body["result_sha256"]
            return dict(pack_body, match=ok)

        self.server.route("POST", "/v1/db/ny-law/replay", replay)

        pack = self.db.query(
            "termination without notice",
            vectors={"default": [0.5, -0.25]},
            as_of="2024-03-01",
            filter={"scope": ["us/ny"]},
            top_k=10,
            max_tokens=6000,
        )
        sent = self.server.find("POST", "/v1/db/ny-law/query")[0].json
        self.assertEqual(sent["query"], {"text": "termination without notice", "vectors": {"default": [0.5, -0.25]}})
        self.assertEqual(sent["budget"], {"max_tokens": 6000})

        self.assertEqual(pack.normadb, "0.1")
        self.assertEqual(pack.context.tx, 42)
        self.assertEqual(pack.tx, 42)
        self.assertEqual(pack.context.pack.id, "legal")
        self.assertEqual(pack.replay.level, "exact")
        self.assertEqual(pack.replay.token, "tok-123")
        self.assertEqual(pack.budget.used_bytes, 1232)
        self.assertEqual(pack.result_sha256, "ab" * 32)
        self.assertEqual(pack.request_sha256, "ff" * 32)
        item = pack.items[0]
        self.assertEqual(item.node.uri, "/us/ny/lab/s201")
        self.assertTrue(item.verification_required)
        self.assertEqual(item.version.version_id, BIG_ID)
        self.assertIsNone(item.version.valid_to)
        self.assertEqual(item.version.source.locator, "p. 14")
        self.assertEqual(item.passages[0].span.byte_len, 612)
        self.assertEqual(item.scores.channels["lexical"].score, 51234567890)
        self.assertEqual(item.treatment[0].edge_id, BIG_ID + 1)
        self.assertEqual(item.treatment[0].from_.uri, "/us/ny/ca/2023/45")
        assert item.treatment[0].excerpt is not None
        self.assertEqual(item.treatment[0].excerpt.span.byte_start, 9040)
        self.assertEqual(item.closure[0].via, [650012, 650990])
        attached = pack.attached_by_ref("a1")
        assert attached is not None
        self.assertEqual(attached.excerpt.mode, "target_span")
        self.assertIsNone(pack.explain)
        self.assertTrue(pack.has_warnings)
        self.assertTrue(pack.needs_verification)
        self.assertFalse(pack.has_omissions)
        self.assertTrue(pack.contains("/us/ny/lab/s201"))
        self.assertTrue(pack.contains("/us/ny/lab/s201", BIG_ID))
        self.assertFalse(pack.contains("/us/ny/lab/s201", 1))
        self.assertTrue(pack.contains("/us/ny/lab/s190", 220101))

        raw = self.db.with_raw_response.query("termination without notice")
        self.assertEqual(raw.tx, 42)
        self.assertTrue(raw.request_id and raw.request_id.startswith("req-"))
        self.assertEqual(raw.data.result_sha256, "ab" * 32)

        record = pack.audit_record()
        self.assertEqual(record.request, sent)
        self.assertEqual(record.token, "tok-123")
        self.assertEqual(record.result_sha256, "ab" * 32)
        record.request["query"]["text"] = "mutated"
        self.assertEqual(pack.audit_record().request, sent)
        record = pack.audit_record()

        restored = AuditRecord.from_json(record.to_json())
        self.assertEqual(restored, record)

        result = self.db.replay(restored)
        self.assertTrue(result.match)
        self.assertEqual(result.pack.result_sha256, "ab" * 32)
        self.assertEqual(result.pack.request, sent)
        self.assertEqual(
            self.server.find("POST", "/v1/db/ny-law/replay")[0].json,
            {"request": sent, "token": "tok-123", "expect_result_sha256": "ab" * 32},
        )
        self.assertTrue(self.db.at(tx=1).replay(pack).match)
        self.assertEqual(self.last().json["request"], sent)

    def test_replay_mismatch_and_labels(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/replay", dict(evidence_pack(result_sha256="00" * 32), match=False))
        rec = AuditRecord(request={"tx": 42, "as_of": "2024-03-01", "query": {"text": "x"}}, token="t", result_sha256="11" * 32)
        res = self.db.replay(rec, labels=["public", "group:litigation"])
        self.assertFalse(res.match)
        self.assertEqual(
            self.last().json,
            {"request": rec.request, "token": "t", "labels": ["public", "group:litigation"], "expect_result_sha256": "11" * 32},
        )
        with self.assertRaises(InvalidRequestError):
            self.db.replay(AuditRecord(request=rec.request, token="", result_sha256=""))
        with self.assertRaises(InvalidRequestError):
            self.db.replay(rec.request)

    def test_replay_match_is_none_without_expected_hash(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/replay", evidence_pack(result_sha256="22" * 32))
        rec = AuditRecord(request={"query": {"text": "x"}}, token="t", result_sha256="")
        res = self.db.replay(rec)
        self.assertIsNone(res.match)
        self.assertNotIn("expect_result_sha256", self.last().json)

    def test_replay_unavailable(self) -> None:
        self.server.route(
            "POST", "/v1/db/ny-law/replay", Reply(410, {"error": {"code": "replay_unavailable", "message": "gone"}})
        )
        with self.assertRaises(ReplayUnavailableError):
            self.db.replay(AuditRecord(request={}, token="t", result_sha256="x"))

    def test_explain_inside_the_pack(self) -> None:
        explain = {"segments_total": 3, "segments_pruned": 1, "candidates_per_channel": {"lexical": 200}}
        self.server.route("POST", "/v1/db/ny-law/query", dict(evidence_pack(), explain=explain))
        pack = self.db.query("x", explain=True)
        self.assertEqual(pack.explain, explain)
        self.assertTrue(self.last().json["explain"])
        self.assertEqual(pack.items[0].rank, 1)

    def test_overlay_accepts_batch(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/query", evidence_pack())
        b = self.db.batch(producer="p", batch_id="01JOVERLAY")
        self.db.with_overlay(b).query("x")
        self.assertEqual(self.last().json["overlay"], "01JOVERLAY")
        self.db.with_overlay("01JOTHER").query("x")
        self.assertEqual(self.last().json["overlay"], "01JOTHER")
        with self.assertRaises(InvalidRequestError):
            self.db.with_overlay(self.db.batch(producer="p"))


class ModelTolerance(unittest.TestCase):
    def test_unknown_members_ignored_and_raw_kept(self) -> None:
        body = evidence_pack()
        body["new_top_level"] = {"x": 1}
        pack = normadb.EvidencePack.from_dict(body)
        self.assertEqual(pack.raw["new_top_level"], {"x": 1})
        self.assertEqual(pack.items[0].text, "An employer…")
        self.assertEqual(pack.request, {})


if __name__ == "__main__":
    unittest.main()
