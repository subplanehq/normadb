"""Query request building, EvidencePack parsing, audit records and replay."""

from __future__ import annotations

import unittest

from _support import BIG_ID, Reply, ServerTestCase, evidence_pack

import normadb
from normadb import AuditRecord, NormaValidationError, ReplayUnavailableError, build_query_request


class QueryRequestBuilding(unittest.TestCase):
    def test_spec_example_shape(self) -> None:
        req = build_query_request(
            text="termination without notice",
            vectors={"default": [0.013, -0.021]},
            as_of="2024-03-01",
            filter={"scope": ["us/ny"], "kinds": "holding", "facets": {"issuer": "legislature"}},
            top_k=10,
            max_tokens=6000,
            tx=42,
            lifecycle="verified",
            min_tier="reviewed",
        )
        self.assertEqual(
            req,
            {
                "tx": 42,
                "as_of": "2024-03-01",
                "lifecycle": ["verified"],
                "min_tier": "reviewed",
                "query": {"text": "termination without notice", "vectors": {"default": [0.013, -0.021]}},
                "filter": {"scope": ["us/ny"], "kinds": ["holding"], "facets": {"issuer": ["legislature"]}},
                "retrieval": {
                    "top_k": 10,
                    "candidates": 200,
                    "vector_mode": "auto",
                    "passages_per_version": 3,
                    "collapse_variants": True,
                },
                "budget": {"max_tokens": 6000},
            },
        )

    def test_closure_variants(self) -> None:
        self.assertNotIn("closure", build_query_request(text="x"))
        self.assertIsNone(build_query_request(text="x", closure=None)["closure"])
        self.assertEqual(build_query_request(text="x", closure="strict")["closure"], {"profile": "strict"})

    def test_optional_members(self) -> None:
        req = build_query_request(
            text="x", lang="en", labels=["public"], overlay="01JB", nprobe=16, max_bytes=100, bytes_per_token_milli=3500, explain=True
        )
        self.assertEqual(req["query"]["lang"], "en")
        self.assertEqual(req["labels"], ["public"])
        self.assertEqual(req["overlay"], "01JB")
        self.assertEqual(req["retrieval"]["nprobe"], 16)
        self.assertEqual(req["budget"], {"max_bytes": 100, "bytes_per_token_milli": 3500})
        self.assertIs(req["explain"], True)

    def test_validation(self) -> None:
        bad = [
            dict(),
            dict(text="x", top_k=0),
            dict(text="x", top_k=101),
            dict(text="x", top_k=10, candidates=5),
            dict(text="x", candidates=2001),
            dict(text="x", vector_mode="ivf"),
            dict(text="x", filter={"scopes": ["typo"]}),
            dict(vectors={"default": [float("nan")]}),
        ]
        for kw in bad:
            with self.subTest(kw=kw), self.assertRaises(NormaValidationError):
                build_query_request(**kw)


class QueryAndReplay(ServerTestCase):
    def test_query_parses_pack_and_audit_record_replays(self) -> None:
        pack_body = evidence_pack(result_sha256="ab" * 32, token="tok-123")
        self.server.route("POST", "/v1/db/ny-law/query", Reply(body=pack_body, tx=42))

        def replay(rec, _m):
            body = rec.json
            ok = body["expect_result_sha256"] == pack_body["result_sha256"]
            return {"pack": pack_body, "match": ok}

        self.server.route("POST", "/v1/db/ny-law/replay", replay)

        pack = self.db.query(
            text="termination without notice",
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
        assert pack.meta is not None
        self.assertEqual(pack.meta.tx, 42)

        record = pack.audit_record()
        self.assertEqual(record.request, sent)
        self.assertEqual(record.token, "tok-123")
        self.assertEqual(record.result_sha256, "ab" * 32)

        restored = AuditRecord.from_json(record.to_json())
        self.assertEqual(restored, record)

        result = self.db.replay(restored)
        self.assertTrue(result.match)
        self.assertEqual(result.pack.result_sha256, "ab" * 32)
        self.assertEqual(
            self.server.find("POST", "/v1/db/ny-law/replay")[0].json,
            {"request": sent, "token": "tok-123", "expect_result_sha256": "ab" * 32},
        )

    def test_replay_mismatch_and_explicit_args(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/replay", {"pack": evidence_pack(result_sha256="00" * 32), "match": False})
        req = build_query_request(text="x", tx=42, as_of="2024-03-01")
        res = self.db.replay(req, token="t", labels=["public", "group:litigation"], expect_result_sha256="11" * 32)
        self.assertFalse(res.match)
        self.assertEqual(
            self.last().json,
            {"request": req, "token": "t", "labels": ["public", "group:litigation"], "expect_result_sha256": "11" * 32},
        )
        with self.assertRaises(NormaValidationError):
            self.db.replay(req)

    def test_replay_match_computed_when_server_omits_it(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/replay", evidence_pack(result_sha256="22" * 32))
        rec = AuditRecord(request={"query": {"text": "x"}}, token="t", result_sha256="22" * 32)
        self.assertTrue(self.db.replay(rec).match)

    def test_replay_unavailable(self) -> None:
        self.server.route(
            "POST", "/v1/db/ny-law/replay", Reply(410, {"error": {"code": "replay_unavailable", "message": "gone"}})
        )
        with self.assertRaises(ReplayUnavailableError):
            self.db.replay(AuditRecord(request={}, token="t", result_sha256="x"))

    def test_explain_wrapped_response(self) -> None:
        explain = {"segments_total": 3, "segments_pruned": 1, "candidates_per_channel": {"lexical": 200}}
        self.server.route("POST", "/v1/db/ny-law/query", {"pack": evidence_pack(), "explain": explain})
        pack = self.db.query(text="x", explain=True)
        self.assertEqual(pack.explain, explain)
        self.assertTrue(self.last().json["explain"])
        self.assertEqual(pack.items[0].rank, 1)

    def test_overlay_accepts_batch(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/query", evidence_pack())
        b = self.db.batch(producer="p", batch_id="01JOVERLAY")
        self.db.query(text="x", overlay=b)
        self.assertEqual(self.last().json["overlay"], "01JOVERLAY")


class ModelTolerance(unittest.TestCase):
    def test_unknown_members_ignored_and_raw_kept(self) -> None:
        body = evidence_pack()
        body["new_top_level"] = {"x": 1}
        pack = normadb.EvidencePack.from_dict(body)
        self.assertEqual(pack.raw["new_top_level"], {"x": 1})
        self.assertEqual(pack.items[0].text, "An employer…")


if __name__ == "__main__":
    unittest.main()
