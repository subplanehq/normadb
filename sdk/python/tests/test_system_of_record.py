from __future__ import annotations

import json
import unittest
from typing import Any

from _support import BIG_ID, Reply, ServerTestCase, context, node, version

from normadb import (
    ConflictError,
    decode_vector,
    encode_vector,
    InvalidRequestError,
    MutationOutcome,
    NormaValidationError,
    NotFoundError,
    SyncOutcome,
)

HASH_A = "a1" * 32
HASH_B = "b2" * 32


def outcome(**extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "tx": 77,
        "manifest_sha256": "aa" * 32,
        "batch_id": "b-77",
        "kind": "mutate",
        "idempotent_replay": False,
        "assigned": {"nodes": {"/us/ny/lab/s201": BIG_ID - 1}, "versions": {"v1": BIG_ID}, "edges": {"e1": BIG_ID + 1}, "mentions": {}},
        "state_hashes": {"versions": {str(BIG_ID): HASH_A}, "edges": {str(BIG_ID + 1): HASH_B}},
        "triggered": 0,
    }
    body.update(extra)
    return body


class DatabaseLifecycle(ServerTestCase):
    def test_create_with_start_committer(self) -> None:
        self.server.route("POST", "/v1/databases", Reply(201, {"name": "ny-law", "tx": 1, "committer_active": True}))
        db = self.client.create_database("ny-law", "[pack]", start_committer=True)
        self.assertEqual(self.last().json, {"name": "ny-law", "pack_toml": "[pack]", "start_committer": True})
        self.assertTrue(db.created["committer_active"])

    def test_list_and_paginate(self) -> None:
        pages = {
            None: {"databases": [{"name": "a", "open": True, "committer_active": True, "configured": True, "known": True}], "next_cursor": "a"},
            "a": {"databases": [{"name": "b", "open": False, "known": True}], "next_cursor": None},
        }

        def handler(rec: Any, _m: Any) -> Any:
            cur = rec.query.get("cursor", [None])[0]
            return pages[cur]

        self.server.route("GET", "/v1/databases", handler)
        page = self.client.list_databases(prefix="a", limit=1, scan_root=True)
        self.assertEqual(self.last().query, {"prefix": ["a"], "limit": ["1"], "scan_root": ["true"]})
        self.assertEqual(page.next_cursor, "a")
        self.assertTrue(page.databases[0].committer_active)
        names = [d.name for d in self.client.list_all_databases()]
        self.assertEqual(names, ["a", "b"])
        self.assertEqual(self.last().query, {"cursor": ["a"]})

    def test_get_delete_mount_unmount(self) -> None:
        self.server.route(
            "GET",
            "/v1/databases/ny-law",
            {"database": "ny-law", "db_id": "d", "tx": 9, "open": True, "wal_entries": 3, "segments": 2, "pack": {"id": "legal"}, "settings": {}},
        )
        info = self.client.get_database("ny-law")
        self.assertEqual((info.database, info.tx, info.wal_entries, info.pack["id"]), ("ny-law", 9, 3, "legal"))

        self.server.route(
            "DELETE",
            "/v1/databases/ny-law",
            {"database": "ny-law", "deleted": True, "data_deleted": True, "lease_released": True, "objects_deleted": 12, "resumed": False},
        )
        gone = self.client.delete_database("ny-law", delete_data=True)
        self.assertEqual(self.last().json, {"confirm_database": "ny-law", "delete_data": True})
        self.assertEqual(gone.objects_deleted, 12)

        self.server.route(
            "POST",
            "/v1/databases/ny-law/mount",
            {"database": "ny-law", "mounted": True, "already_mounted": False, "db_id": "d", "tx": 9, "manifest_sha256": "aa"},
        )
        m = self.client.mount_database("ny-law", "file:///srv/ny-law", cache_ring_blocks=64, max_cached_commits=4)
        self.assertEqual(self.last().json, {"storage": "file:///srv/ny-law", "cache_ring_blocks": 64, "max_cached_commits": 4})
        self.assertTrue(m.mounted)
        self.assertFalse(m.already_mounted)
        with self.assertRaises(NormaValidationError):
            self.client.mount_database("ny-law", "")

        self.server.route("POST", "/v1/databases/ny-law/unmount", {"database": "ny-law", "unmounted": True, "lease_released": True})
        u = self.client.unmount_database("ny-law")
        self.assertEqual(self.last().json, {})
        self.assertTrue(u.unmounted and u.lease_released)

    def test_unmount_not_found_propagates(self) -> None:
        self.server.route("POST", "/v1/databases/nope/unmount", Reply(404, {"error": {"code": "not_found", "message": "not mounted"}}))
        with self.assertRaises(NotFoundError):
            self.client.unmount_database("nope")


class InteractiveMutations(ServerTestCase):
    def test_mutate_sends_key_and_parses_big_ids(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome())
        req = {
            "nodes": [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny"}],
            "versions": [
                {
                    "ref": "v1",
                    "node": "/us/ny/lab/s201",
                    "text": "Text.",
                    "source": {"uri": "u", "producer": "p"},
                    "state": {"tier": "machine"},
                    "passages": [{"vectors": {}}],
                }
            ],
            "expected_head_tx": BIG_ID,
        }
        out = self.db.mutate(req, idempotency_key="ed-7f3a")
        rec = self.last()
        self.assertEqual(rec.headers["idempotency-key"], "ed-7f3a")
        self.assertEqual(rec.json, req)
        self.assertIn(f'"expected_head_tx":{BIG_ID}', rec.body.decode("utf-8"))
        self.assertIsInstance(out, MutationOutcome)
        self.assertEqual(out.tx, 77)
        self.assertEqual(out.version("v1"), BIG_ID)
        self.assertEqual(out.edge("e1"), BIG_ID + 1)
        self.assertEqual(out.node("/us/ny/lab/s201"), BIG_ID - 1)
        self.assertEqual(out.state_hashes.version(BIG_ID), HASH_A)
        self.assertEqual(out.state_hashes.edge(BIG_ID + 1), HASH_B)
        self.assertFalse(out.idempotent_replay)

    def test_body_key_becomes_header_and_mismatch_is_rejected(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome(idempotent_replay=True))
        req = {"idempotency_key": "k1", "nodes": [{"uri": "/x", "kind": "k"}]}
        out = self.db.mutate(req)
        self.assertEqual(self.last().headers["idempotency-key"], "k1")
        self.assertTrue(out.idempotent_replay)
        self.db.mutate(req, idempotency_key="k1")
        sent = len(self.server.requests)
        with self.assertRaises(NormaValidationError):
            self.db.mutate(req, idempotency_key="k2")
        with self.assertRaises(NormaValidationError):
            self.db.mutate({**req, "idempotency_key": "k1 "})
        with self.assertRaises(NormaValidationError):
            self.db.sync({"idempotency_key": " k1", "items": []})
        self.assertEqual(len(self.server.requests), sent)

    def test_local_validation_sends_nothing(self) -> None:
        for bad in ["", "tab\there", "é", "k" * 129, " k1", "k1 ", " "]:
            with self.assertRaises(NormaValidationError):
                self.db.mutate({"nodes": [{"uri": "/x", "kind": "k"}]}, idempotency_key=bad)
        with self.assertRaises(NormaValidationError):
            self.db.mutate({})
        with self.assertRaises(NormaValidationError):
            self.db.create_version({"text": "t"})
        with self.assertRaises(NormaValidationError):
            self.db.create_version({"node": {"uri": "/x", "kind": "k"}, "node_uri": "/x", "text": "t"})
        with self.assertRaises(NormaValidationError):
            self.db.submit_draft("d1", idempotency_key="")
        self.assertEqual(self.server.requests, [])
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome())
        self.db.mutate({"nodes": [{"uri": "/x", "kind": "k"}]}, idempotency_key="k" * 128)
        self.assertEqual(self.last().headers["idempotency-key"], "k" * 128)

    def test_create_version(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/versions", Reply(201, outcome(version_id=BIG_ID)))
        req = {"node_uri": "/us/ny/lab/s201", "text": "t", "source": {"uri": "u", "producer": "p"}, "state": {"tier": "machine"}}
        out = self.db.create_version(req, idempotency_key="cv-1")
        self.assertEqual(self.last().json, req)
        self.assertEqual(self.last().headers["idempotency-key"], "cv-1")
        self.assertEqual(out.version_id, BIG_ID)

    def test_state_patches_and_retractions(self) -> None:
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", outcome(kind="state"))
        self.server.route("PATCH", r"/v1/db/ny-law/edges/(\d+)/state", outcome(kind="state"))
        self.server.route("POST", r"/v1/db/ny-law/versions/(\d+)/retract", outcome(kind="state"))
        self.server.route("POST", r"/v1/db/ny-law/edges/(\d+)/retract", outcome(kind="state"))
        self.db.update_version_state(BIG_ID, {"valid_to": "2030-01-01"}, expect_state_hash=HASH_A, idempotency_key="p1")
        rec = self.last()
        self.assertEqual((rec.method, rec.path), ("PATCH", f"/v1/db/ny-law/versions/{BIG_ID}/state"))
        self.assertEqual(rec.json, {"set": {"valid_to": "2030-01-01"}, "expect_state_hash": HASH_A})
        self.assertEqual(rec.headers["idempotency-key"], "p1")
        self.db.update_edge_state(5, {"valid_to": None}, correction="typo", state_note="n", expect_tx=3, expected_head_tx=9)
        rec = self.last()
        self.assertEqual(rec.path, "/v1/db/ny-law/edges/5/state")
        self.assertEqual(
            rec.json, {"set": {"valid_to": None}, "correction": "typo", "state_note": "n", "expect_tx": 3, "expected_head_tx": 9}
        )
        self.assertNotIn("idempotency-key", rec.headers)
        self.db.retract_version(BIG_ID, note="withdrawn")
        self.assertEqual((self.last().path, self.last().json), (f"/v1/db/ny-law/versions/{BIG_ID}/retract", {"note": "withdrawn"}))
        self.db.retract_edge(6, idempotency_key="r1")
        self.assertEqual((self.last().path, self.last().json), ("/v1/db/ny-law/edges/6/retract", {}))
        self.assertEqual(self.last().headers["idempotency-key"], "r1")

    def test_conflicts_propagate(self) -> None:
        err = {"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_state_hash"}]}}
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", Reply(409, err, tx=80))
        with self.assertRaises(ConflictError) as cm:
            self.db.update_version_state(1, {"valid_to": "2030-01-01"}, expect_state_hash=HASH_A)
        self.assertEqual(cm.exception.status, 409)
        self.server.route("POST", "/v1/db/ny-law/mutate", Reply(400, {"error": {"code": "invalid_request", "message": "bad"}}))
        with self.assertRaises(InvalidRequestError):
            self.db.mutate({"nodes": [{"uri": "/x", "kind": "k"}]})

    def test_reviews_backward_compatible_and_keyed(self) -> None:
        reply = {
            "tx": 50,
            "review_ids": [1],
            "targets": [{"target_type": "version", "target_id": BIG_ID, "verified": True}],
            "kind": "reviews",
            "idempotent_replay": True,
            "state_hashes": {"versions": {str(BIG_ID): HASH_A}, "edges": {}},
            "rejected": [{"type": "edge", "id": 4}],
        }
        self.server.route("POST", "/v1/db/ny-law/reviews", reply)
        self.db.reviews([{"target": ("version", 1), "verdict": "approve"}])
        self.assertEqual(self.last().json, {"reviews": [{"target": {"type": "version", "id": 1}, "verdict": "approve"}], "apply": False})
        self.assertNotIn("idempotency-key", self.last().headers)
        out = self.db.reviews(
            [{"target": ("version", BIG_ID), "verdict": "approve", "expect_tx": 40, "expect_state_hash": HASH_A}],
            apply=True,
            idempotency_key="rv-1",
            expected_head_tx=49,
        )
        rec = self.last()
        self.assertEqual(rec.headers["idempotency-key"], "rv-1")
        self.assertEqual(
            rec.json,
            {
                "reviews": [{"target": {"type": "version", "id": BIG_ID}, "verdict": "approve", "expect_tx": 40, "expect_state_hash": HASH_A}],
                "apply": True,
                "expected_head_tx": 49,
            },
        )
        self.assertTrue(out.idempotent_replay)
        self.assertEqual(out.kind, "reviews")
        assert out.state_hashes is not None
        self.assertEqual(out.state_hashes.version(BIG_ID), HASH_A)
        self.assertEqual(out.rejected, [{"type": "edge", "id": 4}])

    def test_erase_node_targets_and_key(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/erase", {"tx": 60, "manifest_sha256": "aa", "batch_id": "e", "idempotent_replay": True})
        out = self.db.erase([("node", BIG_ID), {"type": "node_attrs", "id": 3}, ("version", 4)], reason="gdpr", idempotency_key="er-1")
        rec = self.last()
        self.assertEqual(
            rec.json,
            {
                "targets": [{"type": "node", "id": BIG_ID}, {"type": "node_attrs", "id": 3}, {"type": "version", "id": 4}],
                "reason": "gdpr",
                "immediate": False,
            },
        )
        self.assertEqual(rec.headers["idempotency-key"], "er-1")
        self.assertTrue(out.idempotent_replay)
        self.assertEqual(out.tx, 60)
        self.db.erase([("version", 4)])
        self.assertNotIn("idempotency-key", self.last().headers)
        for bad in [("node", "ref"), {"type": "node_attrs", "id": -1}, ("node", True), {"type": "node", "id": 1, "x": 2}]:
            with self.assertRaises(NormaValidationError):
                self.db.erase([bad])

    def test_lookup_exposes_state_hash(self) -> None:
        body = {"context": context(), "results": [{"node": node(), "versions": [dict(version(), state_hash=HASH_A)]}]}
        self.server.route("POST", "/v1/db/ny-law/lookup", body)
        res = self.db.lookup(uris=["/us/ny/lab/s201"])
        entry = res.results[0]
        assert entry is not None
        self.assertEqual(entry.versions[0].state_hash, HASH_A)
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": [version()]}]})
        entry = self.db.lookup(uris=["/us/ny/lab/s201"]).results[0]
        assert entry is not None
        self.assertIsNone(entry.versions[0].state_hash)


class Drafts(ServerTestCase):
    def test_draft_endpoints(self) -> None:
        payload = {"nodes": [{"uri": "/x", "kind": "statute_section", "scope": "us/ny"}]}
        summary = {"draft_id": "d1", "draft_rev": 2, "owner_principal": "alice", "acl": None, "updated_at": BIG_ID}
        self.server.route("POST", "/v1/db/ny-law/drafts", Reply(201, {"draft_id": "d1", "draft_rev": 1, "owner_principal": "alice", "updated_at": BIG_ID}))
        self.server.route("GET", "/v1/db/ny-law/drafts", {"drafts": [summary]})
        self.server.route("GET", "/v1/db/ny-law/drafts/d1", dict(summary, payload=payload))
        self.server.route("PUT", "/v1/db/ny-law/drafts/d1", summary)
        self.server.route("DELETE", "/v1/db/ny-law/drafts/d1", {"draft_id": "d1", "deleted": True})
        self.server.route(
            "POST",
            "/v1/db/ny-law/drafts/d1/preview",
            lambda rec, _m: {"normadb": "0.1", "context": context(), "items": [], "result_sha256": "ee"}
            if rec.json.get("query")
            else {"draft_id": "d1", "draft_rev": 2, "valid": True, "violations": [], "triggered": 0, "base_tx": 41, "assigned": {"nodes": {"/x": 9}}},
        )
        self.server.route("POST", "/v1/db/ny-law/drafts/d1/submit", outcome(draft_id="d1", draft_deleted=True))

        created = self.db.create_draft(payload, draft_id="d1", acl={"labels": ["internal"]})
        self.assertEqual(self.last().json, {"draft_id": "d1", "acl": {"labels": ["internal"]}, "payload": payload})
        self.assertEqual((created.draft_id, created.draft_rev, created.updated_at), ("d1", 1, BIG_ID))
        self.assertEqual([d.draft_id for d in self.db.list_drafts()], ["d1"])
        got = self.db.get_draft("d1")
        self.assertEqual(got.payload, payload)
        self.assertEqual(got.draft_rev, 2)
        saved = self.db.save_draft("d1", payload, expect_rev=1)
        self.assertEqual(self.last().json, {"expect_rev": 1, "payload": payload})
        self.assertEqual(saved.draft_rev, 2)
        preview = self.db.preview_draft("d1")
        self.assertEqual(self.last().json, {})
        self.assertTrue(preview.valid)
        self.assertEqual(preview.base_tx, 41)
        pack = self.db.preview_draft_query("d1", {"query": {"text": "wages"}})
        self.assertEqual(self.last().json, {"query": {"query": {"text": "wages"}}})
        self.assertEqual(pack.result_sha256, "ee")
        submitted = self.db.submit_draft("d1", idempotency_key="sub-1")
        rec = self.last()
        self.assertEqual(rec.json, {})
        self.assertEqual(rec.headers["idempotency-key"], "sub-1")
        self.assertEqual(submitted.draft_id, "d1")
        self.assertTrue(submitted.draft_deleted)
        self.db.submit_draft("d1")
        self.assertNotIn("idempotency-key", self.last().headers)
        self.assertTrue(self.db.delete_draft("d1").deleted)

    def test_invalid_preview_and_errors(self) -> None:
        self.server.route(
            "POST",
            "/v1/db/ny-law/drafts/d2/preview",
            {"draft_id": "d2", "draft_rev": 1, "valid": False, "code": "invariant_violation", "message": "K3", "violations": [{"rule": "K3"}]},
        )
        preview = self.db.preview_draft("d2")
        self.assertFalse(preview.valid)
        self.assertEqual(preview.code, "invariant_violation")
        self.assertEqual(preview.violations, [{"rule": "K3"}])
        self.server.route("PUT", "/v1/db/ny-law/drafts/d2", Reply(409, {"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_rev"}]}}))
        with self.assertRaises(ConflictError):
            self.db.save_draft("d2", {"nodes": []}, expect_rev=7)
        with self.assertRaises(NotFoundError):
            self.db.get_draft("missing")

    def test_draft_ids_are_percent_encoded(self) -> None:
        self.server.route("DELETE", r"/v1/db/ny-law/drafts/.*", {"draft_id": "a/b", "deleted": True})
        self.db.delete_draft("a/b")
        self.assertEqual(self.last().path, "/v1/db/ny-law/drafts/a%2Fb")


class Sync(ServerTestCase):
    def reply(self, **extra: Any) -> dict[str, Any]:
        body: dict[str, Any] = {
            "tx": 90,
            "manifest_sha256": "aa",
            "batch_id": "s-90",
            "dry_run": False,
            "idempotent_replay": False,
            "counts": {"nodes_added": 1, "versions_added": 2, "edges_unchanged": 3},
            "assigned": {"nodes": {}, "versions": {"/x#en": BIG_ID}, "edges": {}, "mentions": {}},
            "state_hashes": [{"target_type": "version", "target_id": BIG_ID, "state_hash": HASH_A}],
            "triggered": 0,
            "violations": [],
        }
        body.update(extra)
        return body

    def test_sync_and_bulk(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/sync", self.reply())
        self.server.route("POST", "/v1/db/ny-law/sync/bulk", self.reply(tx=None, dry_run=True))
        req = {
            "mode": "scoped_reconcile",
            "scope_filter": {"uri_prefix": "/us/ny/lab/"},
            "missing_policy": {"action": "retract"},
            "items": [{"uri": "/x", "kind": "statute_section", "scope": "us/ny", "variant": "en", "text": "t"}],
        }
        out = self.db.sync(req, idempotency_key="feed-1")
        rec = self.last()
        self.assertEqual(rec.json, req)
        self.assertEqual(rec.headers["idempotency-key"], "feed-1")
        self.assertIsInstance(out, SyncOutcome)
        self.assertEqual((out.counts.nodes_added, out.counts.versions_added, out.counts.edges_unchanged), (1, 2, 3))
        self.assertEqual(out.version("/x", "en"), BIG_ID)
        self.assertEqual(out.state_hashes[0].target_id, BIG_ID)
        self.assertEqual(out.state_hashes[0].state_hash, HASH_A)
        bulk = self.db.sync_bulk(dict(req, idempotency_key="feed-2", dry_run=True))
        self.assertEqual(self.last().path, "/v1/db/ny-law/sync/bulk")
        self.assertEqual(self.last().headers["idempotency-key"], "feed-2")
        self.assertTrue(bulk.dry_run)
        self.assertIsNone(bulk.tx)

    def test_sync_errors_propagate(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/sync", Reply(400, {"error": {"code": "invalid_request", "message": "allow_full_scan"}}))
        with self.assertRaises(InvalidRequestError):
            self.db.sync({"mode": "scoped_reconcile", "items": []})
        with self.assertRaises(NormaValidationError):
            self.db.sync({"idempotency_key": "a", "items": []}, idempotency_key="b")


class Serialisation(unittest.TestCase):
    def test_outcome_parsing_is_tolerant(self) -> None:
        out = MutationOutcome.from_dict({"assigned": {"versions": {"v": True}}, "state_hashes": {"versions": {"x": "h"}}})
        self.assertIsNone(out.version("v"))
        self.assertEqual(out.state_hashes.versions, {})
        self.assertEqual(json.loads(json.dumps(out.raw)), out.raw)


class CompactVectors(ServerTestCase):
    VEC = [0.5, -0.25, 0.1]

    def test_encoding_is_little_endian_f32_base64(self) -> None:
        self.assertEqual(encode_vector([1.0]), "AACAPw==")
        self.assertEqual(encode_vector([0.5, 0.25]), "AAAAPwAAgD4=")
        self.assertEqual(encode_vector("AACAPw=="), "AACAPw==")
        self.assertEqual(decode_vector("AACAPw"), [1.0])
        self.assertEqual(decode_vector(encode_vector(self.VEC)), [0.5, -0.25, 0.10000000149011612])
        bad_vectors: list[Any] = [[float("nan")], [float("inf")], [1e39], ["x"], 3]
        for bad in bad_vectors:
            with self.assertRaises(NormaValidationError):
                encode_vector(bad)
        for bad_text in ("AAAA*AAA", "AQID"):
            with self.assertRaises(NormaValidationError):
                decode_vector(bad_text)

    def test_write_payloads_send_vectors_as_base64(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome())
        self.server.route("POST", "/v1/db/ny-law/sync", outcome())
        self.server.route("POST", "/v1/db/ny-law/drafts", Reply(201, {"draft_id": "d1", "draft_rev": 1}))
        enc = encode_vector(self.VEC)
        mutate = {
            "versions": [{"ref": "v1", "node": "/x", "passages": [{"vectors": {"default": self.VEC}}, {}]}],
            "passages": [{"version": {"ref": "v1"}, "seq": 1, "byte_start": 0, "byte_len": 1,
                          "vectors": {"default": self.VEC, "other": enc}}],
            "vectors": [{"version": BIG_ID, "seq": 0, "space": "late", "vector": self.VEC}],
        }
        original = json.loads(json.dumps(mutate))
        self.db.mutate(mutate)
        sent = self.last().json
        self.assertEqual(mutate, original)
        self.assertEqual(sent["versions"][0]["passages"], [{"vectors": {"default": enc}}, {}])
        self.assertEqual(sent["passages"][0]["vectors"], {"default": enc, "other": enc})
        self.assertEqual(sent["vectors"], [{"version": BIG_ID, "seq": 0, "space": "late", "vector": enc}])
        self.db.create_draft(mutate, draft_id="d1")
        self.assertEqual(self.last().json["payload"]["versions"][0]["passages"][0]["vectors"]["default"], enc)
        sync = {"items": [{"uri": "/x", "kind": "k", "passages": [{"seq": 0, "byte_start": 0, "byte_len": 1,
                                                                 "vectors": {"default": self.VEC}}]}]}
        self.db.sync(sync)
        self.assertEqual(self.last().json["items"][0]["passages"][0]["vectors"], {"default": enc})
        sent_before = len(self.server.requests)
        with self.assertRaises(NormaValidationError):
            self.db.mutate({"passages": [{"vectors": {"default": [float("nan")]}}]})
        self.assertEqual(len(self.server.requests), sent_before)


if __name__ == "__main__":
    unittest.main()
