from __future__ import annotations

import json
import unittest
import uuid
from typing import Any

from _support import BIG_ID, Reply, ServerTestCase, context, node, version

from normadb import (
    ChangeSet,
    ConflictError,
    InvalidRequestError,
    InvariantViolationError,
    ItemHandle,
    MutationOutcome,
    NotFoundError,
    PassageSpec,
    SyncOutcome,
    decode_vector,
    encode_vector,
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


def one_node() -> ChangeSet:
    cs = ChangeSet()
    cs.node("/x", kind="k")
    return cs


class DatabaseLifecycle(ServerTestCase):
    def test_create_with_start_committer(self) -> None:
        self.server.route("POST", "/v1/databases", Reply(201, {"name": "ny-law", "tx": 1, "committer_active": True}))
        db = self.client.create_database("ny-law", "[pack]", start_committer=True)
        self.assertEqual(self.last().json, {"name": "ny-law", "pack_toml": "[pack]", "start_committer": True})
        self.assertTrue(db.created["committer_active"])
        self.assertEqual(db.name, "ny-law")

    def test_list_and_paginate(self) -> None:
        pages = {
            None: {"databases": [{"name": "a", "open": True, "committer_active": True, "configured": True, "known": True}], "next_cursor": "a"},
            "a": {"databases": [{"name": "b", "open": False, "known": True}], "next_cursor": None},
        }

        def handler(rec: Any, _m: Any) -> Any:
            cur = rec.query.get("cursor", [None])[0]
            return pages[cur]

        self.server.route("GET", "/v1/databases", handler)
        page = self.client.with_raw_response.list_databases(prefix="a", limit=1, scan_root=True).data
        self.assertEqual(self.last().query, {"prefix": ["a"], "limit": ["1"], "scan_root": ["true"]})
        self.assertEqual(page.next_cursor, "a")
        self.assertTrue(page.databases[0].committer_active)
        names = [d.name for d in self.client.list_databases()]
        self.assertEqual(names, ["a", "b"])
        self.assertEqual(self.last().query, {"cursor": ["a"]})

    def test_get_delete_mount_unmount(self) -> None:
        self.server.route(
            "GET",
            "/v1/databases/ny-law",
            {"database": "ny-law", "db_id": "d", "tx": 9, "open": True, "wal_entries": 3, "segments": 2, "pack": {"id": "legal"}, "settings": {}},
        )
        info = self.db.admin.info()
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
        sent = len(self.server.requests)
        with self.assertRaises(InvalidRequestError):
            self.client.mount_database("ny-law", "")
        self.assertEqual(len(self.server.requests), sent)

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
        cs = ChangeSet()
        cs.node("/us/ny/lab/s201", kind="statute_section", scope="us/ny")
        v = cs.version(
            "/us/ny/lab/s201",
            text="Text.",
            source={"uri": "u", "producer": "p"},
            tier="machine",
            passages=[PassageSpec(0, 5)],
            ref="v1",
        )
        out = self.db.mutate(cs, idempotency_key="ed-7f3a", expected_head_tx=BIG_ID)
        rec = self.last()
        self.assertEqual(rec.headers["idempotency-key"], "ed-7f3a")
        self.assertEqual(
            rec.json,
            {
                "nodes": [{"uri": "/us/ny/lab/s201", "kind": "statute_section", "scope": "us/ny"}],
                "versions": [
                    {
                        "ref": "v1",
                        "node": "/us/ny/lab/s201",
                        "text": "Text.",
                        "source": {"uri": "u", "producer": "p"},
                        "state": {"tier": "machine"},
                        "passages": [{"seq": 0, "byte_start": 0, "byte_len": 5}],
                    }
                ],
                "expected_head_tx": BIG_ID,
            },
        )
        self.assertIn(f'"expected_head_tx":{BIG_ID}', rec.body.decode("utf-8"))
        self.assertIsInstance(out, MutationOutcome)
        self.assertEqual(out.tx, 77)
        self.assertEqual(out.version(v), ItemHandle("version", BIG_ID, HASH_A))
        self.assertEqual(out.version("v1").id, BIG_ID)
        self.assertEqual(out.edge("e1"), ItemHandle("edge", BIG_ID + 1, HASH_B))
        self.assertEqual(out.node("/us/ny/lab/s201"), BIG_ID - 1)
        self.assertEqual(out.state_hashes.version(BIG_ID), HASH_A)
        self.assertEqual(out.state_hashes.edge(BIG_ID + 1), HASH_B)
        self.assertFalse(out.idempotent_replay)
        with self.assertRaises(KeyError):
            out.version("v2")

    def test_generated_key_is_uuid4_and_replay_flag_parsed(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome(idempotent_replay=True))
        out = self.db.mutate(one_node())
        first = self.last().headers["idempotency-key"]
        self.assertEqual(uuid.UUID(first).version, 4)
        self.assertTrue(out.idempotent_replay)
        self.db.mutate(one_node())
        self.assertNotEqual(self.last().headers["idempotency-key"], first)
        self.db.mutate(one_node(), idempotency_key="k1")
        self.assertEqual(self.last().headers["idempotency-key"], "k1")
        self.assertNotIn("idempotency_key", self.last().json)

    def test_local_validation_sends_nothing(self) -> None:
        for bad in ["", "tab\there", "é", "k" * 129]:
            with self.assertRaises(InvalidRequestError):
                self.db.mutate(one_node(), idempotency_key=bad)
        with self.assertRaises(InvalidRequestError):
            self.db.mutate(ChangeSet())
        bad_request: Any = {"nodes": [{"uri": "/x", "kind": "k"}]}
        with self.assertRaises(InvalidRequestError):
            self.db.mutate(bad_request)
        with self.assertRaises(InvalidRequestError):
            self.db.drafts.submit("d1", idempotency_key="")
        self.assertEqual(self.server.requests, [])
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome())
        self.db.mutate(one_node(), idempotency_key="k" * 128)
        self.assertEqual(self.last().headers["idempotency-key"], "k" * 128)

    def test_state_patches_and_retractions(self) -> None:
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", outcome(kind="state"))
        self.server.route("PATCH", r"/v1/db/ny-law/edges/(\d+)/state", outcome(kind="state"))
        self.server.route("POST", r"/v1/db/ny-law/versions/(\d+)/retract", outcome(kind="state"))
        self.server.route("POST", r"/v1/db/ny-law/edges/(\d+)/retract", outcome(kind="state"))
        self.db.update_version_state(BIG_ID, valid_to="2030-01-01", correction="amended", expect_state_hash=HASH_A,
                                     idempotency_key="p1")
        rec = self.last()
        self.assertEqual((rec.method, rec.path), ("PATCH", f"/v1/db/ny-law/versions/{BIG_ID}/state"))
        self.assertEqual(rec.json, {"set": {"valid_to": "2030-01-01"}, "correction": "amended", "expect_state_hash": HASH_A})
        self.assertEqual(rec.headers["idempotency-key"], "p1")
        self.db.update_edge_state(5, valid_to=None, correction="typo", state_note="n", expect_tx=3, expected_head_tx=9)
        rec = self.last()
        self.assertEqual(rec.path, "/v1/db/ny-law/edges/5/state")
        self.assertEqual(
            rec.json, {"set": {"valid_to": None}, "correction": "typo", "state_note": "n", "expect_tx": 3, "expected_head_tx": 9}
        )
        self.assertNotIn("idempotency-key", rec.headers)
        self.db.update_version_state(BIG_ID, lifecycle="verified")
        self.assertEqual(self.last().json, {"set": {"lifecycle": "verified"}})
        self.db.retract_version(BIG_ID, note="repealed")
        self.assertEqual((self.last().path, self.last().json), (f"/v1/db/ny-law/versions/{BIG_ID}/retract", {"note": "repealed"}))
        self.db.retract_edge(6, idempotency_key="r1")
        self.assertEqual((self.last().path, self.last().json), ("/v1/db/ny-law/edges/6/retract", {}))
        self.assertEqual(self.last().headers["idempotency-key"], "r1")

    def test_withdrawals_patch_the_lifecycle_to_rejected(self) -> None:
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", outcome(kind="state"))
        self.server.route("PATCH", r"/v1/db/ny-law/edges/(\d+)/state", outcome(kind="state"))
        self.db.withdraw_version(BIG_ID, note="superseded draft", expect_state_hash=HASH_A, idempotency_key="w1")
        rec = self.last()
        self.assertEqual((rec.method, rec.path), ("PATCH", f"/v1/db/ny-law/versions/{BIG_ID}/state"))
        self.assertEqual(
            rec.json, {"set": {"lifecycle": "rejected"}, "state_note": "superseded draft", "expect_state_hash": HASH_A}
        )
        self.assertEqual(rec.headers["idempotency-key"], "w1")
        self.db.withdraw_edge(6, expect_tx=3)
        self.assertEqual((self.last().path, self.last().json),
                         ("/v1/db/ny-law/edges/6/state", {"set": {"lifecycle": "rejected"}, "expect_tx": 3}))

    def test_state_patches_check_k13_and_shape_locally(self) -> None:
        with self.assertRaises(InvariantViolationError) as cm:
            self.db.update_version_state(BIG_ID, valid_to="2030-01-01", correction="")
        self.assertEqual((cm.exception.code, cm.exception.rule), ("invariant_violation", "K13"))
        with self.assertRaises(InvariantViolationError):
            self.db.update_edge_state(5, valid_to="2030-01-01", correction="  ")
        with self.assertRaises(InvalidRequestError):
            self.db.update_version_state(BIG_ID)
        with self.assertRaises(InvalidRequestError):
            self.db.update_version_state(BIG_ID, valid_from="01/02/2030")
        self.assertEqual(self.server.requests, [])
        self.server.route("PATCH", r"/v1/db/ny-law/edges/(\d+)/state", outcome(kind="state"))
        self.db.update_edge_state(5, valid_to="2024-01-01", end_asserted_at="2023-12-01")
        self.assertEqual(self.last().json, {"set": {"valid_to": "2024-01-01", "end_asserted_at": "2023-12-01"}})

    def test_conflicts_propagate(self) -> None:
        err = {"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_state_hash"}]}}
        self.server.route("PATCH", r"/v1/db/ny-law/versions/(\d+)/state", Reply(409, err, tx=80))
        with self.assertRaises(ConflictError) as cm:
            self.db.update_version_state(1, valid_to="2030-01-01", correction="c", expect_state_hash=HASH_A)
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(cm.exception.tx, 80)
        self.server.route("POST", "/v1/db/ny-law/mutate", Reply(400, {"error": {"code": "invalid_request", "message": "bad"}}))
        with self.assertRaises(InvalidRequestError):
            self.db.mutate(one_node())

    def test_review_one_target_and_keyed(self) -> None:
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
        self.db.review(("version", 1), verdict="approve")
        self.assertEqual(self.last().json, {"reviews": [{"target": {"type": "version", "id": 1}, "verdict": "approve"}], "apply": True})
        self.assertNotIn("idempotency-key", self.last().headers)
        out = self.db.review(
            ItemHandle("version", BIG_ID, HASH_A),
            verdict="reject",
            note="wrong date",
            tier="counsel",
            apply=False,
            idempotency_key="rv-1",
        )
        rec = self.last()
        self.assertEqual(rec.headers["idempotency-key"], "rv-1")
        self.assertEqual(
            rec.json,
            {
                "reviews": [{"target": {"type": "version", "id": BIG_ID}, "verdict": "reject", "tier": "counsel", "note": "wrong date"}],
                "apply": False,
            },
        )
        self.assertTrue(out.idempotent_replay)
        self.assertEqual(out.kind, "reviews")
        self.assertTrue(out.targets[0].verified)
        assert out.state_hashes is not None
        self.assertEqual(out.state_hashes.version(BIG_ID), HASH_A)
        self.assertEqual(out.rejected, [{"type": "edge", "id": 4}])
        sent = len(self.server.requests)
        with self.assertRaises(InvalidRequestError):
            self.db.review(("version", 1), verdict="maybe")
        with self.assertRaises(InvalidRequestError):
            self.db.review(("version", "v1"), verdict="approve")
        self.assertEqual(len(self.server.requests), sent)

    def test_erase_node_targets_and_key(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/erase", {"tx": 60, "manifest_sha256": "aa", "batch_id": "e", "idempotent_replay": True})
        out = self.db.erase(("node", BIG_ID), reason="gdpr", idempotency_key="er-1")
        rec = self.last()
        self.assertEqual(rec.json, {"targets": [{"type": "node", "id": BIG_ID}], "reason": "gdpr", "immediate": False})
        self.assertEqual(rec.headers["idempotency-key"], "er-1")
        self.assertTrue(out.idempotent_replay)
        self.assertEqual(out.tx, 60)
        self.db.erase({"type": "node_attrs", "id": 3}, reason="gdpr", immediate=True)
        self.assertEqual(self.last().json, {"targets": [{"type": "node_attrs", "id": 3}], "reason": "gdpr", "immediate": True})
        self.assertNotIn("idempotency-key", self.last().headers)
        self.db.erase(ItemHandle("version", 4), reason="gdpr")
        self.assertEqual(self.last().json["targets"], [{"type": "version", "id": 4}])
        sent = len(self.server.requests)
        bad_targets: list[Any] = [("node", "ref"), {"type": "node_attrs", "id": -1}, ("node", True), {"type": "node", "id": 1, "x": 2}]
        for bad in bad_targets:
            with self.assertRaises(InvalidRequestError):
                self.db.erase(bad, reason="gdpr")
        with self.assertRaises(InvalidRequestError):
            self.db.erase(("version", 4), reason="")
        self.assertEqual(len(self.server.requests), sent)

    def test_resolve_mention_and_redirect_node_mutate_with_a_key(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome(kind="mutate"))
        self.db.resolve_mention(BIG_ID, node_uri="/us/ny/lab/s190", confidence=9000)
        rec = self.last()
        self.assertEqual(rec.json, {"resolutions": [{"mention": BIG_ID, "node": "/us/ny/lab/s190", "confidence": 9000}]})
        self.assertEqual(uuid.UUID(rec.headers["idempotency-key"]).version, 4)
        self.db.resolve_mention(7, node_uri=None, idempotency_key="rm-1")
        self.assertEqual(self.last().json, {"resolutions": [{"mention": 7, "node": None}]})
        self.assertEqual(self.last().headers["idempotency-key"], "rm-1")
        self.db.redirect_node("/a", to_uri="/b")
        rec = self.last()
        self.assertEqual(rec.json, {"redirects": [{"node": "/a", "to": "/b"}]})
        self.assertIn("idempotency-key", rec.headers)
        self.db.redirect_node("/a", to_uri=None)
        self.assertEqual(self.last().json, {"redirects": [{"node": "/a", "to": None}]})

    def test_lookup_exposes_state_hash(self) -> None:
        body = {"context": context(), "results": [{"node": node(), "versions": [dict(version(), state_hash=HASH_A)]}]}
        self.server.route("POST", "/v1/db/ny-law/lookup", body)
        res = self.db.lookup(["/us/ny/lab/s201"])
        entry = res.results[0]
        assert entry is not None
        self.assertEqual(entry.versions[0].state_hash, HASH_A)
        self.server.route("POST", "/v1/db/ny-law/lookup", {"context": context(), "results": [{"node": node(), "versions": [version()]}]})
        item = self.db.get("/us/ny/lab/s201")
        assert item is not None
        self.assertIsNone(item.versions[0].state_hash)
        self.assertEqual(self.last().json["uris"], ["/us/ny/lab/s201"])


class Drafts(ServerTestCase):
    def test_draft_endpoints(self) -> None:
        cs = ChangeSet()
        cs.node("/x", kind="statute_section", scope="us/ny")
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
            {"draft_id": "d1", "draft_rev": 2, "valid": True, "violations": [], "triggered": 0, "base_tx": 41, "assigned": {"nodes": {"/x": 9}}},
        )
        self.server.route("POST", "/v1/db/ny-law/drafts/d1/submit", outcome(draft_id="d1", draft_deleted=True))

        created = self.db.drafts.create(cs, acl={"labels": ["internal"]})
        self.assertEqual(self.last().json, {"acl": {"labels": ["internal"]}, "payload": payload})
        self.assertEqual((created.draft_id, created.draft_rev, created.updated_at), ("d1", 1, BIG_ID))
        self.assertEqual([d.draft_id for d in self.db.drafts.list()], ["d1"])
        got = self.db.drafts.get("d1")
        self.assertEqual(got.payload, payload)
        self.assertEqual(got.draft_rev, 2)
        saved = self.db.drafts.update("d1", cs, expect_rev=1)
        self.assertEqual(self.last().json, {"expect_rev": 1, "payload": payload})
        self.assertEqual(saved.draft_rev, 2)
        preview = self.db.drafts.preview("d1")
        self.assertEqual(self.last().json, {})
        self.assertTrue(preview.valid)
        self.assertEqual(preview.base_tx, 41)
        self.assertEqual(preview.assigned, {"nodes": {"/x": 9}})
        submitted = self.db.drafts.submit("d1", idempotency_key="sub-1")
        rec = self.last()
        self.assertEqual(rec.json, {})
        self.assertEqual(rec.headers["idempotency-key"], "sub-1")
        self.assertEqual(submitted.draft_id, "d1")
        self.assertTrue(submitted.draft_deleted)
        self.db.drafts.submit("d1")
        self.assertEqual(uuid.UUID(self.last().headers["idempotency-key"]).version, 4)
        self.assertTrue(self.db.drafts.delete("d1").deleted)
        sent = len(self.server.requests)
        not_a_changeset: Any = payload
        with self.assertRaises(InvalidRequestError):
            self.db.drafts.create(not_a_changeset)
        self.assertEqual(len(self.server.requests), sent)

    def test_invalid_preview_and_errors(self) -> None:
        self.server.route(
            "POST",
            "/v1/db/ny-law/drafts/d2/preview",
            {"draft_id": "d2", "draft_rev": 1, "valid": False, "code": "invariant_violation", "message": "K3", "violations": [{"rule": "K3"}]},
        )
        preview = self.db.drafts.preview("d2")
        self.assertFalse(preview.valid)
        self.assertEqual(preview.code, "invariant_violation")
        self.assertEqual(preview.violations, [{"rule": "K3"}])
        self.server.route("PUT", "/v1/db/ny-law/drafts/d2", Reply(409, {"error": {"code": "conflict", "message": "stale", "details": [{"rule": "expect_rev"}]}}))
        with self.assertRaises(ConflictError):
            self.db.drafts.update("d2", one_node(), expect_rev=7)
        with self.assertRaises(NotFoundError):
            self.db.drafts.get("missing")

    def test_draft_ids_are_percent_encoded(self) -> None:
        self.server.route("DELETE", r"/v1/db/ny-law/drafts/.*", {"draft_id": "a/b", "deleted": True})
        self.db.drafts.delete("a/b")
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
        items = [{"uri": "/x", "kind": "statute_section", "scope": "us/ny", "variant": "en", "text": "t"}]
        out = self.db.sync(items, mode="scoped_reconcile", scope={"uri_prefix": "/us/ny/lab/"}, missing_policy="retract",
                           idempotency_key="feed-1")
        rec = self.last()
        self.assertEqual(
            rec.json,
            {
                "mode": "scoped_reconcile",
                "scope_filter": {"uri_prefix": "/us/ny/lab/"},
                "missing_policy": "retract",
                "items": items,
            },
        )
        self.assertEqual(rec.headers["idempotency-key"], "feed-1")
        self.assertIsInstance(out, SyncOutcome)
        self.assertEqual((out.counts.nodes_added, out.counts.versions_added, out.counts.edges_unchanged), (1, 2, 3))
        self.assertEqual(out.version("/x", "en"), ItemHandle("version", BIG_ID, HASH_A))
        self.assertEqual(out.state_hashes[0].target_id, BIG_ID)
        self.assertEqual(out.state_hashes[0].state_hash, HASH_A)
        bulk = self.db.sync_bulk(items, mode="upsert", dry_run=True, idempotency_key="feed-2")
        self.assertEqual(self.last().path, "/v1/db/ny-law/sync/bulk")
        self.assertEqual(self.last().headers["idempotency-key"], "feed-2")
        self.assertEqual(self.last().json, {"mode": "upsert", "dry_run": True, "items": items})
        self.assertTrue(bulk.dry_run)
        self.assertIsNone(bulk.tx)
        self.db.sync(items, mode="upsert")
        self.assertEqual(uuid.UUID(self.last().headers["idempotency-key"]).version, 4)

    def test_sync_errors_propagate(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/sync", Reply(400, {"error": {"code": "invalid_request", "message": "allow_full_scan"}}))
        with self.assertRaises(InvalidRequestError):
            self.db.sync([], mode="scoped_reconcile")
        sent = len(self.server.requests)
        not_a_list: Any = {"uri": "/x"}
        with self.assertRaises(InvalidRequestError):
            self.db.sync(not_a_list, mode="upsert")
        with self.assertRaises(InvalidRequestError):
            self.db.sync([], mode="upsert", idempotency_key="")
        for edged in (" k1", "k1 "):
            with self.assertRaises(InvalidRequestError):
                self.db.sync([], mode="upsert", idempotency_key=edged)
        with self.assertRaises(InvariantViolationError):
            self.db.sync([], mode="upsert", correction="")
        self.assertEqual(len(self.server.requests), sent)


class Serialisation(unittest.TestCase):
    def test_outcome_parsing_is_tolerant(self) -> None:
        out = MutationOutcome.from_dict({"assigned": {"versions": {"v": True}}, "state_hashes": {"versions": {"x": "h"}}})
        with self.assertRaises(KeyError):
            out.version("v")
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
            with self.assertRaises(InvalidRequestError):
                encode_vector(bad)
        for bad_text in ("AAAA*AAA", "AQID"):
            with self.assertRaises(InvalidRequestError):
                decode_vector(bad_text)

    def test_write_payloads_send_vectors_as_base64(self) -> None:
        self.server.route("POST", "/v1/db/ny-law/mutate", outcome())
        self.server.route("POST", "/v1/db/ny-law/sync", outcome())
        self.server.route("POST", "/v1/db/ny-law/drafts", Reply(201, {"draft_id": "d1", "draft_rev": 1}))
        enc = encode_vector(self.VEC)
        cs = ChangeSet(producer="p")
        v = cs.version("/x", text="ab", tier="machine", source="s",
                       passages=[PassageSpec(0, 1, {"default": self.VEC}), PassageSpec(1, 1)])
        cs.passage(v, seq=2, byte_start=0, byte_len=1, vectors={"default": self.VEC, "other": enc})
        cs.vector(BIG_ID, seq=0, space="late", vector=self.VEC)
        self.db.mutate(cs)
        sent = self.last().json
        self.assertEqual(
            sent["versions"][0]["passages"],
            [{"seq": 0, "byte_start": 0, "byte_len": 1, "vectors": {"default": enc}}, {"seq": 1, "byte_start": 1, "byte_len": 1}],
        )
        self.assertEqual(sent["passages"], [{"version": {"ref": "~v1"}, "seq": 2, "byte_start": 0, "byte_len": 1,
                                             "vectors": {"default": enc, "other": enc}}])
        self.assertEqual(sent["vectors"], [{"version": BIG_ID, "seq": 0, "space": "late", "vector": enc}])
        self.db.drafts.create(cs)
        self.assertEqual(self.last().json["payload"]["versions"][0]["passages"][0]["vectors"]["default"], enc)
        items = [{"uri": "/x", "kind": "k", "passages": [{"seq": 0, "byte_start": 0, "byte_len": 1, "vectors": {"default": self.VEC}}]}]
        original = json.loads(json.dumps(items))
        self.db.sync(items, mode="upsert")
        self.assertEqual(self.last().json["items"][0]["passages"][0]["vectors"], {"default": enc})
        self.assertEqual(items, original)
        sent_before = len(self.server.requests)
        with self.assertRaises(InvalidRequestError):
            cs.passage(v, seq=3, byte_start=0, byte_len=1, vectors={"default": [float("nan")]})
        with self.assertRaises(InvalidRequestError):
            self.db.sync([{"uri": "/x", "passages": [{"vectors": {"default": [float("nan")]}}]}], mode="upsert")
        self.assertEqual(len(self.server.requests), sent_before)
        self.assertEqual(len(cs.rows("passages")), 1)


if __name__ == "__main__":
    unittest.main()
