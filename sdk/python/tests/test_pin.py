"""The pin context manager and canonical file listing."""

from __future__ import annotations

import unittest

from _support import Reply, ServerTestCase

from normadb import NormaError

VIEW = {
    "db_id": "6f1c",
    "tx": 1021,
    "manifest_sha256": "aa" * 32,
    "tables": {
        "versions": [
            {"path": "segments/0001/versions.parquet", "format": "parquet", "rows": 10},
            {"path": "segments/0002/versions.parquet", "format": "parquet", "rows": 5},
        ],
        "edges": [{"path": "segments/0001/edges.parquet", "format": "parquet", "rows": 3}],
    },
}


class PinContextTests(ServerTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.server.route("GET", "/v1/db/ny-law/head", Reply(body={"tx": 1021}, tx=1021))
        self.server.route("POST", "/v1/db/ny-law/pins", lambda r, m: Reply(201, r.json))
        self.server.route("DELETE", r"/v1/db/ny-law/pins/(.+)", Reply(204, None))
        self.server.route("GET", "/v1/db/ny-law/views/1021", VIEW)

    def test_pin_canonical_files_unpin(self) -> None:
        with self.db.pin(reason="monthly analytics") as snapshot:
            files = snapshot.canonical_files("versions")
            self.assertEqual(snapshot.tx, 1021)
            self.assertEqual(snapshot.tables(), ["edges", "versions"])
            self.assertEqual(snapshot.canonical_files("missing"), [])
            self.assertEqual(
                snapshot.canonical_files("edges", base="s3://bucket/ny-law/"),
                ["s3://bucket/ny-law/segments/0001/edges.parquet"],
            )
        self.assertEqual(files, ["segments/0001/versions.parquet", "segments/0002/versions.parquet"])
        pin_req = self.server.find("POST", "/v1/db/ny-law/pins")[0].json
        self.assertEqual(pin_req["tx"], 1021)
        self.assertEqual(pin_req["reason"], "monthly analytics")
        self.assertTrue(pin_req["pin_id"].startswith("sdk-"))
        self.assertEqual(
            self.server.calls(),
            [
                ("GET", "/v1/db/ny-law/head"),
                ("POST", "/v1/db/ny-law/pins"),
                ("GET", "/v1/db/ny-law/views/1021"),
                ("DELETE", f"/v1/db/ny-law/pins/{pin_req['pin_id']}"),
            ],
        )
        self.assertIsNone(snapshot.pin)

    def test_explicit_tx_and_id_and_unpin_on_error(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/views/900", dict(VIEW, tx=900))
        with self.assertRaises(RuntimeError):
            with self.db.pin(reason="audit", tx=900, pin_id="audit-2026-q4", expires_at=123) as s:
                self.assertEqual(s.canonical_files("edges"), ["segments/0001/edges.parquet"])
                raise RuntimeError("boom")
        self.assertEqual(
            self.server.find("POST", "/v1/db/ny-law/pins")[0].json,
            {"reason": "audit", "expires_at": 123, "pin_id": "audit-2026-q4", "tx": 900},
        )
        self.assertEqual(self.server.calls()[-1], ("DELETE", "/v1/db/ny-law/pins/audit-2026-q4"))
        self.assertEqual(self.server.find("GET", "/v1/db/ny-law/head"), [])

    def test_unpinned_snapshot_cannot_list(self) -> None:
        ctx = self.db.pin()
        with self.assertRaises(NormaError):
            ctx.canonical_files("versions")


if __name__ == "__main__":
    unittest.main()
