"""The pin context manager and canonical file listing."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import tempfile
import unittest

from _support import Reply, ServerTestCase

from normadb import InvalidRequestError, NormaError, PinnedSnapshot, Pin, View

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

    def test_pin_parquet_files_unpin(self) -> None:
        session = self.db.pin(reason="monthly analytics")
        self.assertEqual(self.server.requests, [])
        with session as snapshot:
            files = snapshot.parquet_files("versions")
            self.assertEqual(snapshot.tx, 1021)
            self.assertEqual(snapshot.tables(), ["edges", "versions"])
            self.assertEqual(snapshot.parquet_files("missing"), [])
            self.assertIs(session.snapshot, snapshot)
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
        self.assertIsNone(session.snapshot)

    def test_storage_joins_paths(self) -> None:
        with self.db.pin("audit", storage="s3://bucket/ny-law/") as s:
            self.assertEqual(s.parquet_files("edges"), ["s3://bucket/ny-law/segments/0001/edges.parquet"])
        with self.db.pin("audit", storage="file:///data/my%20db") as s:
            self.assertEqual(s.parquet_files("edges"), ["/data/my db/segments/0001/edges.parquet"])
        with self.db.pin("audit", storage="/data/ny/") as s:
            self.assertEqual(s.parquet_files("edges"), ["/data/ny/segments/0001/edges.parquet"])

    def test_explicit_tx_and_id_and_unpin_on_error(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/views/900", dict(VIEW, tx=900))
        with self.assertRaises(RuntimeError):
            with self.db.pin(reason="audit", tx=900, pin_id="audit-2026-q4", expires_at=123) as s:
                self.assertEqual(s.parquet_files("edges"), ["segments/0001/edges.parquet"])
                raise RuntimeError("boom")
        self.assertEqual(
            self.server.find("POST", "/v1/db/ny-law/pins")[0].json,
            {"reason": "audit", "expires_at": 123, "pin_id": "audit-2026-q4", "tx": 900},
        )
        self.assertEqual(self.server.calls()[-1], ("DELETE", "/v1/db/ny-law/pins/audit-2026-q4"))
        self.assertEqual(self.server.find("GET", "/v1/db/ny-law/head"), [])

    def test_delete_failure_does_not_mask_the_block_error(self) -> None:
        self.server.route("DELETE", r"/v1/db/ny-law/pins/(.+)", Reply(503, {"error": {"code": "unavailable", "message": "x"}}))
        with self.assertRaises(RuntimeError):
            with self.db.pin("audit"):
                raise RuntimeError("boom")
        with self.assertRaises(NormaError):
            with self.db.pin("audit"):
                pass

    def test_view_failure_deletes_the_pin(self) -> None:
        self.server.route("GET", "/v1/db/ny-law/views/1021", Reply(404, {"error": {"code": "not_found", "message": "gone"}}))
        with self.assertRaises(NormaError):
            with self.db.pin("audit"):
                self.fail("the block must not run")
        pin_id = self.server.find("POST", "/v1/db/ny-law/pins")[0].json["pin_id"]
        self.assertEqual(self.server.calls()[-1], ("DELETE", f"/v1/db/ny-law/pins/{pin_id}"))

    def test_opening_files_needs_storage_and_the_extra(self) -> None:
        with self.db.pin("audit") as s:
            for name, method in (("pyarrow", s.to_arrow), ("polars", s.to_polars)):
                with self.subTest(extra=name):
                    if importlib.util.find_spec(name):
                        with self.assertRaises(InvalidRequestError) as cm:
                            method("versions")
                        self.assertEqual(cm.exception.param, "storage")
                    else:
                        with self.assertRaises(ImportError) as ie:
                            method("versions")
                        self.assertIn("pip install 'normadb[", str(ie.exception))

    def test_async_pin(self) -> None:
        async def go() -> list[str]:
            async with self.async_client() as client:
                async with client.database("ny-law").pin("monthly") as s:
                    return s.parquet_files("versions")

        self.assertEqual(asyncio.run(go()), ["segments/0001/versions.parquet", "segments/0002/versions.parquet"])
        self.assertEqual(self.server.calls()[-1][0], "DELETE")


@unittest.skipUnless(importlib.util.find_spec("pyarrow"), "needs pyarrow")
class PinnedArrow(unittest.TestCase):
    def test_to_arrow_reads_and_concatenates_files(self) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as root:
            for seg, ids in (("0001", [1, 2]), ("0002", [3])):
                os.makedirs(os.path.join(root, "segments", seg))
                pq.write_table(pa.table({"version_id": ids}), os.path.join(root, "segments", seg, "versions.parquet"))
            snap = PinnedSnapshot(Pin(pin_id="p", tx=1021), View.from_dict(VIEW), storage="file://" + root)
            self.assertEqual(snap.to_arrow("versions").column("version_id").to_pylist(), [1, 2, 3])
            self.assertEqual(snap.to_arrow("missing").num_rows, 0)
            if importlib.util.find_spec("polars"):
                self.assertEqual(snap.to_polars("versions")["version_id"].to_list(), [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
