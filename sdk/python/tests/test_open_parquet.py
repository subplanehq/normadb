"""G-OPEN smoke test: read committed canonical Parquet with PyArrow.

Spawns ``normad``, commits one small batch into a ``file://`` database,
then opens the committed segment's ``nodes.parquet``, ``versions.parquet``
and ``text_blocks.parquet`` directly on disk with ``pyarrow.parquet``. The
test verifies the canonical columns, non-empty row counts and verbatim
committed URI and text values without any NormaDB sidecar.

Skipped only when ``NORMAD_BIN`` is unset or ``pyarrow`` is not installed
locally; CI installs ``pyarrow`` so it runs there.
"""

from __future__ import annotations

import os
import unittest

from test_live_e2e import LEGAL_PACK, NormadServer

from normadb import PassageSpec

URI = "/us/ny/lab/s201"
TEXT = "Employers shall pay wages monthly to every employee."


class OpenParquetTests(unittest.TestCase):
    """External engine reads canonical Parquet committed by ``normad``."""

    def test_committed_segment_parquet_opens_with_pyarrow(self) -> None:
        if not os.environ.get("NORMAD_BIN"):
            self.skipTest("NORMAD_BIN is not set")
        try:
            import pyarrow.parquet as pq
        except ImportError:
            self.skipTest("pyarrow is not installed")

        server = NormadServer()
        self.addCleanup(server.stop)
        admin = server.client("admin")
        db_root = server.dir / "canonical-db"
        db = admin.create_database("open", LEGAL_PACK, storage_url=db_root.as_uri())
        self.assertEqual(db.created["name"], "open")

        with db.batch(producer="open-parquet-test", producer_version="1.0") as b:
            cs = b.changeset()
            cs.node(URI, kind="statute_section", scope="us/ny")
            version = cs.version(
                URI,
                text=TEXT,
                variant="en",
                ref="v1",
                title="Wage statements",
                source="https://example.org/ny/lab/s201",
                valid_from="2020-01-01",
                asserted_at="2019-12-01",
                tier="machine",
                passages=[PassageSpec(0, len(TEXT.encode("utf-8")))],
            )
            b.add_changeset(cs)

        result = b.result
        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result.state, "committed", result.raw)
        self.assertGreater(result.version(version).id, 0)

        segments = db_root / "segments"
        canonical = sorted(segments.glob("*/canonical"))
        self.assertEqual(
            len(canonical), 1, f"expected one committed segment under {segments}"
        )
        directory = canonical[0]
        nodes = pq.read_table(directory / "nodes.parquet")
        versions = pq.read_table(directory / "versions.parquet")
        text_blocks = pq.read_table(directory / "text_blocks.parquet")

        self.assertEqual(
            nodes.column_names,
            ["node_id", "uri", "kind", "scope", "attrs", "created_tx"],
        )
        self.assertEqual(
            versions.column_names,
            [
                "version_id",
                "node_id",
                "variant",
                "title",
                "text_len",
                "text_sha256",
                "attrs",
                "evidence",
                "source",
                "void",
                "created_tx",
                "created_by",
            ],
        )
        self.assertEqual(
            text_blocks.column_names,
            ["version_id", "block_no", "byte_offset", "text"],
        )

        self.assertGreaterEqual(nodes.num_rows, 1)
        self.assertGreaterEqual(versions.num_rows, 1)
        self.assertGreaterEqual(text_blocks.num_rows, 1)

        self.assertEqual(nodes.column("uri").to_pylist(), [URI])
        self.assertEqual(nodes.column("kind").to_pylist(), ["statute_section"])
        self.assertEqual(nodes.column("scope").to_pylist(), ["us/ny"])
        self.assertEqual(versions.column("variant").to_pylist(), ["en"])
        self.assertEqual(
            versions.column("text_len").to_pylist(),
            [len(TEXT.encode("utf-8"))],
        )
        self.assertEqual(versions.column("created_by").to_pylist(), ["alice"])
        self.assertEqual(text_blocks.column("text").to_pylist(), [TEXT])
