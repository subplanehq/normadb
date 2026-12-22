"""Runs the Python example of the repository ``README.md`` against ``normad``."""

from __future__ import annotations

import contextlib
import io
import re
import unittest

from test_live_e2e import LEGAL_PACK, NORMAD, REPO, TOKENS, NormadServer


@unittest.skipUnless(NORMAD.is_file(), f"normad binary not built at {NORMAD} (cargo build -p normad)")
class ReadmeExampleTests(unittest.TestCase):
    def test_the_quick_start_writes_and_finds_its_statute(self) -> None:
        blocks = re.findall(r"^```python\n(.*?)^```$", (REPO / "README.md").read_text(encoding="utf-8"), re.M | re.S)
        self.assertEqual(len(blocks), 1)
        example = blocks[0]

        server = NormadServer()
        self.addCleanup(server.stop)
        server.client("admin").create_database("ny-law", LEGAL_PACK)
        for documented, live in (("http://127.0.0.1:8080", server.url), ("dev-admin-token", TOKENS["admin"][0])):
            self.assertIn(documented, example)
            example = example.replace(documented, live)

        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            exec(compile(example, "README.md", "exec"), {})
        self.assertEqual(printed.getvalue(), "/us/ny/lab/s201 machine proposed\n")
