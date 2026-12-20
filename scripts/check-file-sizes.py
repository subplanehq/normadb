#!/usr/bin/env python3

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

MAX_LINES = 800
ROOTS = (
    "crates",
    "conformance/oracle/src",
    "sdk/python/src",
    "sdk/typescript/src",
    "sdk/rust/src",
)
EXTENSIONS = (".rs", ".py", ".ts")

LEGACY_MAX_LINES: dict[str, int] = {
    "conformance/oracle/src/lib.rs": 1140,
    "crates/normad/src/auth.rs": 1355,
    "crates/normad/src/metrics.rs": 917,
    "crates/normad/src/routes/admin.rs": 819,
    "crates/normadb-canonical/src/convert.rs": 1332,
    "crates/normadb-canonical/src/parquet_backend.rs": 1089,
    "crates/normadb-canonical/src/schema.rs": 871,
    "crates/normadb-maint/src/gc.rs": 1154,
    "crates/normadb-pack/src/analyzers/filters.rs": 1074,
    "crates/normadb-pack/src/model.rs": 985,
    "crates/normadb-pack/src/validate.rs": 937,
    "crates/normadb-query/src/engine.rs": 1258,
    "crates/normadb-query/src/scan.rs": 1071,
    "crates/normadb-query/src/stage2.rs": 876,
    "crates/normadb-query/src/view.rs": 1311,
    "crates/normadb-sidecar/src/rows.rs": 1158,
    "crates/normadb-sidecar/src/temporal.rs": 1240,
    "crates/normadb-sidecar/src/uri.rs": 873,
    "crates/normadb-store/src/log.rs": 1229,
    "crates/normadb-store/src/manifest.rs": 1253,
    "crates/normadb-store/src/s3_mock.rs": 1239,
    "crates/normadb-types/src/jcs.rs": 980,
    "crates/normadb-types/src/supersession.rs": 1044,
    "crates/normadb-types/src/time.rs": 1028,
    "crates/normadb-write/src/build/builder/resolve.rs": 1341,
    "crates/normadb-write/src/build/compact/codec.rs": 1215,
    "crates/normadb-write/src/build/compact/map.rs": 1295,
    "crates/normadb-write/src/build/compact/spill.rs": 1213,
    "crates/normadb-write/src/build/staging/types.rs": 807,
    "crates/normadb-write/src/commit/context.rs": 863,
    "crates/normadb-write/src/commit/ops.rs": 1117,
    "crates/normadb-write/src/commit/validate/database.rs": 877,
    "sdk/python/src/normadb/batch.py": 1066,
    "sdk/python/src/normadb/database.py": 1042,
    "sdk/python/src/normadb/models.py": 1861,
    "sdk/rust/src/batch.rs": 1078,
    "sdk/rust/src/client.rs": 1517,
    "sdk/typescript/src/types.ts": 1550,
}


def is_production(rel: str) -> bool:
    if not rel.endswith(EXTENSIONS):
        return False
    if not any(rel == root or rel.startswith(root + "/") for root in ROOTS):
        return False
    parts = rel.split("/")
    if "tests" in parts[:-1]:
        return False
    name = parts[-1]
    if name == "tests.rs" or name.endswith("_tests.rs"):
        return False
    if name == "tables.rs":
        return False
    return True


def line_count(path: Path) -> int:
    return len(path.read_text(encoding="utf-8").splitlines())


def candidate_files(root: Path) -> list[str]:
    found: set[str] = set()
    result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", "--", *ROOTS],
        check=True,
        capture_output=True,
    )
    for rel in result.stdout.decode("utf-8").split("\0"):
        if rel and is_production(rel) and (root / rel).is_file():
            found.add(rel)
    for base in ROOTS:
        start = root / base
        if not start.exists():
            continue
        if start.is_file():
            rel = start.relative_to(root).as_posix()
            if is_production(rel):
                found.add(rel)
            continue
        for dirpath, dirnames, filenames in os.walk(start):
            dirnames.sort()
            for filename in sorted(filenames):
                rel = (Path(dirpath) / filename).relative_to(root).as_posix()
                if is_production(rel):
                    found.add(rel)
    return sorted(found)


def evaluate(sizes: dict[str, int], legacy: dict[str, int]) -> list[str]:
    problems: list[str] = []
    for rel in sorted(sizes):
        count = sizes[rel]
        if rel in legacy:
            ceiling = legacy[rel]
            if count > ceiling:
                problems.append(
                    f"{rel}: {count} lines exceeds legacy ceiling {ceiling}"
                )
            elif count <= MAX_LINES:
                problems.append(
                    f"{rel}: {count} lines is at or below {MAX_LINES}; remove it from LEGACY_MAX_LINES"
                )
        elif count > MAX_LINES:
            problems.append(
                f"{rel}: {count} lines exceeds the {MAX_LINES}-line ceiling"
            )
    for rel in sorted(legacy):
        if rel not in sizes:
            problems.append(
                f"{rel}: listed in LEGACY_MAX_LINES but no longer a production source file"
            )
    return problems


class SelfTest(unittest.TestCase):
    def test_production_filtering(self) -> None:
        accepted = [
            "crates/normadb-types/src/model.rs",
            "conformance/oracle/src/lib.rs",
            "sdk/python/src/normadb/models.py",
            "sdk/typescript/src/types.ts",
            "sdk/rust/src/client.rs",
        ]
        rejected = [
            "crates/normadb-query/tests/tritemporal.rs",
            "crates/normad/src/state/tests.rs",
            "crates/normadb-write/src/build/snapshot/behavior_tests.rs",
            "crates/normadb-write/src/build/snapshot/tests.rs",
            "crates/normadb-pack/src/analyzers/tables.rs",
            "crates/normadb-types/README.md",
            "sdk/python/tests/test_contract.py",
            "other/src/file.rs",
        ]
        for rel in accepted:
            with self.subTest(rel=rel):
                self.assertTrue(is_production(rel))
        for rel in rejected:
            with self.subTest(rel=rel):
                self.assertFalse(is_production(rel))

    def test_ceiling_and_ratchet(self) -> None:
        sizes = {
            "a/src/ok.rs": MAX_LINES,
            "a/src/new.rs": MAX_LINES + 1,
            "a/src/legacy_same.rs": 900,
            "a/src/legacy_shrunk.rs": 850,
            "a/src/legacy_grown.rs": 901,
            "a/src/legacy_under.rs": 800,
        }
        legacy = {
            "a/src/legacy_same.rs": 900,
            "a/src/legacy_shrunk.rs": 900,
            "a/src/legacy_grown.rs": 900,
            "a/src/legacy_under.rs": 900,
            "a/src/legacy_missing.rs": 1200,
        }
        self.assertEqual(
            evaluate(sizes, legacy),
            [
                "a/src/legacy_grown.rs: 901 lines exceeds legacy ceiling 900",
                "a/src/legacy_under.rs: 800 lines is at or below 800; remove it from LEGACY_MAX_LINES",
                "a/src/new.rs: 801 lines exceeds the 800-line ceiling",
                "a/src/legacy_missing.rs: listed in LEGACY_MAX_LINES but no longer a production source file",
            ],
        )

    def test_clean_tree_passes(self) -> None:
        sizes = {
            "a/src/ok.rs": 400,
            "a/src/legacy.rs": 820,
        }
        legacy = {"a/src/legacy.rs": 900}
        self.assertEqual(evaluate(sizes, legacy), [])

    def test_line_count(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.rs"
            path.write_text("one\ntwo\nthree\n", encoding="utf-8")
            self.assertEqual(line_count(path), 3)


def self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelfTest)
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    return 0 if result.wasSuccessful() else 1


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Enforce the 800-line production source ceiling with a legacy ratchet."
    )
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--root", default=None)
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = Path(args.root) if args.root else Path(__file__).resolve().parent.parent
    files = candidate_files(root)
    sizes = {rel: line_count(root / rel) for rel in files}
    problems = evaluate(sizes, LEGACY_MAX_LINES)
    for problem in problems:
        print(problem)
    if problems:
        print(f"check-file-sizes: {len(problems)} problem(s)", file=sys.stderr)
        return 1
    print(
        f"check-file-sizes: {len(sizes)} production file(s) within ceilings ({len(LEGACY_MAX_LINES)} legacy)",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
