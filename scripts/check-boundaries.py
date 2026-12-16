#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN: dict[str, set[str]] = {
    "normadb-canonical": {
        "normadb-sidecar",
        "normadb-query",
        "normadb-write",
        "normadb-maint",
        "normad",
    },
    "normadb-oracle": {
        "normadb-query",
        "normadb-sidecar",
        "normadb-write",
        "normadb-maint",
        "normad",
    },
    "normadb-protocol": {
        "normadb-store",
        "normadb-query",
        "normadb-write",
        "normadb-maint",
        "normadb-canonical",
        "normadb-sidecar",
        "normadb-pack",
        "normadb-arith",
        "normad",
        "tokio",
        "axum",
    },
    "normadb-write": {
        "normadb-query",
        "normadb-maint",
        "normad",
    },
}

ALLOWED_NORMADB_DEPS: dict[str, set[str]] = {
    "normadb-arith": {"normadb-types"},
}

FORBID_NORMADB_PREFIX: set[str] = {"normadb-types"}

UNSAFE_PATTERN = re.compile(r"\bunsafe\s*(?:\{|fn\b|impl\b|trait\b)")


def normal_dep_names(package: dict) -> set[str]:
    return {
        dep["name"]
        for dep in package.get("dependencies", [])
        if dep.get("kind") is None
    }


def check_packages(packages: list[dict]) -> list[str]:
    by_name = {pkg["name"]: pkg for pkg in packages}
    governed = sorted(
        set(FORBIDDEN) | set(ALLOWED_NORMADB_DEPS) | FORBID_NORMADB_PREFIX
    )
    problems: list[str] = []
    for name in governed:
        if name not in by_name:
            problems.append(f"{name}: package missing from cargo metadata")
            continue
        deps = normal_dep_names(by_name[name])
        if name in FORBID_NORMADB_PREFIX:
            for dep in sorted(d for d in deps if d.startswith("normadb-")):
                problems.append(f"{name}: must not depend on {dep}")
        if name in ALLOWED_NORMADB_DEPS:
            allowed = ALLOWED_NORMADB_DEPS[name]
            for dep in sorted(
                d for d in deps if d.startswith("normadb-") and d not in allowed
            ):
                problems.append(f"{name}: normadb dependency {dep} is not allowed")
        if name in FORBIDDEN:
            for dep in sorted(deps & FORBIDDEN[name]):
                problems.append(f"{name}: forbidden dependency on {dep}")
    return problems


def cargo_metadata(root: Path) -> list[dict]:
    result = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--locked", "--format-version", "1"],
        cwd=root,
        check=True,
        capture_output=True,
    )
    return json.loads(result.stdout.decode("utf-8"))["packages"]


def tracked_rust_files(root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", "--", "crates", "conformance"],
        check=True,
        capture_output=True,
    )
    return [
        rel
        for rel in result.stdout.decode("utf-8").split("\0")
        if rel.endswith(".rs")
    ]


def find_unsafe_violations(root: Path, paths: list[str]) -> list[str]:
    problems: list[str] = []
    for rel in sorted(paths):
        if not rel.endswith(".rs"):
            continue
        if not (rel.startswith("crates/") or rel.startswith("conformance/")):
            continue
        if rel.startswith("crates/normadb-arith/"):
            continue
        full = root / rel
        if not full.is_file():
            continue
        for line_no, line in enumerate(
            full.read_text(encoding="utf-8").splitlines(), 1
        ):
            if UNSAFE_PATTERN.search(line):
                problems.append(
                    f"{rel}:{line_no}: unsafe code is only allowed in crates/normadb-arith"
                )
    return problems


class SelfTest(unittest.TestCase):
    def package(
        self,
        name: str,
        normal: tuple[str, ...] = (),
        dev: tuple[str, ...] = (),
        build: tuple[str, ...] = (),
    ) -> dict:
        deps = [{"name": dep, "kind": None} for dep in normal]
        deps.extend({"name": dep, "kind": "dev"} for dep in dev)
        deps.extend({"name": dep, "kind": "build"} for dep in build)
        return {"name": name, "dependencies": deps}

    def valid_packages(self) -> list[dict]:
        return [
            self.package("normadb-types", normal=("serde",)),
            self.package("normadb-arith", normal=("normadb-types", "sha2")),
            self.package(
                "normadb-canonical",
                normal=("normadb-arith", "normadb-types", "parquet"),
            ),
            self.package(
                "normadb-oracle",
                normal=("normadb-canonical", "normadb-pack", "normadb-store"),
                dev=("normadb-query",),
            ),
            self.package(
                "normadb-protocol",
                normal=("serde", "serde_json", "url"),
                dev=("tokio", "axum"),
            ),
            self.package(
                "normadb-write",
                normal=("normadb-store", "normadb-sidecar", "normadb-canonical"),
                dev=("normadb-query",),
            ),
        ]

    def test_valid_graph_passes(self) -> None:
        self.assertEqual(check_packages(self.valid_packages()), [])

    def test_normadb_types_rejects_any_normadb_dependency(self) -> None:
        packages = self.valid_packages()
        packages[0] = self.package("normadb-types", normal=("normadb-arith",))
        problems = check_packages(packages)
        self.assertIn("normadb-types: must not depend on normadb-arith", problems)

    def test_normadb_arith_only_allows_types(self) -> None:
        packages = self.valid_packages()
        packages[1] = self.package(
            "normadb-arith", normal=("normadb-types", "normadb-canonical")
        )
        problems = check_packages(packages)
        self.assertIn(
            "normadb-arith: normadb dependency normadb-canonical is not allowed",
            problems,
        )

    def test_forbidden_dependencies_are_rejected(self) -> None:
        index = {
            "normadb-canonical": 2,
            "normadb-oracle": 3,
            "normadb-protocol": 4,
            "normadb-write": 5,
        }
        for name, forbidden in FORBIDDEN.items():
            for dep in sorted(forbidden):
                with self.subTest(package=name, dep=dep):
                    packages = self.valid_packages()
                    entry = packages[index[name]]
                    packages[index[name]] = self.package(
                        name,
                        normal=tuple(
                            d["name"] for d in entry["dependencies"] if d["kind"] is None
                        )
                        + (dep,),
                    )
                    problems = check_packages(packages)
                    self.assertIn(f"{name}: forbidden dependency on {dep}", problems)

    def test_dev_and_build_dependencies_are_ignored(self) -> None:
        packages = [
            self.package(
                name,
                normal=("serde",),
                dev=("normadb-oracle", "tokio"),
                build=("axum",),
            )
            for name in (
                "normadb-types",
                "normadb-arith",
                "normadb-canonical",
                "normadb-oracle",
                "normadb-protocol",
                "normadb-write",
            )
        ]
        self.assertEqual(check_packages(packages), [])

    def test_missing_governed_package_is_rejected(self) -> None:
        packages = [p for p in self.valid_packages() if p["name"] != "normadb-oracle"]
        problems = check_packages(packages)
        self.assertIn("normadb-oracle: package missing from cargo metadata", problems)

    def test_unsafe_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {
                "crates/normadb-arith/src/lib.rs": "unsafe fn allowed() {}\n",
                "crates/normadb-types/src/lib.rs": "fn bad() { unsafe { x() }; }\n",
                "crates/normadb-oracle/src/lib.rs": "unsafe impl Send for X {}\n",
                "conformance/tests/x.rs": "unsafe trait T {}\n",
                "crates/normadb-pack/src/lib.rs": "#[expect(unsafe_code)]\nlet unsafe_code = 1;\n",
            }
            for rel, body in files.items():
                path = root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(body, encoding="utf-8")
            problems = find_unsafe_violations(root, list(files))
            self.assertEqual(
                problems,
                [
                    "conformance/tests/x.rs:1: unsafe code is only allowed in crates/normadb-arith",
                    "crates/normadb-oracle/src/lib.rs:1: unsafe code is only allowed in crates/normadb-arith",
                    "crates/normadb-types/src/lib.rs:1: unsafe code is only allowed in crates/normadb-arith",
                ],
            )


def self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelfTest)
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    return 0 if result.wasSuccessful() else 1


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Enforce architectural dependency boundaries and the unsafe audit."
    )
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--root", default=None)
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = Path(args.root) if args.root else ROOT
    problems = check_packages(cargo_metadata(root))
    problems.extend(find_unsafe_violations(root, tracked_rust_files(root)))
    for problem in problems:
        print(problem)
    if problems:
        print(f"check-boundaries: {len(problems)} boundary violation(s)", file=sys.stderr)
        return 1
    print("check-boundaries: dependency boundaries and unsafe audit ok", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
