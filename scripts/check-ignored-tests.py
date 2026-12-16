#!/usr/bin/env python3

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import unittest
from dataclasses import dataclass
from pathlib import Path

KINDS = ("nightly", "manual", "needs-env")
IGNORE_ATTR = re.compile(
    r"#\[\s*(?:cfg_attr\s*\((?:[^()\[\]]|\([^()]*\))*?,\s*)?ignore\b"
    r"(?P<value>\s*=\s*\"(?P<reason>(?:[^\"\\]|\\.)*)\")?"
)
FN_NAME = re.compile(r"\bfn\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)")
REASON = re.compile(r"^(?P<kind>nightly|manual|needs-env):\s*(?P<rest>\S.*)$", re.DOTALL)
ENV_VAR = re.compile(r"^[A-Z][A-Z0-9_]*\b")


@dataclass(frozen=True)
class IgnoredTest:
    path: str
    line: int
    name: str
    reason: str | None


def find_ignored(path: str, src: str) -> list[IgnoredTest]:
    found: list[IgnoredTest] = []
    for match in IGNORE_ATTR.finditer(src):
        line_start = src.rfind("\n", 0, match.start()) + 1
        if src[line_start:match.start()].lstrip().startswith("//"):
            continue
        fn = FN_NAME.search(src, match.end())
        found.append(
            IgnoredTest(
                path=path,
                line=src.count("\n", 0, match.start()) + 1,
                name=fn.group("name") if fn else "?",
                reason=match.group("reason"),
            )
        )
    return found


def problems(test: IgnoredTest) -> list[str]:
    if test.reason is None:
        return [f"#[ignore] on `{test.name}` needs a reason: #[ignore = \"<kind>: why\"], kind one of {', '.join(KINDS)}"]
    match = REASON.match(test.reason)
    if not match:
        return [f"#[ignore] reason on `{test.name}` must start with one of {', '.join(k + ':' for k in KINDS)} followed by an explanation"]
    if match.group("kind") == "needs-env" and not ENV_VAR.match(match.group("rest")):
        return [f"needs-env reason on `{test.name}` must name the environment variable first, e.g. `needs-env: NORMADB_S3_ENDPOINT ...`"]
    return []


def tracked_rust_files(root: Path) -> list[str]:
    result = subprocess.run(["git", "ls-files", "-z", "*.rs"], cwd=root, check=True, capture_output=True)
    return [p for p in result.stdout.decode().split("\0") if p]


def collect(root: Path) -> list[IgnoredTest]:
    tests: list[IgnoredTest] = []
    for rel in tracked_rust_files(root):
        path = root / rel
        if path.is_file():
            tests.extend(find_ignored(rel, path.read_text(encoding="utf-8")))
    return tests


def nightly_filter(tests: list[IgnoredTest]) -> str:
    names = sorted({t.name for t in tests if t.reason and t.reason.startswith("nightly:")})
    if not names:
        return "none()"
    return " | ".join(f"test(/(^|::){name}$/)" for name in names)


class SelfTest(unittest.TestCase):
    def check(self, src: str) -> list[list[str]]:
        return [problems(t) for t in find_ignored("x.rs", src)]

    def test_accepts_kinds(self) -> None:
        src = (
            '#[test]\n#[ignore = "nightly: runs for ten minutes"]\nfn slow() {}\n'
            '#[test]\n#[ignore = "manual: needs a human to read the output"]\nfn eyeball() {}\n'
            '#[test]\n#[ignore = "needs-env: NORMADB_S3_ENDPOINT points at a live S3"]\nfn live() {}\n'
            '#[test]\n#[cfg_attr(miri, ignore = "nightly: too slow under Miri")]\nfn heavy() {}\n'
        )
        self.assertEqual(self.check(src), [[], [], [], []])

    def test_rejects(self) -> None:
        src = (
            "#[test]\n#[ignore]\nfn bare() {}\n"
            '#[test]\n#[ignore = "flaky"]\nfn flaky() {}\n'
            '#[test]\n#[ignore = "needs-env: set the endpoint"]\nfn vague() {}\n'
            '#[test]\n#[ignore = "nightly:"]\nfn empty() {}\n'
            "#[test]\n#[cfg_attr(miri, ignore)]\nfn miri() {}\n"
        )
        results = self.check(src)
        self.assertEqual(len(results), 5)
        self.assertTrue(all(results))

    def test_skips_line_comments_and_finds_names(self) -> None:
        src = '// #[ignore]\n#[test]\n#[ignore = "nightly: long"]\nasync fn long_run() {}\n'
        tests = find_ignored("x.rs", src)
        self.assertEqual([(t.line, t.name) for t in tests], [(3, "long_run")])
        self.assertEqual(nightly_filter(tests), "test(/(^|::)long_run$/)")
        self.assertEqual(nightly_filter([]), "none()")


def self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelfTest)
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    return 0 if result.wasSuccessful() else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Require a kind prefix on every #[ignore] reason.")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--nightly-filter", action="store_true", help="print a nextest filterset of nightly-kind tests")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = Path(__file__).resolve().parent.parent
    tests = collect(root)
    if args.nightly_filter:
        print(nightly_filter(tests))
        return 0
    status = 0
    for test in tests:
        for problem in problems(test):
            print(f"{test.path}:{test.line}: {problem}")
            status = 1
    if status == 0:
        print(f"check-ignored-tests: {len(tests)} ignored test(s), all with a kind prefix")
    return status


if __name__ == "__main__":
    sys.exit(main())
