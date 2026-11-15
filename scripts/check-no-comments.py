#!/usr/bin/env python3

from __future__ import annotations

import argparse
import io
import re
import subprocess
import sys
import tokenize
import unittest
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator

SKIPPED_NAMES = {"Cargo.lock", "bun.lock"}
SKIPPED_SUFFIXES = {".md", ".json", ".proptest-regressions"}
HASH_SUFFIXES = {".toml", ".yml", ".yaml", ".sh", ".py"}


@dataclass(frozen=True)
class Comment:
    line: int
    text: str


def first_line(text: str) -> str:
    return text.splitlines()[0].strip() if text.strip() else text.strip()


def is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def rust_comments(src: str) -> list[Comment]:
    found: list[tuple[int, int, str, bool]] = []
    i = 0
    n = len(src)
    line = 1

    def advance(to: int) -> None:
        nonlocal i, line
        line += src.count("\n", i, to)
        i = to

    def raw_string_end(start: int) -> int | None:
        j = start
        hashes = 0
        while j < n and src[j] == "#":
            hashes += 1
            j += 1
        if j >= n or src[j] != '"':
            return None
        closing = '"' + "#" * hashes
        end = src.find(closing, j + 1)
        return n if end < 0 else end + len(closing)

    def quoted_end(start: int) -> int:
        j = start + 1
        while j < n:
            if src[j] == "\\":
                j += 2
                continue
            if src[j] == '"':
                return j + 1
            j += 1
        return n

    while i < n:
        ch = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            end = src.find("\n", i)
            end = n if end < 0 else end
            text = src[i:end]
            doc = (text.startswith("///") and not text.startswith("////")) or text.startswith("//!")
            found.append((line, line, text, doc))
            advance(end)
            continue
        if ch == "/" and nxt == "*":
            depth = 0
            j = i
            while j < n:
                if src.startswith("/*", j):
                    depth += 1
                    j += 2
                elif src.startswith("*/", j):
                    depth -= 1
                    j += 2
                    if depth == 0:
                        break
                else:
                    j += 1
            text = src[i:j]
            doc = (
                (text.startswith("/**") and not text.startswith("/***") and text != "/**/")
                or text.startswith("/*!")
            )
            start_line = line
            advance(j)
            found.append((start_line, line, text, doc))
            continue
        prev = src[i - 1] if i > 0 else ""
        if not is_ident_char(prev):
            for prefix in ("br", "cr", "r"):
                if src.startswith(prefix, i):
                    end = raw_string_end(i + len(prefix))
                    if end is not None:
                        advance(end)
                        break
            else:
                end = None
            if end is not None:
                continue
            if ch in "bc" and nxt == '"':
                advance(quoted_end(i + 1))
                continue
        if ch == '"':
            advance(quoted_end(i))
            continue
        if ch == "'":
            if nxt == "\\":
                j = i + 3
                while j < n and src[j] != "'":
                    j += 1
                advance(min(j + 1, n))
                continue
            if i + 2 < n and src[i + 2] == "'" and nxt != "\n":
                advance(i + 3)
                continue
            advance(i + 1)
            continue
        if ch.isalnum() or ch == "_":
            j = i
            while j < n and is_ident_char(src[j]):
                j += 1
            advance(j)
            continue
        advance(i + 1)

    lines = src.split("\n")
    out: list[Comment] = []
    k = 0
    while k < len(found):
        start, end, text, doc = found[k]
        if doc:
            k += 1
            continue
        if text.startswith("// SAFETY:") or text.startswith("// SAFETY "):
            run_end = k
            while (
                run_end + 1 < len(found)
                and found[run_end + 1][0] == found[run_end][0] + 1
                and found[run_end + 1][2].startswith("//")
                and not found[run_end + 1][3]
                and lines[found[run_end + 1][0] - 1].lstrip().startswith("//")
            ):
                run_end += 1
            nxt_line = found[run_end][1]
            while nxt_line < len(lines):
                stripped = lines[nxt_line].strip()
                if stripped and not stripped.startswith("#["):
                    break
                nxt_line += 1
            target = lines[nxt_line] if nxt_line < len(lines) else ""
            if re.search(r"\bunsafe\b", target):
                k = run_end + 1
                continue
        out.append(Comment(start, first_line(text)))
        k += 1
    return out


REGEX_PRECEDERS = set("(,=:[!&|?{};+-*%<>~^")
REGEX_KEYWORDS = {"return", "typeof", "instanceof", "in", "of", "new", "delete", "void", "throw", "case", "do", "else", "yield", "await"}


def ts_comments(src: str) -> list[Comment]:
    out: list[Comment] = []
    i = 0
    n = len(src)
    line = 1
    last_token = ""
    brace_stack: list[str] = []

    def advance(to: int) -> None:
        nonlocal i, line
        line += src.count("\n", i, to)
        i = to

    def skip_quoted(quote: str) -> None:
        j = i + 1
        while j < n:
            if src[j] == "\\":
                j += 2
                continue
            if src[j] == quote or (src[j] == "\n" and quote != "`"):
                break
            j += 1
        advance(min(j + 1, n))

    def skip_template() -> None:
        j = i
        while j < n:
            if src[j] == "\\":
                j += 2
                continue
            if src[j] == "`":
                advance(j + 1)
                return
            if src.startswith("${", j):
                advance(j + 2)
                brace_stack.append("template")
                return
            j += 1
        advance(n)

    while i < n:
        ch = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            end = src.find("\n", i)
            end = n if end < 0 else end
            out.append(Comment(line, src[i:end].strip()))
            advance(end)
            continue
        if ch == "/" and nxt == "*":
            end = src.find("*/", i + 2)
            end = n if end < 0 else end + 2
            text = src[i:end]
            if not (text.startswith("/**") and not text.startswith("/***") and text != "/**/"):
                out.append(Comment(line, first_line(text)))
            advance(end)
            continue
        if ch in "'\"":
            skip_quoted(ch)
            last_token = "str"
            continue
        if ch == "`":
            advance(i + 1)
            skip_template()
            last_token = "str"
            continue
        if ch == "{":
            brace_stack.append("code")
            last_token = "{"
            advance(i + 1)
            continue
        if ch == "}":
            kind = brace_stack.pop() if brace_stack else "code"
            advance(i + 1)
            if kind == "template":
                skip_template()
                last_token = "str"
            else:
                last_token = "}"
            continue
        if ch == "/":
            if last_token == "" or last_token in REGEX_PRECEDERS or last_token in REGEX_KEYWORDS:
                j = i + 1
                in_class = False
                while j < n and src[j] != "\n":
                    if src[j] == "\\":
                        j += 2
                        continue
                    if src[j] == "[":
                        in_class = True
                    elif src[j] == "]":
                        in_class = False
                    elif src[j] == "/" and not in_class:
                        break
                    j += 1
                j += 1
                while j < n and is_ident_char(src[j]):
                    j += 1
                advance(j)
                last_token = "regex"
                continue
            last_token = "/"
            advance(i + 1)
            continue
        if is_ident_char(ch) or ch == "$":
            j = i
            while j < n and (is_ident_char(src[j]) or src[j] == "$"):
                j += 1
            last_token = src[i:j]
            advance(j)
            continue
        if not ch.isspace():
            last_token = ch
        advance(i + 1)
    return out


def python_comments(src: str) -> list[Comment]:
    out: list[Comment] = []
    try:
        tokens = list(tokenize.generate_tokens(io.StringIO(src).readline))
    except (tokenize.TokenError, SyntaxError) as err:
        return [Comment(1, f"unparseable Python: {err}")]
    for tok in tokens:
        if tok.type == tokenize.COMMENT:
            if tok.start[0] == 1 and tok.start[1] == 0 and tok.string.startswith("#!"):
                continue
            out.append(Comment(tok.start[0], tok.string.strip()))
    return out


HEREDOC = re.compile(r"<<(-?)\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\2")


def shell_line_comments(lines: list[str], first_line_no: int, allow_shebang: bool) -> list[Comment]:
    out: list[Comment] = []
    quote = ""
    heredocs: list[tuple[str, bool]] = []
    idx = 0
    while idx < len(lines):
        raw = lines[idx]
        line_no = first_line_no + idx
        idx += 1
        if heredocs and not quote:
            delim, strip_tabs = heredocs[0]
            candidate = raw.lstrip("\t") if strip_tabs else raw
            if candidate.strip() == delim:
                heredocs.pop(0)
            continue
        if allow_shebang and line_no == first_line_no and raw.startswith("#!"):
            continue
        j = 0
        n = len(raw)
        while j < n:
            ch = raw[j]
            if quote == "'":
                if ch == "'":
                    quote = ""
                j += 1
                continue
            if quote == '"':
                if ch == "\\":
                    j += 2
                    continue
                if ch == '"':
                    quote = ""
                j += 1
                continue
            if ch == "\\":
                j += 2
                continue
            if ch in "'\"":
                quote = ch
                j += 1
                continue
            if ch == "<":
                match = HEREDOC.match(raw, j)
                if match and not raw.startswith("<<<", j):
                    heredocs.append((match.group(3), match.group(1) == "-"))
                    j = match.end()
                    continue
            if ch == "#" and (j == 0 or raw[j - 1] in " \t;|&()"):
                out.append(Comment(line_no, raw[j:].strip()))
                break
            j += 1
    return out


def shell_comments(src: str) -> list[Comment]:
    return shell_line_comments(src.split("\n"), 1, True)


def toml_comments(src: str) -> list[Comment]:
    out: list[Comment] = []
    i = 0
    n = len(src)
    line = 1
    while i < n:
        ch = src[i]
        if ch == "\n":
            line += 1
            i += 1
            continue
        for delim, escapes in (('"""', True), ("'''", False), ('"', True), ("'", False)):
            if src.startswith(delim, i):
                j = i + len(delim)
                while j < n:
                    if escapes and src[j] == "\\":
                        j += 2
                        continue
                    if src.startswith(delim, j):
                        j += len(delim)
                        while len(delim) == 3 and j < n and src[j] == delim[0]:
                            j += 1
                        break
                    if len(delim) == 1 and src[j] == "\n":
                        break
                    j += 1
                line += src.count("\n", i, j)
                i = j
                break
        else:
            if ch == "#":
                end = src.find("\n", i)
                end = n if end < 0 else end
                out.append(Comment(line, src[i:end].strip()))
                i = end
                continue
            i += 1
    return out


BLOCK_SCALAR = re.compile(r"^(\s*)(?:-\s+)?(?:([^\s:'\"][^:]*?|\"[^\"]*\"|'[^']*'):\s+)?[|>][+-]?[0-9]?[+-]?\s*$")


def yaml_scan_line(raw: str, quote: str) -> tuple[str, int | None]:
    j = 0
    n = len(raw)
    while j < n:
        ch = raw[j]
        if quote == "'":
            if ch == "'":
                if j + 1 < n and raw[j + 1] == "'":
                    j += 2
                    continue
                quote = ""
            j += 1
            continue
        if quote == '"':
            if ch == "\\":
                j += 2
                continue
            if ch == '"':
                quote = ""
            j += 1
            continue
        if ch in "'\"" and (j == 0 or raw[j - 1] in " \t:-[{,"):
            quote = ch
            j += 1
            continue
        if ch == "#" and (j == 0 or raw[j - 1] in " \t"):
            return quote, j
        j += 1
    return quote, None


def yaml_comments(src: str) -> list[Comment]:
    out: list[Comment] = []
    lines = src.split("\n")
    quote = ""
    idx = 0
    while idx < len(lines):
        raw = lines[idx]
        line_no = idx + 1
        idx += 1
        quote, pos = yaml_scan_line(raw, quote)
        if pos is not None:
            out.append(Comment(line_no, raw[pos:].strip()))
            continue
        match = BLOCK_SCALAR.match(raw) if not quote else None
        if not match:
            continue
        parent_indent = len(match.group(1))
        if raw.lstrip().startswith("-"):
            parent_indent += 1
        key = (match.group(2) or "").strip()
        block: list[str] = []
        start = idx
        while idx < len(lines):
            body = lines[idx]
            if body.strip() and len(body) - len(body.lstrip(" ")) <= parent_indent:
                break
            block.append(body)
            idx += 1
        if key == "run":
            out.extend(shell_line_comments(block, start + 1, False))
    return out


def gitignore_comments(src: str) -> list[Comment]:
    return [Comment(no, raw.strip()) for no, raw in enumerate(src.split("\n"), 1) if raw.startswith("#")]


JUST_RECIPE = re.compile(r"^@?[A-Za-z_][A-Za-z0-9_-]*(\s+[^:]*)?:(?!=)")


def just_comments(src: str) -> list[Comment]:
    out: list[Comment] = []
    lines = src.split("\n")
    in_recipe = False
    body_start = False
    for no, raw in enumerate(lines, 1):
        if not raw.strip():
            continue
        indented = raw[0] in " \t"
        if indented and in_recipe:
            if body_start and raw.strip().startswith("#!"):
                body_start = False
                continue
            body_start = False
            out.extend(shell_line_comments([raw], no, False))
            continue
        in_recipe = bool(JUST_RECIPE.match(raw)) and not raw.startswith("[")
        body_start = in_recipe
        if no == 1 and raw.startswith("#!"):
            continue
        out.extend(c for c in shell_line_comments([raw], no, False))
    return out


def checker_for(path: Path) -> Callable[[str], list[Comment]] | None:
    name = path.name
    if name in SKIPPED_NAMES or path.suffix in SKIPPED_SUFFIXES:
        return None
    if "proptest-regressions" in path.parts:
        return None
    if path.suffix == ".rs":
        return rust_comments
    if path.suffix in (".ts", ".mts", ".cts"):
        return ts_comments
    if path.suffix == ".py":
        return python_comments
    if path.suffix == ".sh":
        return shell_comments
    if path.suffix == ".toml":
        return toml_comments
    if path.suffix in (".yml", ".yaml"):
        return yaml_comments
    if name == ".gitignore":
        return gitignore_comments
    if name == "justfile":
        return just_comments
    return None


def tracked_files(root: Path) -> list[Path]:
    result = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, check=True, capture_output=True
    )
    return [Path(p) for p in result.stdout.decode().split("\0") if p]


def scan(root: Path, paths: list[Path]) -> Iterator[str]:
    for rel in paths:
        check = checker_for(rel)
        if check is None:
            continue
        full = root / rel
        if not full.is_file():
            continue
        src = full.read_text(encoding="utf-8")
        for comment in check(src):
            yield f"{rel}:{comment.line}: {comment.text}"


class SelfTest(unittest.TestCase):
    def lines(self, fn: Callable[[str], list[Comment]], src: str) -> list[int]:
        return [c.line for c in fn(src)]

    def test_rust_strings_hide_slashes(self) -> None:
        src = 'let a = "s3://x";\nlet b = r#"//"#;\nlet c = \'/\';\nlet d = br##"/* "# */"##;\nlet e = b"//";\n'
        self.assertEqual(self.lines(rust_comments, src), [])

    def test_rust_lifetimes_and_chars(self) -> None:
        src = "fn f<'a>(x: &'a str) -> char { let q = '\\''; let s = '\"'; 'x' }\nlet y = 1; // gone\n"
        self.assertEqual(self.lines(rust_comments, src), [2])

    def test_rust_nested_block(self) -> None:
        src = "let a = 1; /* /* nested */ still */ let b = \"//\";\nlet c = 2;\n"
        self.assertEqual(self.lines(rust_comments, src), [1])

    def test_rust_docs_allowed(self) -> None:
        src = "//! crate\n/// item\n/** block */\n/*! inner */\nfn f() {}\n//// banner\n/**/\n"
        self.assertEqual(self.lines(rust_comments, src), [6, 7])

    def test_rust_safety(self) -> None:
        src = (
            "// SAFETY: fine\n// continues\n#[expect(unsafe_code, reason = \"x\")]\nlet v = unsafe { f() };\n"
            "// SAFETY: orphan\nlet w = 1;\n"
        )
        self.assertEqual(self.lines(rust_comments, src), [5])

    def test_rust_raw_identifier(self) -> None:
        src = "let r#type = 1; // c\n"
        self.assertEqual(self.lines(rust_comments, src), [1])

    def test_ts(self) -> None:
        src = (
            "/** jsdoc */\nexport const a = 'x//y'; // trailing\nconst r = /a\\/\\/b/g;\n"
            "const t = `${a}//${`/*`}`;\n/* block */\nconst d = 4 / 2 / 1;\n"
        )
        self.assertEqual(self.lines(ts_comments, src), [2, 5])

    def test_python(self) -> None:
        src = "#!/usr/bin/env python3\nx = '#not'  # yes\ny = \"\"\"\n# inside\n\"\"\"\n"
        self.assertEqual(self.lines(python_comments, src), [2])

    def test_shell(self) -> None:
        src = (
            "#!/bin/sh\necho \"a # b\" 'c # d' ${#x} ${x#y} $#\n# full\nls # trailing\n"
            "cat <<'EOF'\n# heredoc\nEOF\necho x#y\n"
        )
        self.assertEqual(self.lines(shell_comments, src), [3, 4])

    def test_toml(self) -> None:
        src = "a = \"s3://x#y\"\nb = 'c#d'\nc = \"\"\"\n# in\n\"\"\"\n# top\nd = 1 # trailing\n"
        self.assertEqual(self.lines(toml_comments, src), [6, 7])

    def test_yaml(self) -> None:
        src = (
            "name: \"a # b\"\nother: 'x # y'\n# top\nkey: v # trail\nscript: |\n  # data\n  more\n"
            "steps:\n  - run: |\n      echo '#'\n      # shell comment\n  - uses: a/b@c#d\n"
        )
        self.assertEqual(self.lines(yaml_comments, src), [3, 4, 11])

    def test_gitignore(self) -> None:
        self.assertEqual(self.lines(gitignore_comments, "# c\n/target/\n\\#literal\n"), [1])

    def test_justfile(self) -> None:
        src = (
            "set shell := [\"bash\", \"-c\"]\n# describe\n[doc(\"Run # things\")]\nrun:\n"
            "    echo \"#\" ${#x}\n    # body\n\nscript:\n    #!/usr/bin/env bash\n    echo ok\n"
        )
        self.assertEqual(self.lines(just_comments, src), [2, 6])


def self_test() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelfTest)
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    return 0 if result.wasSuccessful() else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Reject comments outside the AGENTS.md section 3 allowed set.")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("paths", nargs="*", type=Path)
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = Path(
        subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], check=True, capture_output=True, text=True
        ).stdout.strip()
    )
    paths = args.paths or tracked_files(root)
    violations = list(scan(root, paths))
    for violation in violations:
        print(violation)
    if violations:
        print(f"{len(violations)} forbidden comment(s); see AGENTS.md section 3", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
