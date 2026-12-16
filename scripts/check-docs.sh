#!/usr/bin/env bash
set -euo pipefail

exec python3 -I - "$@" <<'PY'
import argparse
import collections
import os
import re
import subprocess
import sys
import tempfile
import urllib.parse

ROOT_DOCS = ("README.md", "AGENTS.md")
REACHABLE_DIRS = ("docs/",)
SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
ATX = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+(.*?))?(?:[ \t]+#+)?[ \t]*$")
SETEXT = re.compile(r"^ {0,3}(=+|-+)[ \t]*$")
INLINE_LINK = re.compile(
    r"\]\(\s*(<[^>\n]*>|[^()\s]*(?:\([^()\s]*\)[^()\s]*)*)"
    r"(?:\s+(?:\"[^\"]*\"|'[^']*'|\([^)]*\)))?\s*\)"
)
REF_DEF = re.compile(r"^ {0,3}\[[^\]\n]+\]:[ \t]*(<[^>\n]*>|\S+)", re.M)
HTML_LINK = re.compile(r"<(?:a|img)\b[^>]*?\b(?:href|src)=\"([^\"]*)\"", re.I)
HTML_ANCHOR = re.compile(r"<a\b[^>]*?\b(?:id|name)=\"([^\"]+)\"", re.I)
HTML_COMMENT = re.compile(r"<!--.*?-->", re.S)
CODE_SPAN = re.compile(r"(`+)(.+?)(?<!`)\1(?!`)", re.S)
HTML_TAG = re.compile(r"<[^>]+>")
MD_LINK_TEXT = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")


def blank(text):
    return re.sub(r"[^\n]", " ", text)


def strip_fences(text):
    out = []
    fence = None
    for line in text.split("\n"):
        m = FENCE.match(line)
        if fence is None:
            if m:
                fence = m.group(1)
                out.append("")
                continue
            out.append(line)
        else:
            if m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and line.strip() == m.group(1):
                fence = None
            out.append("")
    return "\n".join(out)


def scrub(text):
    text = strip_fences(text)
    text = HTML_COMMENT.sub(lambda m: blank(m.group(0)), text)
    text = CODE_SPAN.sub(lambda m: blank(m.group(0)), text)
    return text


def slugify(heading):
    text = CODE_SPAN.sub(lambda m: m.group(2).strip(), heading)
    text = MD_LINK_TEXT.sub(lambda m: m.group(1), text)
    text = HTML_TAG.sub("", text)
    text = text.replace("*", "")
    text = text.strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def anchors_of(text):
    found = set()
    counts = collections.Counter()
    lines = strip_fences(text).split("\n")
    prev = ""
    for line in lines:
        heading = None
        m = ATX.match(line)
        if m:
            heading = m.group(2) or ""
        else:
            s = SETEXT.match(line)
            p = prev.strip()
            if s and p and not ATX.match(prev) and p[0] not in "|-*+>#" and not re.match(r"^\d+[.)]\s", p):
                heading = p
        if heading is not None:
            base = slugify(heading)
            n = counts[base]
            counts[base] += 1
            found.add(base if n == 0 else f"{base}-{n}")
        prev = line
    for m in HTML_ANCHOR.finditer(text):
        found.add(m.group(1).lower())
    return found


def tracked_files(root):
    out = subprocess.run(
        ["git", "-C", root, "ls-files", "-z"],
        check=True,
        stdout=subprocess.PIPE,
    ).stdout.decode("utf-8")
    return sorted(p for p in out.split("\0") if p)


def links_of(text):
    clean = scrub(text)
    found = []
    for rx in (INLINE_LINK, REF_DEF, HTML_LINK):
        for m in rx.finditer(clean):
            target = m.group(1)
            if target.startswith("<") and target.endswith(">"):
                target = target[1:-1]
            line = clean.count("\n", 0, m.start(1)) + 1
            found.append((line, target))
    found.sort()
    return found


def resolve(src, target, files, dirs):
    path, _, fragment = target.partition("#")
    path = urllib.parse.unquote(path.split("?", 1)[0])
    fragment = urllib.parse.unquote(fragment)
    if not path:
        return src, fragment, True
    if path.startswith("/"):
        joined = path.lstrip("/")
    else:
        joined = os.path.join(os.path.dirname(src), path)
    norm = os.path.normpath(joined).replace(os.sep, "/")
    if norm == ".":
        norm = ""
    if norm.startswith("../") or norm == "..":
        return norm, fragment, False
    if norm in files:
        return norm, fragment, True
    if norm == "" or norm in dirs:
        readme = (norm + "/README.md").lstrip("/")
        return (readme if readme in files else norm), fragment, True
    return norm, fragment, False


def check(root, allow_missing):
    files_list = tracked_files(root)
    files = set(files_list)
    dirs = set()
    for f in files_list:
        parts = f.split("/")[:-1]
        for i in range(1, len(parts) + 1):
            dirs.add("/".join(parts[:i]))
    md = [f for f in files_list if f.lower().endswith(".md") and os.path.isfile(os.path.join(root, f))]
    texts = {}
    for f in md:
        with open(os.path.join(root, f), encoding="utf-8") as fh:
            texts[f] = fh.read()
    anchor_cache = {}
    allowed = {os.path.normpath(a).replace(os.sep, "/") for a in allow_missing}
    problems = []
    edges = collections.defaultdict(set)
    for f in md:
        for line, target in links_of(texts[f]):
            if not target or SCHEME.match(target):
                continue
            dest, fragment, ok = resolve(f, target, files, dirs)
            if not ok:
                if dest in allowed:
                    continue
                problems.append((f, line, f"broken link {target!r}: {dest or '.'} is not a tracked file"))
                continue
            if dest in texts:
                edges[f].add(dest)
                if fragment:
                    if dest not in anchor_cache:
                        anchor_cache[dest] = anchors_of(texts[dest])
                    if fragment.lower() not in anchor_cache[dest]:
                        problems.append((f, line, f"broken anchor {target!r}: no heading #{fragment} in {dest}"))
    seen = set()
    queue = collections.deque(r for r in ROOT_DOCS if r in texts)
    seen.update(queue)
    while queue:
        cur = queue.popleft()
        for nxt in sorted(edges[cur]):
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    for f in md:
        if f.startswith(REACHABLE_DIRS) and f not in seen:
            problems.append((f, 1, "not reachable by links from README.md or AGENTS.md"))
    problems.sort()
    return problems, len(md)


def git_repo(root, fixtures):
    for path, body in fixtures.items():
        full = os.path.join(root, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as fh:
            fh.write(body)
    subprocess.run(["git", "init", "-q", root], check=True)
    subprocess.run(["git", "-C", root, "add", "-A"], check=True)


def self_test():
    good = {
        "README.md": "# Top\n\nSee [guide](docs/guide.md#set-up-db_root) and [arch](ARCHITECTURE.md).\n"
        "[ext](https://example.org/x.md) [mail](mailto:a@b.c) [self](#top)\n",
        "AGENTS.md": "# Agents\n\n## 6. Documentation map\n\n[docs](docs/guide.md#6-documentation-map-1)\n",
        "docs/guide.md": "# Guide\n\n## Set up `db_root`\n\n## 6. Documentation map\n\n## 6. Documentation map\n\n"
        "Back to [agents](../AGENTS.md#6-documentation-map) and [map][m].\n\n[m]: <../ARCHITECTURE.md>\n",
        "ARCHITECTURE.md": "Architecture\n====\n\n```md\n[not a link](missing.md)\n```\n\n`[code](missing.md)`\n"
        "<!-- [hidden](missing.md) -->\n[up](README.md#top)\n",
    }
    bad = {
        "README.md": "# Top\n\n[gone](docs/gone.md)\n[anchor](docs/guide.md#nope)\n"
        "[allowed](docs/dev/ci.md)\n[escape](../outside.md)\n",
        "docs/guide.md": "# Guide\n\n[self](#missing)\n",
        "docs/orphan.md": "# Orphan\n",
        "docs/lonely.md": "# Lonely\n\n[guide](guide.md)\n",
    }
    expected_bad = [
        ("README.md", 3, "broken link 'docs/gone.md': docs/gone.md is not a tracked file"),
        ("README.md", 4, "broken anchor 'docs/guide.md#nope': no heading #nope in docs/guide.md"),
        ("README.md", 6, "broken link '../outside.md': ../outside.md is not a tracked file"),
        ("docs/guide.md", 3, "broken anchor '#missing': no heading #missing in docs/guide.md"),
        ("docs/lonely.md", 1, "not reachable by links from README.md or AGENTS.md"),
        ("docs/orphan.md", 1, "not reachable by links from README.md or AGENTS.md"),
    ]
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        g = os.path.join(tmp, "good")
        git_repo(g, good)
        got, _ = check(g, [])
        if got:
            failures.append(f"good fixture reported {got}")
        b = os.path.join(tmp, "bad")
        git_repo(b, bad)
        got, _ = check(b, ["docs/dev/ci.md"])
        if got != expected_bad:
            failures.append(f"bad fixture reported {got}, expected {expected_bad}")
        got, _ = check(b, [])
        if ("README.md", 5, "broken link 'docs/dev/ci.md': docs/dev/ci.md is not a tracked file") not in got:
            failures.append("missing link was not reported without --allow-missing")
    for f in failures:
        print(f"self-test: {f}", file=sys.stderr)
    if failures:
        return 1
    print("check-docs self-test: ok", file=sys.stderr)
    return 0


def main():
    parser = argparse.ArgumentParser(prog="check-docs.sh")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--allow-missing", action="append", default=[], metavar="PATH")
    parser.add_argument("--root", default=None)
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    root = args.root or subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        check=True,
        stdout=subprocess.PIPE,
    ).stdout.decode("utf-8").strip()
    problems, count = check(root, args.allow_missing)
    for f, line, msg in problems:
        print(f"{f}:{line}: {msg}")
    if problems:
        print(f"check-docs: {len(problems)} problem(s) in {count} Markdown files", file=sys.stderr)
        return 1
    print(f"check-docs: {count} Markdown files ok", file=sys.stderr)
    return 0


sys.exit(main())
PY
