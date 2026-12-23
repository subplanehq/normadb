#!/bin/sh
# Checks both SDKs: types, style, tests, and that the packages build.
# Needs Python 3.11 or newer and Node 22.18 or newer.
set -eu
cd "$(dirname "$0")/python"
[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install -q --disable-pip-version-check -e '.[dev]' build
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python -m pytest -q
.venv/bin/python -m build --wheel --outdir "$(mktemp -d)" . >/dev/null

cd ../typescript
npm ci --silent --no-fund --no-audit
npm run --silent check
npm test --silent
npm pack --dry-run --silent >/dev/null
echo "sdk: all checks passed"
