#!/usr/bin/env bash
set -euo pipefail

check_file() {
  awk -v file="$1" '
    function report(msg) { printf "%s:%d: %s: %s\n", file, NR, msg, $0; bad = 1 }
    /^[[:space:]]*(-[[:space:]]+)?uses:[[:space:]]*/ {
      ref = $0
      sub(/^[[:space:]]*(-[[:space:]]+)?uses:[[:space:]]*/, "", ref)
      gsub(/["'\'']/, "", ref)
      sub(/[[:space:]].*$/, "", ref)
      if (ref ~ /^\.\//) next
      if (ref ~ /^docker:\/\//) {
        if (ref !~ /@sha256:[0-9a-f]{64}$/) report("docker action not pinned by digest")
        next
      }
      if (ref !~ /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.\/-]+@[0-9a-f]{40}$/) report("action not pinned to a 40-character commit SHA")
      next
    }
    /^[[:space:]]*(-[[:space:]]+)?image:[[:space:]]*/ {
      if ($0 !~ /@sha256:[0-9a-f]{64}/) report("container image not pinned by digest")
      next
    }
    /^[[:space:]]*#/ { next }
    /docker[[:space:]]+run/ { in_run = 1 }
    in_run {
      if ($0 ~ /@sha256:[0-9a-f]{64}/) { in_run = 0; next }
      if ($0 !~ /\\[[:space:]]*$/) { report("docker run image not pinned by digest"); in_run = 0 }
    }
    END { exit bad }
  ' "$1"
}

self_test() {
  local dir good bad
  dir=$(mktemp -d)
  good="$dir/good.yml"
  bad="$dir/bad.yml"
  cat > "$good" <<'YAML'
jobs:
  a:
    container:
      image: ghcr.io/x/y:1@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    steps:
      - uses: actions/checkout@0123456789abcdef0123456789abcdef01234567
      - uses: ./.github/actions/local
      - uses: "github/codeql-action/init@0123456789abcdef0123456789abcdef01234567"
      - run: |
          docker run -d --name m \
            -e A \
            img/x:1@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef server
YAML
  cat > "$bad" <<'YAML'
jobs:
  a:
    container:
      image: ubuntu:24.04
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@0123456
      - run: docker run -d img/x:latest
      - run: |
          docker run -d \
            img/x:1 server
YAML
  local good_out bad_out count
  good_out=$(check_file "$good" || true)
  bad_out=$(check_file "$bad" || true)
  rm -rf "$dir"
  if [ -n "$good_out" ]; then
    echo "self-test: pinned fixture was rejected" >&2
    echo "$good_out" >&2
    return 1
  fi
  count=$(printf '%s\n' "$bad_out" | grep -c . || true)
  if [ "$count" -ne 5 ]; then
    echo "self-test: expected 5 violations in the unpinned fixture, got $count" >&2
    echo "$bad_out" >&2
    return 1
  fi
  echo "check-workflow-action-pins: self-test passed"
}

main() {
  if [ "${1:-}" = "--self-test" ]; then
    self_test
    return
  fi
  local root status=0 files
  root=$(git rev-parse --show-toplevel)
  cd "$root"
  files=$(git ls-files '.github/workflows/*.yml' '.github/workflows/*.yaml' '.github/actions/**/*.yml' '.github/actions/**/*.yaml')
  for f in $files; do
    check_file "$f" || status=1
  done
  if [ "$status" -ne 0 ]; then
    echo "unpinned actions or images found" >&2
  fi
  return "$status"
}

main "$@"
