#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
usage: run-tlc.sh <model dir> < expectations

Each expectation line is: <config.cfg> <spec.tla> <expect> [extra TLC flags...]
where <expect> is "pass", "invariant:<Name>" or "temporal".

Every .cfg in the model dir must be listed exactly once, either in the
expectations or in TLC_EXCLUDED (space-separated config names).

Environment: TLC_JAVA (java binary), TLC_JAR (tla2tools.jar),
TLC_FLAGS (extra flags for every run), TLC_EXCLUDED, TLC_WORKERS (default 2),
TLC_HEAP (default 1800m).
EOF
  exit 2
}

[ $# -eq 1 ] || usage
dir=$1
: "${TLC_JAVA:?}" "${TLC_JAR:?}"
workers=${TLC_WORKERS:-2}
heap=${TLC_HEAP:-1800m}
read -r -a common_flags <<< "${TLC_FLAGS:-}"
read -r -a excluded <<< "${TLC_EXCLUDED:-}"

cd "$dir"
mapfile -t lines < <(grep -v '^[[:space:]]*$')

listed=()
for line in "${lines[@]}"; do
  read -r -a f <<< "$line"
  listed+=("${f[0]}")
done
for x in "${excluded[@]}"; do
  listed+=("$x")
done

want=$(printf '%s\n' "${listed[@]}" | sort)
have=$(find . -maxdepth 1 -name '*.cfg' -printf '%f\n' | sort)
if [ "$want" != "$have" ]; then
  echo "configs listed (expectations plus TLC_EXCLUDED) differ from the .cfg files in $dir:" >&2
  diff <(printf '%s\n' "$want") <(printf '%s\n' "$have") >&2 || true
  exit 1
fi
dups=$(printf '%s\n' "$want" | uniq -d)
if [ -n "$dups" ]; then
  echo "configs listed more than once: $dups" >&2
  exit 1
fi

meta_base=$(mktemp -d)
trap 'rm -rf "$meta_base"' EXIT
failed=()
for line in "${lines[@]}"; do
  read -r -a f <<< "$line"
  cfg=${f[0]}
  spec=${f[1]}
  expect=${f[2]}
  extra=("${f[@]:3}")
  meta=$(mktemp -d "$meta_base/meta.XXXXXX")
  log="$meta_base/${cfg%.cfg}.log"
  echo "::group::$cfg ($spec, expect $expect)"
  status=0
  "$TLC_JAVA" "-Xmx$heap" -XX:+UseParallelGC -cp "$TLC_JAR" tlc2.TLC \
    -workers "$workers" -noGenerateSpecTE -metadir "$meta" \
    "${common_flags[@]}" "${extra[@]}" -config "$cfg" "$spec" 2>&1 | tee "$log" || status=$?
  echo "::endgroup::"
  ok=0
  case $expect in
    pass)
      if [ "$status" -eq 0 ] && grep -q 'Model checking completed. No error has been found.' "$log"; then ok=1; fi
      ;;
    invariant:*)
      name=${expect#invariant:}
      if [ "$status" -ne 0 ] && grep -q "Invariant $name is violated" "$log"; then ok=1; fi
      ;;
    temporal)
      if [ "$status" -ne 0 ] && grep -q 'Temporal properties were violated' "$log"; then ok=1; fi
      ;;
    *)
      echo "unknown expectation '$expect' for $cfg" >&2
      exit 2
      ;;
  esac
  if [ "$ok" -eq 1 ]; then
    echo "$cfg: $expect as expected"
  else
    echo "::error::$cfg: expected $expect, TLC exited with $status"
    failed+=("$cfg")
  fi
  rm -rf "$meta"
done

if [ "${#failed[@]}" -ne 0 ]; then
  echo "unexpected TLC results: ${failed[*]}" >&2
  exit 1
fi
