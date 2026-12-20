#!/bin/sh
set -eu
cd "$(dirname "$0")"
cfg="${1:-MC.cfg}"
base="$HOME/.cache/normadb-tmp/tla-flush-removal"
mkdir -p "$base"
meta="$(mktemp -d "$base/meta.XXXXXX")"
trap 'rm -rf "$meta"' EXIT
systemd-run --user --scope -q -p MemoryMax=2500M -- \
  "$HOME/.local/opt/jdk21/bin/java" -Xmx1800m -XX:+UseParallelGC \
  -cp "$HOME/.local/opt/tla/tla2tools.jar" tlc2.TLC \
  -workers 2 -deadlock -noGenerateSpecTE -metadir "$meta" -config "$cfg" FlushRemoval.tla
