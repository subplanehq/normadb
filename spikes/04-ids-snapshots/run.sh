#!/bin/sh
# Rebuilds from scratch, runs the tests and reruns everything in results/. Needs about 5 GB of memory.
# A normal Blood rebuild can keep running old code, so every build and test here is a cold one.
set -e
export BLOOD_QUERY_V2_COLD=1 BLOOD_NO_VERDICT_CACHE=1
export PATH="$HOME/.blood/bin:$PATH"
cd "$(dirname "$0")/blood"
BIN=${BIN:-$HOME/.cache/normadb-spikes/04/ids.main}
LOCKS=$HOME/.cache/normadb-spikes
OUT=../results
shared() { flock -x "$LOCKS/cpu.gate" true && flock -s "$LOCKS/cpu.lock" "$@"; }
run() { shared "$BIN" "$@"; }
rm -rf .blood ../repro/tuple-field-option/.blood "$BIN"
blood pkg fetch
shared blood build ids.main -o "$BIN"
sha256sum "$BIN"
shared blood test --release
{
  run store 2 5 c; run store 2 5 cr; run store 2 5 cp; run store 2 5 cf; run store 2 5 cfp
  run store 2 5 cfpr 16000000
  run store 3 5 c 6000000
  run store 3 6 cfpr 5000000
  run store-walks 1000000 100
} > $OUT/store.txt
run store-bugs > $OUT/store-bugs.txt
run lineage 8 > $OUT/lineage.txt
run rules > $OUT/rules.txt
run clusters > $OUT/clusters.txt
run conflicts > $OUT/conflicts.txt
run count > $OUT/counting.txt
run agree 50000 >> $OUT/counting.txt
run expand 2000 > $OUT/expand.txt
