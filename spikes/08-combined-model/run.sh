#!/bin/sh
# Rebuilds cold and reruns everything in results/. About 8 minutes, and up to 9.5 GB of memory.
set -e
cd "$(dirname "$0")"
L=$HOME/.cache/normadb-spikes
run() { flock -x "$L/cpu.gate" true; echo "\$ joint $*"; flock -s "$L/cpu.lock" "$L/08/joint" "$@"; }
ulimit -v 9500000
flock -s "$L/cpu.lock" ./build.sh
{
  date -Is; "$HOME/.blood/bin/blood" --version; echo "cold build: .blood and the old binary deleted, BLOOD_QUERY_V2_COLD=1"
  sha256sum ./*.blood
} > results/setup.txt
{
  for f in - b s r p f; do run explore 2 4 $f 9000000; done
  for f in bs br sr rp; do run explore 2 4 $f 9000000; done
  run explore 2 5 bs 9000000
  run explore 3 4 - 9000000
  for f in bsp fp bsrpf; do run explore 2 4 $f 9000000; done
  run explore 3 5 bsrpf 7000000
} > results/explore.txt
run bugs 2 4 5000000 > results/bugs.txt
{ run jobs 2 9000000; run jobs 3 9000000; } > results/jobs.txt
run walks 0 1000000 300 > results/walks.txt
run walk-bugs 60000 200 > results/walk-bugs.txt
{ run limits; run stream; } > results/limits.txt
BLOOD_QUERY_V2_COLD=1 BLOOD_NO_VERDICT_CACHE=1 flock -s "$L/cpu.lock" "$HOME/.blood/bin/blood" test --release > results/tests.txt 2>&1
echo done
