#!/bin/sh
# Always a cold build with the old binary and store deleted first, because Blood 0.0.19 rebuilds can keep old code.
set -e
cd "$(dirname "$0")"
OUT=$HOME/.cache/normadb-spikes/08
mkdir -p "$OUT"
rm -rf .blood "$OUT/joint"
BLOOD_QUERY_V2_COLD=1 "$HOME/.blood/bin/blood" build joint.main -o "$OUT/joint"
