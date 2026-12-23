#!/bin/sh
# Cold build, then `run.sh` uses the binary.
set -e
cd "$(dirname "$0")/blood"
BLOOD_QUERY_V2_COLD=1 "$HOME/.blood/bin/blood" build perms.main -o "$HOME/.cache/normadb-spikes/05/perms"
