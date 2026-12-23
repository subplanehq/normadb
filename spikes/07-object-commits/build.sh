#!/bin/sh
# Builds the seed runner into the spike's cache folder.
# A cold build, because Blood 0.0.19 rebuilds can keep old code.
cd "$(dirname "$0")" && BLOOD_QUERY_V2_COLD=1 ~/.blood/bin/blood build -o ~/.cache/normadb-spikes/07/sim "$@"
