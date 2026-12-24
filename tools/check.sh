#!/bin/sh
# Run this before every merge into main: there is no CI. Name packages to check fewer: tools/check.sh engine/core
# Cold and without cached verdicts, because rebuilds in Blood 0.0.19 can keep old code.
set -eu
cd "$(dirname "$0")/.."
export PATH="$HOME/.blood/bin:$PATH" BLOOD_QUERY_V2_COLD=1 BLOOD_NO_VERDICT_CACHE=1
blood pkg fetch
blood check
# Some tests explore millions of states, and all of them share the cores. Blood's own limit is 30 s.
blood test --all-reaching --timeout=180 "$@"
