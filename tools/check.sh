#!/bin/sh
# There is no CI: run this before every merge into main. To test one package: tools/check.sh engine/core
# Cold and without cached verdicts, because rebuilds in Blood 0.0.19 can keep old code.
set -eu
cd "$(dirname "$0")/.."
export PATH="$HOME/.blood/bin:$PATH" BLOOD_QUERY_V2_COLD=1 BLOOD_NO_VERDICT_CACHE=1
blood pkg fetch
blood check
blood test --all-reaching --timeout=180 "$@"
