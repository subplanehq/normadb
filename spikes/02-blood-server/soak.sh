#!/usr/bin/env bash
# Spike 2 soak. soak.sh [SECONDS=28800] [CLIENTS=12] [ABUSERS=4] [PORT=7720]
# Runs the Blood server under load and abuse, stops it with SIGTERM, checks that nothing is left
# behind, and writes results/soak-*/{server,load,summary}.txt. Exit 0 = pass. Safe to stop with Ctrl-C.
set -u
SECS=${1:-28800} CLIENTS=${2:-12} ABUSERS=${3:-4} PORT=${4:-7720}
for a in "$SECS" "$CLIENTS" "$ABUSERS" "$PORT"; do
  case $a in ''|*[!0-9]*) echo "usage: soak.sh [SECONDS] [CLIENTS] [ABUSERS] [PORT], numbers only"; exit 2;; esac
done
HERE=$(cd "$(dirname "$0")" && pwd); BIN=$HOME/.cache/normadb-spikes/02; DATA=$HOME/.cache/normadb-spikes/v64m.dat
[ -x "$BIN/cscan" ] || gcc -O3 -march=x86-64-v3 -pthread "$HERE/cref/scan.c" -o "$BIN/cscan" || exit 2
[ -x "$BIN/bscan" ] || (cd "$HERE/scan" && "$HOME/.blood/bin/blood" build -o "$BIN/bscan") || exit 2
[ -f "$DATA" ] || "$BIN/cscan" gen 65536 "$DATA" || exit 2
listening() { [ -n "$(ss -Hltn "sport = :$PORT")" ]; }
if listening; then echo "port $PORT is already in use"; exit 2; fi
OUT=$HERE/results/soak-$(date +%Y%m%d-%H%M%S); RUN=$(mktemp -d "$BIN/soak.XXXXXX") || exit 2; mkdir -p "$OUT"
cp "$BIN/bscan" "$RUN/soak-server" && cp "$BIN/cscan" "$RUN/"      # private copies: a rebuild can't disturb the run
SRV= LOAD= INH=
cleanup() {
  for p in $LOAD $SRV $INH; do kill "$p" 2>/dev/null; done
  sleep 1; for p in $LOAD $SRV; do kill -9 "$p" 2>/dev/null; done
  rm -f "$RUN/soak-server" "$RUN/cscan"; rmdir "$RUN" 2>/dev/null
}
trap cleanup EXIT; trap 'echo interrupted | tee -a "$OUT/summary.txt"; exit 130' INT TERM HUP
systemd-inhibit --what=sleep:idle --who=normadb-soak --why="spike 2 soak" sleep "$((SECS + 120))" 2>/dev/null & INH=$!
"$RUN/soak-server" serve 6 "$PORT" "$DATA" 2> "$OUT/server.txt" & SRV=$!
for _ in $(seq 50); do listening && break; sleep .2; done
EVERY=$((SECS / 480)); [ "$EVERY" -lt 5 ] && EVERY=5
echo "soak: $SECS s, $CLIENTS clients, $ABUSERS abusers, log $OUT"
python3 "$HERE/load.py" "$PORT" "$SECS" "$CLIENTS" "$ABUSERS" "$DATA" "$RUN/cscan" "$SRV" "$EVERY" > "$OUT/load.txt" 2>&1 & LOAD=$!
wait "$LOAD"; LRC=$?; LOAD=
kill -TERM "$SRV" 2>/dev/null; T0=$(date +%s%N)
for _ in $(seq 100); do [ "$(ps -o stat= -p "$SRV" | cut -c1)" = Z ] || ! kill -0 "$SRV" 2>/dev/null || sleep .2; done
kill -9 "$SRV" 2>/dev/null
wait "$SRV"; SRC=$?; STOP_MS=$((($(date +%s%N) - T0) / 1000000))
cleanup; trap - EXIT
LEFT=0; pgrep -f "$RUN" >/dev/null && LEFT=1; listening && LEFT=1; [ -e "$RUN" ] && LEFT=1
{
  grep '^SUMMARY' "$OUT/load.txt" || echo "no load summary: the client failed"
  echo "load checks: $([ $LRC = 0 ] && echo pass || echo FAIL)"
  echo "clean shutdown: $([ $SRC = 0 ] && grep -q 'clean shutdown' "$OUT/server.txt" && echo pass || echo FAIL) (exit $SRC, $STOP_MS ms)"
  echo "nothing left behind: $([ $LEFT = 0 ] && echo pass || echo FAIL)"
  if [ $LRC = 0 ] && [ $SRC = 0 ] && [ $LEFT = 0 ]; then echo "RESULT: PASS"; else echo "RESULT: FAIL"; fi
} | tee "$OUT/summary.txt"
grep -q 'RESULT: PASS' "$OUT/summary.txt"
