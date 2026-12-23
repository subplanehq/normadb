#!/bin/sh
# run.sh NAME ARGS: one timed command under the exclusive lock, saved in results/NAME.txt
name=$1; shift
C="$HOME/.cache/normadb-spikes"
{ echo "# perms $* ($(date +%F))"
  flock -x "$C/cpu.gate" flock -x "$C/cpu.lock" zsh -c 'TIMEFMT="max_rss_mb=%M elapsed=%E"; time "$@"' x "$C/05/${BIN:-perms}" "$@"; } > "$(dirname "$0")/results/$name.txt" 2>&1
