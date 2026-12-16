#!/usr/bin/env bash
# Removes the lane logs a red or stopped gate kept beside LOG (scripts/run-gate.sh), once the
# change they were kept for has landed green: each run directory there that carries the gate's
# marker (`.orion-gate-kept`), and the directory itself if that leaves it empty. Nothing without
# the marker is removed, so a directory of that name the gate did not make is left as it is.
#
#   scripts/prune-kept-logs.sh LOG
set -euo pipefail
[ $# -eq 1 ] || { echo "usage: scripts/prune-kept-logs.sh LOG" >&2; exit 2; }
dir="$(dirname "$1")/$(basename "$1" .log)"
[ -d "$dir" ] || { echo "nothing kept beside $1"; exit 0; }
removed=0
for run in "$dir"/*/; do
  [ -f "$run.orion-gate-kept" ] || continue
  rm -r -- "$run"
  removed=$((removed + 1))
done
rmdir -- "$dir" 2> /dev/null || true
echo "removed $removed kept run(s) from $dir"
