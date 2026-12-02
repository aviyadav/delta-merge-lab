#!/usr/bin/env bash
set -euo pipefail
: "${LAB_HOME:?source env.sh first}"
PIDF="$LAB_HOME/results/rustfs.pid"
if [[ -f "$PIDF" ]]; then
  PID="$(cat "$PIDF")"
  kill "$PID" 2>/dev/null && echo "stopped RustFS pid=$PID" || echo "pid $PID not running"
  rm -f "$PIDF"
else
  pkill -f 'rustfs' && echo "stopped rustfs by name" || echo "no rustfs process found"
fi
echo "Data kept at: $RUSTFS_DATA_DIR  (delete it to reclaim disk)"
