#!/usr/bin/env bash
set -euo pipefail
: "${LAB_HOME:?run 'source env.sh' first}"

BIN="${RUSTFS_BIN:-}"
[[ -n "$BIN" ]] || BIN="$(command -v rustfs || true)"
[[ -n "$BIN" ]] || BIN="${LAB_HOME}/bin/rustfs"
if [[ ! -x "$BIN" ]]; then
  echo "ERROR: rustfs binary not found ($BIN). See PLAYBOOK step 1."; exit 1
fi

mkdir -p "$RUSTFS_DATA_DIR" "$LAB_HOME/results"
export RUSTFS_ADDRESS="${RUSTFS_ADDRESS:-:9001}"
export RUSTFS_ACCESS_KEY="$S3_ACCESS_KEY"
export RUSTFS_SECRET_KEY="$S3_SECRET_KEY"
export RUSTFS_VOLUMES="$RUSTFS_DATA_DIR"
export RUSTFS_CONSOLE_ENABLE="${RUSTFS_CONSOLE_ENABLE:-false}"

echo "==> starting RustFS: $BIN  address=$RUSTFS_ADDRESS  volumes=$RUSTFS_VOLUMES"
# --- ADJUST HERE if your release uses different flags (run: rustfs --help) ---
nohup "$BIN" ${RUSTFS_EXTRA_ARGS:-} "$RUSTFS_DATA_DIR" \
  > "$LAB_HOME/results/rustfs.log" 2>&1 &
echo $! > "$LAB_HOME/results/rustfs.pid"
# ---------------------------------------------------------------------------

for _ in $(seq 1 40); do
  code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:9001/" || true)"
  if [[ "$code" != "000" ]]; then
    echo "==> RustFS is answering on 127.0.0.1:9001 (HTTP $code; 403 for anonymous root is normal)"
    exit 0
  fi
  sleep 1
done
echo "ERROR: nothing listening on 9001. Last log lines:"; tail -30 "$LAB_HOME/results/rustfs.log"
exit 1
