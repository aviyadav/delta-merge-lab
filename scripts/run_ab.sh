#!/usr/bin/env bash
# Fair A/B: identical starting state for both merges.
set -euo pipefail
cd "$LAB_HOME"
ORDER="${1:-before-first}"   # or: after-first

reset() { ./scripts/submit.sh scripts/07_reset_table.py --baseline; }

if [[ "$ORDER" == "before-first" ]]; then
  reset; ./scripts/submit.sh scripts/05_merge_before.py
  reset; ./scripts/submit.sh scripts/06_merge_after.py
else
  reset; ./scripts/submit.sh scripts/06_merge_after.py
  reset; ./scripts/submit.sh scripts/05_merge_before.py
fi
"${LAB_HOME}/.venv/bin/python" scripts/08_report.py --with-file-stats
