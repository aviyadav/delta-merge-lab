#!/usr/bin/env bash
# Single entry point for every PySpark program: submit.sh <script.py> [args...]
set -euo pipefail
: "${LAB_HOME:?run 'source env.sh' first}"
SCRIPT="$1"; shift
SUBMIT="${LAB_HOME}/.venv/bin/spark-submit"
[[ -x "$SUBMIT" ]] || SUBMIT="$(command -v spark-submit)"
exec "$SUBMIT" \
  --master "${SPARK_MASTER:-local[4]}" \
  --driver-memory "${DRIVER_MEMORY:-8g}" \
  --jars "${LAB_JARS}" \
  --conf spark.driver.maxResultSize=1g \
  "${LAB_HOME}/${SCRIPT}" "$@"
