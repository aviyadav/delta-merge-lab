#!/usr/bin/env bash
# Usage:  cd delta-merge-lab && source env.sh
export LAB_HOME="$(pwd)"

# ---------------- RustFS / S3 ----------------
export S3_ENDPOINT="http://127.0.0.1:9001"
export S3_REGION="us-east-1"
export S3_ACCESS_KEY="rustfsadmin"
export S3_SECRET_KEY="rustfsadmin"
export S3_BUCKET="delta-lab"
export RUSTFS_DATA_DIR="${LAB_HOME}/.rustfs-data"
export RUSTFS_ADDRESS=":9001"
export RUSTFS_CONSOLE_ENABLE="false"     # keep 9001 for the S3 API only
export RUSTFS_EXTRA_ARGS=""              # <-- ADJUST after `rustfs --help`

# botocore >=1.36 sends CRC32 checksums by default; many S3 clones reject them.
export AWS_REQUEST_CHECKSUM_CALCULATION="when_required"
export AWS_RESPONSE_CHECKSUM_VALIDATION="when_required"

# ---------------- Paths ----------------
export TABLE_PATH="s3a://${S3_BUCKET}/warehouse/silver_events"
export BATCH_PATH="s3a://${S3_BUCKET}/warehouse/batches/march_1_7"
export RESULTS_DIR="${LAB_HOME}/results"

# ---------------- Table shape ----------------
export TARGET_SIZE_GB="10"
export START_DATE="2024-01-01"
export NUM_DAYS="730"          # 2 years of event_date
export PAYLOAD_CHARS="600"     # high-entropy filler, controls bytes/row
export TARGET_FILE_MB="128"    # OPTIMIZE output file size

# ---------------- Batch shape ----------------
export BATCH_WINDOW_START="2024-03-01"
export BATCH_WINDOW_DAYS="7"
export BATCH_UPDATES_PER_DAY="40"
export BATCH_NEW_PER_DAY="4"

# ---------------- Spark (local, no cluster) ----------------
export SPARK_MASTER="local[4]"
export DRIVER_MEMORY="8g"
export SHUFFLE_PARTITIONS="32"
export SPARK_LOCAL_IP="127.0.0.1"
export PYSPARK_PYTHON="${LAB_HOME}/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_PYTHON}"
export PYTHONPATH="${LAB_HOME}:${PYTHONPATH:-}"
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES   # macOS fork safety
export TZ="UTC"

export LAB_JARS="${LAB_HOME}/jars/delta-spark_2.12-3.2.1.jar,\
${LAB_HOME}/jars/delta-storage-3.2.1.jar,\
${LAB_HOME}/jars/antlr4-runtime-4.9.3.jar,\
${LAB_HOME}/jars/hadoop-aws-3.3.4.jar,\
${LAB_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar"

mkdir -p "${RESULTS_DIR}/events" "${LAB_HOME}/jars" "${LAB_HOME}/bin" "${RUSTFS_DATA_DIR}"
echo "LAB_HOME=${LAB_HOME}  endpoint=${S3_ENDPOINT}  table=${TABLE_PATH}"
