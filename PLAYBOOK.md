# PLAYBOOK — Delta MERGE 28× lab (local, no Docker)

Everything runs on your machine: RustFS native binary (S3 API on :9001),
Spark in local mode from pip, Delta Lake tables stored in RustFS.

```
PySpark local[4]  ──s3a──►  RustFS :9001  ──►  ./.rustfs-data/
   │                                            delta-lab/warehouse/silver_events   (~10 GB)
   │                                            delta-lab/warehouse/batches/...     (~150 KB)
   └──► ./results/*.json, ./results/events/*, ./results/REPORT.md
```

## 0. Requirements

| Item | Requirement |
|---|---|
| OS | Linux or macOS (x86_64 / arm64) |
| Java | 11 or 17 (Temurin recommended). `java -version` must work |
| Python | 3.10 or 3.11 |
| RAM | 16 GB recommended (8 GB minimum → use `--size-gb 2`) |
| Free disk | **≥ 40 GB** for the 10 GB run (table + pre-ZORDER files + shuffle scratch) |
| Tools | `curl`, `tar`, `bash`. **No Docker, no cluster, no cloud account** |
| Network | Internet only during bootstrap (Maven jars + pip). Offline afterwards |

Disk math: 10 GB post-ZORDER + ~10 GB pre-ZORDER files retained until VACUUM
+ ~2 GB merge rewrites + ~10 GB Spark shuffle/temp.

## 1. Install

```bash
mkdir -p delta-merge-lab && cd delta-merge-lab
# ...create the files from this repository...
chmod +x scripts/*.sh

./scripts/00_bootstrap.sh          # venv, pip deps, 5 jars, version report
source env.sh                      # ALWAYS source before running anything
```

### Get the RustFS binary

1. Open the RustFS releases page: `https://github.com/rustfs/rustfs/releases`
2. Download the archive for your OS/arch, extract the `rustfs` executable:

```bash
tar -xzf ~/Downloads/rustfs-<version>-<os>-<arch>.tar.gz -C /tmp
install -m 0755 /tmp/rustfs ./bin/rustfs     # or put it anywhere on PATH
./bin/rustfs --help                          # ← READ THIS ONCE
```

3. **Reconcile flags.** `scripts/01_start_rustfs.sh` configures RustFS through
   environment variables (`RUSTFS_ADDRESS`, `RUSTFS_ACCESS_KEY`,
   `RUSTFS_SECRET_KEY`, `RUSTFS_VOLUMES`, `RUSTFS_CONSOLE_ENABLE`) and passes the
   data directory as a positional argument. Flag/env names have changed across
   releases. If `--help` shows different names, either edit the marked block in
   the script or set `RUSTFS_EXTRA_ARGS` in `env.sh`, e.g.:

```bash
export RUSTFS_EXTRA_ARGS="--address :9001"     # example only — use what --help says
```

The only contract the lab needs: **S3 API reachable at `http://127.0.0.1:9001`,
path-style, credentials `rustfsadmin`/`rustfsadmin`.**

### Plan B (only if no RustFS build exists for your platform)

MinIO is a single native binary and is S3-compatible; nothing else in the lab changes.

```bash
# download minio binary for your OS/arch, then:
MINIO_ROOT_USER=rustfsadmin MINIO_ROOT_PASSWORD=rustfsadmin \
  ./bin/minio server --address 127.0.0.1:9001 --console-address 127.0.0.1:9002 "$RUSTFS_DATA_DIR"
```

## 2. Start storage + create bucket

```bash
./scripts/01_start_rustfs.sh
tail -f results/rustfs.log        # ctrl-c to stop tailing

python scripts/02_create_bucket.py
# [bucket] delta-lab created
# [ok] PUT/GET/DELETE verified against http://127.0.0.1:9001
```

If this step fails, fix it **before** touching Spark — see Troubleshooting.

## 3. Smoke test (2 minutes, ~1 GB)

Prove the whole chain end-to-end before spending 20 minutes on 10 GB.

```bash
./scripts/submit.sh scripts/03_generate_table.py --size-gb 1 --recreate
./scripts/submit.sh scripts/04_generate_batch.py
./scripts/run_ab.sh
```

Read `results/REPORT.md`. You should already see
`target files AFTER skipping` collapse in the AFTER column.
If yes → scale up. If no → Troubleshooting → "no pruning".

## 4. Build the real 10 GB table

```bash
./scripts/submit.sh scripts/03_generate_table.py --size-gb 10 --recreate
```

What it does, and why:

1. **Calibration probe** (300 k rows → local Parquet) measures real bytes/row.
2. Computes `rows_per_day = target_bytes / bytes_per_row / 730`.
3. Writes **24 monthly chunks**; each chunk is range-repartitioned by
   `event_date` and sorted, so files already have narrow date ranges.
4. Tops up if the measured size is < 97 % of target.
5. `OPTIMIZE delta.\`...\` ZORDER BY (event_date)` → ~128 MB files
   (table property `delta.targetFileSize` **and**
   `spark.databricks.delta.optimize.maxFileSize` are both set, because
   different runtimes read different knobs).
6. Records `results/baseline_version.json` — the version both merges start from.

Expect ~10–30 min. Key output:

```
=== TABLE READY ===
 version         : 25   <-- baseline for RESTORE
 files           : 82   (before optimize: 312)
 size            : 10.0 GiB
 date span/file  : p50=9 max=11 days
```

`date span/file` is the pruning granularity: ~9 days per file means a 7-day
batch window can only touch 1–2 files out of 82 → **~1–2 %**, exactly the
article's observation.

Sanity check the layout at any time:

```bash
python - <<'PY'
from dmlab import config as C, s3io
print(s3io.summarize_files(s3io.active_files(C.TABLE_PATH), window=("2024-03-01","2024-03-07")))
PY
```

Optional: reclaim the pre-ZORDER files (do it **now**, before any merge, so
RESTORE still works):

```bash
./scripts/submit.sh scripts/03_generate_table.py --help   # nothing to run; just FYI
# then, if you want the space back:
.venv/bin/spark-submit --master local[4] --driver-memory 8g --jars "$LAB_JARS" \
  --conf spark.databricks.delta.retentionDurationCheck.enabled=false \
  /dev/stdin <<'PY'
from dmlab.spark_session import get_spark
from dmlab import config as C
s = get_spark("vacuum"); s.sql(f"VACUUM delta.`{C.TABLE_PATH}` RETAIN 0 HOURS").show(); s.stop()
PY
```

## 5. Generate the incremental batch

```bash
./scripts/submit.sh scripts/04_generate_batch.py
```

```
=== BATCH READY ===
 rows       : 308  (≈280 updates + 28 inserts)
 event_date : 2024-03-01 .. 2024-03-07
 size       : 171.4 KiB
```

The batch respects the invariant: for every id, `event_date` is identical to the
target's, because both are derived from the same numeric key
(`event_date = START_DATE + (n % 730)`). Updates carry `updated_at + 1 day` so
`WHEN MATCHED AND source.updated_at > target.updated_at` fires.

## 6. Run the A/B

```bash
./scripts/run_ab.sh                 # before → reset → after → report
./scripts/run_ab.sh after-first     # reverse order to neutralise page-cache bias
```

Equivalently, by hand:

```bash
./scripts/submit.sh scripts/07_reset_table.py --baseline
./scripts/submit.sh scripts/05_merge_before.py
./scripts/submit.sh scripts/07_reset_table.py --baseline
./scripts/submit.sh scripts/06_merge_after.py
python scripts/08_report.py --with-file-stats
```

`RESTORE` is metadata-only (seconds) and guarantees both merges see byte-identical
input. **Never skip the reset** — otherwise the second merge finds nothing to
update and the comparison is meaningless.

Linux, for a cold-cache comparison (optional, needs root):

```bash
sync && echo 3 | sudo tee /proc/sys/vm/drop_caches   # before EACH merge
```

## 7. Read the results

`results/REPORT.md` (numbers below are **illustrative**, not a promise):

| metric | BEFORE (id only) | AFTER (id + date range) |
|---|---:|---:|
| MERGE wall clock (s) | 238.40 | 14.90 |
| bounds computation (s) | not needed | 0.85 |
| target files BEFORE skipping | 82 | 82 |
| **target files AFTER skipping** | **82** | **2** |
| target bytes BEFORE skipping | 10.0 GiB | 10.0 GiB |
| **target bytes AFTER skipping** | **10.0 GiB** | **256.0 MiB** |
| scanTimeMs | 201,332 | 3,110 |
| rewriteTimeMs | 11,905 | 11,780 |
| rows updated / inserted | 280 / 28 | 280 / 28 |
| duplicate ids in sample | 0 | 0 |

How to interpret:

* `numTargetFilesAfterSkipping` / `numTargetBytesAfterSkipping` come straight from
  the MERGE `commitInfo` in `_delta_log`. **This is the proof of pruning**, independent
  of laptop noise. Look for ~1–2 %.
* `rewriteTimeMs` is nearly identical in both runs: copy-on-write rewrites only the
  touched files either way. **All the savings are in the scan.**
* `rows updated / inserted` must match between runs, and `duplicate ids in sample`
  must be 0 — same semantics, less work.
* Wall clock ratio on 10 GB / local[4] is typically **5–25×**, not 28×. The article's
  10 h → 22 min came from a 100 GB table on a constrained cloud cluster.

## 8. Experiments (each one teaches a specific lesson)

**a) Late-arriving data widens the window → pruning degrades.**
```bash
./scripts/submit.sh scripts/04_generate_batch.py --window-days 400 \
  --batch-path "s3a://${S3_BUCKET}/warehouse/batches/wide"
./scripts/submit.sh scripts/07_reset_table.py --baseline
./scripts/submit.sh scripts/06_merge_after.py --batch-path "s3a://${S3_BUCKET}/warehouse/batches/wide" --label merge_after_wide
```
Same code, same predicate, far less benefit. Bounds selectivity is everything.

**b) The immutability caveat — watch a duplicate appear.**
```bash
# build a batch whose event_date is SHIFTED for existing ids, then merge with the predicate
.venv/bin/python - <<'PY'
# concept: take existing ids, change event_date to a date outside the target's stored date
# -> ON target.id = source.id AND target.event_date BETWEEN ... finds no match
# -> WHEN NOT MATCHED INSERT creates a SECOND row for the same id.
PY
```
Concretely: generate a batch with `--window-start 2024-03-01`, then hand-edit its
`event_date` for a few ids to `2025-06-01` and re-run `06_merge_after.py`;
`verify.duplicate_ids` becomes non-zero. This is exactly the failure mode the
article warns about.

**c) Bigger table → bigger gap.** `--size-gb 30` (needs ~100 GB disk).

**d) Fewer cores → scan cost dominates.** `export SPARK_MASTER=local[2]` and re-run.

**e) Deletion vectors reduce the rewrite floor.**
```sql
ALTER TABLE delta.`s3a://delta-lab/warehouse/silver_events`
  SET TBLPROPERTIES ('delta.enableDeletionVectors' = true);
```
Re-run both merges: `rewriteTimeMs` drops for both; the scan gap remains.

**f) Partitioned variant.** Rebuild with `PARTITIONED BY (event_date)` and compare
partition pruning vs. Z-order + file pruning. Note the small-file explosion with
730 partitions.

**g) Safety margin.** `06_merge_after.py --pad-days 3` — costs a little pruning,
buys tolerance against clock skew in the source.

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Connection refused` on :9001 | RustFS not up. `tail -50 results/rustfs.log`; check console isn't stealing 9001 (`RUSTFS_CONSOLE_ENABLE=false`) |
| `403 SignatureDoesNotMatch` | Keys differ between `env.sh` and the server env. Restart RustFS with the same `RUSTFS_ACCESS_KEY`/`SECRET_KEY` |
| `UnknownHostException delta-lab.127.0.0.1` | Virtual-host addressing. Ensure `spark.hadoop.fs.s3a.path.style.access=true` (already set) and boto3 `addressing_style=path` |
| `SdkClientException: Unable to ... region` | Keep `fs.s3a.endpoint.region=us-east-1` so S3A skips `GetBucketLocation` |
| `NotImplemented` / `InvalidRequest` on PUT/DELETE | Checksum headers. Keep boto3 `request_checksum_calculation=when_required` + the two `AWS_*` env vars; keep **SDK v1 bundle 1.12.262** (do not upgrade to Hadoop 3.4/SDK v2). If batch delete is unsupported: `--conf spark.hadoop.fs.s3a.multiobjectdelete.enable=false` |
| `ClassNotFoundException: S3AFileSystem` | `--jars` not applied. Always launch via `scripts/submit.sh` after `source env.sh` |
| `ClassNotFoundException: io.delta.storage.S3SingleDriverLogStore` | `delta-storage-3.2.1.jar` missing from `jars/`; re-run bootstrap |
| `AnalysisException: DELTA_...` / OPTIMIZE unknown | Delta extensions not active — you launched with plain `python` instead of `submit.sh` |
| Pip `delta-spark` resolution error | Keep `pyspark==3.5.3` (Delta 3.2.x requires Spark 3.5.x) |
| Java `InaccessibleObjectException` | Use Java 17 (or 11). Spark 3.5 adds the needed `--add-opens` itself |
| `OutOfMemoryError` during OPTIMIZE | `export DRIVER_MEMORY=12g`, or lower `--target-file-mb 64`, or build with `--skip-optimize` (generation already clusters by date) |
| Python worker version mismatch | `PYSPARK_PYTHON` must be the venv python (set by `env.sh`) |
| macOS hangs / `objc[...] fork()` | `export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES` (in `env.sh`) |
| **No pruning in the AFTER run** | (1) `event_date` stats missing → check `delta.dataSkippingNumIndexedCols=8`; (2) files span the whole table → you skipped OPTIMIZE **and** the date clustering; inspect `date_span_days_p50`; (3) bounds are literals? print the ON clause — `target.event_date = source.event_date` does **not** prune |
| Both runs equally fast | Table too small (`--size-gb 1`) or page cache warm. Scale up / reverse order / drop caches |
| RESTORE fails | A `VACUUM` removed baseline files. Rebuild the table and re-record the baseline |

## 10. Cleanup

```bash
./scripts/99_stop_rustfs.sh
rm -rf .rustfs-data .s3a-staging spark-warehouse results/events   # destroys all lab data
rm -rf .venv jars                                                # optional
```

## 11. Command cheat sheet

```bash
source env.sh
./scripts/01_start_rustfs.sh
python scripts/02_create_bucket.py
./scripts/submit.sh scripts/03_generate_table.py --size-gb 10 --recreate
./scripts/submit.sh scripts/04_generate_batch.py
./scripts/run_ab.sh
cat results/REPORT.md
./scripts/99_stop_rustfs.sh
```

## 12. What this lab proves (and what it doesn't)

**Proves**
* Z-Ordering is *not* an index. Physical clustering only pays off when a
  **target-only, literal-bounded predicate** lets Delta skip files.
* The gap is measurable in the transaction log, not just in wall clock:
  `numTargetFilesAfterSkipping`, `numTargetBytesAfterSkipping`.
* Same rows updated, same rows inserted, zero duplicates — semantics preserved.

**Does not prove**
* That 28× is universal. The ratio depends on table size, file layout, window
  selectivity, cores, and whether the runtime already does dynamic file pruning.
* That the predicate is always safe. It is safe **only** while `event_date` is
  immutable per id. Encode that as a data contract, or use `--pad-days`, or don't
  use this optimization.
