# Delta Lake MERGE A/B Lab — 10 GB table, RustFS (S3), local Spark

This is a complete, runnable lab that reproduces the article's experiment: **same table, same batch, same Spark settings — only the ON clause changes**.

### What you get

| Program | Purpose |
|---------|---------|
| 03_generate_table.py | Builds a ~10 GB Delta table on RustFS, auto-calibrated for size, then OPTIMIZE … ZORDER BY (event_date) |
| 04_generate_batch.py | Builds a ~150 KB incremental batch (updates + inserts) inside a 7-day window |
| 05_merge_before.py | Baseline: ON target.id = source.id |
| 06_merge_after.py | Optimized: ON target.id = source.id AND target.event_date BETWEEN min AND max (bounds derived from the batch) |
| 07_reset_table.py | RESTORE to baseline version so both runs start from byte-identical state |
| 08_report.py | Side-by-side timings + file-pruning proof from the Delta commit log |

#### Three honest caveats before you start
1.  **RustFS CLI flags have changed between releases**. The start script is env-var driven with an RUSTFS_EXTRA_ARGS escape hatch; run rustfs --help once and adjust. The lab only requires an S3 API on 127.0.0.1:9001 with known credentials. A MinIO fallback is documented (everything else is unchanged).
2.  **You will not see 28× on a 10 GB laptop table**. The article's 100 GB cloud table ran for 10 hours. Expect roughly 5–25× here. The authoritative result is not the wall clock — it is numTargetFilesAfterSkipping / numTargetBytesAfterSkipping in the commit log (the article's "1–2% of files"). Knobs to widen the gap are in the playbook.
3.  Versions are pinned deliberately: **Spark 3.5.3 + Delta 3.2.1 + hadoop-aws 3.3.4 + AWS SDK v1 bundle 1.12.262**. SDK v1 avoids the CRC32/aws-chunked checksum headers that SDK v2 / Hadoop 3.4 inject and that many S3 clones reject.
Repository layout

```txt
delta-merge-lab/
├── PLAYBOOK.md
├── requirements.txt
├── env.sh
├── dmlab/
│   ├── __init__.py
│   ├── config.py
│   ├── spark_session.py
│   ├── s3io.py
│   ├── datagen.py
│   └── metrics.py
├── scripts/
│   ├── 00_bootstrap.sh
│   ├── 01_start_rustfs.sh
│   ├── 02_create_bucket.py
│   ├── 03_generate_table.py
│   ├── 04_generate_batch.py
│   ├── 05_merge_before.py
│   ├── 06_merge_after.py
│   ├── 07_reset_table.py
│   ├── 08_report.py
│   ├── 99_stop_rustfs.sh
│   ├── submit.sh
│   └── run_ab.sh
├── jars/            # created by bootstrap
├── bin/             # put the rustfs binary here (optional)
└── results/         # timings, commit metrics, event logs, REPORT.md
```

## TL;DR run order

```bash
cd delta-merge-lab
./scripts/00_bootstrap.sh                 # once: venv + 5 jars
# put the rustfs binary in ./bin, check `./bin/rustfs --help`
source env.sh
./scripts/01_start_rustfs.sh              # S3 API on :9001
python scripts/02_create_bucket.py        # verify S3 round-trip
./scripts/submit.sh scripts/03_generate_table.py --size-gb 1 --recreate   # smoke
./scripts/submit.sh scripts/04_generate_batch.py
./scripts/run_ab.sh                       # proves the mechanism in ~2 min
./scripts/submit.sh scripts/03_generate_table.py --size-gb 10 --recreate  # real
./scripts/submit.sh scripts/04_generate_batch.py
./scripts/run_ab.sh                       # timings + pruning proof
cat results/REPORT.md
```


#### The one line that matters, everything else is scaffolding:

```python
# before
cond = F.col("target.id") == F.col("source.id")

# after — target-only, literal bounds derived from the batch
cond = (F.col("target.id") == F.col("source.id")) & \
       F.col("target.event_date").between(F.lit(min_date), F.lit(max_date))
```
