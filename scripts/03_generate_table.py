#!/usr/bin/env python3
"""Generate a ~10 GB Delta table on RustFS, then OPTIMIZE + ZORDER BY (event_date).

Size is auto-calibrated: write a probe, measure bytes/row, compute row count,
generate in month-sized chunks, top up if short. No magic row constants.
"""
import argparse
import json
import math
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pyspark.sql import functions as F                      # noqa: E402
from delta.tables import DeltaTable                          # noqa: E402
from dmlab import config as C, s3io, datagen, metrics        # noqa: E402
from dmlab.spark_session import get_spark                    # noqa: E402


def dir_bytes(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def calibrate(spark, a) -> float:
    probe = C.RESULTS / "_probe"
    if probe.exists():
        shutil.rmtree(probe)
    n = spark.range(0, a.probe_rows, numPartitions=4).select(F.col("id").alias("n"))
    df = (datagen.build_events(n, a.start_date, a.num_days, a.payload_chars)
          .repartitionByRange(4, F.col("event_date"))
          .sortWithinPartitions("event_date", "id"))
    with metrics.Timer() as t:
        df.write.mode("overwrite").parquet(probe.as_uri())
    b = dir_bytes(probe)
    shutil.rmtree(probe)
    bpr = b / a.probe_rows
    print(f"[calibrate] {a.probe_rows:,} rows -> {C.human(b)} in {t.seconds}s "
          f"=> {bpr:.1f} bytes/row")
    return bpr


def write_pass(spark, a, bpr, replica_base, rows_per_day, table):
    chunk_bytes = 32 * C.MB
    max_recs = max(1000, int(chunk_bytes / bpr))
    spark.conf.set("spark.sql.files.maxRecordsPerFile", str(max_recs))
    t0 = time.perf_counter()
    for lo in range(0, a.num_days, a.chunk_days):
        hi = min(a.num_days, lo + a.chunk_days)
        count = rows_per_day * (hi - lo)
        parts = max(1, min(64, math.ceil(count * bpr / chunk_bytes)))
        n = datagen.n_range_for_days(spark, lo, hi, rows_per_day, replica_base,
                                     a.num_days, parts)
        df = (datagen.build_events(n, a.start_date, a.num_days, a.payload_chars)
              .repartitionByRange(parts, F.col("event_date"))
              .sortWithinPartitions("event_date", "id"))
        with metrics.Timer() as t:
            df.write.format("delta").mode("append").save(table)
        d = DeltaTable.forPath(spark, table).detail().select("numFiles", "sizeInBytes").first()
        print(f"[write] days {lo:4d}-{hi-1:4d} rows={count:,} files={d['numFiles']:,} "
              f"size={C.human(d['sizeInBytes'])} chunk={t.seconds}s "
              f"elapsed={time.perf_counter()-t0:.0f}s", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", default=C.TABLE_PATH)
    ap.add_argument("--size-gb", type=float, default=C.TARGET_SIZE_GB)
    ap.add_argument("--start-date", default=C.START_DATE)
    ap.add_argument("--num-days", type=int, default=C.NUM_DAYS)
    ap.add_argument("--payload-chars", type=int, default=C.PAYLOAD_CHARS)
    ap.add_argument("--target-file-mb", type=int, default=C.TARGET_FILE_MB)
    ap.add_argument("--chunk-days", type=int, default=30)
    ap.add_argument("--probe-rows", type=int, default=300_000)
    ap.add_argument("--skip-optimize", action="store_true")
    ap.add_argument("--recreate", action="store_true", help="DELETE the existing table prefix")
    a = ap.parse_args()
    table = a.table_path
    target_bytes = int(a.size_gb * C.GB)

    spark = get_spark("03-generate-table")
    app_id = spark.sparkContext.applicationId
    timings = {}

    if a.recreate:
        with metrics.Timer() as t:
            n = s3io.delete_prefix(table)
        print(f"[recreate] deleted {n} objects")
        timings["recreate_s"] = t.seconds

    b = DeltaTable.createIfNotExists(spark).location(table)
    # for f in datagen.EVENTS_SCHEMA.fields:
    #     b = b.addColumn(f)

    b = DeltaTable.createIfNotExists(spark).location(table)
    b = b.addColumns(datagen.EVENTS_SCHEMA)
    (b.property("delta.dataSkippingNumIndexedCols", str(datagen.NUM_INDEXED_COLS))
    .property("delta.enableDeletionVectors", "false")
    .property("lab.start_date", a.start_date)
    .property("lab.num_days", str(a.num_days))
    .property("lab.payload_chars", str(a.payload_chars))
    .execute())

    with metrics.Timer() as t:
        bpr = calibrate(spark, a)
    timings["calibrate_s"] = t.seconds

    rows_per_day = max(1, math.ceil(target_bytes / bpr / a.num_days))
    print(f"[plan] target={C.human(target_bytes)} rows/day={rows_per_day:,} "
          f"total≈{rows_per_day * a.num_days:,}")

    with metrics.Timer() as t:
        write_pass(spark, a, bpr, 0, rows_per_day, table)
    timings["write_pass_s"] = t.seconds

    size = DeltaTable.forPath(spark, table).detail().first()["sizeInBytes"]
    if size < 0.97 * target_bytes:
        extra = max(1, math.ceil(rows_per_day * (target_bytes - size) / max(size, 1)))
        print(f"[topup] {C.human(size)} < target; adding {extra:,} rows/day")
        with metrics.Timer() as t:
            write_pass(spark, a, bpr, rows_per_day, extra, table)
        timings["topup_s"] = t.seconds
        rows_per_day += extra

    spark.sql(f"ALTER TABLE delta.`{table}` SET TBLPROPERTIES "
              f"('lab.rows_per_day'='{rows_per_day}')")

    pre = DeltaTable.forPath(spark, table).detail().select("numFiles", "sizeInBytes").first()
    opt_metrics = None
    if not a.skip_optimize:
        print("[optimize] OPTIMIZE ... ZORDER BY (event_date)  (rewrites the whole table)")
        with metrics.Timer() as t:
            opt_metrics = spark.sql(
                f"OPTIMIZE delta.`{table}` ZORDER BY (event_date)").collect()[0].asDict()
        timings["optimize_zorder_s"] = t.seconds
        print(f"[optimize] done in {t.seconds}s")

    dt = DeltaTable.forPath(spark, table)
    detail = dt.detail().select("numFiles", "sizeInBytes", "properties").first()
    version = dt.history(1).select("version").first()[0]
    files = s3io.active_files(table)
    fstats = s3io.summarize_files(files)

    baseline = {"version": version, "numFiles": detail["numFiles"],
                "sizeInBytes": detail["sizeInBytes"], "table_path": table,
                "rows_per_day": rows_per_day, "start_date": a.start_date,
                "num_days": a.num_days}
    (C.RESULTS / "baseline_version.json").write_text(json.dumps(baseline, indent=2))

    print("\n=== TABLE READY ===")
    print(f" path            : {table}")
    print(f" version         : {version}   <-- baseline for RESTORE")
    print(f" files           : {detail['numFiles']:,}  (before optimize: {pre['numFiles']:,})")
    print(f" size            : {C.human(detail['sizeInBytes'])}")
    print(f" avg file size   : {C.human(fstats['avg_file_bytes'])}")
    print(f" date span/file  : p50={fstats['date_span_days_p50']} max={fstats['date_span_days_max']} days")

    spark.stop()
    metrics.write_result("table_build", {
        "args": vars(a), "timings": timings, "baseline": baseline,
        "file_stats": fstats, "optimize_metrics": opt_metrics,
        "spark_io": metrics.spark_io_from_event_log(app_id),
    })


if __name__ == "__main__":
    main()
