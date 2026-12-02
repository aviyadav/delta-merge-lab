#!/usr/bin/env python3
"""AFTER: ON target.id = source.id
        AND target.event_date BETWEEN <min from batch> AND <max from batch>

The bounds are LITERALS computed from the source before the merge, and the extra
predicate references ONLY the target -> Delta can use it for file pruning when
planning the target scan (no source-target join needed to know the interval).

REQUIRES: event_date is immutable per id. Otherwise a matching row outside the
window is invisible and the MERGE inserts a duplicate instead of updating.
"""
import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pyspark.sql import functions as F                  # noqa: E402
from delta.tables import DeltaTable                     # noqa: E402
from dmlab import config as C, s3io, metrics            # noqa: E402
from dmlab.spark_session import get_spark               # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", default=C.TABLE_PATH)
    ap.add_argument("--batch-path", default=C.BATCH_PATH)
    ap.add_argument("--label", default="merge_after")
    ap.add_argument("--pad-days", type=int, default=0, help="safety margin on both bounds")
    ap.add_argument("--no-verify", action="store_true")
    a = ap.parse_args()

    spark = get_spark("06-merge-AFTER")
    app_id = spark.sparkContext.applicationId
    timings = {}

    with metrics.Timer() as t:
        dt = DeltaTable.forPath(spark, a.table_path)
        detail = dt.detail().select("numFiles", "sizeInBytes").first()
        v_before = dt.history(1).select("version").first()[0]
        source = spark.read.format("parquet").load(a.batch_path)
    timings["prepare_s"] = t.seconds

    # --- the extra Spark action the article warns about: timed separately ---
    with metrics.Timer() as t:
        b = source.agg(F.min("event_date").alias("mn"),
                       F.max("event_date").alias("mx"),
                       F.count("*").alias("n")).first()
    timings["bounds_compute_s"] = t.seconds
    if b["mn"] is None:
        raise SystemExit("empty batch — nothing to merge")
    lo = b["mn"] - timedelta(days=a.pad_days)
    hi = b["mx"] + timedelta(days=a.pad_days)
    n_source = b["n"]
    print(f"[after] batch bounds event_date {lo} .. {hi} "
          f"(computed in {timings['bounds_compute_s']}s, {n_source:,} rows)")

    base_f = C.RESULTS / "baseline_version.json"
    if base_f.exists():
        base = json.loads(base_f.read_text())
        if base["version"] != v_before:
            print(f"WARNING: table at version {v_before}, baseline is {base['version']}. "
                  f"Run 07_reset_table.py --baseline for a fair A/B.")

    cond = ((F.col("target.id") == F.col("source.id"))
            & F.col("target.event_date").between(F.lit(lo), F.lit(hi)))
    condition_sql = (f"target.id = source.id AND target.event_date "
                     f"BETWEEN DATE'{lo}' AND DATE'{hi}'")
    print(f"[after] version={v_before} files={detail['numFiles']:,} "
          f"size={C.human(detail['sizeInBytes'])}")
    print(f"[after] ON {condition_sql}")

    with metrics.Timer() as t:
        (dt.alias("target")
           .merge(source.alias("source"), cond)
           .whenMatchedUpdateAll(condition="source.updated_at > target.updated_at")
           .whenNotMatchedInsertAll()
           .execute())
    timings["merge_execute_s"] = t.seconds
    print(f"[after] MERGE took {t.seconds}s")

    dt2 = DeltaTable.forPath(spark, a.table_path)
    v_after = dt2.history(1).select("version").first()[0]
    after = dt2.detail().select("numFiles", "sizeInBytes").first()
    commit = s3io.read_commit_info(a.table_path, v_after)

    verify = None
    if not a.no_verify:
        with metrics.Timer() as t:
            verify = metrics.verify_no_duplicates(spark, a.table_path, source)
        timings["verify_s"] = t.seconds
        print(f"[after] verify: {verify}")

    spark.stop()
    om = commit.get("operationMetrics", {})
    print(f"[after] files before/after skipping: "
          f"{om.get('numTargetFilesBeforeSkipping')} -> {om.get('numTargetFilesAfterSkipping')}")

    metrics.write_result(a.label, {
        "program": "06_merge_after", "merge_condition": condition_sql,
        "bounds": {"min": str(lo), "max": str(hi), "pad_days": a.pad_days},
        "table_path": a.table_path, "batch_path": a.batch_path,
        "version_before": v_before, "version_after": v_after,
        "num_files_before": detail["numFiles"], "size_bytes_before": detail["sizeInBytes"],
        "num_files_after": after["numFiles"], "size_bytes_after": after["sizeInBytes"],
        "source_rows": n_source, "timings": timings,
        "commit_info": commit, "operation_metrics": om, "verify": verify,
        "spark_app_id": app_id, "spark_io": metrics.spark_io_from_event_log(app_id),
    })


if __name__ == "__main__":
    main()
