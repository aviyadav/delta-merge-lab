#!/usr/bin/env python3
"""BEFORE: ON target.id = source.id

No target-only restriction -> Delta cannot prune files from the ON clause.
Z-ordered layout exists, but the engine is never told which part of it matters.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pyspark.sql import functions as F                  # noqa: E402
from delta.tables import DeltaTable                     # noqa: E402
from dmlab import config as C, s3io, metrics            # noqa: E402
from dmlab.spark_session import get_spark               # noqa: E402

CONDITION_SQL = "target.id = source.id"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", default=C.TABLE_PATH)
    ap.add_argument("--batch-path", default=C.BATCH_PATH)
    ap.add_argument("--label", default="merge_before")
    ap.add_argument("--no-verify", action="store_true")
    a = ap.parse_args()

    spark = get_spark("05-merge-BEFORE")
    app_id = spark.sparkContext.applicationId
    timings = {}

    with metrics.Timer() as t:
        dt = DeltaTable.forPath(spark, a.table_path)
        detail = dt.detail().select("numFiles", "sizeInBytes").first()
        v_before = dt.history(1).select("version").first()[0]
        source = spark.read.format("parquet").load(a.batch_path)
        n_source = source.count()          # tiny action, OUTSIDE the merge timer
    timings["prepare_s"] = t.seconds

    base_f = C.RESULTS / "baseline_version.json"
    if base_f.exists():
        base = json.loads(base_f.read_text())
        if base["version"] != v_before:
            print(f"WARNING: table at version {v_before}, baseline is {base['version']}. "
                  f"Run 07_reset_table.py --baseline for a fair A/B.")

    print(f"[before] version={v_before} files={detail['numFiles']:,} "
          f"size={C.human(detail['sizeInBytes'])} source_rows={n_source:,}")
    print(f"[before] ON {CONDITION_SQL}")

    cond = F.col("target.id") == F.col("source.id")
    with metrics.Timer() as t:
        (dt.alias("target")
           .merge(source.alias("source"), cond)
           .whenMatchedUpdateAll(condition="source.updated_at > target.updated_at")
           .whenNotMatchedInsertAll()
           .execute())
    timings["merge_execute_s"] = t.seconds
    print(f"[before] MERGE took {t.seconds}s")

    dt2 = DeltaTable.forPath(spark, a.table_path)
    v_after = dt2.history(1).select("version").first()[0]
    after = dt2.detail().select("numFiles", "sizeInBytes").first()
    commit = s3io.read_commit_info(a.table_path, v_after)

    verify = None
    if not a.no_verify:
        with metrics.Timer() as t:
            verify = metrics.verify_no_duplicates(spark, a.table_path, source)
        timings["verify_s"] = t.seconds
        print(f"[before] verify: {verify}")

    spark.stop()
    om = commit.get("operationMetrics", {})
    print(f"[before] files before/after skipping: "
          f"{om.get('numTargetFilesBeforeSkipping')} -> {om.get('numTargetFilesAfterSkipping')}")

    metrics.write_result(a.label, {
        "program": "05_merge_before", "merge_condition": CONDITION_SQL,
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
