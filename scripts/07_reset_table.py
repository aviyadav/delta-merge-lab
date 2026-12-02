#!/usr/bin/env python3
"""RESTORE the table to the recorded baseline so both merges start identically.
Metadata-only operation; requires that no VACUUM removed the baseline files.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from delta.tables import DeltaTable            # noqa: E402
from dmlab import config as C, metrics         # noqa: E402
from dmlab.spark_session import get_spark      # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", default=C.TABLE_PATH)
    ap.add_argument("--baseline", action="store_true", help="use results/baseline_version.json")
    ap.add_argument("--version", type=int, default=None)
    a = ap.parse_args()

    target = a.version
    if a.baseline or target is None:
        target = json.loads((C.RESULTS / "baseline_version.json").read_text())["version"]

    spark = get_spark("07-reset-table")
    dt = DeltaTable.forPath(spark, a.table_path)
    cur = dt.history(1).select("version").first()[0]
    print(f"[reset] current version {cur} -> restoring to {target}")
    with metrics.Timer() as t:
        dt.restoreToVersion(target)
    dt2 = DeltaTable.forPath(spark, a.table_path)
    d = dt2.detail().select("numFiles", "sizeInBytes").first()
    new_v = dt2.history(1).select("version").first()[0]
    print(f"[reset] done in {t.seconds}s; HEAD={new_v} "
          f"files={d['numFiles']:,} size={C.human(d['sizeInBytes'])}")
    hist = dt2.history(3).select("version", "operation").collect()
    print("[reset] recent history:", [(r["version"], r["operation"]) for r in hist])
    spark.stop()


if __name__ == "__main__":
    main()
