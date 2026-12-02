#!/usr/bin/env python3
"""Tiny incremental batch (~150 KB) confined to a narrow event_date window.

- updates: existing ids (replica k < lab.rows_per_day), updated_at bumped +1 day
- inserts: never-before-seen ids (replica k >= lab.rows_per_day)
Both keep event_date identical to the target for the same id  -> invariant holds.
"""
import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pyspark.sql import functions as F                            # noqa: E402
from delta.tables import DeltaTable                               # noqa: E402
from dmlab import config as C, s3io, datagen, metrics             # noqa: E402
from dmlab.spark_session import get_spark                         # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table-path", default=C.TABLE_PATH)
    ap.add_argument("--batch-path", default=C.BATCH_PATH)
    ap.add_argument("--window-start", default=C.BATCH_WINDOW_START)
    ap.add_argument("--window-days", type=int, default=C.BATCH_WINDOW_DAYS)
    ap.add_argument("--updates-per-day", type=int, default=C.BATCH_UPDATES_PER_DAY)
    ap.add_argument("--new-per-day", type=int, default=C.BATCH_NEW_PER_DAY)
    a = ap.parse_args()

    spark = get_spark("04-generate-batch")
    props = DeltaTable.forPath(spark, a.table_path).detail().first()["properties"]
    R = int(props["lab.rows_per_day"])
    num_days = int(props["lab.num_days"])
    start_date = props["lab.start_date"]
    payload_chars = int(props["lab.payload_chars"])

    d0 = (date.fromisoformat(a.window_start) - date.fromisoformat(start_date)).days
    if d0 < 0 or d0 + a.window_days > num_days:
        raise SystemExit(f"window outside table range: day index {d0}..{d0+a.window_days-1}")

    ns = []
    for i in range(a.window_days):
        d = d0 + i
        for j in range(a.updates_per_day):                 # existing ids, spread over k
            k = (j * 7919 + d * 104729) % R
            ns.append(d + k * num_days)
        for j in range(a.new_per_day):                     # brand-new ids
            ns.append(d + (R + j) * num_days)
    ns = sorted(set(ns))

    n_df = spark.range(1).select(
        F.explode(F.array(*[F.lit(x) for x in ns])).alias("n")
    )
    df = datagen.build_events(n_df, start_date, num_days, payload_chars,
                              bump_seconds=86400, payload_salt=99, amount_seed=7)
    df.cache()
    with metrics.Timer() as t:
        df.write.mode("overwrite").parquet(a.batch_path)
    agg = df.agg({"event_date": "min"}).first()[0], df.agg({"event_date": "max"}).first()[0]
    rows = df.count()
    st = s3io.prefix_stats(a.batch_path)

    meta = {"batch_path": a.batch_path, "rows": rows,
            "updates": a.updates_per_day * a.window_days,
            "inserts": a.new_per_day * a.window_days,
            "min_event_date": str(agg[0]), "max_event_date": str(agg[1]),
            "objects": st["objects"], "bytes": st["bytes"],
            "window_start": a.window_start, "window_days": a.window_days,
            "write_s": t.seconds}
    (C.RESULTS / "batch_meta.json").write_text(json.dumps(meta, indent=2))
    print("\n=== BATCH READY ===")
    print(f" path       : {a.batch_path}")
    print(f" rows       : {rows:,}  (≈{meta['updates']} updates + {meta['inserts']} inserts)")
    print(f" event_date : {agg[0]} .. {agg[1]}")
    print(f" size       : {C.human(st['bytes'])} in {st['objects']} object(s)")
    spark.stop()


if __name__ == "__main__":
    main()
