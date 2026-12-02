import glob
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from . import config as C


def stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class Timer:
    def __enter__(self):
        self.t0 = time.perf_counter()
        self.seconds = None
        return self

    def __exit__(self, *exc):
        self.seconds = round(time.perf_counter() - self.t0, 3)
        return False


def verify_no_duplicates(spark, table_path, source_df, sample=25):
    """Cheap check (date predicate on purpose): sampled ids must appear exactly once."""
    dates = [r[0] for r in source_df.select("event_date").distinct().collect()]
    ids = [r[0] for r in source_df.select("id").limit(sample).collect()]
    t = spark.read.format("delta").load(table_path)
    rows = (t.where(F.col("event_date").isin(dates) & F.col("id").isin(ids))
             .groupBy("id").agg(F.count("*").alias("c")))
    return {"sampled_ids": len(ids),
            "duplicate_ids": rows.where("c > 1").count(),
            "sampled_dates": [str(d) for d in dates]}


def spark_io_from_event_log(app_id: str) -> dict:
    """Sum task input/shuffle metrics for this app (each program = one Spark app)."""
    out = {"input_bytes_read": 0, "input_records_read": 0,
           "shuffle_read_bytes": 0, "shuffle_write_bytes": 0,
           "tasks": 0, "stages": 0, "event_log": None}
    hits = glob.glob(str(C.EVENTS / f"{app_id}*"))
    if not hits:
        return out
    path = sorted(hits, key=len)[0]
    out["event_log"] = path
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    e = json.loads(line)
                except json.JSONDecodeError:
                    continue
                ev = e.get("Event")
                if ev == "SparkListenerTaskEnd":
                    tm = e.get("Task Metrics") or {}
                    im = tm.get("Input Metrics") or {}
                    out["input_bytes_read"] += im.get("Bytes Read", 0)
                    out["input_records_read"] += im.get("Records Read", 0)
                    sr = tm.get("Shuffle Read Metrics") or {}
                    out["shuffle_read_bytes"] += sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0)
                    sw = tm.get("Shuffle Write Metrics") or {}
                    out["shuffle_write_bytes"] += sw.get("Shuffle Bytes Written", 0)
                    out["tasks"] += 1
                elif ev == "SparkListenerStageCompleted":
                    out["stages"] += 1
    except OSError:
        pass
    return out


def write_result(label: str, payload: dict) -> Path:
    payload["label"] = label
    payload["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    p = C.RESULTS / f"{label}_{stamp()}.json"
    p.write_text(json.dumps(payload, indent=2, default=str))
    (C.RESULTS / f"latest_{label}.json").write_text(json.dumps(payload, indent=2, default=str))
    print(f"[result] {p}")
    return p


def load_result(label: str):
    p = C.RESULTS / f"latest_{label}.json"
    return json.loads(p.read_text()) if p.exists() else None
