"""boto3 helpers + Delta transaction-log reader (this is where the pruning proof lives)."""
import json
import statistics
from datetime import date

import boto3
from botocore.config import Config

from . import config as C


def client():
    return boto3.client(
        "s3",
        endpoint_url=C.S3_ENDPOINT,
        aws_access_key_id=C.S3_ACCESS_KEY,
        aws_secret_access_key=C.S3_SECRET_KEY,
        region_name=C.S3_REGION,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def ensure_bucket(bucket: str):
    s3 = client()
    try:
        s3.head_bucket(Bucket=bucket)
        return False
    except Exception:
        s3.create_bucket(Bucket=bucket)
        return True


def list_keys(bucket: str, prefix: str):
    s3 = client()
    token = None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            yield o["Key"], o["Size"]
        if not r.get("IsTruncated"):
            break
        token = r["NextContinuationToken"]


def prefix_stats(path: str):
    bucket, key = C.split_s3a(path)
    n, size = 0, 0
    for _, s in list_keys(bucket, key.rstrip("/") + "/"):
        n += 1
        size += s
    return {"objects": n, "bytes": size}


def delete_prefix(path: str):
    bucket, key = C.split_s3a(path)
    s3 = client()
    batch = []
    deleted = 0
    for k, _ in list_keys(bucket, key.rstrip("/") + "/"):
        batch.append({"Key": k})
        if len(batch) == 1000:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
            deleted += len(batch)
            batch = []
    if batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        deleted += len(batch)
    return deleted


def _log_lines(table_path: str, key: str):
    bucket, _ = C.split_s3a(table_path)
    body = client().get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    for line in body.splitlines():
        line = line.strip()
        if line:
            yield json.loads(line)


def read_commit_info(table_path: str, version: int) -> dict:
    """Authoritative operationMetrics for a given Delta version."""
    _, base = C.split_s3a(table_path)
    key = f"{base.rstrip('/')}/_delta_log/{version:020d}.json"
    for action in _log_lines(table_path, key):
        if "commitInfo" in action:
            return action["commitInfo"]
    return {}


def active_files(table_path: str):
    """Replay every JSON commit from 0 (checkpoints ignored) -> active AddFiles + stats."""
    bucket, base = C.split_s3a(table_path)
    base = base.rstrip("/")
    keys = sorted(k for k, _ in list_keys(bucket, base + "/_delta_log/") if k.endswith(".json"))
    active = {}
    for k in keys:
        for action in _log_lines(table_path, k):
            if "add" in action:
                a = action["add"]
                st = json.loads(a["stats"]) if a.get("stats") else {}
                active[a["path"]] = {
                    "path": a["path"],
                    "size": a.get("size", 0),
                    "numRecords": st.get("numRecords"),
                    "min_date": (st.get("minValues") or {}).get("event_date"),
                    "max_date": (st.get("maxValues") or {}).get("event_date"),
                }
            elif "remove" in action:
                active.pop(action["remove"]["path"], None)
    return list(active.values())


def summarize_files(files, window=None):
    sizes = [f["size"] for f in files] or [0]
    spans = []
    for f in files:
        if f["min_date"] and f["max_date"]:
            spans.append((date.fromisoformat(f["max_date"]) -
                          date.fromisoformat(f["min_date"])).days + 1)
    out = {
        "num_files": len(files),
        "total_bytes": sum(sizes),
        "avg_file_bytes": int(statistics.mean(sizes)),
        "date_span_days_p50": statistics.median(spans) if spans else None,
        "date_span_days_max": max(spans) if spans else None,
    }
    if window:
        lo, hi = window
        hit = [f for f in files
               if f["min_date"] and f["max_date"]
               and not (f["max_date"] < lo or f["min_date"] > hi)]
        out["window"] = {"start": lo, "end": hi,
                         "files_overlapping": len(hit),
                         "bytes_overlapping": sum(f["size"] for f in hit)}
    return out
