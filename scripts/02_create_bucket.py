#!/usr/bin/env python3
"""Create the bucket and prove S3 round-trip works before Spark is involved."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from dmlab import config as C, s3io  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default=C.S3_BUCKET)
    a = ap.parse_args()
    s3 = s3io.client()
    created = s3io.ensure_bucket(a.bucket)
    print(f"[bucket] {a.bucket} {'created' if created else 'already exists'}")
    key = "_lab/healthcheck.txt"
    s3.put_object(Bucket=a.bucket, Key=key, Body=b"delta-merge-lab")
    got = s3.get_object(Bucket=a.bucket, Key=key)["Body"].read()
    assert got == b"delta-merge-lab"
    s3.delete_object(Bucket=a.bucket, Key=key)
    print(f"[ok] PUT/GET/DELETE verified against {C.S3_ENDPOINT}")
    print(f"[ok] table path: {C.TABLE_PATH}")


if __name__ == "__main__":
    main()
