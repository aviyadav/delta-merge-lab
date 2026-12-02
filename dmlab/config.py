import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = Path(os.environ.get("RESULTS_DIR", ROOT / "results"))
EVENTS = RESULTS / "events"

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://127.0.0.1:9001")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "rustfsadmin")
S3_BUCKET = os.environ.get("S3_BUCKET", "delta-lab")

TABLE_PATH = os.environ.get("TABLE_PATH", f"s3a://{S3_BUCKET}/warehouse/silver_events")
BATCH_PATH = os.environ.get("BATCH_PATH", f"s3a://{S3_BUCKET}/warehouse/batches/march_1_7")

TARGET_SIZE_GB = float(os.environ.get("TARGET_SIZE_GB", "10"))
START_DATE = os.environ.get("START_DATE", "2024-01-01")
NUM_DAYS = int(os.environ.get("NUM_DAYS", "730"))
PAYLOAD_CHARS = int(os.environ.get("PAYLOAD_CHARS", "600"))
TARGET_FILE_MB = int(os.environ.get("TARGET_FILE_MB", "128"))

BATCH_WINDOW_START = os.environ.get("BATCH_WINDOW_START", "2024-03-01")
BATCH_WINDOW_DAYS = int(os.environ.get("BATCH_WINDOW_DAYS", "7"))
BATCH_UPDATES_PER_DAY = int(os.environ.get("BATCH_UPDATES_PER_DAY", "40"))
BATCH_NEW_PER_DAY = int(os.environ.get("BATCH_NEW_PER_DAY", "4"))

SHUFFLE_PARTITIONS = int(os.environ.get("SHUFFLE_PARTITIONS", "32"))

MB = 1024 ** 2
GB = 1024 ** 3

RESULTS.mkdir(parents=True, exist_ok=True)
EVENTS.mkdir(parents=True, exist_ok=True)


def split_s3a(path: str):
    """s3a://bucket/key -> ('bucket', 'key')"""
    if "://" not in path:
        raise ValueError(f"expected an s3a:// path, got {path}")
    _, rest = path.split("://", 1)
    bucket, _, key = rest.partition("/")
    return bucket, key


def human(nbytes: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(nbytes) < 1024 or unit == "TiB":
            return f"{nbytes:,.1f} {unit}"
        nbytes /= 1024
    return f"{nbytes} B"
