"""Row generator.

KEY INVARIANT (required by the optimization):
    event_date is a pure function of the numeric key n:
        event_date = START_DATE + (n % NUM_DAYS) days
        id         = 'evt_' + zero_pad(n, 12)
    => event_date is IMMUTABLE for a given id, forever.
"""
import math

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DateType,
                               TimestampType, LongType, DoubleType)

EVENTS_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("event_date", DateType(), False),
    StructField("updated_at", TimestampType(), False),
    StructField("customer_id", LongType(), True),
    StructField("region", StringType(), True),
    StructField("device", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("payload", StringType(), True),   # last: excluded from stats
])
NUM_INDEXED_COLS = 8   # stats on everything except payload

REGIONS = ["eu-west", "us-east", "ap-south", "sa-east", "me-central"]
DEVICES = ["ios", "android", "web", "api"]
STATUSES = ["new", "active", "closed"]


def _arr(values):
    return "array(" + ",".join(f"'{v}'" for v in values) + ")"


def _payload_sql(payload_chars: int, salt: int) -> str:
    """High-entropy filler: base64(unhex(md5(...))) -> ~22 useful chars per block."""
    blocks = max(1, math.ceil(payload_chars / 22))
    inner = ",".join(
        f"base64(unhex(md5(concat(cast(n as string),'#{salt}:{i}'))))"
        for i in range(blocks)
    )
    return f"substring(concat({inner}), 1, {payload_chars})"


def build_events(n_df, start_date: str, num_days: int, payload_chars: int,
                 bump_seconds: int = 0, payload_salt: int = 0, amount_seed: int = 42):
    """n_df: DataFrame with a single BIGINT column 'n'."""
    stage1 = n_df.select(
        F.col("n"),
        F.expr(f"date_add(DATE'{start_date}', cast(n % {num_days} as int))").alias("event_date"),
    )
    return stage1.select(
        F.expr("concat('evt_', lpad(cast(n as string), 12, '0'))").alias("id"),
        F.col("event_date"),
        (F.col("event_date").cast("timestamp").cast("long")
         + F.expr(f"n % 86400 + {bump_seconds}")).cast("timestamp").alias("updated_at"),
        F.expr("pmod(hash(cast(n as string)), 1000000)").cast("bigint").alias("customer_id"),
        F.expr(f"element_at({_arr(REGIONS)}, cast(n % {len(REGIONS)} as int) + 1)").alias("region"),
        F.expr(f"element_at({_arr(DEVICES)}, cast(n % {len(DEVICES)} as int) + 1)").alias("device"),
        F.expr(f"element_at({_arr(STATUSES)}, cast(n % {len(STATUSES)} as int) + 1)").alias("status"),
        F.round(F.rand(amount_seed) * F.lit(1000.0), 2).alias("amount"),
        F.expr(_payload_sql(payload_chars, payload_salt)).alias("payload"),
    )


def n_range_for_days(spark, day_lo: int, day_hi: int, rows_per_day: int,
                     replica_base: int, num_days: int, parts: int):
    """Produce all n such that (n % num_days) in [day_lo, day_hi), replicas
    k in [replica_base, replica_base + rows_per_day).  n = day + k * num_days."""
    nd = day_hi - day_lo
    count = rows_per_day * nd
    return spark.range(0, count, numPartitions=parts).select(
        (F.lit(day_lo) + (F.col("id") % F.lit(nd))
         + (F.lit(replica_base) + F.expr(f"id div {nd}")) * F.lit(num_days)).alias("n")
    )
