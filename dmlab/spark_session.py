from pyspark.sql import SparkSession
from . import config as C


def get_spark(app_name: str) -> SparkSession:
    """Identical configuration for BOTH merge programs — only the predicate differs."""
    ssl = C.S3_ENDPOINT.startswith("https")
    confs = {
        # --- Delta ---
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        # single-process writer: safe, no DynamoDB lock needed
        "spark.delta.logStore.s3a.impl": "io.delta.storage.S3SingleDriverLogStore",
        "spark.delta.logStore.s3.impl": "io.delta.storage.S3SingleDriverLogStore",
        "spark.databricks.delta.optimize.maxFileSize": str(C.TARGET_FILE_MB * C.MB),
        # --- general ---
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(C.SHUFFLE_PARTITIONS),
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.ui.enabled": "false",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.compress": "false",
        "spark.eventLog.dir": C.EVENTS.as_uri(),
        # --- S3A -> RustFS ---
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": C.S3_ENDPOINT,
        "spark.hadoop.fs.s3a.endpoint.region": C.S3_REGION,
        "spark.hadoop.fs.s3a.access.key": C.S3_ACCESS_KEY,
        "spark.hadoop.fs.s3a.secret.key": C.S3_SECRET_KEY,
        "spark.hadoop.fs.s3a.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.path.style.access": "true",       # mandatory for RustFS/MinIO
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(ssl).lower(),
        "spark.hadoop.fs.s3a.change.detection.mode": "none",
        "spark.hadoop.fs.s3a.change.detection.version.required": "false",
        "spark.hadoop.fs.s3a.committer.name": "file",
        "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
        "spark.hadoop.fs.s3a.fast.upload": "true",
        "spark.hadoop.fs.s3a.fast.upload.buffer": "disk",
        "spark.hadoop.fs.s3a.multipart.size": "64M",
        "spark.hadoop.fs.s3a.multipart.threshold": "128M",
        "spark.hadoop.fs.s3a.threads.max": "32",
        "spark.hadoop.fs.s3a.connection.maximum": "128",
        "spark.hadoop.fs.s3a.attempts.maximum": "10",
        "spark.hadoop.fs.s3a.retry.limit": "10",
        "spark.hadoop.fs.s3a.list.version": "2",
        "spark.hadoop.fs.s3a.buffer.dir": str(C.ROOT / ".s3a-staging"),
    }
    b = SparkSession.builder.appName(app_name)
    for k, v in confs.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"[spark] {app_name} app_id={spark.sparkContext.applicationId} "
          f"master={spark.sparkContext.master}")
    return spark
