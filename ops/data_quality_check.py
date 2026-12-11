"""Fail a pipeline run when Silver is empty, stale, or too heavily quarantined."""

import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-age-minutes", type=int, default=90)
    parser.add_argument("--max-rejected-ratio", type=float, default=0.10)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("SilverDataQualityCheck").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    conf.set("fs.s3a.endpoint", "http://minio:9000")
    conf.set("fs.s3a.access.key", __import__("os").environ["MINIO_ROOT_USER"])
    conf.set("fs.s3a.secret.key", __import__("os").environ["MINIO_ROOT_PASSWORD"])
    conf.set("fs.s3a.path.style.access", "true")
    conf.set("fs.s3a.connection.ssl.enabled", "false")
    conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    failures = []
    traces = spark.read.format("hudi").load("s3a://silver/traces/")
    trace_count = traces.count()
    if trace_count == 0:
        failures.append("Silver traces table is empty")
    else:
        latest = traces.agg(F.max("start_time").alias("latest")).first()["latest"]
        if latest is None:
            failures.append("Silver traces has no valid start_time")
        else:
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            age_minutes = (datetime.now(timezone.utc) - latest).total_seconds() / 60
            print(f"Silver trace rows={trace_count}, latest={latest.isoformat()}, age_minutes={age_minutes:.1f}")
            if age_minutes > args.max_age_minutes:
                failures.append(f"Silver traces are stale ({age_minutes:.1f} minutes old)")

    metrics = spark.read.format("hudi").load("s3a://silver/metriques/")
    metrics_count = metrics.count()
    if metrics_count == 0:
        failures.append("Silver metrics table is empty")

    fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    Path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    bronze_rows = spark.read.parquet("s3a://bronze/traces/").count()
    quarantine_path = Path("s3a://silver/quarantine/traces/")
    rejected_rows = spark.read.parquet(str(quarantine_path)).count() if fs.exists(quarantine_path) else 0
    denominator = bronze_rows or (trace_count + rejected_rows)
    rejected_ratio = rejected_rows / denominator if denominator else 0.0
    print(f"Silver metrics rows={metrics_count}; Bronze traces={bronze_rows}; rejected traces={rejected_rows}; rejected_ratio={rejected_ratio:.3f}")
    if rejected_ratio > args.max_rejected_ratio:
        failures.append(f"Rejected trace ratio {rejected_ratio:.3f} exceeds {args.max_rejected_ratio:.3f}")

    spark.stop()
    if failures:
        raise RuntimeError("Data quality check failed: " + "; ".join(failures))
    print("Data quality check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
