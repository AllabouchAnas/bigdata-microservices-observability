import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType, LongType
)
from pyspark.sql.window import Window


# ============================================================
# 1. Spark and MinIO configuration
# ============================================================

spark = (
    SparkSession.builder
    .appName("BronzeToSilverHudi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
hadoop_conf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)


# ============================================================
# 2. JSON schemas
# ============================================================

trace_schema = StructType([
    StructField("trace_id", StringType(), True),
    StructField("span_id", StringType(), True),
    StructField("parent_span_id", StringType(), True),
    StructField("service", StringType(), True),
    StructField("caller_service", StringType(), True),
    StructField("instance", StringType(), True),
    StructField("version", StringType(), True),
    StructField("http_method", StringType(), True),
    StructField("route", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("duration_ms", DoubleType(), True),
    StructField("start_time", StringType(), True),
    StructField("ingest_time", StringType(), True)
])

metrics_schema = StructType([
    StructField("service", StringType(), True),
    StructField("instance", StringType(), True),
    StructField("metric_time", StringType(), True),
    StructField("cpu_percent", DoubleType(), True),
    StructField("memory_mb", DoubleType(), True),
    StructField("requests_count", LongType(), True),
    StructField("errors_count", LongType(), True),
    StructField("in_flight", LongType(), True)
])


# ============================================================
# 3. Hudi write function
# ============================================================

def write_hudi(df, table_name, record_key, path):
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "MERGE_ON_READ",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": "ingest_time",
        "hoodie.datasource.write.partitionpath.field": "event_date",
        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.metadata.enable": "false"
    }

    (
        df.write
        .format("hudi")
        .options(**options)
        .mode("append")
        .save(path)
    )


# ============================================================
# 4. Traces transformation
# ============================================================

print("\n========== PROCESSING TRACES ==========")

bronze_traces = spark.read.parquet("s3a://bronze/traces/")

traces = (
    bronze_traces
    .withColumn("data", F.from_json("raw_value", trace_schema))
    .select(
        "raw_value", "topic", "partition", "offset",
        "kafka_timestamp", "ingest_time", "event_date",
        F.col("data.trace_id").alias("trace_id"),
        F.col("data.span_id").alias("span_id"),
        F.col("data.parent_span_id").alias("parent_span_id"),
        F.col("data.service").alias("service"),
        F.col("data.caller_service").alias("caller_service"),
        F.col("data.instance").alias("instance"),
        F.col("data.version").alias("version"),
        F.col("data.http_method").alias("http_method"),
        F.col("data.route").alias("route"),
        F.col("data.status_code").alias("status_code"),
        F.col("data.status").alias("status"),
        F.col("data.error_message").alias("error_message"),
        F.col("data.duration_ms").alias("duration_ms"),
        F.to_timestamp("data.start_time").alias("start_time")
    )
)

trace_errors = F.concat_ws(
    "; ",
    F.when(F.col("trace_id").isNull(), "missing trace_id"),
    F.when(F.col("span_id").isNull(), "missing span_id"),
    F.when(F.col("service").isNull(), "missing service"),
    F.when(F.col("start_time").isNull(), "invalid start_time"),
    F.when(F.col("duration_ms").isNull(), "missing duration_ms"),
    F.when(F.col("duration_ms") < 0, "negative duration_ms"),
    F.when(F.col("event_date").isNull(), "missing event_date")
)

traces = traces.withColumn("reject_reason", trace_errors)

invalid_traces = traces.filter(F.col("reject_reason") != "")
valid_traces = traces.filter(F.col("reject_reason") == "")

if invalid_traces.limit(1).count() > 0:
    (
        invalid_traces.write
        .mode("append")
        .parquet("s3a://silver/quarantine/traces/")
    )

trace_window = (
    Window.partitionBy("span_id")
    .orderBy(F.col("ingest_time").desc(), F.col("offset").desc())
)

clean_traces = (
    valid_traces
    .withColumn("rn", F.row_number().over(trace_window))
    .filter(F.col("rn") == 1)
    .drop("rn", "reject_reason", "raw_value")
)

print("Bronze traces:", bronze_traces.count())
print("Rejected traces:", invalid_traces.count())
print("Clean traces:", clean_traces.count())

write_hudi(
    clean_traces,
    "silver_traces",
    "span_id",
    "s3a://silver/traces/"
)


# ============================================================
# 5. Metrics transformation
# ============================================================

print("\n========== PROCESSING METRICS ==========")

bronze_metrics = spark.read.parquet("s3a://bronze/metriques/")

metrics = (
    bronze_metrics
    .withColumn("data", F.from_json("raw_value", metrics_schema))
    .select(
        "raw_value", "topic", "partition", "offset",
        "kafka_timestamp", "ingest_time", "event_date",
        F.col("data.service").alias("service"),
        F.col("data.instance").alias("instance"),
        F.to_timestamp("data.metric_time").alias("metric_time"),
        F.col("data.cpu_percent").alias("cpu_percent"),
        F.col("data.memory_mb").alias("memory_mb"),
        F.col("data.requests_count").alias("requests_count"),
        F.col("data.errors_count").alias("errors_count"),
        F.col("data.in_flight").alias("in_flight")
    )
)

metric_errors = F.concat_ws(
    "; ",
    F.when(F.col("service").isNull(), "missing service"),
    F.when(F.col("instance").isNull(), "missing instance"),
    F.when(F.col("metric_time").isNull(), "invalid metric_time"),
    F.when(F.col("cpu_percent").isNull(), "missing cpu_percent"),
    F.when(
        (F.col("cpu_percent") < 0) | (F.col("cpu_percent") > 100),
        "cpu_percent outside 0-100"
    ),
    F.when(
        F.col("memory_mb").isNull() | (F.col("memory_mb") < 0),
        "invalid memory_mb"
    ),
    F.when(
        F.col("requests_count").isNull() | (F.col("requests_count") < 0),
        "invalid requests_count"
    ),
    F.when(
        F.col("errors_count").isNull() | (F.col("errors_count") < 0),
        "invalid errors_count"
    ),
    F.when(
        F.col("in_flight").isNull() | (F.col("in_flight") < 0),
        "invalid in_flight"
    ),
    F.when(F.col("event_date").isNull(), "missing event_date")
)

metrics = metrics.withColumn("reject_reason", metric_errors)

invalid_metrics = metrics.filter(F.col("reject_reason") != "")
valid_metrics = metrics.filter(F.col("reject_reason") == "")

if invalid_metrics.limit(1).count() > 0:
    (
        invalid_metrics.write
        .mode("append")
        .parquet("s3a://silver/quarantine/metrics/")
    )

metrics = valid_metrics.withColumn(
    "metric_key",
    F.concat_ws(
        "||",
        F.col("service"),
        F.col("instance"),
        F.col("metric_time").cast("string")
    )
)

metric_window = (
    Window.partitionBy("metric_key")
    .orderBy(F.col("ingest_time").desc(), F.col("offset").desc())
)

clean_metrics = (
    metrics
    .withColumn("rn", F.row_number().over(metric_window))
    .filter(F.col("rn") == 1)
    .drop("rn", "reject_reason", "raw_value")
)

print("Bronze metrics:", bronze_metrics.count())
print("Rejected metrics:", invalid_metrics.count())
print("Clean metrics:", clean_metrics.count())

write_hudi(
    clean_metrics,
    "silver_metrics",
    "metric_key",
    "s3a://silver/metriques/"
)


# ============================================================
# 6. Final verification
# ============================================================

print("\n========== SILVER VERIFICATION ==========")

for table_name, path in [
    ("TRACES", "s3a://silver/traces/"),
    ("METRICS", "s3a://silver/metriques/")
]:
    result = spark.read.format("hudi").load(path)
    print(f"{table_name} Hudi records: {result.count()}")
    result.printSchema()

print("\nBRONZE TO SILVER ETL COMPLETED SUCCESSFULLY.")

spark.stop()
