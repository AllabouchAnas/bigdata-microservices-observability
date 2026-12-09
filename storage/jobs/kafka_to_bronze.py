import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    get_json_object,
    to_date,
    to_timestamp,
    coalesce,
)

MINIO_ENDPOINT = "http://minio:9000"
BRONZE_PATH = "s3a://bronze"
CHECKPOINT_PATH = "s3a://checkpoints/kafka-to-bronze"


def main():
    spark = (
        SparkSession.builder
        .appName("KafkaToBronze")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Configure S3A / MinIO
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.endpoint", MINIO_ENDPOINT)
    hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set(
        "fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )

    # Read Kafka topics
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "traces,metriques,fault_events")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Preserve raw JSON and Kafka metadata
    raw_stream = kafka_stream.select(
        col("value").cast("string").alias("raw_value"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingest_time"),
    )

    # TRACES -> Bronze
    traces = (
        raw_stream
        .filter(col("topic") == "traces")
        .withColumn(
            "event_time",
            to_timestamp(
                get_json_object(col("raw_value"), "$.start_time")
            )
        )
        .withColumn(
            "event_date",
            coalesce(
                to_date(col("event_time")),
                to_date(col("kafka_timestamp"))
            )
        )
        .drop("event_time")
    )

    traces_query = (
        traces.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", f"{BRONZE_PATH}/traces/")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_PATH}/traces/"
        )
        .partitionBy("event_date")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # METRICS -> Bronze
    metrics = (
        raw_stream
        .filter(col("topic") == "metriques")
        .withColumn(
            "event_time",
            to_timestamp(
                get_json_object(col("raw_value"), "$.metric_time")
            )
        )
        .withColumn(
            "event_date",
            coalesce(
                to_date(col("event_time")),
                to_date(col("kafka_timestamp"))
            )
        )
        .drop("event_time")
    )

    metrics_query = (
        metrics.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", f"{BRONZE_PATH}/metriques/")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_PATH}/metriques/"
        )
        .partitionBy("event_date")
        .trigger(processingTime="30 seconds")
        .start()
    )
        # FAULT EVENTS -> Bronze
    fault_events = (
        raw_stream
        .filter(col("topic") == "fault_events")
        .withColumn(
            "event_time",
            to_timestamp(
                get_json_object(col("raw_value"), "$.start_time")
            )
        )
        .withColumn(
            "event_date",
            coalesce(
                to_date(col("event_time")),
                to_date(col("kafka_timestamp"))
            )
        )
        .drop("event_time")
    )

    fault_events_query = (
        fault_events.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", f"{BRONZE_PATH}/fault_events/")
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_PATH}/fault_events/"
        )
        .partitionBy("event_date")
        .trigger(processingTime="30 seconds")
        .start()
    )

    print("Kafka-to-Bronze streaming started.")
    print("Traces: s3a://bronze/traces/")
    print("Metrics: s3a://bronze/metriques/")
    print("Fault events: s3a://bronze/fault_events/")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

