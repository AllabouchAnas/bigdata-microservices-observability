import json
import os
import sys
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session


SLO_P95_MS = float(os.environ.get("SLO_P95_MS", "500.0"))
SLO_ERROR_RATE = float(os.environ.get("SLO_ERROR_RATE", "0.05"))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_INTERNAL_SERVERS", "kafka:29092")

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


def process_microbatch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    agg_df = (
        batch_df
        .withColumn("window", F.window(F.col("event_time"), "1 minute"))
        .groupBy("service", "window")
        .agg(
            F.count("*").alias("request_count"),
            F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0)).alias("error_count"),
            F.round(F.expr("percentile_approx(duration_ms, 0.95)"), 2).alias("p95_ms")
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("request_count"), 4))
        .withColumn("window_start", F.col("window.start").cast("string"))
        .withColumn("window_end", F.col("window.end").cast("string"))
    )

    breaches_df = agg_df.filter(
        (F.col("p95_ms") > SLO_P95_MS) | (F.col("error_rate") > SLO_ERROR_RATE)
    )

    if breaches_df.isEmpty():
        print(f"[Batch {batch_id}] Aucun dépassement SLO détecté.")
        return

    alerts_df = (
        breaches_df
        .withColumn(
            "alert_type",
            F.when(
                (F.col("p95_ms") > SLO_P95_MS) & (F.col("error_rate") > SLO_ERROR_RATE),
                "LATENCY_AND_ERROR_BREACH"
            ).when(F.col("p95_ms") > SLO_P95_MS, "HIGH_LATENCY_P95")
             .otherwise("HIGH_ERROR_RATE")
        )
        .withColumn(
            "severity",
            F.when(F.col("error_rate") >= 0.20, "CRITICAL").otherwise("WARNING")
        )
        .withColumn("alert_id", F.concat_ws("||", F.col("service"), F.col("window_start"), F.col("alert_type")))
        .select(
            F.col("service").alias("key"),
            F.to_json(F.struct(
                "alert_id", "service", "alert_type", "severity",
                "window_start", "window_end", "request_count",
                "p95_ms", "error_rate"
            )).alias("value")
        )
    )

    print(f"[Batch {batch_id}] Publication de {alerts_df.count()} alerte(s) sur Kafka 'alertes_obs' :")
    alerts_df.show(truncate=False)

    (
        alerts_df.write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", "alertes_obs")
        .save()
    )


def main():
    spark = get_spark_session("StreamingAlertsObs")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "traces")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_stream = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), trace_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp("start_time"))
        .filter(F.col("event_time").isNotNull() & F.col("service").isNotNull())
        .withWatermark("event_time", "2 minutes")
    )

    query = (
        parsed_stream.writeStream
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", "s3a://checkpoints/streaming-alerts/")
        .foreachBatch(process_microbatch)
        .start()
    )

    print("Streaming Alerts job démarré (Kafka 'traces' -> 'alertes_obs')...")
    query.awaitTermination()


if __name__ == "__main__":
    main()