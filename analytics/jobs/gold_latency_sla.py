import argparse
import os
import sys
from pyspark.sql import functions as F

# Permet l'import de spark_utils depuis le dossier parent analytics/
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session, write_gold_hudi


def parse_args():
    parser = argparse.ArgumentParser(description="Gold Latency 1-min & Daily SLA Job")
    parser.add_argument("--date", type=str, default=None, help="Filtrer sur une event_date (YYYY-MM-DD)")
    parser.add_argument("--slo-latency-ms", type=float, default=float(os.getenv("SLO_P95_MS", "500.0")), help="Seuil SLO latence en ms")
    parser.add_argument("--slo-availability", type=float, default=float(os.getenv("SLO_AVAILABILITY", "0.99")), help="Seuil SLO disponibilité (0-1)")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session("GoldLatencyAndSLA")

    print("\n========== READING SILVER TRACES ==========")
    traces_df = spark.read.format("hudi").load("s3a://silver/traces/")

    if args.date:
        traces_df = traces_df.filter(F.col("event_date") == args.date)

    if traces_df.limit(1).count() == 0:
        print("Aucune trace trouvée pour les critères spécifiés. Fin du job.")
        spark.stop()
        return

    # ---------------------------------------------------------
    # 1. Agrégation 1 minute par service (latency_sla)
    # ---------------------------------------------------------
    latency_1min = (
        traces_df
        .withColumn("window", F.window(F.col("start_time"), "1 minute"))
        .groupBy("service", "event_date", "window")
        .agg(
            F.count("*").alias("request_count"),
            F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0)).alias("error_count"),
            F.round(F.avg("duration_ms"), 2).alias("avg_ms"),
            F.round(F.expr("percentile_approx(duration_ms, 0.50)"), 2).alias("p50_ms"),
            F.round(F.expr("percentile_approx(duration_ms, 0.95)"), 2).alias("p95_ms"),
            F.round(F.expr("percentile_approx(duration_ms, 0.99)"), 2).alias("p99_ms"),
            F.max("ingest_time").alias("last_ingest_time")
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .withColumn(
            "error_rate",
            F.round(F.col("error_count") / F.col("request_count"), 4)
        )
        .withColumn(
            "record_id",
            F.concat_ws("||", F.col("service"), F.col("window_start").cast("string"))
        )
        .drop("window")
    )

    print("Aperçu Gold Latency 1-min :")
    latency_1min.show(10, truncate=False)

    write_gold_hudi(
        df=latency_1min,
        table_name="gold_latency_sla",
        record_key="record_id",
        precombine_field="last_ingest_time",
        partition_field="event_date",
        path="s3a://gold/latency_sla/"
    )

    # ---------------------------------------------------------
    # 2. Calcul SLA Quotidien (sla_daily)
    # ---------------------------------------------------------
    sla_daily = (
        traces_df
        .groupBy("service", "event_date")
        .agg(
            F.count("*").alias("total_requests"),
            F.sum(F.when(F.col("duration_ms") <= args.slo_latency_ms, 1).otherwise(0)).alias("fast_requests"),
            F.sum(F.when(F.col("status") == "OK", 1).otherwise(0)).alias("ok_requests"),
            F.round(F.expr("percentile_approx(duration_ms, 0.95)"), 2).alias("daily_p95_ms"),
            F.max("ingest_time").alias("last_ingest_time")
        )
        .withColumn(
            "pct_within_latency_slo",
            F.round(F.col("fast_requests") / F.col("total_requests"), 4)
        )
        .withColumn(
            "availability",
            F.round(F.col("ok_requests") / F.col("total_requests"), 4)
        )
        .withColumn(
            "sla_breached",
            (F.col("pct_within_latency_slo") < 0.95) | (F.col("availability") < args.slo_availability)
        )
        .withColumn(
            "sla_id",
            F.concat_ws("||", F.col("service"), F.col("event_date"))
        )
    )

    print("Aperçu Gold SLA Daily :")
    sla_daily.show(10, truncate=False)

    write_gold_hudi(
        df=sla_daily,
        table_name="gold_sla_daily",
        record_key="sla_id",
        precombine_field="last_ingest_time",
        partition_field="event_date",
        path="s3a://gold/sla_daily/"
    )

    print("\nGOLD LATENCY & SLA COMPLETED SUCCESSFULLY.")
    spark.stop()


if __name__ == "__main__":
    main()
