import argparse
import os
import sys
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session, write_gold_hudi


def parse_args():
    parser = argparse.ArgumentParser(description="Gold Service Dependencies Job")
    parser.add_argument("--date", type=str, default=None, help="Filtrer sur une event_date (YYYY-MM-DD)")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session("GoldServiceDependencies")

    traces_df = spark.read.format("hudi").load("s3a://silver/traces/")
    if args.date:
        traces_df = traces_df.filter(F.col("event_date") == args.date)

    if traces_df.limit(1).count() == 0:
        print("Aucune trace trouvée. Fin du job.")
        spark.stop()
        return

    dependencies_df = (
        traces_df
        .withColumn("caller", F.coalesce(F.col("caller_service"), F.lit("client")))
        .withColumnRenamed("service", "callee")
        .groupBy("caller", "callee", "event_date")
        .agg(
            F.count("span_id").alias("call_count"),
            F.sum(F.when(F.col("status") == "ERROR", 1).otherwise(0)).alias("error_count"),
            F.round(F.avg("duration_ms"), 2).alias("avg_latency_ms"),
            F.round(F.expr("percentile_approx(duration_ms, 0.95)"), 2).alias("p95_latency_ms"),
            F.max("ingest_time").alias("last_ingest_time")
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("call_count"), 4))
        .withColumn("edge_id", F.concat_ws("->", F.col("caller"), F.col("callee"), F.col("event_date")))
    )

    print("Aperçu Gold Service Dependencies :")
    dependencies_df.show(15, truncate=False)

    write_gold_hudi(
        df=dependencies_df,
        table_name="gold_service_dependencies",
        record_key="edge_id",
        precombine_field="last_ingest_time",
        partition_field="event_date",
        path="s3a://gold/service_dependencies/"
    )

    print("GOLD SERVICE DEPENDENCIES COMPLETED SUCCESSFULLY.")
    spark.stop()


if __name__ == "__main__":
    main()