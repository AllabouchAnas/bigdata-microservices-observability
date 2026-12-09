import argparse
import os
import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session, write_gold_hudi


def parse_args():
    parser = argparse.ArgumentParser(description="Gold Trace Summaries Job")
    parser.add_argument("--date", type=str, default=None, help="Filtrer sur une event_date (YYYY-MM-DD)")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session("GoldTraceSummaries")

    traces_df = spark.read.format("hudi").load("s3a://silver/traces/")
    if args.date:
        traces_df = traces_df.filter(F.col("event_date") == args.date)

    if traces_df.limit(1).count() == 0:
        print("Aucune trace trouvée. Fin du job.")
        spark.stop()
        return

    # Identifier le service le plus lent de chaque trace
    slowest_win = Window.partitionBy("trace_id").orderBy(F.col("duration_ms").desc())
    slowest_service_df = (
        traces_df
        .withColumn("rn", F.row_number().over(slowest_win))
        .filter(F.col("rn") == 1)
        .select(
            "trace_id",
            F.col("service").alias("slowest_service"),
            F.round(F.col("duration_ms"), 2).alias("slowest_span_ms")
        )
    )

    # Agrégation globale par trace_id
    trace_agg = (
        traces_df
        .groupBy("trace_id", "event_date")
        .agg(
            F.min("start_time").alias("trace_start_time"),
            F.max("duration_ms").alias("root_duration_ms"),
            F.round(F.sum("duration_ms"), 2).alias("total_spans_duration_ms"),
            F.count("span_id").alias("span_count"),
            F.countDistinct("service").alias("services_count"),
            F.max(F.when(F.col("status") == "ERROR", 1).otherwise(0)).cast("boolean").alias("has_error"),
            F.max("ingest_time").alias("last_ingest_time")
        )
    )

    trace_summaries = trace_agg.join(slowest_service_df, on="trace_id", how="left")

    print("Aperçu Gold Trace Summaries :")
    trace_summaries.show(10, truncate=False)

    write_gold_hudi(
        df=trace_summaries,
        table_name="gold_trace_summaries",
        record_key="trace_id",
        precombine_field="last_ingest_time",
        partition_field="event_date",
        path="s3a://gold/trace_summaries/"
    )

    print("GOLD TRACE SUMMARIES COMPLETED SUCCESSFULLY.")
    spark.stop()


if __name__ == "__main__":
    main()