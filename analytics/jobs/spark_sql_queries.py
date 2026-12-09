import os
import sys
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session


def main():
    spark = get_spark_session("GoldSparkSQLAnalytics")

    # Chargement des tables Silver et Gold en vues SQL
    spark.read.format("hudi").load("s3a://silver/traces/").createOrReplaceTempView("silver_traces")
    spark.read.format("hudi").load("s3a://gold/latency_sla/").createOrReplaceTempView("gold_latency_sla")
    spark.read.format("hudi").load("s3a://gold/sla_daily/").createOrReplaceTempView("gold_sla_daily")
    spark.read.format("hudi").load("s3a://gold/trace_summaries/").createOrReplaceTempView("gold_trace_summaries")

    # 1. Routes les plus lentes (p95 & moyenne)
    print("\n=== QUERY 1: SLOWEST ROUTES ===")
    q1 = spark.sql("""
        SELECT
            service,
            http_method,
            route,
            COUNT(*) AS total_calls,
            ROUND(AVG(duration_ms), 2) AS avg_ms,
            ROUND(percentile_approx(duration_ms, 0.95), 2) AS p95_ms
        FROM silver_traces
        GROUP BY service, http_method, route
        ORDER BY p95_ms DESC
    """)
    q1.show(truncate=False)

    # 2. Services avec le taux d'erreur le plus élevé
    print("\n=== QUERY 2: HIGHEST ERROR RATE BY SERVICE ===")
    q2 = spark.sql("""
        SELECT
            service,
            COUNT(*) AS total_calls,
            SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_calls,
            ROUND(SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS error_rate_pct
        FROM silver_traces
        GROUP BY service
        ORDER BY error_rate_pct DESC
    """)
    q2.show(truncate=False)

    # 3. Latence p95 par heure et par service
    print("\n=== QUERY 3: P95 LATENCY PER HOUR ===")
    q3 = spark.sql("""
        SELECT
            service,
            date_trunc('hour', window_start) AS hour_bucket,
            SUM(request_count) AS requests,
            ROUND(MAX(p95_ms), 2) AS max_p95_ms,
            ROUND(AVG(error_rate) * 100, 2) AS avg_error_pct
        FROM gold_latency_sla
        GROUP BY service, date_trunc('hour', window_start)
        ORDER BY hour_bucket DESC, max_p95_ms DESC
    """)
    q3.show(truncate=False)

    # 4. Top 10 des traces les plus lentes
    print("\n=== QUERY 4: TOP 10 SLOWEST TRACES ===")
    q4 = spark.sql("""
        SELECT
            trace_id,
            trace_start_time,
            root_duration_ms,
            span_count,
            has_error,
            slowest_service,
            slowest_span_ms
        FROM gold_trace_summaries
        ORDER BY root_duration_ms DESC
        LIMIT 10
    """)
    q4.show(truncate=False)

    # 5. Liste des violations SLA quotidiennes
    print("\n=== QUERY 5: DAILY SLA BREACHES ===")
    q5 = spark.sql("""
        SELECT
            service,
            event_date,
            total_requests,
            daily_p95_ms,
            pct_within_latency_slo,
            availability,
            sla_breached
        FROM gold_sla_daily
        WHERE sla_breached = true
        ORDER BY event_date DESC, availability ASC
    """)
    q5.show(truncate=False)

    # Plan d'exécution Spark (Narrow/Wide transformations & Shuffle pour l'oral)
    print("\n=== SPARK PHYSICAL PLAN (EXPLAIN FOR QUERY 1) ===")
    q1.explain(mode="simple")

    spark.stop()


if __name__ == "__main__":
    main()