from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from obs_utils import check_platform, refresh_indexes, spark_task


default_args = {"owner": "student4", "retries": 2, "retry_delay": timedelta(minutes=3)}

with DAG(
    dag_id="obs_hourly",
    description="Check ingestion, upsert Silver, validate data and refresh hourly Gold tables.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 * * * *",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["observability", "hourly"],
) as dag:
    health = PythonOperator(task_id="check_services_and_kafka", python_callable=check_platform)
    silver = spark_task("bronze_to_silver", "storage/jobs/bronze_to_silver.py")
    quality = spark_task("data_quality_check", "ops/data_quality_check.py", ["--max-age-minutes", "90"])
    latency = spark_task("gold_latency_sla", "analytics/jobs/gold_latency_sla.py", ["--date", "{{ ds }}"])
    traces = spark_task("gold_trace_summaries", "analytics/jobs/gold_trace_summaries.py", ["--date", "{{ ds }}"])
    dependencies = spark_task("gold_service_dependencies", "analytics/jobs/gold_service_dependencies.py", ["--date", "{{ ds }}"])
    export = spark_task("gold_to_postgres", "analytics/jobs/gold_to_postgres.py")
    indexes = PythonOperator(task_id="refresh_postgres_indexes", python_callable=refresh_indexes)

    health >> silver >> quality >> latency >> traces >> dependencies >> export >> indexes
