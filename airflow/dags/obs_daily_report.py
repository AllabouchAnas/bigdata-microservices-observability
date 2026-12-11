from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from obs_utils import build_daily_report, refresh_indexes, spark_task


default_args = {"owner": "student4", "retries": 2, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="obs_daily_report",
    description="Refresh the daily Gold report, evaluate anomalies, export PostgreSQL and save HTML/CSV to MinIO.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["observability", "daily", "report"],
) as dag:
    silver = spark_task("refresh_silver", "storage/jobs/bronze_to_silver.py")
    latency = spark_task("gold_latency_and_sla", "analytics/jobs/gold_latency_sla.py", ["--date", "{{ ds }}"])
    traces = spark_task("gold_trace_summaries", "analytics/jobs/gold_trace_summaries.py", ["--date", "{{ ds }}"])
    dependencies = spark_task("gold_service_dependencies", "analytics/jobs/gold_service_dependencies.py", ["--date", "{{ ds }}"])
    anomalies = spark_task("detect_anomalies", "analytics/jobs/anomaly_detection.py", ["--model-version", "daily", "--k", "3"])
    export = spark_task("export_gold_to_postgres", "analytics/jobs/gold_to_postgres.py")
    indexes = PythonOperator(task_id="refresh_postgres_indexes", python_callable=refresh_indexes)
    report = PythonOperator(task_id="build_html_csv_report", python_callable=build_daily_report)

    silver >> latency >> traces >> dependencies >> anomalies >> export >> indexes >> report
