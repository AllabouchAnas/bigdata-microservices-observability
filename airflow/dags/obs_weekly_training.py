from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

from model_registry import branch_model_promotion, promote_model
from obs_utils import spark_task


default_args = {"owner": "student4", "retries": 1, "retry_delay": timedelta(minutes=10)}
version = "candidate-{{ ds_nodash }}"

with DAG(
    dag_id="obs_weekly_training",
    description="Train a candidate anomaly model weekly and promote it only when recorded F1 improves.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@weekly",
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["observability", "weekly", "ml"],
) as dag:
    silver = spark_task("refresh_silver", "storage/jobs/bronze_to_silver.py")
    latency = spark_task("refresh_latency_features", "analytics/jobs/gold_latency_sla.py", ["--date", "{{ ds }}"])
    train = spark_task("train_candidate_model", "analytics/jobs/anomaly_detection.py", ["--model-version", version, "--k", "3"])
    branch = BranchPythonOperator(
        task_id="promote_only_if_better",
        python_callable=branch_model_promotion,
        op_kwargs={"model_version": version},
    )
    promote = PythonOperator(task_id="promote_candidate", python_callable=promote_model, op_kwargs={"model_version": version})
    keep = EmptyOperator(task_id="keep_current_model")
    finish = EmptyOperator(task_id="finish_training", trigger_rule="none_failed_min_one_success")

    silver >> latency >> train >> branch >> [promote, keep] >> finish
