"""Shared Airflow helpers for service checks, Spark containers and reports."""

import csv
import html
import io
import json
import os
import socket
from datetime import datetime, timezone

import boto3
import psycopg2
import requests
from airflow.providers.docker.operators.docker import DockerOperator
from botocore.config import Config


SERVICES = {
    "api-gateway": "http://api-gateway:8000/health",
    "order-service": "http://order-service:8001/health",
    "user-service": "http://user-service:8002/health",
    "product-service": "http://product-service:8003/health",
    "payment-service": "http://payment-service:8004/health",
}


def check_platform() -> None:
    errors = []
    for name, url in SERVICES.items():
        try:
            response = requests.get(url, timeout=5)
            response.raise_for_status()
        except requests.RequestException as exc:
            errors.append(f"{name}: {exc}")
    host = os.getenv("KAFKA_HOST", "kafka")
    port = int(os.getenv("KAFKA_PORT", "29092"))
    try:
        with socket.create_connection((host, port), timeout=5):
            pass
    except OSError as exc:
        errors.append(f"Kafka {host}:{port}: {exc}")
    if errors:
        raise RuntimeError("Platform health check failed: " + "; ".join(errors))
    print("All five service health endpoints and Kafka are reachable.")


def spark_task(task_id: str, script: str, args=None, env_overrides=None):
    env = {
        "MINIO_ROOT_USER": os.environ["MINIO_ROOT_USER"],
        "MINIO_ROOT_PASSWORD": os.environ["MINIO_ROOT_PASSWORD"],
        "MINIO_ENDPOINT": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "KAFKA_INTERNAL_SERVERS": os.getenv("KAFKA_INTERNAL_SERVERS", "kafka:29092"),
        "POSTGRES_JDBC_URL": os.environ["POSTGRES_JDBC_URL"],
        "POSTGRES_USER": os.environ["POSTGRES_USER"],
        "POSTGRES_PASSWORD": os.environ["POSTGRES_PASSWORD"],
        "SLO_P95_MS": os.getenv("SLO_P95_MS", "500.0"),
        "SLO_ERROR_RATE": os.getenv("SLO_ERROR_RATE", "0.05"),
        "SLO_AVAILABILITY": os.getenv("SLO_AVAILABILITY", "0.99"),
    }
    if env_overrides:
        env.update(env_overrides)
    command = ["/opt/spark/bin/spark-submit", "--driver-memory", "1g", f"/opt/spark/work-dir/{script}"]
    if args:
        command.extend(args)
    return DockerOperator(
        task_id=task_id,
        image="observability-spark:3.5.1",
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=f"{os.getenv('AIRFLOW_PROJECT_NAME', 'bigdata-microservices-observability')}_default",
        mount_tmp_dir=False,
        auto_remove="success",
        mem_limit="2g",
        environment=env,
        tty=True,
    )


def refresh_indexes() -> None:
    indexes = [
        ("gold_latency_sla", "idx_gold_latency_time_service", "window_start DESC, service"),
        ("gold_sla_daily", "idx_gold_sla_date_service", "event_date DESC, service"),
        ("gold_service_dependencies", "idx_gold_dependencies_date", "event_date DESC"),
        ("gold_trace_summaries", "idx_gold_traces_date_duration", "event_date DESC, root_duration_ms DESC"),
        ("gold_anomalies", "idx_gold_anomalies_window", "window_start DESC"),
    ]
    with psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as conn:
        with conn.cursor() as cur:
            for table, index, columns in indexes:
                cur.execute("SELECT to_regclass(%s)", (table,))
                if cur.fetchone()[0]:
                    cur.execute(f'CREATE INDEX IF NOT EXISTS "{index}" ON "{table}" ({columns})')
        conn.commit()


def build_daily_report(**context) -> None:
    report_date = context["ds"]
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT service, request_count, error_rate, avg_ms, p95_ms, p99_ms FROM gold_latency_sla WHERE event_date = %s ORDER BY p95_ms DESC", (report_date,))
            latency = cur.fetchall()
            cur.execute("SELECT service, total_requests, daily_p95_ms, pct_within_latency_slo, availability, CASE WHEN total_requests * (1 - %s) > 0 THEN (total_requests - ok_requests)::double precision / (total_requests * (1 - %s)) ELSE 0 END AS error_budget_used_ratio, sla_breached FROM gold_sla_daily WHERE event_date = %s ORDER BY sla_breached DESC, service", (float(os.getenv("SLO_AVAILABILITY", "0.99")), float(os.getenv("SLO_AVAILABILITY", "0.99")), report_date))
            sla = cur.fetchall()
            cur.execute("SELECT service, alert_type, severity, window_start, p95_ms, error_rate FROM obs_alerts WHERE window_start::date = %s ORDER BY window_start DESC", (report_date,))
            alerts = cur.fetchall()
            cur.execute("SELECT caller, callee, call_count, error_rate, p95_latency_ms FROM gold_service_dependencies WHERE event_date = %s ORDER BY error_rate DESC, call_count DESC", (report_date,))
            dependencies = cur.fetchall()
    finally:
        conn.close()

    sections = [
        ("Latency and errors", ["service", "requests", "error rate", "average ms", "p95 ms", "p99 ms"], latency),
        ("Daily SLO", ["service", "requests", "daily p95 ms", "within latency SLO", "availability", "error budget used (ratio)", "breached"], sla),
        ("Incidents", ["service", "alert", "severity", "window start", "p95 ms", "error rate"], alerts),
        ("Service dependencies", ["caller", "callee", "calls", "error rate", "p95 ms"], dependencies),
    ]

    def render_table(headers, rows):
        head = "".join(f"<th>{html.escape(str(value))}</th>" for value in headers)
        body = "".join("<tr>" + "".join(f"<td>{html.escape(str(value))}</td>" for value in row) + "</tr>" for row in rows)
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"

    body = "\n".join(f"<h2>{html.escape(title)}</h2>{render_table(headers, rows)}" for title, headers, rows in sections)
    document = f"<!doctype html><html><head><meta charset='utf-8'><title>Observability report {report_date}</title><style>body{{font:14px Arial;margin:2rem;color:#222}}table{{border-collapse:collapse;margin-bottom:2rem}}td,th{{border:1px solid #bbb;padding:.4rem .6rem}}th{{background:#eee}}</style></head><body><h1>Daily Observability Report — {report_date}</h1><p>Generated {datetime.now(timezone.utc).isoformat()}</p>{body}</body></html>"

    csv_buffer = io.StringIO()
    writer = csv.writer(csv_buffer)
    writer.writerow(["section", "data"])
    for title, headers, rows in sections:
        writer.writerow([title, json.dumps([headers, *rows], default=str)])

    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )
    prefix = f"reports/daily/{report_date}"
    client.put_object(Bucket="gold", Key=f"{prefix}/report.html", Body=document.encode("utf-8"), ContentType="text/html")
    client.put_object(Bucket="gold", Key=f"{prefix}/report.csv", Body=csv_buffer.getvalue().encode("utf-8"), ContentType="text/csv")
    with psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as report_conn:
        with report_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO obs_reports (report_date, html_object, csv_object) VALUES (%s, %s, %s) "
                "ON CONFLICT (report_date) DO UPDATE SET html_object=EXCLUDED.html_object, "
                "csv_object=EXCLUDED.csv_object, generated_at=now()",
                (report_date, f"{prefix}/report.html", f"{prefix}/report.csv"),
            )
        report_conn.commit()
    print(f"Saved report to s3://gold/{prefix}/report.html and report.csv")
