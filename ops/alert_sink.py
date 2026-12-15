"""Persist the Student 3 alert topic into PostgreSQL for Grafana and reports."""

import json
import os
import time

import psycopg2
from confluent_kafka import Consumer, KafkaError


CREATE_SQL = """
CREATE TABLE IF NOT EXISTS obs_alerts (
  alert_id TEXT PRIMARY KEY, service TEXT NOT NULL, alert_type TEXT NOT NULL,
  severity TEXT NOT NULL, window_start TIMESTAMP NOT NULL, window_end TIMESTAMP NOT NULL,
  request_count BIGINT NOT NULL DEFAULT 0, p95_ms DOUBLE PRECISION,
  error_rate DOUBLE PRECISION, received_at TIMESTAMPTZ NOT NULL DEFAULT now(), payload JSONB NOT NULL
)
"""
UPSERT_SQL = """
INSERT INTO obs_alerts (alert_id, service, alert_type, severity, window_start,
  window_end, request_count, p95_ms, error_rate, payload)
VALUES (%(alert_id)s, %(service)s, %(alert_type)s, %(severity)s, %(window_start)s,
  %(window_end)s, %(request_count)s, %(p95_ms)s, %(error_rate)s, %(payload)s::jsonb)
ON CONFLICT (alert_id) DO UPDATE SET
  service=EXCLUDED.service, alert_type=EXCLUDED.alert_type, severity=EXCLUDED.severity,
  window_start=EXCLUDED.window_start, window_end=EXCLUDED.window_end,
  request_count=EXCLUDED.request_count, p95_ms=EXCLUDED.p95_ms,
  error_rate=EXCLUDED.error_rate, payload=EXCLUDED.payload
"""


def connect_postgres():
    while True:
        try:
            conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "postgres"),
                port=int(os.getenv("POSTGRES_PORT", "5432")),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
            )
            with conn:
                with conn.cursor() as cur:
                    cur.execute(CREATE_SQL)
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_obs_alerts_window_start ON obs_alerts(window_start DESC)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_obs_alerts_service_window ON obs_alerts(service, window_start DESC)")
            return conn
        except psycopg2.OperationalError as exc:
            print(f"Waiting for PostgreSQL: {exc}", flush=True)
            time.sleep(3)


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        "group.id": "observability-alert-postgres-sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    conn = connect_postgres()
    consumer.subscribe(["alertes_obs"])
    print("Alert sink consuming Kafka topic alertes_obs.", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())
            payload = json.loads(msg.value().decode("utf-8"))
            if not payload.get("alert_id"):
                print("Skipping alert without alert_id", flush=True)
                consumer.commit(message=msg, asynchronous=False)
                continue
            row = {
                "alert_id": payload["alert_id"],
                "service": payload["service"],
                "alert_type": payload["alert_type"],
                "severity": payload.get("severity", "WARNING"),
                "window_start": payload["window_start"],
                "window_end": payload["window_end"],
                "request_count": int(payload.get("request_count", 0)),
                "p95_ms": payload.get("p95_ms"),
                "error_rate": payload.get("error_rate"),
                "payload": json.dumps(payload),
            }
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(UPSERT_SQL, row)
                consumer.commit(message=msg, asynchronous=False)
            except psycopg2.OperationalError:
                conn.close()
                conn = connect_postgres()
                raise
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
