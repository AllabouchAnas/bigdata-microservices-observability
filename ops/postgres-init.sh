#!/bin/sh
set -eu

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --set=airflow_db="$AIRFLOW_DB" <<'SQL'
SELECT format('CREATE DATABASE %I', :'airflow_db')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'airflow_db')
\gexec

CREATE TABLE IF NOT EXISTS obs_alerts (
    alert_id TEXT PRIMARY KEY,
    service TEXT NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    request_count BIGINT NOT NULL DEFAULT 0,
    p95_ms DOUBLE PRECISION,
    error_rate DOUBLE PRECISION,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_obs_alerts_window_start ON obs_alerts(window_start DESC);
CREATE INDEX IF NOT EXISTS idx_obs_alerts_service_window ON obs_alerts(service, window_start DESC);
CREATE TABLE IF NOT EXISTS obs_reports (
    report_date DATE PRIMARY KEY,
    html_object TEXT NOT NULL,
    csv_object TEXT NOT NULL,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gold_latency_sla (
    record_id TEXT PRIMARY KEY, service TEXT NOT NULL, event_date DATE NOT NULL,
    window_start TIMESTAMP NOT NULL, window_end TIMESTAMP NOT NULL,
    request_count BIGINT NOT NULL, error_count BIGINT NOT NULL, error_rate DOUBLE PRECISION,
    avg_ms DOUBLE PRECISION, p50_ms DOUBLE PRECISION, p95_ms DOUBLE PRECISION, p99_ms DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS gold_sla_daily (
    sla_id TEXT PRIMARY KEY, service TEXT NOT NULL, event_date DATE NOT NULL,
    total_requests BIGINT NOT NULL, fast_requests BIGINT NOT NULL, ok_requests BIGINT NOT NULL,
    daily_p95_ms DOUBLE PRECISION, pct_within_latency_slo DOUBLE PRECISION,
    availability DOUBLE PRECISION, sla_breached BOOLEAN
);
CREATE TABLE IF NOT EXISTS gold_service_dependencies (
    edge_id TEXT PRIMARY KEY, caller TEXT NOT NULL, callee TEXT NOT NULL, event_date DATE NOT NULL,
    call_count BIGINT NOT NULL, error_count BIGINT NOT NULL, error_rate DOUBLE PRECISION,
    avg_latency_ms DOUBLE PRECISION, p95_latency_ms DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS gold_trace_summaries (
    trace_id TEXT PRIMARY KEY, event_date DATE NOT NULL, trace_start_time TIMESTAMP,
    root_duration_ms DOUBLE PRECISION, total_spans_duration_ms DOUBLE PRECISION,
    span_count BIGINT, services_count BIGINT, has_error BOOLEAN,
    slowest_service TEXT, slowest_span_ms DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS gold_anomalies (
    anomaly_id TEXT PRIMARY KEY, service TEXT NOT NULL, event_date DATE NOT NULL,
    window_start TIMESTAMP, window_end TIMESTAMP, p95_ms DOUBLE PRECISION,
    error_rate DOUBLE PRECISION, anomaly_score DOUBLE PRECISION, z_score_p95 DOUBLE PRECISION,
    kmeans_anomaly BOOLEAN, zscore_anomaly BOOLEAN, is_actual_fault BOOLEAN, fault_type TEXT
);
SQL
