# Gold Layer, Streaming Alerts & Anomaly Detection (Student 3)

## 1. Overview
This module implements the **Gold analytical layer**, **real-time SLA alerting**, and **MLlib anomaly detection** on top of the Silver Hudi lakehouse (`s3a://silver/traces/`, `s3a://silver/metriques/`, `s3a://silver/fault_events/`).

## 2. Module Architecture

```text
analytics/
├── spark_utils.py                   # Shared SparkSession (Hudi + Kryo + MinIO S3A) & Hudi COW writer
├── jobs/
│   ├── gold_latency_sla.py          # 1-min latency percentiles (p50/p95/p99), error rate & daily SLA
│   ├── gold_trace_summaries.py      # End-to-end request reconstruction by trace_id & bottleneck attribution
│   ├── gold_service_dependencies.py # Caller -> callee dependency graph & metrics
│   ├── spark_sql_queries.py         # 5 analytical Spark SQL queries + physical plan (df.explain())
│   ├── anomaly_detection.py         # StandardScaler + KMeans anomaly model, Z-score baseline & evaluation
│   └── gold_to_postgres.py          # JDBC export of Gold Hudi tables to PostgreSQL for Grafana
├── streaming/
│   └── alerts_stream.py             # Structured Streaming job: Kafka 'traces' -> Kafka 'alertes_obs'
└── README.md
```

## 3. Gold Tables & Storage Paths (MinIO S3A)

All Gold tables are stored in **Apache Hudi (`COPY_ON_WRITE`)** format for fast analytical reads and idempotent upserts:

| Hudi Table Path | Record Key | Partition | Description |
|---|---|---|---|
| `s3a://gold/latency_sla/` | `record_id` (`service\|\|window_start`) | `event_date` | 1-minute aggregated metrics per service (`request_count`, `error_rate`, `avg_ms`, `p50_ms`, `p95_ms`, `p99_ms`) |
| `s3a://gold/sla_daily/` | `sla_id` (`service\|\|event_date`) | `event_date` | Daily SLO compliance (`pct_within_latency_slo`, `availability`, `sla_breached`) |
| `s3a://gold/trace_summaries/` | `trace_id` | `event_date` | Reconstructed end-to-end traces (`root_duration_ms`, `span_count`, `has_error`, `slowest_service`) |
| `s3a://gold/service_dependencies/` | `edge_id` (`caller->callee->date`) | `event_date` | Service-to-service call counts, average/p95 latency, and error rates |
| `s3a://gold/anomalies/` | `anomaly_id` (`service\|\|window_start`) | `event_date` | Anomaly scores (KMeans distance & per-service Z-score) joined with ground-truth `fault_events` |

## 4. SLO Definitions & Real-Time Alerting

- **Latency SLO:** 95% of requests under `500 ms` (`SLO_P95_MS=500.0`).
- **Availability SLO:** At least `99.0%` non-5xx responses (`SLO_ERROR_RATE=0.05` in streaming).
- **Streaming Pipeline (`alerts_stream.py`):**
  - Consumes Kafka topic `traces` with a **2-minute watermark** on `start_time`.
  - Aggregates 1-minute windows inside `foreachBatch` (30-second trigger) and computes exact `percentile_approx(duration_ms, 0.95)`.
  - Publishes JSON alerts to Kafka topic `alertes_obs` when `p95_ms > 500` or `error_rate > 0.05`.

### Alert JSON Schema (`alertes_obs`)
```json
{
  "alert_id": "payment-service||2026-12-09 19:14:00||LATENCY_AND_ERROR_BREACH",
  "service": "payment-service",
  "alert_type": "LATENCY_AND_ERROR_BREACH",
  "severity": "CRITICAL",
  "window_start": "2026-12-09 19:14:00",
  "window_end": "2026-12-09 19:15:00",
  "request_count": 10,
  "p95_ms": 995.66,
  "error_rate": 0.5
}
```

## 5. MLlib Anomaly Detection & Ground-Truth Evaluation

- **Features (1-min window per service):** `avg_ms`, `p95_ms`, `error_rate`, `request_count`, `avg_cpu`, `avg_memory_mb`.
- **Training Strategy:** Excludes global chaos periods (using `s3a://silver/fault_events/`) so the `StandardScaler` + `KMeans` pipeline learns strictly normal baseline behavior. Saved to `s3a://models/anomaly/<version>`.
- **Evaluation:** Compares KMeans centroid distance against a per-service Z-score baseline (`|z| > 2.5`), reporting **Precision**, **Recall**, and **Detection Delay (s)** against injected `fault_events`.

## 6. Execution Commands

```bash
# 1. Batch Gold aggregations (supports optional --date YYYY-MM-DD)
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/gold_latency_sla.py
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/gold_trace_summaries.py
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/gold_service_dependencies.py

# 2. Spark SQL analytical queries & physical execution plan
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/spark_sql_queries.py

# 3. MLlib anomaly detection & ground-truth evaluation
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/anomaly_detection.py

# 4. Real-time streaming alerts (Kafka 'traces' -> 'alertes_obs')
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/streaming/alerts_stream.py

# 5. Export Gold tables to PostgreSQL for Grafana
docker run --rm --network bigdata-microservices-observability_default --env-file .env -v "${PWD}:/opt/spark/work-dir" local-pyspark-hudi:3.5.1 /opt/spark/bin/spark-submit /opt/spark/work-dir/analytics/jobs/gold_to_postgres.py
```