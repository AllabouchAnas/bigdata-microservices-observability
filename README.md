# Microservices Observability & Anomaly Detection Platform

An end-to-end **Big Data Observability & Anomaly Detection** platform built around an instrumented 5-service e-commerce application. It streams distributed traces, system metrics, and chaos ground-truth events through **Apache Kafka** into a **MinIO + Apache Hudi** Medallion Lakehouse (Bronze / Silver / Gold), runs **Spark** streaming & MLlib anomaly detection, orchestrates pipelines with **Apache Airflow**, and visualizes SLAs, dependencies, and alerts in **Grafana**.

Licensed under the [MIT License](LICENSE).

---

## Architecture Overview

```mermaid
flowchart LR
    L["Locust Load & Chaos"] --> GW["5 Microservices\n(api-gateway -> order -> user/product/payment)"]
    GW -->|"traces, metriques, fault_events"| K["Apache Kafka\n(KRaft)"]
    K -->|"Structured Streaming"| B["MinIO Bronze\n(Raw Parquet)"]
    B -->|"Hudi Upsert (span_id)"| S["MinIO Silver\n(Apache Hudi)"]
    S -->|"Batch & MLlib"| G["MinIO Gold + PostgreSQL\n(SLAs, Dependencies, Anomalies)"]
    K -->|"Streaming Window Alerts"| SA["Spark Alerts Stream"]
    SA -->|"alertes_obs"| AS["Alert Sink"] --> PG["PostgreSQL"]
    G --> PG --> GF["Grafana Dashboard"]
    AF["Apache Airflow"] -.->|"obs_hourly / obs_daily_report / obs_weekly_training"| S
```

### Distributed Trace Flow (`POST /checkout`)

```mermaid
sequenceDiagram
    participant C as Client / Locust
    participant GW as api-gateway (:8000)
    participant OR as order-service (:8001)
    participant US as user-service (:8002)
    participant PR as product-service (:8003)
    participant PA as payment-service (:8004)
    participant K as Kafka (traces / metriques / fault_events)

    C->>GW: POST /checkout
    GW->>OR: POST /checkout (X-Trace-Id, X-Parent-Span-Id, X-Caller-Service)
    OR->>US: GET /users/u-101
    US-->>OR: 200 OK
    US--)K: Span (parent=order)
    OR->>PR: GET /products/p-42
    PR-->>OR: 200 OK
    PR--)K: Span (parent=order)
    OR->>PA: POST /pay
    PA-->>OR: 200 OK
    PA--)K: Span (parent=order)
    OR-->>GW: 200 OK
    OR--)K: Span (parent=gateway)
    GW-->>C: 200 OK (X-Trace-Id)
    GW--)K: Span (parent=null)
```

---

## Key Components

| Layer | Technologies | Purpose |
|---|---|---|
| **Microservices & Instrumentation** | Flask, Gunicorn, `obs_lib`, `psutil` | 5 e-commerce services (`:8000`–`:8004`) with non-blocking async Kafka span emission, 10s host/request metrics, DLQ routing (`traces_dlq`), duplicate simulation (`DUPLICATE_RATE`), and `POST /admin/chaos` fault injection. |
| **Message Broker** | Apache Kafka 3.8.1 (KRaft), Kafka UI | Topics: `traces` (3 partitions), `metriques`, `fault_events`, `alertes_obs`, `traces_dlq`. |
| **Lakehouse Storage** | MinIO (S3A), Apache Spark 3.5.1, Apache Hudi 0.15.0 | Streams Kafka topics to Bronze (`s3a://bronze/...`) and deduplicates into Silver Hudi tables (`s3a://silver/...`) using `span_id` upserts. |
| **Analytics & Anomaly Detection** | Spark SQL, Spark MLlib, Structured Streaming | Computes Gold tables (p50/p95/p99 latency, SLA compliance, service dependency map, trace summaries), detects anomalies (KMeans + streaming 1-minute windows), and exports to PostgreSQL. |
| **Orchestration & Alerting** | Apache Airflow 2.10.5 (`LocalExecutor`), `alert-sink`, PostgreSQL 16 | Runs hourly/daily/weekly DAGs via `DockerOperator` and syncs `alertes_obs` into PostgreSQL (`obs_alerts`). |
| **Load Testing & Visualization** | Locust, Grafana 11.5.2 | Pre-built traffic/chaos scenarios (`normal`, `peak`, `slow-payment`, `error-burst`, `outage`) and provisioned **Microservices Observability** Grafana dashboard. |

---

## Repository Structure

```text
.
├── airflow/                # Airflow Dockerfile, entrypoint, and DAGs (obs_hourly, obs_daily_report, obs_weekly_training)
├── analytics/              # Gold Spark jobs, streaming alerts, MLlib anomaly detection, and Postgres exporter
├── docs/                   # Data contract (schemas, Kafka topics, headers, fault_events format)
├── grafana/                # Provisioned PostgreSQL datasource and Microservices Observability dashboard
├── loadgen/                # Locustfile and scenario runner (normal, peak, slow-payment, error-burst, outage)
├── obs_lib/                # Shared Flask middleware, async Kafka emitter, psutil metrics, chaos injection
├── ops/                    # Alert sink (Kafka -> Postgres), data quality checks, Postgres init script
├── services/               # 5 Flask microservices (gateway, order, user, product, payment)
├── storage/                # Spark+Hudi Dockerfile and Bronze/Silver Spark jobs
├── tests/                  # Pytest unit & integration tests for obs_lib and services
├── docker-compose.yml      # Unified Compose stack with profiles (services, spark, airflow, grafana, loadgen)
├── docker-compose.kafka.yml
├── docker-compose.storage.yml
├── .env.example            # Template environment variables
├── verify.py               # CLI consumer to inspect Kafka topics locally
└── LICENSE                 # MIT License
```

For exact Kafka topic schemas, partition keys, and HTTP trace headers, see [docs/data_contract.md](docs/data_contract.md).

---

## Prerequisites

- **Docker Desktop** (Linux containers) with **Docker Compose v2.20+** (`include:` support required).
- **8–12 GB RAM** recommended when running all profiles together (you can run individual profiles on smaller machines).
- **Python 3.10+** (optional on host — only needed if running `pytest` or `verify.py` outside Docker).

---

## Quick Start

### 1. Configure Environment Variables

Copy `.env.example` to `.env` and adjust the local demo passwords if desired (`.env` is gitignored):

**PowerShell (Windows):**
```powershell
Copy-Item .env.example .env
```

**Bash (Linux / macOS):**
```bash
cp .env.example .env
```

### 2. Build & Start the Full Stack

Build serially on first run (downloads Spark 3.5.1, Hudi 0.15.0, Hadoop-AWS, Kafka, Airflow, and Postgres dependencies):

```bash
docker compose --parallel 1 --profile services --profile spark --profile airflow --profile grafana --profile loadgen up -d --build
docker compose ps
```

> **Lightweight mode (Ingestion + Kafka only):**
> ```bash
> docker compose -f docker-compose.kafka.yml --profile services up -d --build
> ```

---

## Local URLs & Credentials

| Component | URL | Credentials |
|---|---|---|
| **API Gateway** | `http://localhost:8000` | None |
| **Kafka UI** | `http://localhost:8080` | None |
| **Locust UI** | `http://localhost:8089` | None |
| **MinIO Console** | `http://localhost:9001` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` (`.env`) |
| **Airflow UI** | `http://localhost:8081` | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` (`.env`) |
| **Grafana** | `http://localhost:3000` | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` (`.env`) |
| **PostgreSQL** | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` (`.env`) |

MinIO S3 API is exposed on `http://localhost:9000` (host) and `http://minio:9000` (Docker network). Startup automatically creates buckets: `bronze`, `silver`, `gold`, `checkpoints`, and `models`.

---

## Testing & End-to-End Verification

### 1. Send a Single Traced Request

**PowerShell:**
```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8000/checkout -ContentType "application/json" -Body '{"user_id":"u-101","product_id":"p-42","amount":49.99}'
```

**Bash:**
```bash
curl -X POST http://localhost:8000/checkout \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u-101","product_id":"p-42","amount":49.99}'
```

### 2. Generate Traffic & Chaos Scenarios (Locust)

Run 2 minutes of normal e-commerce traffic:
```bash
docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen run --rm --no-deps locust python /app/scenario.py --scenario normal --run-time 120s
```

Inject a fault scenario (`slow-payment`, `peak`, `error-burst`, or `outage`):
```bash
docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen run --rm --no-deps locust python /app/scenario.py --scenario slow-payment --run-time 120s
```

Or inject chaos directly on any service (e.g., `payment-service` on `:8004`):
```bash
curl -X POST http://localhost:8004/admin/chaos \
  -H "Content-Type: application/json" \
  -d '{"latency_ms":800,"error_rate":0.3,"duration_s":120}'
```

### 3. Run the Airflow Lakehouse & Analytics Pipeline

1. Open **Airflow** (`http://localhost:8081`), unpause, and trigger **`obs_hourly`** (checks service/Kafka health, runs Bronze → Silver Hudi upserts, validates data quality, computes hourly Gold tables, and exports to PostgreSQL).
2. Open **Grafana** (`http://localhost:3000`) → **Microservices Observability** dashboard to inspect p95 latency, error rate, throughput, service dependencies, SLA compliance, and live alerts.
3. Trigger **`obs_daily_report`** to generate daily Gold summaries and save `report.html` / `report.csv` under `s3://gold/reports/daily/<date>/` in MinIO.
4. *(Optional)* Trigger **`obs_weekly_training`** to train a candidate KMeans anomaly model and promote it if its F1 score improves over the active model.

### 4. Inspect Kafka Topics & Run Unit Tests

Using a local Python virtual environment:
```bash
python -m pip install -r requirements.txt
python verify.py --topic traces --limit 10
python verify.py --topic metriques --limit 5
python verify.py --topic fault_events --limit 5
PYTHONPATH=. pytest -v
```

---

## Useful Operations & Troubleshooting

- **Validate Compose config without starting containers:**
  ```bash
  docker compose config --quiet
  ```
- **Inspect container logs:**
  ```bash
  docker compose logs --tail 100 postgres minio minio-init kafka kafka-init airflow grafana spark-bronze spark-alerts alert-sink
  ```
- **Stop all containers (preserving data volumes):**
  ```bash
  docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen down
  ```
- **Docker Desktop build/storage recovery:** If an image export fails with a read-only `/var/lib/desktop-containerd/...` error, restart Docker Desktop, ensure sufficient disk space, and clear unused build cache with `docker builder prune` (avoid `docker system prune --volumes` if you want to keep database/MinIO volumes).

---

## License

This project is licensed under the **MIT License** — see [LICENSE](LICENSE) for details.
