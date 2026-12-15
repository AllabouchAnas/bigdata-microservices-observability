# Microservices Observability & Anomaly Detection Platform

## 1. What We Are Working For (Project Goal)

This project is an end-to-end **Big Data Observability & Anomaly Detection** platform built around a 5-service e-commerce application:

1. **Ingestion (Student 1 — Done):** Instrument all 5 microservices (`api-gateway`, `order-service`, `user-service`, `product-service`, `payment-service`) to emit distributed trace spans, 10-second instance metrics, and chaos fault events into **Apache Kafka** asynchronously without slowing down or breaking requests.
2. **Lakehouse Storage (Student 2):** Stream Kafka topics into **MinIO** (S3-compatible) as **Bronze** raw data and **Silver** deduplicated **Apache Hudi** tables (`span_id` upsert removes at-least-once duplicates).
3. **Analytics & Anomaly Detection (Student 3):** Compute **Gold** aggregations (`p50`/`p95`/`p99` latency, SLA compliance, service dependency map, trace summaries) and run streaming anomaly detection evaluated against `fault_events` ground truth.
4. **Load Generation, Orchestration & Dashboards (Student 4):** Combine everything in the root `docker-compose.yml`, drive traffic & chaos scenarios with **Locust**, orchestrate batch jobs with **Airflow**, and visualize health/SLAs/anomalies in **Grafana**.

---

## 2. What I Already Did (Student 1 — Microservices, Instrumentation & Kafka)

All of Student 1's core pipeline is implemented, unit-tested, and verified end-to-end:

- **Data Contract ([docs/data_contract.md](docs/data_contract.md)):** Defined schemas, partition counts, Kafka keys (`trace_id` for `traces`), HTTP propagation headers (`X-Trace-Id`, `X-Parent-Span-Id`, `X-Caller-Service`), and `fault_events` ground-truth format.
- **Kafka Stack ([docker-compose.kafka.yml](docker-compose.kafka.yml)):** Single-broker KRaft Kafka (`apache/kafka:3.8.1`), automatic topic creation (`traces` with 3 partitions, `metriques`, `fault_events`, `alertes_obs`, `traces_dlq`), and **Kafka UI** on `http://localhost:8080`.
- **Shared Instrumentation Package (`obs_lib/`):**
  - Non-blocking, bounded-queue async Kafka emitter with batching, retries, drop counting when Kafka is down, `DUPLICATE_RATE` simulation, and `traces_dlq` routing for invalid spans.
  - Flask middleware (`before_request` / `after_request`), `traced_call()` header propagation, log-normal latency + ~0.5% baseline error simulation, and structured JSON logging.
  - Background `psutil` metrics collector emitting `cpu_percent`, `memory_mb`, `requests_count`, `errors_count`, and `in_flight` to `metriques` every 10 s.
  - `POST /admin/chaos` endpoint on every service to inject latency, errors, or full outages and emit ground-truth records to `fault_events`.
- **5 Microservices (`services/`):** `api-gateway` (`:8000`), `order-service` (`:8001`), `user-service` (`:8002`), `product-service` (`:8003`), and `payment-service` (`:8004`), each with `/health` and a small non-root `Dockerfile`.
- **Verification & CI:** `verify.py` CLI consumer, `pytest` suite (`tests/` — 6/6 passing), and GitHub Actions workflow (`.github/workflows/student1-ci.yml`).

### Trace Flow for One Checkout

```mermaid
sequenceDiagram
    participant C as Client / Loadgen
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

## 3. Instructions for the Next Guy (Students 2, 3, and 4)

### Step A — Start & Verify the Ingestion Layer Locally

1. Start Kafka, topic init, Kafka UI, and all 5 services:
   ```bash
   docker compose -f docker-compose.kafka.yml --profile services up -d --build
   ```
2. Open **Kafka UI** at `http://localhost:8080` to inspect topics and partitions.
3. Trigger a checkout request:
   - **PowerShell (Windows):**
     ```powershell
     Invoke-RestMethod -Method Post -Uri http://localhost:8000/checkout -ContentType "application/json" -Body '{"user_id":"u-101","product_id":"p-42","amount":49.99}'
     ```
   - **Bash / Linux / macOS:**
     ```bash
     curl -X POST http://localhost:8000/checkout -H "Content-Type: application/json" -d '{"user_id":"u-101","product_id":"p-42","amount":49.99}'
     ```
4. Inspect the 5 linked spans in Kafka:
   ```bash
   python verify.py --topic traces --limit 10
   python verify.py --topic metriques --limit 5
   ```
5. Test chaos injection (also emits ground truth to `fault_events`):
   ```powershell
   Invoke-RestMethod -Method Post -Uri http://localhost:8004/admin/chaos -ContentType "application/json" -Body '{"latency_ms":800,"error_rate":0.3,"duration_s":120}'
   python verify.py --topic fault_events --limit 5
   ```
6. Run unit tests:
   ```bash
   PYTHONPATH=. pytest -v
   ```

### Step B — How Each Teammate Connects

- **First, read [docs/data_contract.md](docs/data_contract.md)** — do not change field names or topic names without notifying the team.
- **Student 2 (Bronze / Silver Hudi):**
  - Consume from Kafka (`kafka:29092` inside Docker, `localhost:9092` from host) topics `traces`, `metriques`, and `fault_events`.
  - Use `span_id` as the Hudi record key and `ingest_time` as the precombine key for `traces`.
  - Set `DUPLICATE_RATE=0.05` in `.env` when demoing Hudi deduplication.
- **Student 3 (Gold & Anomaly Detection):**
  - Build Gold tables from Silver (`duration_ms`, `status`, `service`, `caller_service`, `start_time`).
  - Evaluate anomaly detection precision/recall/delay against `fault_events`.
  - Publish alerts to `alertes_obs`.
- **Student 4 (Compose, Locust, Airflow, Grafana):**
  - Merge or `include:` [docker-compose.kafka.yml](docker-compose.kafka.yml) into the root `docker-compose.yml` (all services share `kafka:29092` on the internal Docker network).
  - Point Locust at `http://api-gateway:8000/checkout` and your chaos controller at `http://<service>:<port>/admin/chaos`.

---

## 4. Student 4 — Unified Stack, Load, Orchestration & Dashboard

The root [docker-compose.yml](docker-compose.yml) includes the existing Kafka and MinIO Compose files and adds PostgreSQL, Airflow, Grafana, Locust, Spark jobs and an alert-to-PostgreSQL sink. It uses Compose profiles so the stack can be brought up as a whole or in smaller parts.

### Prerequisites

- Docker Desktop with the Linux container engine and Docker Compose v2.20 or newer (`include:` is used).
- About 8–12 GB RAM for the complete demonstration stack; start fewer profiles on smaller machines.
- Python 3.10+ only if running the Locust scenario helper or pytest directly on the host. Docker builds the Spark, Airflow and Locust runtimes.

### First-time setup (PowerShell)

From the repository root:

```powershell
Copy-Item .env.example .env
notepad .env
```

Replace the `change_this_*` values with local demo passwords. `.env` is ignored by Git; never commit it. These credentials are for a local demo and are not production secrets. The example file is plain `KEY=VALUE` syntax.

Build and start the complete demo stack one image at a time. The first build downloads several large images and Spark/JAR dependencies:

```powershell
docker compose --parallel 1 --profile services --profile spark --profile airflow --profile grafana --profile loadgen up -d --build
docker compose ps
```

The Spark image downloads the pinned Spark 3.5.1, Hudi 0.15.0, Hadoop S3A, Kafka connector and PostgreSQL JDBC dependencies at build time. The Hudi 0.15.0 bundle supports Spark 3.5.x; the image pins Scala 2.12 to match the selected artifact.

### Local URLs and logins

| Component | URL | Login |
|---|---|---|
| Kafka UI | `http://localhost:8080` | None |
| MinIO console | `http://localhost:9001` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| Airflow | `http://localhost:8081` | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Grafana | `http://localhost:3000` | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env` |
| Locust UI | `http://localhost:8089` | None |
| Gateway | `http://localhost:8000` | None |
| PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

MinIO’s S3 API is `http://localhost:9000` from the host and `http://minio:9000` from Compose containers. The startup init job creates `bronze`, `silver`, `gold`, `checkpoints`, and `models` buckets. Spark and Airflow read the MinIO credentials from their environment; you do not need to embed credentials in job code.

### Test the end-to-end path

1. Wait for Kafka, MinIO, PostgreSQL and the five service containers to become healthy. In Kafka UI, confirm the `traces`, `metriques`, `fault_events`, `alertes_obs`, and `traces_dlq` topics exist.
2. Generate normal traffic for two minutes:

   ```powershell
   docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen run --rm --no-deps locust python /app/scenario.py --scenario normal --run-time 120s
   ```

   The helper sends checkout requests and also exercises the existing user and product GET endpoints. The current application has no separate cart endpoint, so the load test does not invent one.

3. In Airflow, unpause and manually trigger `obs_hourly`. It checks service health and Kafka, upserts Bronze data into Silver, fails on stale/empty or over-quarantined data, then rebuilds the hourly Gold tables and exports them to PostgreSQL. The first run can take several minutes because Spark starts for each job.
4. Open Grafana’s **Microservices Observability** dashboard. Verify that the p95, error rate, throughput, dependencies, SLA, traces, and freshness panels show rows. The alert panel fills after an alert has been produced and consumed.
5. Run a fault scenario:

   ```powershell
   docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen run --rm --no-deps locust python /app/scenario.py --scenario slow-payment --run-time 120s
   ```

   Confirm the payment service’s latency rises and a matching event appears under `fault_events`. The streaming alert job evaluates one-minute windows on a 30-second trigger with a two-minute watermark, so allow a few minutes for the alert and Grafana panels to catch up. Other scenario names are `peak`, `error-burst`, and `outage`.
6. Trigger `obs_daily_report` in Airflow after data is available. It refreshes daily Gold and anomaly outputs, exports Gold data, then saves `report.html` and `report.csv` under `s3://gold/reports/daily/<date>/` in MinIO.
7. The optional `obs_weekly_training` DAG writes a versioned candidate and promotes it only if its recorded KMeans F1 is higher than the active version. The current anomaly job measures on the available labeled dataset, not a held-out set; treat that promotion score as a demo signal rather than a production model-quality guarantee.

### Other checks

Run the existing service/unit tests from PowerShell with a local Python environment:

```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

Check the Compose model without starting the containers:

```powershell
docker compose config --quiet
```

Check logs when a component does not start:

```powershell
docker compose logs --tail 100 postgres minio minio-init kafka kafka-init airflow grafana spark-bronze spark-alerts alert-sink
```

Stop the containers while keeping demo data volumes:

```powershell
docker compose --profile services --profile spark --profile airflow --profile grafana --profile loadgen down
```

### Integration notes

- Airflow uses `LocalExecutor` with PostgreSQL metadata and invokes the existing Spark scripts with DockerOperator through the Docker socket. Spark source code and dependency JARs are baked into `observability-spark:3.5.1`, so the jobs do not depend on a host path mount.
- `obs_hourly` and `obs_daily_report` are the required DAGs. `obs_weekly_training` is optional and implements candidate promotion.
- `alert-sink` consumes `alertes_obs` and upserts messages into PostgreSQL table `obs_alerts`; this bridges the current Student 3 Kafka-only alert publisher to Grafana’s PostgreSQL datasource.
- The handoff’s example Gold table fields are aligned to the actual Student 3 job outputs. `gold_to_postgres.py` now fails Airflow for missing/failed required Gold tables rather than logging an error and reporting success. `gold_anomalies` is optional when no anomalies were emitted.
- The dependency panel is a caller-to-callee table, the fallback explicitly allowed by the handoff when a PostgreSQL-backed Node Graph is unavailable.

### Docker Desktop build recovery

If image export fails with a read-only `/var/lib/desktop-containerd/...` path and later Docker commands return HTTP 500, Docker Desktop's Linux engine/image store has become unhealthy; this is a Docker storage failure, not an application-container error. Restart Docker Desktop and confirm it has free disk space before retrying the serial build command above. If the daemon is healthy but build cache is consuming the disk, inspect it with `docker system df` and clear only unused build cache with `docker builder prune` (this does not remove named database volumes). Do not use `docker system prune --volumes` for this recovery because it can delete project data.
