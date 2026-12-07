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
