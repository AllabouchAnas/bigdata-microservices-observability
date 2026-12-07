# Data Contract — Microservices Observability Platform

> **Owner (Producer):** Student 1 (Microservices + Instrumentation + Kafka)
> **Consumers:** Student 2 (Bronze/Silver Hudi), Student 3 (Gold + Anomaly Detection), Student 4 (Loadgen/Chaos/Grafana)
> **Status:** Draft v1.0 — ready for team sign-off. Any schema change must be announced to all members before merging.

---

## 1. Application Topology

```text
client / loadgen
   └──▶ api-gateway (:8000)         POST /checkout
           └──▶ order-service (:8001)  POST /checkout
                   ├──▶ user-service (:8002)     GET /users/<id>
                   ├──▶ product-service (:8003)  GET /products/<id>
                   └──▶ payment-service (:8004)  POST /pay
```

Every service exposes:
- `GET /health` → `{"status": "ok", "service": "<name>", "instance": "<id>"}` (HTTP 200)
- `POST /admin/chaos` → `{"latency_ms": int, "error_rate": float, "duration_s": int}` (HTTP 200)

---

## 2. Trace Context Propagation (HTTP Headers)

| Header | Description | Example |
|---|---|---|
| `X-Trace-Id` | 32-char hex UUID shared by all spans of one request | `a3f9c2108e4b4d1a9c0e123456789abc` |
| `X-Parent-Span-Id` | `span_id` of the calling service (`null` at gateway) | `77de1029ab3c4567` |
| `X-Caller-Service` | Name of the upstream caller (`client` or omitted at gateway) | `order-service` |

---

## 3. Kafka Topics & Partitions

| Topic | Partitions | Key | Retention / Purpose |
|---|---|---|---|
| `traces` | `3` | `trace_id` | One span = one JSON message |
| `metriques` | `1` | `service` | Instance metrics every 10 s |
| `fault_events` | `1` | `service` | Chaos injections (ground truth for anomaly detection) |
| `alertes_obs` | `1` | `service` | Alerts emitted by Student 3 streaming job |
| `traces_dlq` | `1` | `trace_id` (or `null`) | Invalid spans failing schema/duration validation |

---

## 4. Topic Schemas

### 4.1 Topic `traces`
Kafka message key: `trace_id` (UTF-8 string).

```json
{
  "trace_id": "a3f9c2108e4b4d1a9c0e123456789abc",
  "span_id": "91bc8472e1f04a12",
  "parent_span_id": "77de1029ab3c4567",
  "service": "payment-service",
  "caller_service": "order-service",
  "instance": "payment-1",
  "version": "1.0.0",
  "http_method": "POST",
  "route": "/pay",
  "status_code": 200,
  "status": "OK",
  "error_message": null,
  "duration_ms": 134.2,
  "start_time": "2026-11-20T14:00:01.120Z",
  "ingest_time": "2026-11-20T14:00:01.300Z"
}
```

| Field | Type | Nullable | Notes |
|---|---|---|---|
| `trace_id` | string | No | Non-empty |
| `span_id` | string | No | Non-empty, Hudi record key |
| `parent_span_id` | string | Yes | `null` for root span (`api-gateway`) |
| `service` | string | No | e.g. `api-gateway`, `order-service`, `user-service`, `product-service`, `payment-service` |
| `caller_service` | string | Yes | `null` or `"client"` at gateway |
| `instance` | string | No | Container/instance identifier |
| `version` | string | No | Semantic version, e.g. `1.0.0` |
| `http_method` | string | No | `GET`, `POST`, etc. |
| `route` | string | No | Matched Flask route or path |
| `status_code` | int | No | HTTP status code |
| `status` | string | No | `"OK"` (status_code < 500) or `"ERROR"` (status_code >= 500) |
| `error_message` | string | Yes | Error detail when `status == "ERROR"` |
| `duration_ms` | float | No | Must be `>= 0` |
| `start_time` | string | No | ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SS.mmmZ`) |
| `ingest_time` | string | No | ISO-8601 UTC, Hudi precombine key |

### 4.2 Topic `metriques`
Emitted every 10 seconds per service instance. Key: `service`.

```json
{
  "service": "order-service",
  "instance": "order-1",
  "metric_time": "2026-11-20T14:00:10.000Z",
  "cpu_percent": 12.4,
  "memory_mb": 64.8,
  "requests_count": 42,
  "errors_count": 1,
  "in_flight": 2
}
```

### 4.3 Topic `fault_events`
Emitted whenever `POST /admin/chaos` is activated on any service. Key: `service`.

```json
{
  "event_id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "service": "payment-service",
  "instance": "payment-1",
  "type": "latency_and_error",
  "latency_ms": 800,
  "error_rate": 0.3,
  "duration_s": 120,
  "start_time": "2026-11-20T14:05:00.000Z",
  "end_time": "2026-11-20T14:07:00.000Z"
}
```

`type` values:
- `"outage"` when `error_rate >= 1.0`
- `"latency"` when `latency_ms > 0` and `error_rate == 0`
- `"error"` when `error_rate > 0` and `latency_ms == 0`
- `"latency_and_error"` when both `latency_ms > 0` and `error_rate > 0`
- `"clear"` when `duration_s == 0` (chaos cleared)

### 4.4 Topic `traces_dlq`
Receives spans that fail pre-send validation (missing required fields or `duration_ms < 0`):

```json
{
  "error_reason": "duration_ms must be >= 0",
  "failed_at": "2026-11-20T14:00:01.301Z",
  "raw_span": { ... }
}
```
