"""Flask tracing middleware, context propagation helper, and workload simulation."""

import math
import os
import random
import time
import uuid
from typing import Any, Dict, Optional

import requests
from flask import Flask, Response, g, jsonify, request

from obs_lib.chaos import ChaosState
from obs_lib.logging_utils import configure_logging
from obs_lib.metrics import MetricsCollector
from obs_lib.producer import KafkaEmitter, utc_now_iso

TRACE_HEADER = "X-Trace-Id"
PARENT_SPAN_HEADER = "X-Parent-Span-Id"
CALLER_SERVICE_HEADER = "X-Caller-Service"

SKIP_TRACE_PATHS = {"/health", "/admin/chaos"}


class ChaosInjectedError(RuntimeError):
    """Raised when chaos error injection triggers."""


class BaselineError(RuntimeError):
    """Raised when simulated baseline error triggers."""


def simulate_work(
    chaos: ChaosState,
    mean_ms: float = 35.0,
    sigma: float = 0.6,
    baseline_error_rate: Optional[float] = None,
) -> None:
    """Simulates log-normal service latency, baseline errors, and active chaos faults."""
    if baseline_error_rate is None:
        baseline_error_rate = float(os.getenv("BASELINE_ERROR_RATE", "0.005"))

    # Log-normal distribution: median = mean_ms, right-skewed so p95 >> avg
    mu = math.log(max(1.0, mean_ms))
    delay_ms = random.lognormvariate(mu, sigma)
    time.sleep(delay_ms / 1000.0)

    if chaos.maybe_inject():
        raise ChaosInjectedError("Chaos error injected")

    if baseline_error_rate > 0.0 and random.random() < baseline_error_rate:
        raise BaselineError("Simulated baseline error")


def traced_call(
    method: str,
    url: str,
    timeout_s: float = 5.0,
    **kwargs: Any,
) -> requests.Response:
    """Performs an HTTP request forwarding trace context headers downstream."""
    headers: Dict[str, str] = dict(kwargs.pop("headers", {}) or {})
    trace_id = getattr(g, "trace_id", None)
    span_id = getattr(g, "span_id", None)
    service_name = getattr(g, "service_name", None)

    if trace_id:
        headers[TRACE_HEADER] = trace_id
    if span_id:
        headers[PARENT_SPAN_HEADER] = span_id
    if service_name:
        headers[CALLER_SERVICE_HEADER] = service_name

    return requests.request(method=method, url=url, headers=headers, timeout=timeout_s, **kwargs)


def init_observability(
    app: Flask,
    service_name: Optional[str] = None,
    instance_id: Optional[str] = None,
    version: Optional[str] = None,
    kafka_bootstrap: Optional[str] = None,
    duplicate_rate: Optional[float] = None,
    metrics_interval_s: Optional[float] = None,
    emitter: Optional[KafkaEmitter] = None,
) -> Dict[str, Any]:
    """Attaches tracing middleware, /health, /admin/chaos, and metrics thread to a Flask app."""
    svc = service_name or os.getenv("SERVICE_NAME", app.name)
    inst = instance_id or os.getenv("INSTANCE_ID", f"{svc}-1")
    ver = version or os.getenv("SERVICE_VERSION", "1.0.0")
    bootstrap = kafka_bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    dup_rate = (
        duplicate_rate
        if duplicate_rate is not None
        else float(os.getenv("DUPLICATE_RATE", "0.0"))
    )
    m_interval = (
        metrics_interval_s
        if metrics_interval_s is not None
        else float(os.getenv("METRICS_INTERVAL_S", "10"))
    )

    logger = configure_logging(svc, inst, os.getenv("LOG_LEVEL", "INFO"))
    obs_emitter = emitter or KafkaEmitter(
        bootstrap_servers=bootstrap,
        duplicate_rate=dup_rate,
    )
    chaos = ChaosState(svc, inst, obs_emitter)
    metrics = MetricsCollector(svc, inst, obs_emitter, interval_s=m_interval)

    app.extensions["obs"] = {
        "service": svc,
        "instance": inst,
        "version": ver,
        "emitter": obs_emitter,
        "chaos": chaos,
        "metrics": metrics,
        "logger": logger,
    }

    @app.before_request
    def _obs_before_request() -> None:
        g.service_name = svc
        g.obs_start_perf = time.perf_counter()
        g.obs_start_iso = utc_now_iso()
        g.trace_id = request.headers.get(TRACE_HEADER) or uuid.uuid4().hex
        g.span_id = uuid.uuid4().hex[:16]
        g.parent_span_id = request.headers.get(PARENT_SPAN_HEADER) or None
        g.caller_service = request.headers.get(CALLER_SERVICE_HEADER) or None
        g.obs_error_message = None
        if request.path not in SKIP_TRACE_PATHS:
            metrics.on_request_start()

    @app.after_request
    def _obs_after_request(response: Response) -> Response:
        if request.path in SKIP_TRACE_PATHS:
            return response

        duration_ms = round((time.perf_counter() - g.obs_start_perf) * 1000.0, 2)
        is_error = response.status_code >= 500
        metrics.on_request_end(is_error=is_error)

        route = request.url_rule.rule if request.url_rule else request.path
        span = {
            "trace_id": g.trace_id,
            "span_id": g.span_id,
            "parent_span_id": g.parent_span_id,
            "service": svc,
            "caller_service": g.caller_service,
            "instance": inst,
            "version": ver,
            "http_method": request.method,
            "route": route,
            "status_code": response.status_code,
            "status": "ERROR" if is_error else "OK",
            "error_message": g.obs_error_message,
            "duration_ms": duration_ms,
            "start_time": g.obs_start_iso,
            "ingest_time": utc_now_iso(),
        }
        obs_emitter.emit_span(span)
        logger.info(
            "request completed",
            extra={
                "trace_id": g.trace_id,
                "span_id": g.span_id,
                "route": route,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        response.headers[TRACE_HEADER] = g.trace_id
        return response

    @app.errorhandler(ChaosInjectedError)
    @app.errorhandler(BaselineError)
    def _handle_simulated_error(exc: Exception) -> tuple[Response, int]:
        g.obs_error_message = str(exc)
        return jsonify({"error": str(exc), "service": svc}), 500

    @app.errorhandler(Exception)
    def _handle_unexpected_error(exc: Exception) -> tuple[Response, int]:
        g.obs_error_message = str(exc)
        logger.exception("unhandled exception", extra={"trace_id": getattr(g, "trace_id", None)})
        return jsonify({"error": "internal server error", "detail": str(exc)}), 500

    @app.get("/health")
    def _health() -> Response:
        return jsonify({"status": "ok", "service": svc, "instance": inst})

    @app.post("/admin/chaos")
    def _admin_chaos() -> tuple[Response, int]:
        body = request.get_json(silent=True) or {}
        latency_ms = body.get("latency_ms", 0)
        error_rate = body.get("error_rate", 0.0)
        duration_s = body.get("duration_s", 60)
        event = chaos.configure(latency_ms=latency_ms, error_rate=error_rate, duration_s=duration_s)
        logger.warning("chaos configured: %s", event)
        return jsonify(event), 200

    return app.extensions["obs"]
