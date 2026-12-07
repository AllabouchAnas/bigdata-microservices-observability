"""Unit tests for obs_lib middleware, header propagation, validation, DLQ, and queue behavior."""

import json
from typing import Any, Dict, List, Tuple

from flask import Flask, jsonify

from obs_lib import KafkaEmitter, init_observability, traced_call, validate_span


class FakeProducer:
    """In-memory stub for confluent_kafka.Producer."""

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.messages: List[Tuple[str, str | None, Dict[str, Any]]] = []

    def produce(self, topic: str, key: bytes | None, value: bytes) -> None:
        if self.fail:
            raise RuntimeError("Kafka broker unreachable")
        decoded_key = key.decode("utf-8") if key is not None else None
        decoded_val = json.loads(value.decode("utf-8"))
        self.messages.append((topic, decoded_key, decoded_val))

    def poll(self, timeout: float = 0.0) -> int:
        return 0

    def flush(self, timeout: float = 1.0) -> int:
        return 0


def test_validate_span_accepts_valid_and_rejects_invalid() -> None:
    valid_span = {
        "trace_id": "abc123",
        "span_id": "def456",
        "parent_span_id": None,
        "service": "user-service",
        "caller_service": None,
        "instance": "user-1",
        "version": "1.0.0",
        "http_method": "GET",
        "route": "/users/<user_id>",
        "status_code": 200,
        "status": "OK",
        "error_message": None,
        "duration_ms": 12.5,
        "start_time": "2026-12-01T12:00:00.000Z",
        "ingest_time": "2026-12-01T12:00:00.020Z",
    }
    ok, reason = validate_span(valid_span)
    assert ok is True
    assert reason is None

    neg_duration = dict(valid_span, duration_ms=-1.0)
    ok, reason = validate_span(neg_duration)
    assert ok is False
    assert "duration_ms" in (reason or "")

    missing_field = dict(valid_span)
    del missing_field["service"]
    ok, reason = validate_span(missing_field)
    assert ok is False
    assert "service" in (reason or "")


def test_invalid_span_routed_to_dlq() -> None:
    fake = FakeProducer()
    emitter = KafkaEmitter(
        bootstrap_servers="localhost:9092",
        flush_interval_s=0.05,
        producer_factory=lambda _: fake,
    )
    emitter.emit_span({"trace_id": "t1", "duration_ms": -5})
    emitter.close(timeout_s=1.0)

    dlq_msgs = [m for m in fake.messages if m[0] == "traces_dlq"]
    assert len(dlq_msgs) == 1
    assert dlq_msgs[0][2]["raw_span"]["trace_id"] == "t1"


def test_bounded_queue_drops_when_kafka_down_without_blocking() -> None:
    fake = FakeProducer(fail=True)
    emitter = KafkaEmitter(
        bootstrap_servers="localhost:9092",
        max_queue_size=3,
        flush_interval_s=1.0,
        producer_factory=lambda _: fake,
    )
    for i in range(20):
        emitter.enqueue("traces", f"k{i}", {"seq": i})
    assert emitter.dropped_count > 0
    emitter.close(timeout_s=1.0)


def test_duplicate_rate_emits_twice() -> None:
    fake = FakeProducer()
    emitter = KafkaEmitter(
        bootstrap_servers="localhost:9092",
        flush_interval_s=0.05,
        duplicate_rate=1.0,
        producer_factory=lambda _: fake,
    )
    emitter.emit_span(
        {
            "trace_id": "t-dup",
            "span_id": "s-1",
            "parent_span_id": None,
            "service": "user-service",
            "caller_service": None,
            "instance": "user-1",
            "version": "1.0.0",
            "http_method": "GET",
            "route": "/users/1",
            "status_code": 200,
            "status": "OK",
            "error_message": None,
            "duration_ms": 5.0,
            "start_time": "2026-12-01T12:00:00.000Z",
        }
    )
    emitter.close(timeout_s=1.0)

    trace_msgs = [m for m in fake.messages if m[0] == "traces"]
    assert len(trace_msgs) == 2
    assert trace_msgs[0][2]["span_id"] == trace_msgs[1][2]["span_id"]


def test_middleware_builds_span_and_propagates_headers(monkeypatch) -> None:
    fake = FakeProducer()
    emitter = KafkaEmitter(
        bootstrap_servers="localhost:9092",
        flush_interval_s=0.05,
        producer_factory=lambda _: fake,
    )
    app = Flask("test-svc")
    init_observability(
        app,
        service_name="order-service",
        instance_id="order-test",
        metrics_interval_s=60.0,
        emitter=emitter,
    )

    captured_headers: Dict[str, str] = {}

    class DummyResp:
        status_code = 200

    def fake_request(method, url, headers=None, timeout=5.0, **kwargs):
        captured_headers.update(headers or {})
        return DummyResp()

    monkeypatch.setattr("obs_lib.middleware.requests.request", fake_request)

    @app.get("/test-chain")
    def _chain():
        traced_call("GET", "http://user-service:8002/users/1")
        return jsonify({"ok": True}), 200

    client = app.test_client()
    resp = client.get(
        "/test-chain",
        headers={
            "X-Trace-Id": "trace-xyz",
            "X-Parent-Span-Id": "parent-001",
            "X-Caller-Service": "api-gateway",
        },
    )
    assert resp.status_code == 200
    assert resp.headers["X-Trace-Id"] == "trace-xyz"

    app.extensions["obs"]["metrics"].stop()
    emitter.close(timeout_s=1.0)

    spans = [m for m in fake.messages if m[0] == "traces"]
    assert len(spans) == 1
    key, span = spans[0][1], spans[0][2]
    assert key == "trace-xyz"
    assert span["trace_id"] == "trace-xyz"
    assert span["parent_span_id"] == "parent-001"
    assert span["caller_service"] == "api-gateway"
    assert span["service"] == "order-service"
    assert span["status"] == "OK"
    assert captured_headers["X-Trace-Id"] == "trace-xyz"
    assert captured_headers["X-Parent-Span-Id"] == span["span_id"]
    assert captured_headers["X-Caller-Service"] == "order-service"
