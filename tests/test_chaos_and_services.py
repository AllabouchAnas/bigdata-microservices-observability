"""Tests for /admin/chaos endpoint, fault_events emission, and error injection."""

from flask import Flask, jsonify

from obs_lib import KafkaEmitter, init_observability, simulate_work
from tests.test_obs_lib import FakeProducer


def test_chaos_endpoint_emits_fault_event_and_triggers_errors() -> None:
    fake = FakeProducer()
    emitter = KafkaEmitter(
        bootstrap_servers="localhost:9092",
        flush_interval_s=0.05,
        producer_factory=lambda _: fake,
    )
    app = Flask("payment-service")
    obs = init_observability(
        app,
        service_name="payment-service",
        instance_id="payment-test",
        metrics_interval_s=60.0,
        emitter=emitter,
    )

    @app.post("/pay")
    def _pay():
        simulate_work(obs["chaos"], mean_ms=1.0, sigma=0.1, baseline_error_rate=0.0)
        return jsonify({"authorized": True}), 200

    client = app.test_client()

    # Normal request succeeds
    assert client.post("/pay").status_code == 200

    # Inject 100% error rate outage
    chaos_resp = client.post(
        "/admin/chaos",
        json={"latency_ms": 5, "error_rate": 1.0, "duration_s": 30},
    )
    assert chaos_resp.status_code == 200
    body = chaos_resp.get_json()
    assert body["type"] == "outage"
    assert body["service"] == "payment-service"

    # Next request fails with 500 and emits an ERROR span
    err_resp = client.post("/pay")
    assert err_resp.status_code == 500

    app.extensions["obs"]["metrics"].stop()
    emitter.close(timeout_s=1.0)

    fault_msgs = [m for m in fake.messages if m[0] == "fault_events"]
    assert len(fault_msgs) == 1
    assert fault_msgs[0][2]["type"] == "outage"

    trace_msgs = [m for m in fake.messages if m[0] == "traces"]
    assert len(trace_msgs) == 2
    assert trace_msgs[0][2]["status"] == "OK"
    assert trace_msgs[1][2]["status"] == "ERROR"
    assert trace_msgs[1][2]["status_code"] == 500
