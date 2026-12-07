"""API Gateway microservice (port 8000): entry point for checkout requests."""

import os

from flask import Flask, jsonify, request

from obs_lib import init_observability, simulate_work, traced_call

app = Flask("api-gateway")
obs = init_observability(app, service_name="api-gateway")
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://localhost:8001")


@app.post("/checkout")
def checkout():
    simulate_work(obs["chaos"], mean_ms=15.0, sigma=0.45)
    payload = request.get_json(silent=True) or {
        "user_id": "u-101",
        "product_id": "p-42",
        "amount": 49.99,
    }
    resp = traced_call("POST", f"{ORDER_SERVICE_URL}/checkout", json=payload)
    if resp.status_code >= 500:
        return jsonify({"error": "order-service failed", "upstream_status": resp.status_code}), 502
    return jsonify(resp.json()), resp.status_code


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
