"""Order microservice (port 8001): orchestrates user, product, and payment checks."""

import os

from flask import Flask, jsonify, request

from obs_lib import init_observability, simulate_work, traced_call

app = Flask("order-service")
obs = init_observability(app, service_name="order-service")

USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://localhost:8002")
PRODUCT_SERVICE_URL = os.getenv("PRODUCT_SERVICE_URL", "http://localhost:8003")
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://localhost:8004")


@app.post("/checkout")
def checkout():
    simulate_work(obs["chaos"], mean_ms=25.0, sigma=0.5)
    payload = request.get_json(silent=True) or {}
    user_id = payload.get("user_id", "u-101")
    product_id = payload.get("product_id", "p-42")
    amount = payload.get("amount", 49.99)

    user_resp = traced_call("GET", f"{USER_SERVICE_URL}/users/{user_id}")
    if user_resp.status_code >= 400:
        return jsonify({"error": "user lookup failed"}), 502

    product_resp = traced_call("GET", f"{PRODUCT_SERVICE_URL}/products/{product_id}")
    if product_resp.status_code >= 400:
        return jsonify({"error": "product check failed"}), 502

    pay_resp = traced_call(
        "POST",
        f"{PAYMENT_SERVICE_URL}/pay",
        json={"user_id": user_id, "amount": amount},
    )
    if pay_resp.status_code >= 400:
        return jsonify({"error": "payment failed"}), 502

    return (
        jsonify(
            {
                "status": "confirmed",
                "user": user_resp.json(),
                "product": product_resp.json(),
                "payment": pay_resp.json(),
            }
        ),
        200,
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8001")))
