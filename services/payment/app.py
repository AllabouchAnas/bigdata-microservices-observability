"""Payment microservice (port 8004): processes payment authorization."""

import os
import uuid

from flask import Flask, jsonify, request

from obs_lib import init_observability, simulate_work

app = Flask("payment-service")
obs = init_observability(app, service_name="payment-service")


@app.post("/pay")
def pay():
    simulate_work(obs["chaos"], mean_ms=55.0, sigma=0.65)
    payload = request.get_json(silent=True) or {}
    return (
        jsonify(
            {
                "transaction_id": uuid.uuid4().hex[:12],
                "user_id": payload.get("user_id", "u-101"),
                "amount": payload.get("amount", 49.99),
                "authorized": True,
            }
        ),
        200,
    )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8004")))
