"""User microservice (port 8002): returns user profile."""

import os

from flask import Flask, jsonify

from obs_lib import init_observability, simulate_work

app = Flask("user-service")
obs = init_observability(app, service_name="user-service")


@app.get("/users/<user_id>")
def get_user(user_id: str):
    simulate_work(obs["chaos"], mean_ms=20.0, sigma=0.55)
    return jsonify({"user_id": user_id, "tier": "standard", "active": True}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8002")))
