"""Product microservice (port 8003): checks product stock."""

import os

from flask import Flask, jsonify

from obs_lib import init_observability, simulate_work

app = Flask("product-service")
obs = init_observability(app, service_name="product-service")


@app.get("/products/<product_id>")
def get_product(product_id: str):
    simulate_work(obs["chaos"], mean_ms=30.0, sigma=0.6)
    return jsonify({"product_id": product_id, "in_stock": True, "price": 49.99}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8003")))
