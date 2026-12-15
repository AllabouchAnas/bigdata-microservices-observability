"""Locust workload for the existing e-commerce endpoints."""

import os
import random

from locust import HttpUser, between, task


USER_SERVICE_URL = os.getenv("USER_SERVICE_URL", "http://user-service:8002")
PRODUCT_SERVICE_URL = os.getenv("PRODUCT_SERVICE_URL", "http://product-service:8003")


class CheckoutUser(HttpUser):
    wait_time = between(0.5, 2.0)

    @task(6)
    def checkout(self):
        self.client.post(
            "/checkout",
            json={
                "user_id": f"u-{random.randint(100, 999)}",
                "product_id": f"p-{random.randint(1, 50)}",
                "amount": round(random.uniform(5, 250), 2),
            },
            name="POST /checkout",
        )

    @task(2)
    def browse_user(self):
        user_id = f"u-{random.randint(100, 999)}"
        self.client.get(f"{USER_SERVICE_URL}/users/{user_id}", name="GET /users/{id}")

    @task(3)
    def browse_product(self):
        product_id = f"p-{random.randint(1, 50)}"
        self.client.get(f"{PRODUCT_SERVICE_URL}/products/{product_id}", name="GET /products/{id}")
