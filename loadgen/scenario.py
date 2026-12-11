"""Run a named traffic and fault scenario from the host or a Compose container."""

import argparse
import os
import subprocess
import sys
import time

import requests


SCENARIOS = {
    "normal": {"users": 10, "spawn_rate": 2, "service": None, "latency_ms": 0, "error_rate": 0.0},
    "peak": {"users": 30, "spawn_rate": 6, "service": None, "latency_ms": 0, "error_rate": 0.0},
    "slow-payment": {"users": 10, "spawn_rate": 2, "service": "payment", "latency_ms": 800, "error_rate": 0.0},
    "error-burst": {"users": 10, "spawn_rate": 2, "service": "order", "latency_ms": 0, "error_rate": 0.3},
    "outage": {"users": 10, "spawn_rate": 2, "service": "product", "latency_ms": 0, "error_rate": 1.0},
}

SERVICE_URLS = {
    "payment": os.getenv("PAYMENT_SERVICE_URL", "http://payment-service:8004"),
    "order": os.getenv("ORDER_SERVICE_URL", "http://order-service:8001"),
    "product": os.getenv("PRODUCT_SERVICE_URL", "http://product-service:8003"),
}


def configure_chaos(service: str, latency_ms: int, error_rate: float, duration_s: int) -> None:
    url = f"{SERVICE_URLS[service]}/admin/chaos"
    response = requests.post(
        url,
        json={"latency_ms": latency_ms, "error_rate": error_rate, "duration_s": duration_s},
        timeout=10,
    )
    response.raise_for_status()
    print(f"Configured {service} chaos: {response.json()}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--run-time", default=os.getenv("LOAD_RUN_TIME", "60s"))
    parser.add_argument("--users", type=int)
    parser.add_argument("--spawn-rate", type=float)
    parser.add_argument("--host", default=os.getenv("API_GATEWAY_URL", "http://api-gateway:8000"))
    args = parser.parse_args()

    config = SCENARIOS[args.scenario]
    normal_users = int(os.getenv("LOAD_USERS", "10"))
    normal_spawn_rate = float(os.getenv("LOAD_SPAWN_RATE", "2"))
    defaults = dict(config)
    if args.scenario == "normal":
        defaults["users"], defaults["spawn_rate"] = normal_users, normal_spawn_rate
    elif args.scenario == "peak":
        defaults["users"], defaults["spawn_rate"] = normal_users * 3, normal_spawn_rate * 3
    users = args.users or defaults["users"]
    spawn_rate = args.spawn_rate or defaults["spawn_rate"]
    seconds = int(args.run_time[:-1]) if args.run_time.endswith("s") else int(args.run_time)
    fault_service = config["service"]

    command = [
        sys.executable, "-m", "locust", "-f", "/app/locustfile.py", "--headless",
        "--host", args.host, "--users", str(users), "--spawn-rate", str(spawn_rate),
        "--run-time", args.run_time,
    ]
    print(f"Running {args.scenario}: {users} users for {args.run_time} against {args.host}", flush=True)
    if fault_service:
        configure_chaos(fault_service, config["latency_ms"], config["error_rate"], seconds + 30)
        time.sleep(1)
    try:
        result = subprocess.run(command, check=False)
    finally:
        if fault_service:
            try:
                configure_chaos(fault_service, 0, 0.0, 0)
            except requests.RequestException as exc:
                print(f"Could not clear chaos automatically; it will expire: {exc}", file=sys.stderr)
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
