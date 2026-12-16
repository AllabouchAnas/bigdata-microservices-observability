"""Interactive live-demo helper for Person 1 (Microservices, Instrumentation & Kafka)."""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

# Enable ANSI colors on Windows terminals
if os.name == "nt":
    os.system("")

RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
CYAN = "\033[96m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
MAGENTA = "\033[95m"

GATEWAY_URL = "http://localhost:8000"
PAYMENT_URL = "http://localhost:8004"
SERVICES = [
    ("api-gateway", "http://localhost:8000/health"),
    ("order-service", "http://localhost:8001/health"),
    ("user-service", "http://localhost:8002/health"),
    ("product-service", "http://localhost:8003/health"),
    ("payment-service", "http://localhost:8004/health"),
]


def banner(title: str, color: str = CYAN) -> None:
    print(f"\n{color}{BOLD}" + "=" * 78)
    print(f"  {title}")
    print("=" * 78 + RESET)


def bar(value: float, max_value: float, width: int = 24, color: str = GREEN) -> str:
    ratio = min(max(value / max(max_value, 1e-6), 0.0), 1.0)
    filled = max(1, int(round(ratio * width))) if value > 0 else 0
    return f"{color}{'█' * filled}{DIM}{'░' * (width - filled)}{RESET}"


def http_json(method: str, url: str, payload: dict | None = None, timeout: float = 10.0) -> tuple[int, dict, dict, float]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            elapsed_ms = (time.perf_counter() - t0) * 1000
            body = json.loads(resp.read().decode("utf-8"))
            return resp.status, dict(resp.headers), body, elapsed_ms
    except urllib.error.HTTPError as exc:
        elapsed_ms = (time.perf_counter() - t0) * 1000
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, dict(exc.headers), body, elapsed_ms


def run_cmd(args: list[str], timeout: float = 15.0) -> str:
    proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return proc.stdout.strip()


def get_topic_offsets(topic: str) -> dict[int, int]:
    out = run_cmd([
        "docker", "exec", "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "localhost:29092",
        "--topic", topic,
    ])
    offsets: dict[int, int] = {}
    for line in out.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            offsets[int(parts[1])] = int(parts[2])
    return offsets


def read_recent_kafka(topic: str, tail_per_partition: int = 10) -> list[dict]:
    offsets = get_topic_offsets(topic)
    records: list[dict] = []
    for part, end_off in sorted(offsets.items()):
        if end_off == 0:
            continue
        start_off = max(0, end_off - tail_per_partition)
        count = end_off - start_off
        out = run_cmd([
            "docker", "exec", "kafka",
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server", "localhost:29092",
            "--topic", topic,
            "--partition", str(part),
            "--offset", str(start_off),
            "--max-messages", str(count),
            "--timeout-ms", "3000",
        ], timeout=15.0)
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return records


def demo_health_check() -> None:
    banner("PRE-CHECK — 5 MICROSERVICES & KAFKA TOPICS")
    for name, url in SERVICES:
        try:
            status, _, body, ms = http_json("GET", url, timeout=4.0)
            print(f"  {GREEN}[OK]{RESET}   {BOLD}{name:<16}{RESET} HTTP {status} ({ms:5.1f} ms) -> {DIM}{json.dumps(body)}{RESET}")
        except Exception as exc:
            print(f"  {RED}[FAIL]{RESET} {BOLD}{name:<16}{RESET} -> {RED}{exc}{RESET}")

    print(f"\n  {CYAN}{BOLD}Kafka Topics:{RESET}")
    for topic in ["traces", "metriques", "fault_events", "alertes_obs", "traces_dlq"]:
        try:
            offs = get_topic_offsets(topic)
            total = sum(offs.values())
            print(f"    {YELLOW}•{RESET} {topic:<14} total={BOLD}{total:<5}{RESET} {DIM}partitions={offs}{RESET}")
        except Exception as exc:
            print(f"    {RED}•{RESET} {topic:<14} error: {exc}")


def demo_a_checkout() -> None:
    banner("DEMO A — NORMAL CHECKOUT REQUEST & DISTRIBUTED TRACE WATERFALL")
    payload = {"user_id": "u-101", "product_id": "p-42", "amount": 49.99}
    print(f"  {CYAN}POST{RESET} {GATEWAY_URL}/checkout  {DIM}{json.dumps(payload)}{RESET}")

    status, headers, body, ms = http_json("POST", f"{GATEWAY_URL}/checkout", payload)
    trace_id = headers.get("X-Trace-Id") or headers.get("x-trace-id") or "unknown"
    status_col = GREEN if status < 400 else RED
    print(f"  -> {status_col}{BOLD}HTTP {status}{RESET} in {YELLOW}{ms:.1f} ms{RESET} | {BOLD}trace_id:{RESET} {YELLOW}{trace_id}{RESET}")
    print(f"  {DIM}Order confirmed: user={body.get('user', {}).get('tier')}, product_in_stock={body.get('product', {}).get('in_stock')}, payment_auth={body.get('payment', {}).get('authorized')}{RESET}")

    print(f"\n  {DIM}Waiting 1.5s for async Kafka emitter...{RESET}")
    time.sleep(1.5)
    spans = [s for s in read_recent_kafka("traces", tail_per_partition=15) if s.get("trace_id") == trace_id]
    if not spans:
        print(f"  {YELLOW}(No matching spans fetched yet — check Kafka UI http://localhost:8080 -> traces){RESET}")
        return

    max_ms = max(float(s.get("duration_ms", 1.0)) for s in spans)
    print(f"\n  {BOLD}[TRACE TREE & LATENCY WATERFALL]{RESET}  ({GREEN}All {len(spans)} services share ONE trace_id{RESET})\n")

    by_parent: dict[str | None, list[dict]] = {}
    for s in sorted(spans, key=lambda x: x.get("start_time", "")):
        by_parent.setdefault(s.get("parent_span_id"), []).append(s)

    def print_tree(parent_id: str | None, prefix: str = "  ") -> None:
        children = by_parent.get(parent_id, [])
        for idx, node in enumerate(children):
            is_last = idx == len(children) - 1
            branch = "└── " if is_last else "├── "
            dur = float(node.get("duration_ms", 0))
            ok = node.get("status") == "OK"
            c = GREEN if ok else RED
            label = f"{prefix}{branch}{node.get('service')}"
            wbar = bar(dur, max_ms, width=22, color=c)
            print(f"  {label:<34} {wbar} {BOLD}{dur:>6.1f} ms{RESET}  {c}[{node.get('status')} {node.get('status_code')}]{RESET}  {DIM}span={str(node.get('span_id'))[:8]}..{RESET}")
            next_prefix = prefix + ("    " if is_last else "│   ")
            print_tree(node.get("span_id"), next_prefix)

    print_tree(None)


def demo_b_metrics() -> None:
    banner("DEMO B — SYSTEM & SERVICE METRICS (topic: metriques, every 10s)")
    print(f"  {DIM}Background collector emits CPU, memory, request count, errors, and in-flight every 10s.{RESET}\n")
    records = read_recent_kafka("metriques", tail_per_partition=10)
    if not records:
        print(f"  {YELLOW}No metrics records found yet.{RESET}")
        return

    print(f"  {'SERVICE':<17} {'CPU%':>6}  {'CPU LOAD':<12} {'MEM_MB':>7}  {'REQ':>4} {'ERR':>4} {'IN_FLT':>6}  {'TIME'}")
    print("  " + "-" * 78)
    for m in records[-10:]:
        cpu = float(m.get("cpu_percent", 0))
        errs = int(m.get("errors_count", 0))
        cpu_col = RED if cpu > 70 else (YELLOW if cpu > 30 else GREEN)
        err_str = f"{RED}{errs:>4}{RESET}" if errs > 0 else f"{GREEN}{errs:>4}{RESET}"
        print(
            f"  {BOLD}{str(m.get('service')):<17}{RESET} "
            f"{cpu:>5.1f}%  {bar(cpu, 100.0, width=10, color=cpu_col)} "
            f"{float(m.get('memory_mb', 0)):>7.1f}  "
            f"{int(m.get('requests_count', 0)):>4} {err_str} "
            f"{int(m.get('in_flight', 0)):>6}  "
            f"{DIM}{str(m.get('metric_time'))[11:19]}Z{RESET}"
        )


def demo_c_chaos_slow_payment() -> None:
    banner("DEMO C — CHAOS ENGINEERING: slow-payment (+800ms on payment-service)", color=MAGENTA)
    chaos_payload = {"latency_ms": 800, "error_rate": 0, "duration_s": 120}
    print(f"  {MAGENTA}{BOLD}Step 1:{RESET} Injecting +800ms latency on payment-service ({PAYMENT_URL}/admin/chaos)")
    status, _, body, _ = http_json("POST", f"{PAYMENT_URL}/admin/chaos", chaos_payload)
    print(f"          {GREEN}[ACTIVE]{RESET} HTTP {status} | event_id={YELLOW}{body.get('event_id')}{RESET} | duration={body.get('duration_s')}s")

    print(f"\n  {MAGENTA}{BOLD}Step 2:{RESET} Sending /checkout request while payment-service is degraded...")
    c_status, headers, _, c_ms = http_json(
        "POST", f"{GATEWAY_URL}/checkout", {"user_id": "u-101", "product_id": "p-42", "amount": 49.99}
    )
    trace_id = headers.get("X-Trace-Id") or headers.get("x-trace-id") or "unknown"
    print(f"          Checkout HTTP {c_status} took {RED}{BOLD}{c_ms:.1f} ms{RESET} {DIM}(normal ~200-400 ms){RESET} | trace_id={YELLOW}{trace_id}{RESET}")

    time.sleep(1.5)
    spans = [s for s in read_recent_kafka("traces", tail_per_partition=15) if s.get("trace_id") == trace_id]
    if spans:
        max_ms = max(float(s.get("duration_ms", 1.0)) for s in spans)
        print(f"\n  {MAGENTA}{BOLD}Step 3:{RESET} Kafka 'traces' waterfall — notice {RED}payment-service{RESET} spiked by +800ms:\n")
        for s in sorted(spans, key=lambda x: x.get("start_time", "")):
            svc = str(s.get("service"))
            dur = float(s.get("duration_ms", 0))
            is_target = svc == "payment-service"
            c = RED if is_target else GREEN
            tag = f"  {RED}{BOLD}<-- +800ms CHAOS INJECTED!{RESET}" if is_target else ""
            print(f"  {svc:<17} {bar(dur, max_ms, width=22, color=c)} {BOLD}{dur:>6.1f} ms{RESET}  [{s.get('status')}]{tag}")

    faults = read_recent_kafka("fault_events", tail_per_partition=3)
    if faults:
        f = faults[-1]
        print(f"\n  {MAGENTA}{BOLD}Step 4:{RESET} Ground-truth recorded in Kafka {YELLOW}'fault_events'{RESET} (for ML anomaly evaluation):")
        print(
            f"          {CYAN}service={f.get('service')} | type={f.get('type')} | "
            f"latency_ms={f.get('latency_ms')} | start={f.get('start_time')}{RESET}"
        )


def demo_burst_traffic() -> None:
    banner("TRAFFIC BURST — SENDING 5 CHECKOUT REQUESTS")
    latencies = []
    ok = 0
    err = 0
    for i in range(1, 6):
        try:
            status, headers, _, ms = http_json(
                "POST", f"{GATEWAY_URL}/checkout", {"user_id": f"u-{100+i}", "product_id": "p-42", "amount": 49.99}
            )
            trace_id = headers.get("X-Trace-Id") or headers.get("x-trace-id") or "-"
            latencies.append(ms)
            c = GREEN if status < 400 else RED
            if status < 400:
                ok += 1
            else:
                err += 1
            print(f"  [{i}/5] {c}HTTP {status}{RESET} | {ms:7.1f} ms | trace_id={DIM}{trace_id}{RESET}")
        except Exception as exc:
            err += 1
            print(f"  [{i}/5] {RED}ERROR: {exc}{RESET}")
    if latencies:
        print(f"\n  Summary: {GREEN}ok={ok}{RESET}, {RED}err={err}{RESET}, avg={sum(latencies)/len(latencies):.1f} ms, max={max(latencies):.1f} ms")


def clear_chaos() -> None:
    banner("RESET CHAOS ON payment-service")
    status, _, body, _ = http_json("POST", f"{PAYMENT_URL}/admin/chaos", {"latency_ms": 0, "error_rate": 0, "duration_s": 1})
    print(f"  {GREEN}[CLEARED]{RESET} HTTP {status}: {DIM}{json.dumps(body)}{RESET}")


def main() -> None:
    actions = {
        "1": ("Demo A — Normal checkout + visual trace waterfall", demo_a_checkout),
        "2": ("Demo B — Live 10s system/service metrics (metriques)", demo_b_metrics),
        "3": ("Demo C — Chaos slow-payment (+800ms) + fault_events", demo_c_chaos_slow_payment),
        "4": ("Pre-check — Health check 5 services & Kafka topics", demo_health_check),
        "5": ("Traffic   — Send 5 checkout requests", demo_burst_traffic),
        "6": ("Reset     — Clear chaos on payment-service", clear_chaos),
    }

    while True:
        print(f"\n{CYAN}{BOLD}" + "-" * 78)
        print("  PERSON 1 LIVE DEMO MENU (Microservices, Instrumentation & Kafka)")
        print("-" * 78 + RESET)
        for k, (label, _) in actions.items():
            print(f"  {YELLOW}[{k}]{RESET} {label}")
        print(f"  {DIM}[0] Exit{RESET}")
        choice = input(f"\n{BOLD}Select an option:{RESET} ").strip()
        if choice == "0":
            print("Bye!")
            break
        if choice in actions:
            try:
                actions[choice][1]()
            except KeyboardInterrupt:
                print("\nInterrupted.")
            except Exception as exc:
                print(f"\n{RED}[ERROR] {exc}{RESET}")
        else:
            print(f"{YELLOW}Invalid option. Choose 0-6.{RESET}")


if __name__ == "__main__":
    try:
        main()
    except (EOFError, KeyboardInterrupt):
        sys.exit(0)
