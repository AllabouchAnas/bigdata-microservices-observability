"""Chaos engineering state and fault_events emission."""

import random
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, Tuple

from obs_lib.producer import KafkaEmitter, utc_now_iso


def classify_fault_type(latency_ms: int, error_rate: float, duration_s: int) -> str:
    """Classifies chaos parameters into a standard fault_events type."""
    if duration_s <= 0 or (latency_ms <= 0 and error_rate <= 0.0):
        return "clear"
    if error_rate >= 1.0:
        return "outage"
    if latency_ms > 0 and error_rate > 0.0:
        return "latency_and_error"
    if latency_ms > 0:
        return "latency"
    return "error"


class ChaosState:
    """Thread-safe active chaos configuration for a single service instance."""

    def __init__(self, service_name: str, instance_id: str, emitter: KafkaEmitter) -> None:
        self.service_name = service_name
        self.instance_id = instance_id
        self.emitter = emitter
        self._lock = threading.Lock()
        self._latency_ms: int = 0
        self._error_rate: float = 0.0
        self._expires_at: float = 0.0

    def configure(self, latency_ms: int, error_rate: float, duration_s: int) -> Dict[str, object]:
        """Activates (or clears) chaos and emits a ground-truth fault_events record."""
        latency_ms = max(0, int(latency_ms))
        error_rate = max(0.0, min(1.0, float(error_rate)))
        duration_s = max(0, int(duration_s))

        now_dt = datetime.now(timezone.utc)
        end_dt = now_dt + timedelta(seconds=duration_s)
        fault_type = classify_fault_type(latency_ms, error_rate, duration_s)

        with self._lock:
            if fault_type == "clear":
                self._latency_ms = 0
                self._error_rate = 0.0
                self._expires_at = 0.0
            else:
                self._latency_ms = latency_ms
                self._error_rate = error_rate
                self._expires_at = time.monotonic() + duration_s

        event = {
            "event_id": str(uuid.uuid4()),
            "service": self.service_name,
            "instance": self.instance_id,
            "type": fault_type,
            "latency_ms": latency_ms,
            "error_rate": error_rate,
            "duration_s": duration_s,
            "start_time": utc_now_iso(),
            "end_time": end_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }
        self.emitter.enqueue("fault_events", self.service_name, event)
        return event

    def current(self) -> Tuple[int, float]:
        """Returns (extra_latency_ms, extra_error_rate) if chaos is active, else (0, 0.0)."""
        with self._lock:
            if self._expires_at <= 0.0 or time.monotonic() >= self._expires_at:
                self._latency_ms = 0
                self._error_rate = 0.0
                self._expires_at = 0.0
                return 0, 0.0
            return self._latency_ms, self._error_rate

    def maybe_inject(self) -> bool:
        """Applies active chaos latency and returns True if a chaos error should be raised."""
        latency_ms, error_rate = self.current()
        if latency_ms > 0:
            time.sleep(latency_ms / 1000.0)
        if error_rate > 0.0 and random.random() < error_rate:
            return True
        return False
