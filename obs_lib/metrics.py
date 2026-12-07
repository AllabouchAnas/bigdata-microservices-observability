"""Periodic process & request metrics collector emitting to Kafka 'metriques'."""

import os
import threading
from typing import Dict

import psutil

from obs_lib.producer import KafkaEmitter, utc_now_iso


class MetricsCollector:
    """Tracks in-flight, request, and error counts and emits psutil metrics every interval."""

    def __init__(
        self,
        service_name: str,
        instance_id: str,
        emitter: KafkaEmitter,
        interval_s: float = 10.0,
    ) -> None:
        self.service_name = service_name
        self.instance_id = instance_id
        self.emitter = emitter
        self.interval_s = interval_s

        self._lock = threading.Lock()
        self._requests_count = 0
        self._errors_count = 0
        self._in_flight = 0
        self._process = psutil.Process(os.getpid())
        self._process.cpu_percent(interval=None)  # prime cpu_percent baseline

        self._stop_event = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name=f"obs-metrics-{service_name}", daemon=True
        )
        self._thread.start()

    def on_request_start(self) -> None:
        with self._lock:
            self._in_flight += 1

    def on_request_end(self, is_error: bool) -> None:
        with self._lock:
            self._in_flight = max(0, self._in_flight - 1)
            self._requests_count += 1
            if is_error:
                self._errors_count += 1

    def snapshot(self) -> Dict[str, object]:
        """Builds a single metriques payload matching the data contract."""
        with self._lock:
            req = self._requests_count
            err = self._errors_count
            in_flight = self._in_flight

        cpu_pct = round(self._process.cpu_percent(interval=None), 2)
        mem_mb = round(self._process.memory_info().rss / (1024 * 1024), 2)
        return {
            "service": self.service_name,
            "instance": self.instance_id,
            "metric_time": utc_now_iso(),
            "cpu_percent": cpu_pct,
            "memory_mb": mem_mb,
            "requests_count": req,
            "errors_count": err,
            "in_flight": in_flight,
        }

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval_s):
            self.emitter.enqueue("metriques", self.service_name, self.snapshot())

    def stop(self, timeout_s: float = 1.0) -> None:
        self._stop_event.set()
        self._thread.join(timeout=timeout_s)
