"""Non-blocking, bounded-queue Kafka emitter with batching, retries, DLQ, and duplicate simulation."""

import json
import logging
import queue
import random
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from confluent_kafka import Producer

from obs_lib.validation import validate_span

logger = logging.getLogger(__name__)


def utc_now_iso() -> str:
    """Returns current UTC timestamp in ISO-8601 millisecond Z format."""
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


class KafkaEmitter:
    """Asynchronously sends observability events to Kafka without blocking HTTP handlers."""

    def __init__(
        self,
        bootstrap_servers: str,
        max_queue_size: int = 2000,
        batch_size: int = 50,
        flush_interval_s: float = 0.5,
        duplicate_rate: float = 0.0,
        producer_factory: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.duplicate_rate = max(0.0, min(1.0, float(duplicate_rate)))
        self._queue: queue.Queue[Tuple[str, Optional[str], Dict[str, Any]]] = queue.Queue(
            maxsize=max_queue_size
        )
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self.dropped_count = 0
        self.sent_count = 0
        self.dlq_count = 0

        self._producer_factory = producer_factory or (lambda conf: Producer(conf))
        self._producer = self._build_producer()
        self._worker = threading.Thread(
            target=self._run, name="obs-kafka-emitter", daemon=True
        )
        self._worker.start()

    def _build_producer(self) -> Optional[Any]:
        try:
            return self._producer_factory(
                {
                    "bootstrap.servers": self.bootstrap_servers,
                    "acks": "1",
                    "retries": 3,
                    "retry.backoff.ms": 200,
                    "linger.ms": 50,
                    "message.timeout.ms": 5000,
                }
            )
        except Exception as exc:  # pragma: no cover - defensive init
            logger.warning("Failed to initialize Kafka producer: %s", exc)
            return None

    def emit_span(self, span: Dict[str, Any]) -> None:
        """Validates a span and enqueues it to 'traces' (or 'traces_dlq' if invalid)."""
        span.setdefault("ingest_time", utc_now_iso())
        valid, reason = validate_span(span)
        if not valid:
            with self._lock:
                self.dlq_count += 1
            dlq_payload = {
                "error_reason": reason,
                "failed_at": utc_now_iso(),
                "raw_span": span,
            }
            key = str(span.get("trace_id")) if isinstance(span, dict) and span.get("trace_id") else None
            self.enqueue("traces_dlq", key, dlq_payload)
            return

        trace_id = str(span["trace_id"])
        self.enqueue("traces", trace_id, span)
        if self.duplicate_rate > 0.0 and random.random() < self.duplicate_rate:
            self.enqueue("traces", trace_id, dict(span))

    def enqueue(self, topic: str, key: Optional[str], payload: Dict[str, Any]) -> bool:
        """Non-blocking enqueue; drops and counts when queue is full."""
        try:
            self._queue.put_nowait((topic, key, payload))
            return True
        except queue.Full:
            with self._lock:
                self.dropped_count += 1
            return False

    def _run(self) -> None:
        while not self._stop_event.is_set() or not self._queue.empty():
            batch = self._drain_batch()
            if not batch:
                continue
            self._send_batch(batch)

    def _drain_batch(self) -> List[Tuple[str, Optional[str], Dict[str, Any]]]:
        batch: List[Tuple[str, Optional[str], Dict[str, Any]]] = []
        try:
            first = self._queue.get(timeout=self.flush_interval_s)
            batch.append(first)
        except queue.Empty:
            return batch

        while len(batch) < self.batch_size:
            try:
                batch.append(self._queue.get_nowait())
            except queue.Empty:
                break
        return batch

    def _send_batch(self, batch: List[Tuple[str, Optional[str], Dict[str, Any]]]) -> None:
        if self._producer is None:
            self._producer = self._build_producer()
        if self._producer is None:
            with self._lock:
                self.dropped_count += len(batch)
            return

        for topic, key, payload in batch:
            encoded_key = key.encode("utf-8") if key is not None else None
            encoded_val = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            for attempt in range(3):
                try:
                    self._producer.produce(
                        topic=topic,
                        key=encoded_key,
                        value=encoded_val,
                    )
                    with self._lock:
                        self.sent_count += 1
                    break
                except BufferError:
                    self._producer.poll(0.1)
                except Exception as exc:
                    if attempt == 2:
                        logger.warning("Kafka produce failed for %s: %s", topic, exc)
                        with self._lock:
                            self.dropped_count += 1
                    else:
                        time.sleep(0.05 * (attempt + 1))
        try:
            self._producer.poll(0)
        except Exception:
            pass

    def close(self, timeout_s: float = 2.0) -> None:
        """Signals background worker to drain and flushes producer."""
        self._stop_event.set()
        self._worker.join(timeout=timeout_s)
        if self._producer is not None:
            try:
                self._producer.flush(timeout=timeout_s)
            except Exception:
                pass
