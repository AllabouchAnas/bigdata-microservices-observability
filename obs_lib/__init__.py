"""Shared observability instrumentation package for Student 1 microservices."""

from obs_lib.chaos import ChaosState, classify_fault_type
from obs_lib.metrics import MetricsCollector
from obs_lib.middleware import (
    CALLER_SERVICE_HEADER,
    PARENT_SPAN_HEADER,
    TRACE_HEADER,
    ChaosInjectedError,
    init_observability,
    simulate_work,
    traced_call,
)
from obs_lib.producer import KafkaEmitter
from obs_lib.validation import validate_span

__all__ = [
    "CALLER_SERVICE_HEADER",
    "PARENT_SPAN_HEADER",
    "TRACE_HEADER",
    "ChaosInjectedError",
    "ChaosState",
    "KafkaEmitter",
    "MetricsCollector",
    "classify_fault_type",
    "init_observability",
    "simulate_work",
    "traced_call",
    "validate_span",
]
