"""Span validation before publishing to Kafka."""

from typing import Any, Dict, Optional, Tuple

REQUIRED_SPAN_FIELDS = (
    "trace_id",
    "span_id",
    "service",
    "instance",
    "version",
    "http_method",
    "route",
    "status_code",
    "status",
    "duration_ms",
    "start_time",
    "ingest_time",
)


def validate_span(span: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Validates a span dict against the data contract.

    Returns (True, None) when valid, or (False, reason) when invalid.
    """
    if not isinstance(span, dict):
        return False, "span must be a dict"

    for field in REQUIRED_SPAN_FIELDS:
        if field not in span or span[field] is None or span[field] == "":
            return False, f"missing required field: {field}"

    duration = span.get("duration_ms")
    if not isinstance(duration, (int, float)) or isinstance(duration, bool):
        return False, "duration_ms must be numeric"
    if duration < 0:
        return False, "duration_ms must be >= 0"

    status_code = span.get("status_code")
    if not isinstance(status_code, int) or isinstance(status_code, bool):
        return False, "status_code must be an integer"

    if span.get("status") not in ("OK", "ERROR"):
        return False, "status must be OK or ERROR"

    return True, None
