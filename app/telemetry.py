"""Logging setup and process-level Prometheus metrics for the workers."""

import logging
import os

from prometheus_client import Counter, Histogram, start_http_server

EVENTS_PROCESSED = Counter(
    "paysentinel_events_processed_total", "Events handled by workers", ["result"]
)
DELIVERY_ATTEMPTS = Counter(
    "paysentinel_delivery_attempts_total", "Merchant delivery attempts", ["result"]
)
DELIVERY_DURATION = Histogram(
    "paysentinel_delivery_duration_seconds", "Time spent posting to the merchant"
)


def setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)


def start_metrics_server(port: int) -> None:
    if port:
        start_http_server(port)
