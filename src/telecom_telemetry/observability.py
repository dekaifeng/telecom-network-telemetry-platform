"""Low-cardinality metrics and JSON audit records."""

from __future__ import annotations

import json
import logging
from collections import Counter
from threading import RLock

from .runtime import AsyncIngestionRuntime, EventBus


class MetricsRegistry:
    def __init__(self) -> None:
        self._requests: Counter[tuple[str, str, int]] = Counter()
        self._lock = RLock()

    def observe_request(self, method: str, route: str, status: int) -> None:
        with self._lock:
            self._requests[(method, route, status)] += 1

    def render(self, runtime: AsyncIngestionRuntime, event_bus: EventBus) -> str:
        lines = [
            "# HELP telemetry_http_requests_total HTTP requests by method, route, and status.",
            "# TYPE telemetry_http_requests_total counter",
        ]
        with self._lock:
            for (method, route, status), count in sorted(self._requests.items()):
                lines.append(
                    f'telemetry_http_requests_total{{method="{method}",route="{route}",'
                    f'status="{status}"}} {count}'
                )
        statistics = runtime.statistics()
        lines.extend(
            [
                "# TYPE telemetry_ingestion_queue_size gauge",
                f"telemetry_ingestion_queue_size {statistics.queue_size}",
                "# TYPE telemetry_ingestion_processed_total counter",
                f"telemetry_ingestion_processed_total {statistics.processed}",
                "# TYPE telemetry_ingestion_rejected_total counter",
                f"telemetry_ingestion_rejected_total {statistics.rejected}",
                "# TYPE telemetry_ingestion_errors_total counter",
                f"telemetry_ingestion_errors_total {statistics.errors}",
                "# TYPE telemetry_subscriber_dropped_events_total counter",
                f"telemetry_subscriber_dropped_events_total {event_bus.dropped_events}",
            ]
        )
        return "\n".join(lines) + "\n"


class AuditLogger:
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self.logger = logging.getLogger("telecom_telemetry.audit") if logger is None else logger
        self.logger.setLevel(logging.INFO)

    def record(self, **fields: object) -> None:
        self.logger.info(json.dumps(fields, separators=(",", ":"), sort_keys=True))
