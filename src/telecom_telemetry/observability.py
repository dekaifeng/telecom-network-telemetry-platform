"""Low-cardinality metrics and JSON audit records."""

from __future__ import annotations

import json
import logging
from collections import Counter
from threading import RLock

from .runtime import AsyncIngestionRuntime, EventBus
from .service import TelemetryService

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
DEFAULT_LATENCY_BUCKETS_MS = (0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0)


class MetricsRegistry:
    def __init__(self, latency_buckets_ms: tuple[float, ...] = DEFAULT_LATENCY_BUCKETS_MS) -> None:
        self._requests: Counter[tuple[str, str, int]] = Counter()
        self._samples_ingested = 0
        self._samples_duplicate = 0
        self._dlq_events = 0
        self._latency_buckets = latency_buckets_ms
        self._latency_counts = [0 for _ in latency_buckets_ms]
        self._latency_count = 0
        self._latency_sum_ms = 0.0
        self._lock = RLock()

    def observe_request(self, method: str, route: str, status: int) -> None:
        with self._lock:
            self._requests[(method, route, status)] += 1

    def observe_ingest(
        self, duration_ms: float, *, inserted: int = 1, duplicates: int = 0
    ) -> None:
        with self._lock:
            self._samples_ingested += inserted
            self._samples_duplicate += duplicates
            self._latency_count += 1
            self._latency_sum_ms += duration_ms
            for index, bound in enumerate(self._latency_buckets):
                if duration_ms <= bound:
                    self._latency_counts[index] += 1

    def observe_dlq(self, count: int = 1) -> None:
        with self._lock:
            self._dlq_events += count

    def render(
        self,
        runtime: AsyncIngestionRuntime,
        event_bus: EventBus,
        service: TelemetryService | None = None,
    ) -> str:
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
            samples_ingested = self._samples_ingested
            samples_duplicate = self._samples_duplicate
            dlq_events = self._dlq_events
            latency_counts = list(self._latency_counts)
            latency_count = self._latency_count
            latency_sum = self._latency_sum_ms

        statistics = runtime.statistics()
        lines.extend(
            [
                "# HELP telemetry_samples_ingested_total Total newly persisted telemetry samples.",
                "# TYPE telemetry_samples_ingested_total counter",
                f"telemetry_samples_ingested_total {samples_ingested}",
                "# HELP telemetry_samples_duplicate_total Total duplicate telemetry samples ignored.",
                "# TYPE telemetry_samples_duplicate_total counter",
                f"telemetry_samples_duplicate_total {samples_duplicate}",
                "# HELP telemetry_dlq_events_total Total malformed payloads routed to the dead-letter queue.",
                "# TYPE telemetry_dlq_events_total counter",
                f"telemetry_dlq_events_total {dlq_events}",
                "# HELP telemetry_ingestion_queue_size Current depth of the async ingestion queue.",
                "# TYPE telemetry_ingestion_queue_size gauge",
                f"telemetry_ingestion_queue_size {statistics.queue_size}",
                "# HELP telemetry_ingestion_processed_total Total async queue jobs processed.",
                "# TYPE telemetry_ingestion_processed_total counter",
                f"telemetry_ingestion_processed_total {statistics.processed}",
                "# HELP telemetry_ingestion_rejected_total Total async queue submissions rejected with 429.",
                "# TYPE telemetry_ingestion_rejected_total counter",
                f"telemetry_ingestion_rejected_total {statistics.rejected}",
                "# HELP telemetry_ingestion_errors_total Total async queue jobs that raised an error.",
                "# TYPE telemetry_ingestion_errors_total counter",
                f"telemetry_ingestion_errors_total {statistics.errors}",
                "# HELP telemetry_subscriber_dropped_events_total Events dropped due to slow WebSocket consumers.",
                "# TYPE telemetry_subscriber_dropped_events_total counter",
                f"telemetry_subscriber_dropped_events_total {event_bus.dropped_events}",
                "# HELP telemetry_ws_active_subscribers Active WebSocket event subscribers.",
                "# TYPE telemetry_ws_active_subscribers gauge",
                f"telemetry_ws_active_subscribers {event_bus.active_subscribers}",
            ]
        )
        if service is not None:
            platform = service.repository.statistics()
            lines.extend(
                [
                    "# HELP telemetry_alerts_total Total alert records stored.",
                    "# TYPE telemetry_alerts_total counter",
                    f"telemetry_alerts_total {platform.alert_count}",
                    "# HELP telemetry_active_alerts Currently active alerts.",
                    "# TYPE telemetry_active_alerts gauge",
                    f"telemetry_active_alerts {platform.active_alert_count}",
                    "# HELP telemetry_critical_active_alerts Currently active critical alerts.",
                    "# TYPE telemetry_critical_active_alerts gauge",
                    f"telemetry_critical_active_alerts {platform.critical_active_alert_count}",
                ]
            )
        lines.extend(
            [
                "# HELP telemetry_ingest_latency_ms Telemetry ingestion latency in milliseconds.",
                "# TYPE telemetry_ingest_latency_ms histogram",
            ]
        )
        for bound, count in zip(self._latency_buckets, latency_counts):
            lines.append(f'telemetry_ingest_latency_ms_bucket{{le="{bound}"}} {count}')
        lines.extend(
            [
                f'telemetry_ingest_latency_ms_bucket{{le="+Inf"}} {latency_count}',
                f"telemetry_ingest_latency_ms_sum {latency_sum:.6f}",
                f"telemetry_ingest_latency_ms_count {latency_count}",
            ]
        )
        return "\n".join(lines) + "\n"


class AuditLogger:
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self.logger = logging.getLogger("telecom_telemetry.audit") if logger is None else logger
        self.logger.setLevel(logging.INFO)

    def record(self, **fields: object) -> None:
        self.logger.info(json.dumps(fields, separators=(",", ":"), sort_keys=True))
