"""Repository interface and thread-safe in-memory implementation."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from threading import RLock
from typing import Protocol

from .models import (
    Alert,
    AlertSeverity,
    DeadLetterEvent,
    Device,
    PlatformStatistics,
    TelemetrySample,
    WindowStatistics,
    utc_now,
)


class Repository(Protocol):
    def add_device(self, device: Device) -> None: ...
    def devices(self) -> list[Device]: ...
    def device(self, device_id: str) -> Device | None: ...
    def add_sample(self, sample: TelemetrySample) -> bool: ...
    def add_samples(self, samples: list[TelemetrySample]) -> list[bool]: ...
    def latest(self, device_id: str) -> TelemetrySample | None: ...
    def history(self, device_id: str, limit: int) -> list[TelemetrySample]: ...
    def set_alert(self, alert: Alert) -> None: ...
    def alerts(self, active_only: bool = False) -> list[Alert]: ...
    def acknowledge_alert(self, alert_id: str, actor: str, timestamp: datetime) -> Alert | None: ...
    def statistics(self) -> PlatformStatistics: ...
    def window_statistics(
        self, device_id: str, since: datetime, until: datetime
    ) -> WindowStatistics: ...
    def add_dead_letter(
        self,
        source: str,
        raw_payload: str,
        reason: str,
        occurred_at: datetime | None = None,
    ) -> DeadLetterEvent: ...
    def dead_letters(self, limit: int = 100) -> list[DeadLetterEvent]: ...
    def dead_letter_count(self) -> int: ...


class InMemoryRepository:
    def __init__(self) -> None:
        self._devices: dict[str, Device] = {}
        self._samples: dict[str, list[TelemetrySample]] = defaultdict(list)
        self._alerts: dict[str, Alert] = {}
        self._seen: set[tuple[str, int]] = set()
        self._dead_letters: list[DeadLetterEvent] = []
        self._lock = RLock()

    def add_device(self, device: Device) -> None:
        with self._lock:
            self._devices[device.device_id] = device

    def devices(self) -> list[Device]:
        with self._lock:
            return sorted(self._devices.values(), key=lambda item: item.device_id)

    def device(self, device_id: str) -> Device | None:
        with self._lock:
            return self._devices.get(device_id)

    def add_sample(self, sample: TelemetrySample) -> bool:
        key = (sample.device_id, sample.sequence)
        with self._lock:
            if key in self._seen:
                return False
            self._seen.add(key)
            self._samples[sample.device_id].append(sample)
            self._samples[sample.device_id].sort(key=lambda item: item.timestamp)
            return True

    def add_samples(self, samples: list[TelemetrySample]) -> list[bool]:
        return [self.add_sample(sample) for sample in samples]

    def latest(self, device_id: str) -> TelemetrySample | None:
        with self._lock:
            values = self._samples.get(device_id, [])
            return values[-1] if values else None

    def history(self, device_id: str, limit: int) -> list[TelemetrySample]:
        with self._lock:
            return list(self._samples.get(device_id, [])[-limit:])

    def set_alert(self, alert: Alert) -> None:
        with self._lock:
            self._alerts[alert.alert_id] = alert

    def alerts(self, active_only: bool = False) -> list[Alert]:
        with self._lock:
            alerts = self._alerts.values()
            if active_only:
                alerts = [alert for alert in alerts if alert.active]
            return sorted(alerts, key=lambda item: (item.device_id, item.rule))

    def acknowledge_alert(self, alert_id: str, actor: str, timestamp: datetime) -> Alert | None:
        with self._lock:
            alert = self._alerts.get(alert_id)
            if alert is None:
                return None
            acknowledged = alert.model_copy(
                update={"acknowledged_at": timestamp, "acknowledged_by": actor}
            )
            self._alerts[alert_id] = acknowledged
            return acknowledged

    def statistics(self) -> PlatformStatistics:
        with self._lock:
            alerts = list(self._alerts.values())
            active = [alert for alert in alerts if alert.active]
            return PlatformStatistics(
                device_count=len(self._devices),
                sample_count=sum(len(samples) for samples in self._samples.values()),
                alert_count=len(alerts),
                active_alert_count=len(active),
                critical_active_alert_count=sum(
                    alert.severity == AlertSeverity.CRITICAL for alert in active
                ),
            )

    def window_statistics(
        self, device_id: str, since: datetime, until: datetime
    ) -> WindowStatistics:
        with self._lock:
            samples = [
                sample
                for sample in self._samples.get(device_id, [])
                if since <= sample.timestamp <= until
            ]
        count = len(samples)
        return WindowStatistics(
            device_id=device_id,
            since=since,
            until=until,
            sample_count=count,
            mean_cpu_pct=(sum(sample.cpu_pct for sample in samples) / count if count else None),
            mean_latency_ms=(
                sum(sample.latency_ms for sample in samples) / count if count else None
            ),
            maximum_packet_loss_pct=(
                max(sample.packet_loss_pct for sample in samples) if count else None
            ),
            interface_availability_pct=(
                100.0 * sum(sample.interface_up for sample in samples) / count if count else None
            ),
        )

    def add_dead_letter(
        self,
        source: str,
        raw_payload: str,
        reason: str,
        occurred_at: datetime | None = None,
    ) -> DeadLetterEvent:
        timestamp = utc_now() if occurred_at is None else occurred_at.astimezone(timezone.utc)
        with self._lock:
            event = DeadLetterEvent(
                event_id=len(self._dead_letters) + 1,
                occurred_at=timestamp,
                source=source[:64],
                payload_excerpt=raw_payload[:512],
                reason=reason[:512],
            )
            self._dead_letters.append(event)
            return event

    def dead_letters(self, limit: int = 100) -> list[DeadLetterEvent]:
        with self._lock:
            return list(reversed(self._dead_letters[-limit:]))

    def dead_letter_count(self) -> int:
        with self._lock:
            return len(self._dead_letters)
