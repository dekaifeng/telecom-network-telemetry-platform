"""Application service coordinating decode, persistence, and alerting."""

from __future__ import annotations

from datetime import datetime
from threading import RLock

from .adapters import PayloadError, TelemetryAdapter
from .models import Alert, Device, TelemetrySample
from .repository import InMemoryRepository, Repository
from .rules import Thresholds, evaluate, resolved_alert, stale_alert


class UnknownDeviceError(LookupError):
    pass


class TelemetryService:
    def __init__(
        self,
        repository: Repository | None = None,
        thresholds: Thresholds | None = None,
    ) -> None:
        self.repository = InMemoryRepository() if repository is None else repository
        self.thresholds = Thresholds() if thresholds is None else thresholds
        self._lock = RLock()
        self._active_alerts = {
            (alert.device_id, alert.rule): alert for alert in self.repository.alerts(active_only=True)
        }

    def register(self, device: Device) -> None:
        with self._lock:
            self.repository.add_device(device)

    def ingest(self, adapter: TelemetryAdapter, payload: str) -> tuple[TelemetrySample, bool]:
        try:
            sample = adapter.decode(payload)
        except PayloadError as error:
            self.repository.add_dead_letter(
                source=getattr(adapter, "name", type(adapter).__name__),
                raw_payload=payload,
                reason=str(error),
            )
            raise
        if self.repository.device(sample.device_id) is None:
            raise UnknownDeviceError(sample.device_id)
        with self._lock:
            inserted = self.repository.add_sample(sample)
            if inserted:
                self._update_alerts(sample)
        return sample, inserted

    def ingest_batch(
        self, adapter: TelemetryAdapter, payloads: list[str]
    ) -> tuple[list[TelemetrySample], list[bool]]:
        samples: list[TelemetrySample] = []
        source = getattr(adapter, "name", type(adapter).__name__)
        for payload in payloads:
            try:
                samples.append(adapter.decode(payload))
            except PayloadError as error:
                self.repository.add_dead_letter(
                    source=source,
                    raw_payload=payload,
                    reason=str(error),
                )
                raise
        unknown = sorted(
            {sample.device_id for sample in samples if self.repository.device(sample.device_id) is None}
        )
        if unknown:
            raise UnknownDeviceError(", ".join(unknown))
        with self._lock:
            inserted = self.repository.add_samples(samples)
            for sample, was_inserted in zip(samples, inserted):
                if was_inserted:
                    self._update_alerts(sample)
        return samples, inserted

    @staticmethod
    def _preserve_alert_metadata(alert: Alert, existing: Alert | None) -> Alert:
        if existing is None:
            return alert
        return alert.model_copy(
            update={
                "opened_at": existing.opened_at,
                "acknowledged_at": existing.acknowledged_at,
                "acknowledged_by": existing.acknowledged_by,
            }
        )

    def _update_alerts(self, sample: TelemetrySample) -> None:
        active = {alert.rule: alert for alert in evaluate(sample, self.thresholds)}
        existing = {
            rule: alert
            for (device_id, rule), alert in self._active_alerts.items()
            if device_id == sample.device_id
        }
        for rule, alert in active.items():
            alert = self._preserve_alert_metadata(alert, existing.get(rule))
            self.repository.set_alert(alert)
            self._active_alerts[(sample.device_id, rule)] = alert
        for rule, alert in existing.items():
            if rule not in active:
                self.repository.set_alert(resolved_alert(alert, sample.timestamp))
                del self._active_alerts[(sample.device_id, rule)]

    def acknowledge_alert(self, alert_id: str, actor: str, timestamp: datetime) -> Alert | None:
        with self._lock:
            alert = self.repository.acknowledge_alert(alert_id, actor, timestamp)
            if alert is not None and alert.active:
                self._active_alerts[(alert.device_id, alert.rule)] = alert
            return alert

    def detect_stale_devices(self, now: datetime, timeout_s: float) -> list[Alert]:
        if timeout_s <= 0.0:
            raise ValueError("offline timeout must be positive")
        opened_or_updated: list[Alert] = []
        with self._lock:
            for device in self.repository.devices():
                latest = self.repository.latest(device.device_id)
                if latest is None:
                    continue
                age_s = max(0.0, (now - latest.timestamp).total_seconds())
                key = (device.device_id, "device_stale")
                if age_s >= timeout_s:
                    alert = self._preserve_alert_metadata(
                        stale_alert(device.device_id, now, age_s),
                        self._active_alerts.get(key),
                    )
                    self.repository.set_alert(alert)
                    self._active_alerts[key] = alert
                    opened_or_updated.append(alert)
                elif key in self._active_alerts:
                    self.repository.set_alert(resolved_alert(self._active_alerts.pop(key), now))
        return opened_or_updated
