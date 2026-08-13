import json
from datetime import datetime, timedelta, timezone

from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.models import Device
from telecom_telemetry.service import TelemetryService
from telecom_telemetry.sqlite_repository import SQLiteRepository


def _payload(sequence: int, timestamp: datetime, cpu: float, interface_up: bool = True) -> str:
    return json.dumps(
        {
            "device_id": "edge-001",
            "timestamp": timestamp.isoformat(),
            "cpu_pct": cpu,
            "memory_pct": 50,
            "packet_loss_pct": 0,
            "latency_ms": 20 + sequence,
            "interface_up": interface_up,
            "sequence": sequence,
        }
    )


def test_stale_alert_opens_and_new_sample_resolves_it() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    service.ingest(JsonTelemetryAdapter(), _payload(1, start, 40))
    detected = service.detect_stale_devices(start + timedelta(seconds=61), timeout_s=60)
    assert detected[0].rule == "device_stale"
    service.ingest(JsonTelemetryAdapter(), _payload(2, start + timedelta(seconds=62), 40))
    assert all(alert.rule != "device_stale" for alert in service.repository.alerts(active_only=True))


def test_sqlite_window_statistics(tmp_path) -> None:
    repository = SQLiteRepository(tmp_path / "telemetry.db")
    service = TelemetryService(repository=repository)
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    adapter = JsonTelemetryAdapter()
    service.ingest(adapter, _payload(1, start, 20, True))
    service.ingest(adapter, _payload(2, start + timedelta(seconds=10), 40, False))
    service.ingest(adapter, _payload(3, start + timedelta(seconds=20), 90, True))
    window = repository.window_statistics(
        "edge-001", start, start + timedelta(seconds=10)
    )
    assert window.sample_count == 2
    assert window.mean_cpu_pct == 30.0
    assert window.interface_availability_pct == 50.0
    repository.close()
