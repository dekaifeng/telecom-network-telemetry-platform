import json
from datetime import datetime, timezone

from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.models import Device
from telecom_telemetry.service import TelemetryService
from telecom_telemetry.sqlite_repository import SQLiteRepository


def _payload(sequence: int, cpu: float = 40.0) -> str:
    return json.dumps(
        {
            "device_id": "edge-001",
            "timestamp": f"2026-01-01T00:00:{sequence:02d}+00:00",
            "cpu_pct": cpu,
            "memory_pct": 50,
            "packet_loss_pct": 0.1,
            "latency_ms": 20,
            "interface_up": True,
            "sequence": sequence,
        }
    )


def test_sqlite_state_survives_repository_restart(tmp_path) -> None:
    path = tmp_path / "telemetry.db"
    repository = SQLiteRepository(path)
    service = TelemetryService(repository=repository)
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    service.ingest(JsonTelemetryAdapter(), _payload(1, 90))
    alert_id = repository.alerts(active_only=True)[0].alert_id
    repository.acknowledge_alert(alert_id, "operator-a", datetime.now(timezone.utc))
    repository.close()

    reopened = SQLiteRepository(path)
    assert reopened.latest("edge-001").sequence == 1
    alert = reopened.alerts(active_only=True)[0]
    assert alert.acknowledged_by == "operator-a"
    assert reopened.statistics().sample_count == 1
    reopened.close()


def test_batch_insert_is_idempotent(tmp_path) -> None:
    repository = SQLiteRepository(tmp_path / "telemetry.db")
    service = TelemetryService(repository=repository)
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    payloads = [_payload(1), _payload(2)]
    _samples, first = service.ingest_batch(JsonTelemetryAdapter(), payloads)
    _samples, second = service.ingest_batch(JsonTelemetryAdapter(), payloads)
    assert first == [True, True]
    assert second == [False, False]
    assert repository.statistics().sample_count == 2
    repository.close()
