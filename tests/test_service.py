import json
from concurrent.futures import ThreadPoolExecutor

from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.models import Device
from telecom_telemetry.service import TelemetryService


def payload(sequence: int, cpu: float) -> str:
    return json.dumps(
        {
            "device_id": "edge-001",
            "timestamp": f"2026-01-01T00:00:{sequence:02d}+00:00",
            "cpu_pct": cpu,
            "memory_pct": 40,
            "packet_loss_pct": 0,
            "latency_ms": 20,
            "interface_up": True,
            "sequence": sequence,
        }
    )


def test_ingestion_is_idempotent_and_alert_resolves() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    adapter = JsonTelemetryAdapter()
    _sample, inserted = service.ingest(adapter, payload(1, 90))
    _sample, duplicate_inserted = service.ingest(adapter, payload(1, 90))
    assert inserted and not duplicate_inserted
    assert len(service.repository.history("edge-001", 10)) == 1
    assert service.repository.alerts(active_only=True)[0].rule == "cpu_high"
    service.ingest(adapter, payload(2, 40))
    assert service.repository.alerts(active_only=True) == []
    assert service.repository.alerts()[0].active is False


def test_repeated_violation_preserves_alert_open_time() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    adapter = JsonTelemetryAdapter()
    service.ingest(adapter, payload(1, 90))
    opened = service.repository.alerts(active_only=True)[0].opened_at
    service.ingest(adapter, payload(2, 95))
    assert service.repository.alerts(active_only=True)[0].opened_at == opened


def test_acknowledgement_survives_continued_violation() -> None:
    from datetime import datetime, timezone

    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    adapter = JsonTelemetryAdapter()
    service.ingest(adapter, payload(1, 90))
    alert = service.repository.alerts(active_only=True)[0]
    service.acknowledge_alert(alert.alert_id, "operator-a", datetime.now(timezone.utc))
    service.ingest(adapter, payload(2, 95))
    assert service.repository.alerts(active_only=True)[0].acknowledged_by == "operator-a"


def test_concurrent_duplicate_ingestion_is_idempotent() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    adapter = JsonTelemetryAdapter()
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _: service.ingest(adapter, payload(1, 90)), range(40)))
    assert sum(inserted for _sample, inserted in results) == 1
    assert len(service.repository.history("edge-001", 100)) == 1
    assert len(service.repository.alerts(active_only=True)) == 1
