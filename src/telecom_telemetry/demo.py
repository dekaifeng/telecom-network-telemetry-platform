"""Generate a deterministic synthetic incident and print its API-ready state."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from .adapters import JsonTelemetryAdapter
from .models import Device
from .service import TelemetryService


def run_demo() -> dict[str, object]:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="synthetic-east", role="edge-router"))
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for sequence, cpu, loss, latency in (
        (0, 42.0, 0.1, 24.0),
        (1, 87.0, 7.5, 145.0),
        (2, 48.0, 0.2, 28.0),
    ):
        payload = json.dumps(
            {
                "device_id": "edge-001",
                "timestamp": (start + timedelta(seconds=sequence * 30)).isoformat(),
                "cpu_pct": cpu,
                "memory_pct": 55.0,
                "packet_loss_pct": loss,
                "latency_ms": latency,
                "interface_up": True,
                "sequence": sequence,
            }
        )
        service.ingest(JsonTelemetryAdapter(), payload)
    return {
        "device_count": len(service.repository.devices()),
        "sample_count": len(service.repository.history("edge-001", 100)),
        "alerts": [alert.model_dump(mode="json") for alert in service.repository.alerts()],
    }


def main() -> None:
    print(json.dumps(run_demo(), indent=2))


if __name__ == "__main__":
    main()
