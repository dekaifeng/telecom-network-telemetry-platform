"""End-to-end demo for async ingestion, stale detection, and live event delivery."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from datetime import datetime, timedelta, timezone

from .models import Device
from .runtime import AsyncIngestionRuntime, EventBus, EventType
from .service import TelemetryService
from .sqlite_repository import SQLiteRepository


def _payload(device: int, sequence: int, timestamp: datetime) -> str:
    return json.dumps(
        {
            "device_id": f"edge-{device:03d}",
            "timestamp": timestamp.isoformat(),
            "cpu_pct": 20.0 + sequence,
            "memory_pct": 45.0,
            "packet_loss_pct": 0.1,
            "latency_ms": 18.0 + sequence,
            "interface_up": True,
            "sequence": sequence,
        },
        separators=(",", ":"),
    )


async def run_scenario() -> dict[str, object]:
    repository = SQLiteRepository()
    service = TelemetryService(repository=repository)
    bus = EventBus(subscriber_capacity=128)
    runtime = AsyncIngestionRuntime(service, bus, queue_capacity=64)
    for device in range(3):
        service.register(Device(device_id=f"edge-{device:03d}", site="synthetic", role="edge"))
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    offsets = (0, 70, 105)
    event_counts: Counter[str] = Counter()
    async with bus.subscribe() as events:
        for device, offset in enumerate(offsets):
            for sequence in range(10):
                accepted = await runtime.submit(
                    "json", _payload(device, sequence, start + timedelta(seconds=offset + sequence))
                )
                assert accepted
        assert await runtime.submit("json", _payload(0, 0, start))
        assert await runtime.submit("json", "{malformed")
        await runtime.drain()
        stale = service.detect_stale_devices(start + timedelta(seconds=120), timeout_s=60)
        for alert in stale:
            await bus.publish(
                EventType.DEVICE_STALE,
                {"device_id": alert.device_id, "age_s": alert.observed_value},
            )
        expected_events = runtime.statistics().submitted + len(stale)
        for _ in range(expected_events):
            event = events.get_nowait()
            event_counts[event.event_type.value] += 1
    await runtime.stop()
    window = repository.window_statistics(
        "edge-001", start + timedelta(seconds=70), start + timedelta(seconds=120)
    )
    output = {
        "runtime": runtime.statistics().model_dump(),
        "events": dict(sorted(event_counts.items())),
        "platform": repository.statistics().model_dump(),
        "stale_device_ids": [alert.device_id for alert in stale],
        "edge_001_window": window.model_dump(mode="json"),
        "dropped_subscriber_events": bus.dropped_events,
    }
    repository.close()
    return output


def main() -> None:
    print(json.dumps(asyncio.run(run_scenario()), indent=2) + "\n", end="")


if __name__ == "__main__":
    main()
