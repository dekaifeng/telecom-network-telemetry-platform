import asyncio
import json
from threading import Event

import pytest

from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.models import Device
from telecom_telemetry.runtime import AsyncIngestionRuntime, EventBus, EventType
from telecom_telemetry.service import TelemetryService


def _payload(sequence: int) -> str:
    return json.dumps(
        {
            "device_id": "edge-001",
            "timestamp": f"2026-01-01T00:00:{sequence:02d}+00:00",
            "cpu_pct": 40,
            "memory_pct": 50,
            "packet_loss_pct": 0,
            "latency_ms": 20,
            "interface_up": True,
            "sequence": sequence,
        }
    )


@pytest.mark.anyio
async def test_runtime_drains_in_order_and_emits_events() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    bus = EventBus()
    runtime = AsyncIngestionRuntime(service, bus, queue_capacity=4)
    async with bus.subscribe() as events:
        assert await runtime.submit("json", _payload(1))
        assert await runtime.submit("json", _payload(2))
        await runtime.drain()
        first = await asyncio.wait_for(events.get(), 1.0)
        second = await asyncio.wait_for(events.get(), 1.0)
    await runtime.stop()
    assert [first.event_type, second.event_type] == [
        EventType.SAMPLE_INGESTED,
        EventType.SAMPLE_INGESTED,
    ]
    assert [first.payload["sequence"], second.payload["sequence"]] == [1, 2]
    assert runtime.statistics().processed == 2


class BlockingAdapter(JsonTelemetryAdapter):
    def __init__(self, release: Event) -> None:
        self.release = release

    def decode(self, payload: str):
        self.release.wait(timeout=2.0)
        return super().decode(payload)


@pytest.mark.anyio
async def test_runtime_rejects_when_bounded_queue_is_full() -> None:
    service = TelemetryService()
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    release = Event()
    runtime = AsyncIngestionRuntime(
        service,
        EventBus(),
        queue_capacity=1,
        adapters={"slow": BlockingAdapter(release)},
    )
    assert await runtime.submit("slow", _payload(1))
    await asyncio.sleep(0.05)
    assert await runtime.submit("slow", _payload(2))
    assert not await runtime.submit("slow", _payload(3))
    release.set()
    await runtime.stop()
    assert runtime.statistics().rejected == 1


@pytest.mark.anyio
async def test_slow_subscriber_drops_oldest_event() -> None:
    bus = EventBus(subscriber_capacity=1)
    async with bus.subscribe() as events:
        await bus.publish(EventType.SAMPLE_INGESTED, {"sequence": 1})
        await bus.publish(EventType.SAMPLE_INGESTED, {"sequence": 2})
        event = events.get_nowait()
    assert event.payload["sequence"] == 2
    assert bus.dropped_events == 1
