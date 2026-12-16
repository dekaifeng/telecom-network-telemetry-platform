"""Bounded asynchronous ingestion and live event fan-out."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from time import perf_counter
from typing import TYPE_CHECKING

from pydantic import BaseModel

from .adapters import (
    JsonTelemetryAdapter,
    KeyValueTelemetryAdapter,
    PayloadError,
    TelemetryAdapter,
)
from .models import utc_now
from .service import TelemetryService

if TYPE_CHECKING:
    from .observability import MetricsRegistry


class EventType(str, Enum):
    SAMPLE_INGESTED = "sample_ingested"
    DUPLICATE_IGNORED = "duplicate_ignored"
    INGESTION_ERROR = "ingestion_error"
    ALERT_ACKNOWLEDGED = "alert_acknowledged"
    DEVICE_STALE = "device_stale"


class PlatformEvent(BaseModel):
    sequence: int
    event_type: EventType
    occurred_at: datetime
    payload: dict[str, object]


class RuntimeStatistics(BaseModel):
    queue_capacity: int
    queue_size: int
    submitted: int
    processed: int
    duplicates: int
    rejected: int
    errors: int
    workers: int


class EventBus:
    def __init__(self, subscriber_capacity: int = 256) -> None:
        if subscriber_capacity <= 0:
            raise ValueError("subscriber capacity must be positive")
        self._subscriber_capacity = subscriber_capacity
        self._subscribers: set[asyncio.Queue[PlatformEvent]] = set()
        self._sequence = 0
        self._lock = asyncio.Lock()
        self.dropped_events = 0

    @property
    def active_subscribers(self) -> int:
        return len(self._subscribers)

    async def publish(self, event_type: EventType, payload: dict[str, object]) -> PlatformEvent:
        async with self._lock:
            self._sequence += 1
            event = PlatformEvent(
                sequence=self._sequence,
                event_type=event_type,
                occurred_at=utc_now(),
                payload=payload,
            )
            for queue in self._subscribers:
                if queue.full():
                    queue.get_nowait()
                    self.dropped_events += 1
                queue.put_nowait(event)
            return event

    @asynccontextmanager
    async def subscribe(self) -> AsyncIterator[asyncio.Queue[PlatformEvent]]:
        queue: asyncio.Queue[PlatformEvent] = asyncio.Queue(self._subscriber_capacity)
        self._subscribers.add(queue)
        try:
            yield queue
        finally:
            self._subscribers.discard(queue)


@dataclass(frozen=True)
class IngestionJob:
    protocol: str
    payload: str


class AsyncIngestionRuntime:
    def __init__(
        self,
        service: TelemetryService,
        event_bus: EventBus,
        *,
        queue_capacity: int = 1000,
        worker_count: int = 1,
        adapters: dict[str, TelemetryAdapter] | None = None,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        if queue_capacity <= 0 or worker_count <= 0:
            raise ValueError("queue capacity and worker count must be positive")
        self.service = service
        self.event_bus = event_bus
        self.metrics = metrics
        self.queue: asyncio.Queue[IngestionJob] = asyncio.Queue(queue_capacity)
        self.worker_count = worker_count
        self.adapters = (
            {"json": JsonTelemetryAdapter(), "kv": KeyValueTelemetryAdapter()}
            if adapters is None
            else adapters
        )
        self._tasks: list[asyncio.Task[None]] = []
        self._submitted = 0
        self._processed = 0
        self._duplicates = 0
        self._rejected = 0
        self._errors = 0

    async def start(self) -> None:
        if not self._tasks:
            self._tasks = [
                asyncio.create_task(self._worker(), name=f"telemetry-worker-{index}")
                for index in range(self.worker_count)
            ]

    async def submit(self, protocol: str, payload: str) -> bool:
        await self.start()
        if protocol not in self.adapters:
            raise ValueError("unsupported protocol")
        try:
            self.queue.put_nowait(IngestionJob(protocol, payload))
        except asyncio.QueueFull:
            self._rejected += 1
            return False
        self._submitted += 1
        return True

    async def drain(self) -> None:
        await self.queue.join()

    async def stop(self) -> None:
        await self.drain()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    def statistics(self) -> RuntimeStatistics:
        return RuntimeStatistics(
            queue_capacity=self.queue.maxsize,
            queue_size=self.queue.qsize(),
            submitted=self._submitted,
            processed=self._processed,
            duplicates=self._duplicates,
            rejected=self._rejected,
            errors=self._errors,
            workers=len(self._tasks),
        )

    async def _worker(self) -> None:
        while True:
            job = await self.queue.get()
            started = perf_counter()
            try:
                sample, inserted = await asyncio.to_thread(
                    self.service.ingest, self.adapters[job.protocol], job.payload
                )
                if self.metrics is not None:
                    self.metrics.observe_ingest(
                        (perf_counter() - started) * 1000.0,
                        inserted=int(inserted),
                        duplicates=int(not inserted),
                    )
                if inserted:
                    self._processed += 1
                    await self.event_bus.publish(
                        EventType.SAMPLE_INGESTED, sample.model_dump(mode="json")
                    )
                else:
                    self._duplicates += 1
                    await self.event_bus.publish(
                        EventType.DUPLICATE_IGNORED,
                        {"device_id": sample.device_id, "sequence": sample.sequence},
                    )
            except Exception as error:  # noqa: BLE001 - worker must isolate malformed jobs
                self._errors += 1
                if isinstance(error, PayloadError) and self.metrics is not None:
                    self.metrics.observe_dlq()
                await self.event_bus.publish(
                    EventType.INGESTION_ERROR,
                    {"error_type": type(error).__name__, "message": str(error)},
                )
            finally:
                self.queue.task_done()
