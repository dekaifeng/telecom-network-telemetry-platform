"""FastAPI application exposing normalized telemetry state."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
from math import ceil
from time import perf_counter
from uuid import uuid4

from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from pydantic import BaseModel, Field
from starlette.responses import PlainTextResponse

from .adapters import JsonTelemetryAdapter, KeyValueTelemetryAdapter, PayloadError
from .models import (
    Alert,
    DeadLetterEvent,
    Device,
    PlatformStatistics,
    TelemetrySample,
    WindowStatistics,
    utc_now,
)
from .observability import PROMETHEUS_CONTENT_TYPE, AuditLogger, MetricsRegistry
from .runtime import AsyncIngestionRuntime, EventBus, EventType, RuntimeStatistics
from .security import (
    AuthenticationError,
    AuthorizationError,
    Principal,
    RateLimitError,
    Role,
    SecurityManager,
)
from .service import TelemetryService, UnknownDeviceError


class IngestRequest(BaseModel):
    protocol: str
    payload: str


class BatchIngestRequest(BaseModel):
    protocol: str
    payloads: list[str] = Field(min_length=1, max_length=1000)


class BatchIngestResponse(BaseModel):
    received: int
    inserted: int
    duplicates: int


class AcknowledgeRequest(BaseModel):
    actor: str = Field(min_length=1, max_length=64)


class QueueSubmitResponse(BaseModel):
    accepted: bool
    queue_size: int


class StaleDetectionResponse(BaseModel):
    stale_devices: int


def create_app(
    service: TelemetryService | None = None,
    event_bus: EventBus | None = None,
    runtime: AsyncIngestionRuntime | None = None,
    security: SecurityManager | None = None,
    metrics: MetricsRegistry | None = None,
    audit_logger: AuditLogger | None = None,
) -> FastAPI:
    service = TelemetryService() if service is None else service
    event_bus = EventBus() if event_bus is None else event_bus
    metrics = MetricsRegistry() if metrics is None else metrics
    runtime = (
        AsyncIngestionRuntime(service, event_bus, queue_capacity=1000, metrics=metrics)
        if runtime is None
        else runtime
    )
    security = SecurityManager.deny_all() if security is None else security
    audit_logger = AuditLogger() if audit_logger is None else audit_logger

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await runtime.start()
        yield
        await runtime.stop()

    app = FastAPI(
        title="Telecom Network Telemetry API", version="0.1.0", lifespan=lifespan
    )
    app.state.event_bus = event_bus
    app.state.runtime = runtime
    app.state.security = security
    app.state.metrics = metrics
    adapters = {"json": JsonTelemetryAdapter(), "kv": KeyValueTelemetryAdapter()}

    def require_role(required: Role):
        async def dependency(
            request: Request,
            x_api_key: str | None = Header(default=None, alias="X-API-Key"),
        ) -> Principal:
            client_id = "unknown" if request.client is None else request.client.host
            try:
                principal = security.authenticate(x_api_key, client_id)
                security.authorize(principal, required)
            except RateLimitError as error:
                raise HTTPException(
                    status_code=429,
                    detail="rate limit exceeded",
                    headers={"Retry-After": str(max(1, ceil(error.retry_after_s)))},
                ) from error
            except AuthenticationError as error:
                raise HTTPException(
                    status_code=401,
                    detail="invalid API key",
                    headers={"WWW-Authenticate": "ApiKey"},
                ) from error
            except AuthorizationError as error:
                raise HTTPException(status_code=403, detail=str(error)) from error
            request.state.principal = principal
            return principal

        return dependency

    @app.middleware("http")
    async def observe_request(request: Request, call_next):
        request_id = uuid4().hex
        started = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = request_id
            return response
        finally:
            route_object = request.scope.get("route")
            route = getattr(route_object, "path", request.url.path)
            metrics.observe_request(request.method, route, status)
            principal = getattr(request.state, "principal", None)
            audit_logger.record(
                duration_ms=round((perf_counter() - started) * 1000.0, 3),
                method=request.method,
                principal="anonymous" if principal is None else principal.name,
                request_id=request_id,
                route=route,
                status=status,
            )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(
        "/devices",
        response_model=Device,
        status_code=201,
        dependencies=[Depends(require_role(Role.ADMIN))],
    )
    def register(device: Device) -> Device:
        service.register(device)
        return device

    @app.get(
        "/devices",
        response_model=list[Device],
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def devices() -> list[Device]:
        return service.repository.devices()

    @app.post(
        "/ingest",
        response_model=TelemetrySample,
        dependencies=[Depends(require_role(Role.OPERATOR))],
    )
    async def ingest(request: IngestRequest) -> TelemetrySample:
        adapter = adapters.get(request.protocol)
        if adapter is None:
            raise HTTPException(status_code=400, detail="unsupported protocol")
        started = perf_counter()
        try:
            sample, inserted = service.ingest(adapter, request.payload)
        except PayloadError as error:
            metrics.observe_dlq()
            raise HTTPException(status_code=422, detail=str(error)) from error
        except UnknownDeviceError as error:
            raise HTTPException(status_code=404, detail=f"unknown device: {error}") from error
        metrics.observe_ingest(
            (perf_counter() - started) * 1000.0,
            inserted=int(inserted),
            duplicates=int(not inserted),
        )
        await event_bus.publish(
            EventType.SAMPLE_INGESTED if inserted else EventType.DUPLICATE_IGNORED,
            sample.model_dump(mode="json"),
        )
        return sample

    @app.post(
        "/ingest/batch",
        response_model=BatchIngestResponse,
        dependencies=[Depends(require_role(Role.OPERATOR))],
    )
    async def ingest_batch(request: BatchIngestRequest) -> BatchIngestResponse:
        adapter = adapters.get(request.protocol)
        if adapter is None:
            raise HTTPException(status_code=400, detail="unsupported protocol")
        started = perf_counter()
        try:
            samples, inserted = service.ingest_batch(adapter, request.payloads)
        except PayloadError as error:
            metrics.observe_dlq()
            raise HTTPException(status_code=422, detail=str(error)) from error
        except UnknownDeviceError as error:
            raise HTTPException(status_code=404, detail=f"unknown device: {error}") from error
        count = sum(inserted)
        metrics.observe_ingest(
            (perf_counter() - started) * 1000.0,
            inserted=count,
            duplicates=len(inserted) - count,
        )
        for sample, was_inserted in zip(samples, inserted):
            await event_bus.publish(
                EventType.SAMPLE_INGESTED if was_inserted else EventType.DUPLICATE_IGNORED,
                sample.model_dump(mode="json"),
            )
        return BatchIngestResponse(
            received=len(request.payloads), inserted=count, duplicates=len(inserted) - count
        )

    @app.post(
        "/ingest/async",
        response_model=QueueSubmitResponse,
        status_code=202,
        dependencies=[Depends(require_role(Role.OPERATOR))],
    )
    async def ingest_async(request: IngestRequest) -> QueueSubmitResponse:
        try:
            accepted = await runtime.submit(request.protocol, request.payload)
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        if not accepted:
            raise HTTPException(status_code=429, detail="ingestion queue is full")
        return QueueSubmitResponse(accepted=True, queue_size=runtime.queue.qsize())

    @app.get(
        "/devices/{device_id}/latest",
        response_model=TelemetrySample,
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def latest(device_id: str) -> TelemetrySample:
        sample = service.repository.latest(device_id)
        if sample is None:
            raise HTTPException(status_code=404, detail="no telemetry")
        return sample

    @app.get(
        "/devices/{device_id}/history",
        response_model=list[TelemetrySample],
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def history(
        device_id: str,
        limit: int = Query(100, ge=1, le=1000),
    ) -> list[TelemetrySample]:
        return service.repository.history(device_id, limit)

    @app.get(
        "/devices/{device_id}/window",
        response_model=WindowStatistics,
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def window(
        device_id: str,
        since: datetime,
        until: datetime,
    ) -> WindowStatistics:
        if service.repository.device(device_id) is None:
            raise HTTPException(status_code=404, detail="unknown device")
        if since.tzinfo is None or until.tzinfo is None or since > until:
            raise HTTPException(status_code=422, detail="timezone-aware ordered window required")
        return service.repository.window_statistics(device_id, since, until)

    @app.get(
        "/alerts",
        response_model=list[Alert],
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def alerts(active_only: bool = False) -> list[Alert]:
        return service.repository.alerts(active_only)

    @app.post(
        "/alerts/{alert_id}/acknowledge",
        response_model=Alert,
        dependencies=[Depends(require_role(Role.OPERATOR))],
    )
    async def acknowledge(
        alert_id: str,
        request: AcknowledgeRequest,
    ) -> Alert:
        alert = service.acknowledge_alert(alert_id, request.actor, utc_now())
        if alert is None:
            raise HTTPException(status_code=404, detail="unknown alert")
        await event_bus.publish(
            EventType.ALERT_ACKNOWLEDGED,
            {"alert_id": alert.alert_id, "actor": request.actor},
        )
        return alert

    @app.get(
        "/statistics",
        response_model=PlatformStatistics,
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def statistics() -> PlatformStatistics:
        return service.repository.statistics()

    @app.get(
        "/runtime/statistics",
        response_model=RuntimeStatistics,
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def runtime_statistics() -> RuntimeStatistics:
        return runtime.statistics()

    @app.post(
        "/maintenance/detect-stale",
        response_model=StaleDetectionResponse,
        dependencies=[Depends(require_role(Role.OPERATOR))],
    )
    async def detect_stale(
        timeout_s: float = Query(60.0, gt=0.0),
        now: datetime | None = None,
    ) -> StaleDetectionResponse:
        current = utc_now() if now is None else now
        if current.tzinfo is None or current.utcoffset() is None:
            raise HTTPException(status_code=422, detail="now must include a timezone")
        detected = service.detect_stale_devices(current, timeout_s)
        for alert in detected:
            await event_bus.publish(
                EventType.DEVICE_STALE,
                {"device_id": alert.device_id, "age_s": alert.observed_value},
            )
        return StaleDetectionResponse(stale_devices=len(detected))

    @app.get(
        "/api/v1/dlq",
        response_model=list[DeadLetterEvent],
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def dead_letter_queue(limit: int = Query(100, ge=1, le=1000)) -> list[DeadLetterEvent]:
        return service.repository.dead_letters(limit=limit)

    @app.get(
        "/metrics",
        dependencies=[Depends(require_role(Role.VIEWER))],
    )
    def prometheus_metrics() -> PlainTextResponse:
        return PlainTextResponse(
            metrics.render(runtime, event_bus, service=service),
            media_type=PROMETHEUS_CONTENT_TYPE,
        )

    @app.websocket("/events/ws")
    async def live_events(websocket: WebSocket) -> None:
        client_id = "unknown" if websocket.client is None else websocket.client.host
        try:
            principal = security.authenticate(websocket.headers.get("x-api-key"), client_id)
            security.authorize(principal, Role.VIEWER)
        except RateLimitError:
            await websocket.close(code=4429)
            return
        except AuthenticationError:
            await websocket.close(code=4401)
            return
        except AuthorizationError:
            await websocket.close(code=4403)
            return
        await websocket.accept()
        async with event_bus.subscribe() as queue:
            while True:
                event_task = asyncio.create_task(queue.get())
                receive_task = asyncio.create_task(websocket.receive())
                done, pending = await asyncio.wait(
                    {event_task, receive_task}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if receive_task in done:
                    message = receive_task.result()
                    if message["type"] == "websocket.disconnect":
                        return
                if event_task in done:
                    try:
                        await websocket.send_json(
                            event_task.result().model_dump(mode="json")
                        )
                    except WebSocketDisconnect:
                        return

    return app


app = create_app()
