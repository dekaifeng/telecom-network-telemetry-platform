# Real-time ingestion and event delivery

Asynchronous ingestion puts a bounded `asyncio.Queue` in front of the
synchronous application service. One worker is the default so accepted jobs
preserve submission order; the worker executes validation and SQLite work in a
thread, isolates malformed jobs, and continues with later input. Queue
saturation returns HTTP 429 rather than allowing unbounded memory growth.

Every successful sample, ignored duplicate, isolated ingestion error, alert
acknowledgement, and detected stale device becomes a typed platform event.
`EventBus` fans events out to independent bounded subscriber queues. A slow
subscriber drops its oldest buffered event, and the drop counter makes that
loss explicit. This prototype provides live state, not durable event replay;
clients must query REST state again after a disconnect.

`/events/ws` concurrently waits for platform events and WebSocket disconnect
frames. This detail is required for graceful Uvicorn shutdown when no new event
arrives after a client leaves. A real-process smoke test verifies the sequence:

```text
WebSocket connect -> HTTP /ingest/async -> worker -> SQLite -> live event
```

## Offline and window semantics

`POST /maintenance/detect-stale` compares a timezone-aware evaluation time to
each device's latest stored sample. A stable `device_stale` alert is opened or
updated after the configured timeout and is resolved by a later sample. Devices
that have never sent telemetry are skipped because this model has no persisted
registration heartbeat deadline.

`GET /devices/{id}/window` returns count, mean CPU, mean latency, maximum packet
loss, and interface availability for an explicit inclusive UTC time range.
SQLite performs the aggregate directly rather than loading the full history.

The deterministic demo submits 30 valid samples, one duplicate, and one
malformed payload across three devices. It processes all valid data, isolates
the malformed item without stopping the worker, detects exactly one stale
device, and loses no subscriber events.

## Limits

- The queue and event bus are process-local and disappear on restart.
- There is no Kafka, MQTT broker, durable replay, consumer offset, or delivery
  acknowledgement.
- Multiple Uvicorn workers would create independent queues and subscriber sets.
- API-key authentication, role checks, and process-local rate limits protect
  the application routes, including the WebSocket handshake. TLS termination,
  tenant isolation, distributed quotas, and durable identity/revocation are
  not implemented.
- Device clocks are assumed trustworthy after timezone normalization; clock
  skew and late/out-of-order event-time watermarks are not handled.
