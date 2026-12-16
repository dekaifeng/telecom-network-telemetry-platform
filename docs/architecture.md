# Architecture

```text
synthetic payload
      |
      v
protocol adapter --> validated TelemetrySample
      |                       |
      |                       v
      |                alert rule engine
      |                       |
      v                       v
TelemetryService ------ Repository interface
                              |
                    +---------+---------+
                    |                   |
              in-memory tests      SQLite runtime
                                        |
                                  FastAPI queries
```

The JSON and key-value adapters reject malformed or incomplete payloads before
state changes. `TelemetryService` checks device registration, performs
idempotent single or batch insertion, and applies deterministic alert rules.
The repository protocol keeps API and rule code independent of persistence.

SQLite uses primary keys `(device_id, sequence)` for duplicate suppression,
foreign keys for referential integrity, indexes for latest/history and active
alert queries, and transactions for batch insertion. WAL mode permits concurrent readers while a writer commits. `synchronous=NORMAL`
avoids an fsync on every transaction; it preserves database consistency but can
lose the most recent WAL transactions after an OS crash or power failure.

The alert lifecycle supports opening, continuing, acknowledging, and resolving
an incident. An in-process active-alert index removes repeated full repository
scans while preserving acknowledgement metadata during continued violations.

For asynchronous ingestion, a bounded `asyncio.Queue` sits in front of
`TelemetryService`, and a bounded `EventBus` fans out typed events after
persistence. REST state remains authoritative; the WebSocket stream is
ephemeral. Offline detection and SQLite time-window aggregation are described
in [realtime.md](realtime.md).

This is a single-process service. API-key authentication, role checks, and
process-local rate limits are enforced at the FastAPI boundary (see
[security.md](security.md)), while TLS termination, distributed queues,
multi-writer coordination, retention policies, and horizontal scaling are out
of scope.
