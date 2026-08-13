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
alert queries, and transactions for batch insertion. WAL mode permits readers
while a writer commits. `synchronous=NORMAL` avoids a sync operation on every
transaction; it preserves database consistency but can lose the latest WAL
transactions after operating-system or power failure. Carrier-grade durability
would require explicit storage, replication, backup, and recovery objectives.

The alert lifecycle supports opening, continuing, acknowledging, and resolving
an incident. An in-process active-alert index removes repeated full repository
scans while preserving acknowledgement metadata during continued violations.

Phase 3 adds a bounded asynchronous queue before the same application service
and a bounded event fan-out after it. REST state remains authoritative; the
WebSocket stream is intentionally ephemeral. Offline detection and SQLite
time-window aggregation are described in [the real-time note](realtime.md).

The project remains a single-process prototype. It has no authentication,
authorization, TLS termination, distributed queue, multi-writer coordination,
retention policy, horizontal scaling, or production observability backend.
