# Telecom Network Telemetry Platform

A FastAPI and SQLite backend for ingesting network device telemetry, normalizing heterogeneous payloads, evaluating threshold and stale-device alerts, and streaming live state over REST and WebSockets.

## Overview

```text
JSON / key-value payload
        │
        ▼
Protocol adapters ──► TelemetryService ──► Repository (SQLite / in-memory)
                           │                      │
                           ▼                      ▼
                    Alert rule engine       FastAPI REST + WebSocket API
                           │
                           ▼
             Async queue + EventBus fan-out
```

- **Protocol adapters** (`src/telecom_telemetry/adapters.py`): parse JSON and semicolon-delimited `key=value` payloads into validated, UTC-normalized `TelemetrySample` models, rejecting malformed inputs before any state change.
- **Persistence** (`src/telecom_telemetry/sqlite_repository.py`, `repository.py`): repository protocol with an in-memory backend for unit tests and a SQLite backend using `(device_id, sequence)` primary keys for idempotent ingestion, transactional batch inserts, indexed history/window queries, and WAL mode.
- **Alert lifecycle** (`src/telecom_telemetry/rules.py`, `service.py`): opens, updates, acknowledges, and resolves threshold alerts (`interface_down`, `packet_loss`, `cpu_high`, `latency_high`) and stale-device alerts (`device_stale`) while preserving acknowledgement metadata across continued violations.
- **Async ingestion & live events** (`src/telecom_telemetry/runtime.py`): bounded `asyncio.Queue` (`/ingest/async`) that returns HTTP 429 under saturation, isolates malformed jobs without stopping workers, and fans out typed events over `/events/ws`. Slow WebSocket subscribers drop their oldest buffered event and increment an explicit drop counter.
- **Security & operations** (`src/telecom_telemetry/security.py`, `observability.py`, `backup.py`): fail-closed `X-API-Key` authentication (SHA-256 digests, constant-time comparison), `viewer` / `operator` / `admin` RBAC, process-local token-bucket rate limits, JSON audit logging without secrets or request bodies, SQLite dead-letter queue (`dead_letter_events` + `GET /api/v1/dlq`) for malformed payloads, Prometheus `/metrics` (`text/plain; version=0.0.4`) with ingest latency histograms and slow-consumer drop counters, and verified online SQLite backup/restore commands.

## Benchmark Results

Running `telemetry-benchmark` across 25 devices and 10,000 JSON samples (batch size 250) on a local Ubuntu 22.04 machine:

| SQLite configuration | Throughput | Elapsed |
|---|---:|---:|
| Default journal + `synchronous=FULL` | 220 samples/s | 45.40 s |
| Active-alert index only | 161 samples/s | 62.05 s |
| Active-alert index + WAL / `synchronous=NORMAL` | **10,559 samples/s** | **0.95 s** |

Profiling with `cProfile` showed SQLite transaction commits taking ~83% of runtime. Enabling WAL mode with `synchronous=NORMAL` improved ingestion throughput by **47.9x** while preserving all 10,000 samples and 75 generated alert records. Raw benchmark artifacts are stored in `results/` and discussed in [docs/performance.md](docs/performance.md).

In the real-time demo (`telemetry-realtime-demo`), 30 valid samples, 1 duplicate, and 1 malformed payload are processed across 3 devices, 1 stale device is flagged, and all 33 expected events are delivered with zero subscriber drops.

### Observability, DLQ & Burst-Latency Benchmark

Running `python -m telecom_telemetry.chaos_benchmark` against the full FastAPI + SQLite WAL stack across 20 devices exercises steady load, a 5x concurrent burst with a slow WebSocket consumer (`subscriber_capacity=16`), and a fault-injected 5x burst with 15% malformed payloads:

| Workload | Throughput | P50 (ms) | P95 (ms) | P99 (ms) | DLQ Captured | Slow-Consumer Drops |
|---|---:|---:|---:|---:|---:|---:|
| Steady (1x, 300 req) | 370.3 req/s | 2.64 | 3.29 | 3.62 | 0 | 0 |
| Burst (5x, 1,500 req) | 484.5 req/s | 7.44 | 10.56 | 23.11 | 0 | 467 |
| Burst (5x) + 15% Faults | 532.2 req/s | 6.83 | 9.73 | 21.20 | 215 | 252 |

All 215 malformed payloads in the fault-injected burst were captured in SQLite `dead_letter_events` (verified identically across `GET /api/v1/dlq` and `telemetry_dlq_events_total` at `GET /metrics`) without degrading healthy ingest latency, while slow-consumer backpressure dropped overflowed events instead of stalling ingestion.

![Burst latency percentiles and empirical CDF with DLQ and backpressure counts](results/burst_latency_observability.png)

## Quick Start

### Install and test

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
pytest -q
```

### Run the local demos and benchmark

```bash
telemetry-demo
telemetry-realtime-demo
telemetry-benchmark --devices 25 --samples 10000 --batch-size 250
python -m telecom_telemetry.chaos_benchmark
```

### Run the persistent API server

The server requires `TELEMETRY_API_KEYS` (JSON array of unique principals with keys of at least 16 characters) and refuses to start if credentials are missing or invalid:

```bash
export TELEMETRY_API_KEYS='[
  {"name":"local-admin","key":"replace-with-a-random-secret-at-least-16-characters","role":"admin"},
  {"name":"dashboard","key":"replace-with-another-random-secret-at-least-16-characters","role":"viewer"}
]'
export TELEMETRY_REQUESTS_PER_MINUTE=120
export TELEMETRY_INVALID_ATTEMPTS_PER_MINUTE=10

telemetry-server --database telemetry.db --host 127.0.0.1 --port 8000
```

Pass the key in the `X-API-Key` header for all routes other than `/health` (including WebSocket handshakes on `/events/ws`):

```bash
curl -H 'X-API-Key: replace-with-another-random-secret-at-least-16-characters' \
  http://127.0.0.1:8000/devices
```

### Online backup and restore

```bash
telemetry-backup --database telemetry.db --output backups/telemetry.db
telemetry-restore --backup backups/telemetry.db --output restored.db
```

Both commands run SQLite `PRAGMA integrity_check`, refuse to overwrite an existing destination, and write through a temporary file before atomically moving into place.

## Documentation

- [docs/architecture.md](docs/architecture.md) — component boundaries, SQLite schema/WAL tradeoffs, and alert lifecycle
- [docs/performance.md](docs/performance.md) — profiling breakdown and benchmark methodology
- [docs/realtime.md](docs/realtime.md) — async queue backpressure, WebSocket fan-out, stale detection, and time-window queries
- [docs/security.md](docs/security.md) — credential configuration, RBAC matrix, audit/metrics, and backup/restore runbook
- [security-hardening/hardening.md](security-hardening/hardening.md) — security design options and residual risk

## Limitations

- Single-process architecture: the async queue, WebSocket event bus, and rate-limit buckets are process-local and reset on restart.
- No TLS termination, OIDC/SSO integration, distributed quotas, or multi-tenant isolation; bind to `127.0.0.1` unless placed behind a TLS reverse proxy and network controls.
- All demo scenarios, devices, and benchmark datasets are synthetic.
