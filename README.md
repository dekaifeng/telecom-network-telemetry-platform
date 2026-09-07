# Telecom Network Telemetry Platform

Ingest synthetic telemetry, persist device history, and inspect alert lifecycles.
[Run locally](#run) · [delivery and recovery](docs/realtime.md) ·
[API architecture](docs/architecture.md).

## Project timeline and provenance

| Milestone | Date | Scope |
|---|---|---|
| Engineering experience | Jul–Sep 2024 | During my R&D internship, I worked on telecom network-management modules, API/data exchange, and communication-protocol simulation. |
| Public implementation and extension | Aug 2026 | I independently designed and built this synthetic telemetry backend as a companion implementation, separate from the digital-twin study. |

The repository builds on my internship experience while keeping the public implementation independent: it contains no employer code, data, API schemas, topology, credentials, endpoints, or other proprietary IP.

A public engineering implementation of a small telecom network-management
backend, built from my earlier internship experience. It ingests synthetic
device telemetry through protocol adapters,
normalizes heterogeneous payloads, stores the latest state and history, applies
deterministic alert rules, and exposes the results through a FastAPI REST API.

> **My contribution and data boundary:** I implemented the protocol adapters,
> normalized domain models, alert lifecycle, SQLite persistence, asynchronous
> ingestion, WebSocket updates, RBAC and rate limiting, observability,
> backup/restore tooling, tests, and benchmarks. All devices, measurements,
> protocols, thresholds, and incident scenarios are fabricated.

## Scope

- Typed device, telemetry, and alert domain models.
- JSON and key-value protocol adapters with explicit validation failures.
- Thread-safe in-memory repository and idempotent sample ingestion.
- Threshold and stale-device alerts with stable lifecycle state.
- REST endpoints for health, devices, latest samples, history, and alerts.
- Deterministic synthetic demo, unit/API tests, and GitHub Actions.
- SQLite persistence behind a repository interface, transactional batch
  insertion, duplicate suppression, and indexed history queries.
- Alert acknowledgement, platform statistics, and batch-ingestion endpoints.
- Evidence-led performance profiling and a reproducible synthetic benchmark.
- A bounded asynchronous ingestion queue with explicit backpressure, isolated
  job failures, graceful drain, and runtime counters.
- WebSocket live events, stale-device alerts, and SQLite time-window metrics.
- Fail-closed API-key authentication, viewer/operator/admin RBAC, and bounded
  per-principal and invalid-attempt rate limits.
- JSON audit records, low-cardinality Prometheus metrics, and checked SQLite
  online backup and atomic restore commands.

## Phase 2 result

The persistent benchmark ingested 10,000 samples from 25 synthetic devices in
0.95 seconds, approximately **10,559 samples/s** on the development machine.
The initial implementation achieved 220 samples/s. Profiling identified SQLite
transaction synchronization as the dominant cost; WAL and
`synchronous=NORMAL` improved measured throughput by **47.9x** while retaining
all samples and 75 generated alert records.

This is a machine-specific engineering comparison, not a production capacity
or availability claim. The raw values, failed alert-index-only hypothesis, and
durability trade-off are documented in [the performance note](docs/performance.md).
The component boundaries are described in [the architecture note](docs/architecture.md).

## Phase 3 real-time path

The persistent server now accepts queued ingestion at `/ingest/async`, exposes
queue counters at `/runtime/statistics`, and streams typed events from
`/events/ws`. Queue capacity is bounded; overload produces HTTP 429. Slow
WebSocket subscribers drop their oldest buffered event and increment an
explicit loss counter rather than growing memory without limit.

The persistent server now journals accepted jobs in SQLite before returning
HTTP 202. Responses include `job_id` and `persistent`; query
`GET /ingestion/jobs/{job_id}` for pending/running/processed/duplicate/failed.
Pending and interrupted jobs replay on restart with sample-key deduplication.
The latest 1,000 terminal receipts are retained. WebSocket events remain live
notifications and are not a durable event stream.

A deterministic scenario processes 30 valid samples while isolating one
duplicate and one malformed payload, then identifies exactly one stale device.
All 33 expected live events arrive without subscriber loss. See the
[real-time design and delivery limits](docs/realtime.md).

## Phase 4 security and operations

Every route except `/health` now requires an `X-API-Key`. Viewer credentials
can read state and metrics, operators can ingest and manage alerts, and admins
can also register devices. Missing or invalid configuration stops the
persistent server instead of starting an open API. Request and invalid-key
budgets are enforced in memory; saturation returns HTTP 429.

Audit records contain the request ID, authenticated principal, route template,
status, and duration without recording request bodies, query strings, or API
keys. `/metrics` exposes bounded-label Prometheus text to authenticated
viewers. SQLite backup uses the online backup API and verifies integrity;
restore verifies a temporary database before atomically replacing the target.
See [the security and recovery runbook](docs/security.md) and the
[security-hardening notes](security-hardening/hardening.md) for trust assumptions,
alternatives, and residual risk.

## Run

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
pytest -q
telemetry-demo
telemetry-realtime-demo
```

Start the persistent API with high-entropy keys supplied at runtime:

```bash
export TELEMETRY_API_KEYS='[
  {"name":"local-admin","key":"replace-with-a-random-secret-at-least-16-characters","role":"admin"},
  {"name":"dashboard","key":"replace-with-another-random-secret-at-least-16-characters","role":"viewer"}
]'
export TELEMETRY_REQUESTS_PER_MINUTE=120
export TELEMETRY_INVALID_ATTEMPTS_PER_MINUTE=10
telemetry-server --database telemetry.db --host 127.0.0.1
```

The API is then available at `http://127.0.0.1:8000`. Send the key in the
`X-API-Key` header; do not put credentials in URLs. WebSocket clients must be
able to set that header. For example:

```bash
curl -H 'X-API-Key: replace-with-another-random-secret-at-least-16-characters' \
  http://127.0.0.1:8000/devices
telemetry-backup telemetry.db backups/telemetry.db
telemetry-restore backups/telemetry.db restored.db
```

## Data and security boundary

This public implementation contains only fabricated devices, measurements, protocols,
thresholds, and incident scenarios. It does not include employer code, API
schemas, credentials, topology, addresses, customer data, or operational
telecom information. The service is an engineering prototype, not a
carrier-grade NMS, production security monitor, or high-availability system.
API keys are bearer secrets, revocation and rate limits are process-local, TLS
is not terminated by this application, and there is no tenant isolation or
external identity provider. Keep it bound to loopback unless a trusted TLS
reverse proxy and appropriate network controls are added.
