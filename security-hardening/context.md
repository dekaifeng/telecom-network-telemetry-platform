# Hardening context

## Evidence used

- Source inspection of the FastAPI routes, async runtime, SQLite repository,
  server entry point, tests, and CI workflow.
- Phase 3 real-process flow: WebSocket connection, HTTP queued ingestion,
  SQLite persistence, event delivery, and graceful shutdown.
- Phase 4 tests and real-process smoke covering authentication, authorization,
  rate limiting, metrics, backup, and restore.
- Source collection fingerprint used during the design review:
  `de30145f6eabcc9de229df7382a5c1158de62e9ca175605e89735e4823e1e4ac`.

No vulnerability scanner, penetration test, production traffic, cloud
configuration, or immutable pre-hardening release was available. Findings are
therefore source- and test-derived, not claims about a deployed system.

## Assets and trust assumptions

The protected assets are telemetry history, alert state, device registration,
live events, credentials, and operational metadata. Synthetic telemetry is not
sensitive in this repository, but the architecture models data that would be
operationally sensitive in a real network.

The single process, its environment, host account, SQLite file, and loopback
interface are trusted. Clients, payloads, and network peers are untrusted. A
reverse proxy is not assumed and forwarded client-address headers are ignored.

## Desired invariants

- Every route except minimal liveness authenticates before accessing state.
- State-changing operations require operator or admin authority.
- Secrets never enter URLs, source control, audit messages, or metric labels.
- Queues, subscriber buffers, request budgets, and metric labels remain bounded.
- Backup and restore reject corrupt inputs and avoid partial target replacement.
- Security configuration errors prevent server startup.
