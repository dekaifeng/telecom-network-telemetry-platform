# Centralize service access

## Scope and evidence

This proposal covers the FastAPI HTTP and WebSocket boundary, in-process
authorization and throttling, audit/metric exposure, and SQLite recovery. It is
based on the evidence catalogued in [`../context.md`](../context.md). It does
not claim network, host, container, cloud, or production-data assessment.

## Security objectives

Authenticate all state access, restrict mutations by role, make abuse bounded
and observable, keep credentials out of telemetry, and make recovery reject
corrupt or partial databases. Preserve the current domain service and
repository interfaces so the control boundary remains reviewable.

## Threat and abuse cases

- An unauthenticated peer reads telemetry, registers devices, or acknowledges
  alerts.
- A read-only integration uses a write endpoint.
- Repeated invalid credentials or high request volume consume process capacity.
- A request path or log line leaks a credential or creates unbounded metric
  cardinality from attacker-controlled device IDs.
- A copied or damaged SQLite file is accepted as a recovery point.

Denial of service at the socket, host, or distributed-network layer remains
outside application control. A stolen valid bearer key remains usable until it
is removed and every process is restarted.

## Options considered

### Deployment boundary only

Keep the application unauthenticated behind loopback, firewall, and a trusted
proxy. This is simple and fast, but a proxy bypass or any trusted-network peer
receives full authority. It also leaves route-level identity absent from audit
records.

### Application API key and RBAC

Hash configured random keys at startup, authenticate a header on every
non-health route, and map named principals to viewer/operator/admin roles. Add
process-local token buckets and route-template metrics. This is the selected
balance for a portable, single-process demonstration.

### External OIDC gateway

Move identity, short-lived token validation, and policy to a TLS gateway backed
by an identity provider. This offers a better multi-service and human-identity
model, but requires infrastructure and failure handling that this standalone
repository cannot reproduce honestly.

## Recommended design

Implement the application option now, continue binding to loopback, and treat a
trusted TLS proxy as a deployment requirement rather than simulated code. Store
only key digests after startup, use constant-time comparisons, fail closed on
missing configuration, and never trust forwarded client addresses by default.
Authorize endpoint groups with an explicit minimum-role dependency. Protect
HTTP metrics and the WebSocket handshake with the same control.

## Trust boundaries

The client-to-FastAPI transition is the primary untrusted boundary. Once a
principal is authenticated and authorized, the domain service and SQLite
repository operate inside the trusted process. Environment configuration and
the database file are host-trusted inputs; deployment must restrict their
read/write permissions. See the before/after diagrams in [`../diagrams`](../diagrams).

## Operational design

Generate high-entropy keys outside the repository, inject them through a
service manager or secret store, and restart all workers to rotate or revoke.
Export JSON audit messages and Prometheus metrics to externally protected
systems. Keep the built-in limit conservative and add proxy/network limits for
untrusted deployments. Run checked online backups, keep multiple recovery
points outside the application host, and rehearse restore to a new path.

## Validation plan

- Unit/API tests: missing and malformed configuration, valid role matrix,
  missing/invalid credentials, per-principal and invalid-attempt budgets.
- Leakage controls: assert audit records are valid JSON and contain no supplied
  key; assert metrics use route templates rather than device IDs.
- Recovery controls: restore an online backup and compare representative state;
  reject overwrite and corrupt inputs.
- Real-process smoke: authenticated HTTP ingestion reaches an authenticated
  WebSocket client, `/metrics` is readable, and restored data is queryable.
- Full regression: lint, Python suite, deterministic results, and Git diff
  hygiene. Separately disclose that HTTP security overhead is not benchmarked.

## Rollout and rollback

Deploy new credentials to clients before starting the hardened server, then
start one loopback instance and verify 401/403/429 behavior, authorized reads,
WebSocket delivery, audit output, and metrics. Roll back by stopping the new
process and restarting the prior artifact behind the existing trusted network
boundary; never disable authentication on a network-exposed instance. Preserve
the pre-rollout database and a verified online backup.

## Residual risk

Bearer replay, environment disclosure, process-local quotas and revocation,
non-immutable audit logs, lack of TLS termination, and absent tenant isolation
remain. Moving beyond a local portfolio deployment should trigger the OIDC
gateway option and a separate deployment threat model.
