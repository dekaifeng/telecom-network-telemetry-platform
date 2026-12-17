# Security and recovery runbook

## Credential configuration

The persistent server fails closed unless `TELEMETRY_API_KEYS` contains a JSON
array of unique credentials. Each entry has `name`, `key`, and `role`; supported
roles are `viewer`, `operator`, and `admin`. Keys must be random bearer secrets
of at least 16 characters. The service stores only SHA-256 digests after startup
and compares them in constant time, but the original values remain visible to
the process environment. Use a service manager or secret store in a real
deployment and rotate by replacing the environment and restarting the process.

`TELEMETRY_REQUESTS_PER_MINUTE` controls each authenticated principal's token
bucket. `TELEMETRY_INVALID_ATTEMPTS_PER_MINUTE` controls a separate bucket per
client address. The application deliberately ignores `X-Forwarded-For`; only
enable proxy-derived client identity after configuring a trusted proxy chain.
Limits and revocation are process-local and reset on restart.

## Access matrix

| Capability | Viewer | Operator | Admin |
|---|---:|---:|---:|
| Read devices, samples, alerts, statistics, metrics | Yes | Yes | Yes |
| Subscribe to WebSocket events | Yes | Yes | Yes |
| Ingest samples and run stale detection | No | Yes | Yes |
| Acknowledge alerts | No | Yes | Yes |
| Register devices | No | No | Yes |

`/health` is intentionally public and returns only a static liveness response.
All other HTTP and WebSocket routes require `X-API-Key`. Do not put keys in
URLs, payloads, source control, or command history.

## Audit and metrics

Every HTTP request emits a JSON record with request ID, principal, method,
matched route template, status, and duration. Bodies, query strings, and key
values are excluded. `/metrics` requires viewer access and uses route templates
instead of device IDs to keep label cardinality bounded. Forward logs and scrape
metrics with external retention and access controls if persistence is needed.

## Backup and restore

Create a consistent online backup while the server is running:

```bash
telemetry-backup --database telemetry.db --output backups/telemetry-$(date +%F).db
```

The command refuses to overwrite an existing destination and runs SQLite
`integrity_check` on the result. Restore to a stopped service and a new target:

```bash
telemetry-restore --backup backups/telemetry-2026-08-14.db --output restored.db
```

Restore first verifies the source, copies it to a temporary file, verifies that
copy, and atomically replaces the requested target. It refuses to overwrite an
existing target. After restore, start the server against the restored path and
check `/health`, representative latest samples, alert counts, and application
logs before switching traffic. Keep an untouched backup until validation ends.

## Deployment boundary and incident response

Bind to `127.0.0.1` by default. This application does not terminate TLS; an
internet or shared-network deployment needs a trusted TLS reverse proxy,
network allow-listing, secret injection, external log retention, and backup
retention. Suspected key exposure requires removing the key from configuration,
restarting every process, reviewing audit records, and issuing a new random key.
Because bearer credentials can be replayed and audit logs are not immutable,
this control set is not suitable for carrier or multi-tenant production use.
