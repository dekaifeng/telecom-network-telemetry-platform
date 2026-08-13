# Application API key and RBAC implementation

## Selected controls

1. Parse unique named credentials and roles from `TELEMETRY_API_KEYS`; abort on
   missing, malformed, short, duplicate, or invalid entries.
2. Retain only SHA-256 key digests and compare with `secrets.compare_digest`.
3. Authenticate every HTTP and WebSocket route except `/health`.
4. Enforce viewer, operator, and admin minimum roles at route definitions.
5. Apply independent token buckets to authenticated principals and invalid
   attempts by direct client address; return 429 with `Retry-After` for HTTP.
6. Emit request audit JSON without bodies, query strings, or key values.
7. Expose authenticated Prometheus metrics using route templates as labels.
8. Use SQLite online backup, integrity checks, a verified temporary restore,
   and atomic target replacement.

## Implementation map

- `src/telecom_telemetry/security.py`: credentials, roles, and token buckets.
- `src/telecom_telemetry/api.py`: route dependencies, error mapping, audit
  middleware, metrics, and WebSocket policy.
- `src/telecom_telemetry/observability.py`: bounded-label metrics and JSON audit.
- `src/telecom_telemetry/backup.py`: checked backup and restore commands.
- `src/telecom_telemetry/server.py`: fail-closed environment configuration.
- `tests/test_security.py` and `tests/test_backup.py`: control verification.

## Verification gates

- `ruff check .`
- `pytest -q`
- real Uvicorn HTTP-to-WebSocket smoke with configured roles
- unauthorized 401, insufficient-role 403, and rate-limit 429 assertions
- metrics label and audit-secret leakage assertions
- backup/restore state equivalence and corrupt-input rejection
- `git diff --check` and staged-file audit

## Rollback boundary

This implementation does not migrate the database schema. Rollback is a process
replacement using the unchanged SQLite data and a verified backup. Client keys
must remain secret during rollback; reverting to an open service is allowed
only behind the previously trusted loopback/network boundary.

## Deferred work

TLS termination, OIDC, short-lived tokens, distributed rate limits and
revocation, secret-manager integration, tenant policy, immutable audit storage,
encrypted backups, retention automation, and formal RPO/RTO are explicitly
deferred.
