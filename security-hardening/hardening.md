# Security hardening portfolio

## Decision

The selected implementation is **application API keys with role-based access
control**. It is the smallest control that closes the previously open API while
remaining self-contained and reproducible for this portfolio. It is paired with
per-principal rate limits, invalid-attempt throttling, structured audit records,
protected Prometheus metrics, and checked SQLite backup/restore.

## Options

| Option | Security value | Complexity | Operational burden | Migration risk | Performance | Residual risk |
|---|---|---|---|---|---|---|
| Deployment boundary only | Network exposure is reduced | Low | Proxy/firewall ownership | Low | Minimal | Any peer inside boundary is trusted |
| Application API key + RBAC (selected) | Authenticates every non-health route and limits writes | Medium | Key issue/rotation and restart | Low | One digest scan and token-bucket check per request | Bearer replay, process-local revocation/limits |
| External OIDC gateway | Central identity, short-lived tokens, policy integration | High | Identity provider, gateway, TLS, JWKS, on-call | Medium/high | Gateway and token verification overhead | IdP/gateway availability and policy mistakes |

## Evidence and artifacts

- [Context and desired invariants](context.md)
- [Detailed proposal](proposals/centralize-service-access.md)
- [Selected implementation plan](implementation/application-api-key-rbac.md)
- [Security and recovery runbook](../docs/security.md)
- Diagrams in [`diagrams/`](diagrams/)

The implementation was selected for this single-process prototype, not as a
recommendation for a carrier deployment. An external identity gateway is the
preferred evolution if human identities, multiple services, tenant boundaries,
or horizontally scaled rate limits enter scope.

## Residual risk

Keys are long-lived bearer credentials and can be replayed. Plaintext values
exist in the process environment. Key rotation, revocation, and quotas require
restarting each process. TLS, tenant isolation, immutable audit retention,
distributed enforcement, and disaster-recovery objectives remain external or
undefined. These limitations are explicit release constraints.
