import json
import logging

import httpx
import pytest

from telecom_telemetry.api import create_app
from telecom_telemetry.observability import AuditLogger
from telecom_telemetry.security import (
    AuthenticationError,
    RateLimitError,
    Role,
    SecurityManager,
)


def test_environment_configuration_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TELEMETRY_API_KEYS", raising=False)
    with pytest.raises(RuntimeError, match="TELEMETRY_API_KEYS"):
        SecurityManager.from_environment()

    monkeypatch.setenv("TELEMETRY_API_KEYS", "not-json")
    with pytest.raises(RuntimeError, match="credential JSON"):
        SecurityManager.from_environment()


@pytest.mark.anyio
async def test_authentication_and_role_enforcement() -> None:
    security = SecurityManager.from_plaintext_keys(
        {
            "viewer": ("viewer-test-key-123456", Role.VIEWER),
            "admin": ("admin-test-key-1234567", Role.ADMIN),
        }
    )
    transport = httpx.ASGITransport(app=create_app(security=security))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/devices")).status_code == 401
        forbidden = await client.post(
            "/devices",
            headers={"X-API-Key": "viewer-test-key-123456"},
            json={"device_id": "edge-001", "site": "test", "role": "edge"},
        )
        assert forbidden.status_code == 403
        allowed = await client.post(
            "/devices",
            headers={"X-API-Key": "admin-test-key-1234567"},
            json={"device_id": "edge-001", "site": "test", "role": "edge"},
        )
        assert allowed.status_code == 201


def test_invalid_attempts_and_principal_requests_are_rate_limited() -> None:
    current = [0.0]
    security = SecurityManager.from_plaintext_keys(
        {"viewer": ("viewer-test-key-123456", Role.VIEWER)},
        requests_per_minute=1,
        invalid_attempts_per_minute=1,
        clock=lambda: current[0],
    )
    security.authenticate("viewer-test-key-123456", "client-a")
    with pytest.raises(RateLimitError):
        security.authenticate("viewer-test-key-123456", "client-a")
    with pytest.raises(AuthenticationError):
        security.authenticate("wrong", "client-b")
    with pytest.raises(RateLimitError):
        security.authenticate("wrong", "client-b")
    current[0] = 60.0
    assert security.authenticate("viewer-test-key-123456", "client-a").name == "viewer"


@pytest.mark.anyio
async def test_audit_log_is_json_and_never_contains_api_key(caplog) -> None:
    api_key = "admin-super-secret-123456"
    security = SecurityManager.from_plaintext_keys({"admin": (api_key, Role.ADMIN)})
    logger = logging.getLogger("telemetry-test-audit")
    caplog.set_level(logging.INFO, logger=logger.name)
    app = create_app(security=security, audit_logger=AuditLogger(logger))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/devices", headers={"X-API-Key": api_key})
    assert response.status_code == 200
    record = json.loads(caplog.records[-1].message)
    assert record["principal"] == "admin"
    assert record["route"] == "/devices"
    assert api_key not in caplog.text


@pytest.mark.anyio
async def test_prometheus_metrics_have_bounded_route_labels() -> None:
    key = "viewer-test-key-123456"
    security = SecurityManager.from_plaintext_keys({"viewer": (key, Role.VIEWER)})
    transport = httpx.ASGITransport(app=create_app(security=security))
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers={"X-API-Key": key}
    ) as client:
        await client.get("/devices/unknown/latest")
        metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    assert 'route="/devices/{device_id}/latest"' in metrics.text
    assert "telemetry_ingestion_queue_size" in metrics.text
    assert "unknown" not in metrics.text
