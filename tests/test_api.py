import json

import httpx
import pytest

from telecom_telemetry.api import create_app
from telecom_telemetry.security import Role, SecurityManager

ADMIN_KEY = "admin-test-key-123456789"


def secured_app():
    security = SecurityManager.from_plaintext_keys(
        {"test-admin": (ADMIN_KEY, Role.ADMIN)}, requests_per_minute=1000
    )
    return create_app(security=security)


@pytest.mark.anyio
async def test_api_ingestion_and_queries() -> None:
    transport = httpx.ASGITransport(app=secured_app())
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-API-Key": ADMIN_KEY},
    ) as client:
        assert (await client.get("/health")).json() == {"status": "ok"}
        response = await client.post(
        "/devices", json={"device_id": "edge-001", "site": "lab", "role": "edge"}
        )
        assert response.status_code == 201
        payload = json.dumps(
            {
                "device_id": "edge-001",
                "timestamp": "2026-01-01T00:00:00+00:00",
                "cpu_pct": 92,
                "memory_pct": 70,
                "packet_loss_pct": 8,
                "latency_ms": 150,
                "interface_up": True,
                "sequence": 0,
            }
        )
        response = await client.post("/ingest", json={"protocol": "json", "payload": payload})
        assert response.status_code == 200
        assert (await client.get("/devices/edge-001/latest")).json()["cpu_pct"] == 92
        alerts = await client.get("/alerts", params={"active_only": True})
        assert len(alerts.json()) == 3


@pytest.mark.anyio
async def test_unknown_protocol_is_rejected() -> None:
    transport = httpx.ASGITransport(app=secured_app())
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-API-Key": ADMIN_KEY},
    ) as client:
        response = await client.post(
            "/ingest", json={"protocol": "proprietary", "payload": "x"}
        )
        assert response.status_code == 400


@pytest.mark.anyio
async def test_batch_statistics_and_acknowledgement() -> None:
    transport = httpx.ASGITransport(app=secured_app())
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-API-Key": ADMIN_KEY},
    ) as client:
        await client.post(
            "/devices", json={"device_id": "edge-001", "site": "lab", "role": "edge"}
        )
        values = {
            "device_id": "edge-001",
            "timestamp": "2026-01-01T00:00:00+00:00",
            "cpu_pct": 92,
            "memory_pct": 50,
            "packet_loss_pct": 0,
            "latency_ms": 20,
            "interface_up": True,
            "sequence": 0,
        }
        payload = json.dumps(values)
        response = await client.post(
            "/ingest/batch", json={"protocol": "json", "payloads": [payload, payload]}
        )
        assert response.json() == {"received": 2, "inserted": 1, "duplicates": 1}
        statistics = (await client.get("/statistics")).json()
        assert statistics["sample_count"] == 1
        alert = (await client.get("/alerts", params={"active_only": True})).json()[0]
        acknowledged = await client.post(
            f"/alerts/{alert['alert_id']}/acknowledge", json={"actor": "operator-a"}
        )
        assert acknowledged.json()["acknowledged_by"] == "operator-a"


@pytest.mark.anyio
async def test_window_and_stale_detection_endpoints() -> None:
    transport = httpx.ASGITransport(app=secured_app())
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-API-Key": ADMIN_KEY},
    ) as client:
        await client.post(
            "/devices", json={"device_id": "edge-001", "site": "lab", "role": "edge"}
        )
        payload = json.dumps(
            {
                "device_id": "edge-001",
                "timestamp": "2026-01-01T00:00:00+00:00",
                "cpu_pct": 30,
                "memory_pct": 50,
                "packet_loss_pct": 0,
                "latency_ms": 20,
                "interface_up": True,
                "sequence": 0,
            }
        )
        await client.post("/ingest", json={"protocol": "json", "payload": payload})
        window = await client.get(
            "/devices/edge-001/window",
            params={
                "since": "2026-01-01T00:00:00+00:00",
                "until": "2026-01-01T00:01:00+00:00",
            },
        )
        assert window.json()["sample_count"] == 1
        stale = await client.post(
            "/maintenance/detect-stale",
            params={"timeout_s": 60, "now": "2026-01-01T00:02:00+00:00"},
        )
        assert stale.json() == {"stale_devices": 1}
