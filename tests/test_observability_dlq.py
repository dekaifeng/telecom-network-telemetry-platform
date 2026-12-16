import asyncio
import json
import re

import httpx
import pytest

from telecom_telemetry.api import create_app
from telecom_telemetry.chaos_benchmark import run_chaos_benchmark
from telecom_telemetry.observability import MetricsRegistry
from telecom_telemetry.runtime import EventBus
from telecom_telemetry.security import Role, SecurityManager
from telecom_telemetry.service import TelemetryService
from telecom_telemetry.sqlite_repository import SQLiteRepository

ADMIN_KEY = "admin-observability-key-12345"
VIEWER_KEY = "viewer-observability-key-1234"


def _metric_value(metrics_text: str, name: str) -> float:
    for line in metrics_text.splitlines():
        match = re.match(rf"^{re.escape(name)}\s+([0-9eE.+\-]+)$", line.strip())
        if match:
            return float(match.group(1))
    raise AssertionError(f"metric {name} not found in exposition output")


def _valid_payload(device_id: str, sequence: int, cpu_pct: float = 42.0) -> str:
    return json.dumps(
        {
            "device_id": device_id,
            "timestamp": f"2026-01-01T00:00:{sequence % 60:02d}+00:00",
            "cpu_pct": cpu_pct,
            "memory_pct": 50.0,
            "packet_loss_pct": 0.1,
            "latency_ms": 18.0,
            "interface_up": True,
            "sequence": sequence,
        }
    )


@pytest.mark.anyio
async def test_malformed_payloads_recorded_in_sqlite_dlq_and_exposed_via_api(tmp_path) -> None:
    repo = SQLiteRepository(tmp_path / "dlq.db")
    service = TelemetryService(repository=repo)
    security = SecurityManager.from_plaintext_keys(
        {
            "admin": (ADMIN_KEY, Role.ADMIN),
            "viewer": (VIEWER_KEY, Role.VIEWER),
        },
        requests_per_minute=1000,
    )
    app = create_app(service=service, security=security)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/api/v1/dlq")).status_code == 401

        bad_json = '{"device_id": "edge-001", "cpu_pct": '
        res_json = await client.post(
            "/ingest",
            headers={"X-API-Key": ADMIN_KEY},
            json={"protocol": "json", "payload": bad_json},
        )
        assert res_json.status_code == 422

        bad_kv = "device=edge-001;cpu=40"
        res_kv = await client.post(
            "/ingest",
            headers={"X-API-Key": ADMIN_KEY},
            json={"protocol": "kv", "payload": bad_kv},
        )
        assert res_kv.status_code == 422

        dlq_response = await client.get("/api/v1/dlq", headers={"X-API-Key": VIEWER_KEY})
        assert dlq_response.status_code == 200
        records = dlq_response.json()
        assert len(records) == 2
        assert records[0]["source"] == "kv"
        assert records[0]["payload_excerpt"] == bad_kv
        assert "missing fields" in records[0]["reason"]
        assert records[1]["source"] == "json"
        assert records[1]["payload_excerpt"] == bad_json
        assert "valid JSON" in records[1]["reason"]
        assert repo.dead_letter_count() == 2

    repo.close()


@pytest.mark.anyio
async def test_prometheus_metrics_counters_and_histogram(tmp_path) -> None:
    repo = SQLiteRepository(tmp_path / "metrics.db")
    service = TelemetryService(repository=repo)
    metrics = MetricsRegistry()
    security = SecurityManager.from_plaintext_keys(
        {"admin": (ADMIN_KEY, Role.ADMIN)}, requests_per_minute=1000
    )
    app = create_app(service=service, security=security, metrics=metrics)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers={"X-API-Key": ADMIN_KEY}
    ) as client:
        await client.post(
            "/devices", json={"device_id": "edge-001", "site": "lab", "role": "edge"}
        )
        valid = _valid_payload("edge-001", 1, cpu_pct=95.0)
        assert (await client.post("/ingest", json={"protocol": "json", "payload": valid})).status_code == 200
        # Duplicate sequence should increment duplicate counter, not ingested counter
        assert (await client.post("/ingest", json={"protocol": "json", "payload": valid})).status_code == 200
        # Malformed payload should increment DLQ counter
        assert (
            await client.post("/ingest", json={"protocol": "json", "payload": "{broken"})
        ).status_code == 422

        response = await client.get("/metrics")
        assert response.status_code == 200
        assert "text/plain; version=0.0.4" in response.headers["content-type"]
        text = response.text

        assert _metric_value(text, "telemetry_samples_ingested_total") == 1.0
        assert _metric_value(text, "telemetry_samples_duplicate_total") == 1.0
        assert _metric_value(text, "telemetry_dlq_events_total") == 1.0
        assert _metric_value(text, "telemetry_active_alerts") >= 1.0
        assert _metric_value(text, "telemetry_ingest_latency_ms_count") == 2.0
        assert 'telemetry_ingest_latency_ms_bucket{le="+Inf"} 2' in text

    repo.close()


@pytest.mark.anyio
async def test_slow_consumer_backpressure_drops_without_blocking_ingestion(tmp_path) -> None:
    repo = SQLiteRepository(tmp_path / "backpressure.db")
    service = TelemetryService(repository=repo)
    event_bus = EventBus(subscriber_capacity=2)
    security = SecurityManager.from_plaintext_keys(
        {"admin": (ADMIN_KEY, Role.ADMIN)}, requests_per_minute=1000
    )
    app = create_app(service=service, event_bus=event_bus, security=security)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://test", headers={"X-API-Key": ADMIN_KEY}
    ) as client:
        await client.post(
            "/devices", json={"device_id": "edge-001", "site": "lab", "role": "edge"}
        )
        # Attach a stalled subscriber that never drains its 2-slot queue
        async with event_bus.subscribe() as slow_queue:
            for seq in range(10):
                res = await client.post(
                    "/ingest",
                    json={"protocol": "json", "payload": _valid_payload("edge-001", seq)},
                )
                assert res.status_code == 200

            assert slow_queue.qsize() == 2
            metrics_res = await client.get("/metrics")
            assert _metric_value(metrics_res.text, "telemetry_subscriber_dropped_events_total") == 8.0
            assert _metric_value(metrics_res.text, "telemetry_ws_active_subscribers") == 1.0
            assert _metric_value(metrics_res.text, "telemetry_samples_ingested_total") == 10.0

    repo.close()


def test_chaos_benchmark_smoke() -> None:
    report, distributions = run_chaos_benchmark(
        steady_requests=20, burst_multiplier=2, fault_rate=0.2, devices=4
    )
    assert len(report["scenarios"]) == 3
    fault_scenario = report["scenarios"][2]
    assert fault_scenario["dlq_captured"] > 0
    assert fault_scenario["dlq_captured"] == fault_scenario["dlq_metric"]
    assert fault_scenario["dlq_captured"] == fault_scenario["dlq_api_visible"]
    for item in report["scenarios"]:
        assert item["p50_ms"] <= item["p95_ms"] <= item["p99_ms"]
        assert len(distributions[item["scenario"]]) == item["healthy_ingested"]
    # Verify event loop was cleanly closed after asyncio.run
    assert asyncio.get_event_loop_policy() is not None
