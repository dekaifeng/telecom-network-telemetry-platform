import httpx
import pytest
from test_api import ADMIN_KEY, secured_app
from test_runtime import _payload


@pytest.mark.anyio
async def test_api_returns_receipt_and_protects_status_lookup():
    app = secured_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/ingest/async",
            headers={"X-API-Key": ADMIN_KEY},
            json={"protocol": "json", "payload": "not-json"},
        )
        assert response.status_code == 202
        receipt = response.json()
        assert receipt["persistent"] is False
        await app.state.runtime.drain()
        path = "/ingestion/jobs/" + receipt["job_id"]
        assert (await client.get(path)).status_code == 401
        result = await client.get(path, headers={"X-API-Key": ADMIN_KEY})
        assert result.json()["status"] == "failed"
        assert "payload" not in result.json()
    await app.state.runtime.stop()


from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.jobs import JobJournal
from telecom_telemetry.models import Device
from telecom_telemetry.runtime import AsyncIngestionRuntime, EventBus
from telecom_telemetry.service import TelemetryService
from telecom_telemetry.sqlite_repository import SQLiteRepository


@pytest.mark.anyio
async def test_reopen_recovers_accepted_job_and_deduplicates_commit_before_receipt(tmp_path):
    database = tmp_path / "recovery.db"
    repository = SQLiteRepository(database)
    service = TelemetryService(repository=repository)
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    journal = JobJournal(database)
    first = journal.enqueue("json", _payload(1), 3)
    second = journal.enqueue("json", _payload(2), 3)
    journal.mark(first, "running")
    # Simulate crash after sample commit but before terminal receipt commit.
    service.ingest(JsonTelemetryAdapter(), _payload(1))
    journal.close()
    reopened = JobJournal(database)
    runtime = AsyncIngestionRuntime(service, EventBus(), journal=reopened)
    await runtime.start()
    await runtime.stop()
    assert reopened.get(first)["status"] == "duplicate"
    assert reopened.get(second)["status"] == "processed"
    assert "payload" not in reopened.get(second)
    assert service.repository.latest("edge-001").sequence == 2
    reopened.close()
    repository.close()


@pytest.mark.anyio
async def test_failed_job_is_queryable_and_shutdown_rejects_new_work():
    runtime = AsyncIngestionRuntime(TelemetryService(), EventBus())
    job_id = await runtime.submit_job("json", "not-json")
    await runtime.stop()
    receipt = runtime.journal.get(job_id)
    assert receipt["status"] == "failed"
    assert receipt["error_type"]
    assert await runtime.submit_job("json", _payload(1)) is None


def test_journal_bounds_outstanding_acceptance():
    journal = JobJournal()
    first = journal.enqueue("json", "{}", 1)
    assert first
    assert journal.enqueue("json", "{}", 1) is None
    journal.mark(first, "failed", "PayloadError")
    assert journal.enqueue("json", "{}", 1)
    journal.close()
