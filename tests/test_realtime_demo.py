import asyncio

from telecom_telemetry.realtime_demo import run_scenario


def test_realtime_scenario_has_deterministic_outcomes() -> None:
    result = asyncio.run(run_scenario())
    assert result["runtime"]["processed"] == 30
    assert result["runtime"]["duplicates"] == 1
    assert result["runtime"]["errors"] == 1
    assert result["runtime"]["rejected"] == 0
    assert result["events"] == {
        "device_stale": 1,
        "duplicate_ignored": 1,
        "ingestion_error": 1,
        "sample_ingested": 30,
    }
    assert result["stale_device_ids"] == ["edge-000"]
    assert result["edge_001_window"]["sample_count"] == 10
    assert result["dropped_subscriber_events"] == 0
