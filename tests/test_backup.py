import json
import sqlite3

import pytest

from telecom_telemetry.adapters import JsonTelemetryAdapter
from telecom_telemetry.backup import create_backup, restore_backup
from telecom_telemetry.models import Device
from telecom_telemetry.service import TelemetryService
from telecom_telemetry.sqlite_repository import SQLiteRepository


def test_checked_backup_and_restore_preserve_state(tmp_path) -> None:
    database = tmp_path / "telemetry.db"
    repository = SQLiteRepository(database)
    service = TelemetryService(repository=repository)
    service.register(Device(device_id="edge-001", site="test", role="edge"))
    payload = json.dumps(
        {
            "device_id": "edge-001",
            "timestamp": "2026-01-01T00:00:00+00:00",
            "cpu_pct": 90,
            "memory_pct": 50,
            "packet_loss_pct": 0,
            "latency_ms": 20,
            "interface_up": True,
            "sequence": 7,
        }
    )
    service.ingest(JsonTelemetryAdapter(), payload)
    repository.close()
    backup = create_backup(database, tmp_path / "backup.db")
    restored = restore_backup(backup, tmp_path / "restored.db")
    recovered = SQLiteRepository(restored)
    assert recovered.latest("edge-001").sequence == 7
    assert recovered.statistics().active_alert_count == 1
    recovered.close()


def test_backup_and_restore_refuse_overwrite_or_corruption(tmp_path) -> None:
    database = tmp_path / "telemetry.db"
    repository = SQLiteRepository(database)
    repository.close()
    output = tmp_path / "backup.db"
    create_backup(database, output)
    with pytest.raises(FileExistsError):
        create_backup(database, output)
    corrupted = tmp_path / "corrupt.db"
    corrupted.write_bytes(b"not a sqlite database")
    with pytest.raises(sqlite3.DatabaseError):
        restore_backup(corrupted, tmp_path / "should-not-exist.db")
