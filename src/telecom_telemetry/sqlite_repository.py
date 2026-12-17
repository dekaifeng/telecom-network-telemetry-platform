"""SQLite persistence with transactional batch insertion."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock

from .models import (
    Alert,
    AlertSeverity,
    DeadLetterEvent,
    Device,
    PlatformStatistics,
    TelemetrySample,
    WindowStatistics,
    utc_now,
)


class SQLiteRepository:
    def __init__(self, path: str | Path = ":memory:") -> None:
        self._connection = sqlite3.connect(path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = RLock()
        with self._connection:
            self._connection.executescript(
                """
                PRAGMA foreign_keys = ON;
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                PRAGMA busy_timeout = 5000;
                CREATE TABLE IF NOT EXISTS devices (
                    device_id TEXT PRIMARY KEY,
                    site TEXT NOT NULL,
                    role TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS samples (
                    device_id TEXT NOT NULL REFERENCES devices(device_id),
                    sequence INTEGER NOT NULL,
                    timestamp TEXT NOT NULL,
                    cpu_pct REAL NOT NULL,
                    memory_pct REAL NOT NULL,
                    packet_loss_pct REAL NOT NULL,
                    latency_ms REAL NOT NULL,
                    interface_up INTEGER NOT NULL,
                    PRIMARY KEY (device_id, sequence)
                );
                CREATE INDEX IF NOT EXISTS samples_device_time
                    ON samples(device_id, timestamp DESC);
                CREATE TABLE IF NOT EXISTS alerts (
                    alert_id TEXT PRIMARY KEY,
                    device_id TEXT NOT NULL REFERENCES devices(device_id),
                    rule TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    message TEXT NOT NULL,
                    opened_at TEXT NOT NULL,
                    active INTEGER NOT NULL,
                    observed_value TEXT,
                    acknowledged_at TEXT,
                    acknowledged_by TEXT
                );
                CREATE INDEX IF NOT EXISTS alerts_active ON alerts(active, severity);
                CREATE TABLE IF NOT EXISTS dead_letter_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    occurred_at TEXT NOT NULL,
                    source TEXT NOT NULL,
                    payload_excerpt TEXT NOT NULL,
                    reason TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS dead_letter_occurred_at
                    ON dead_letter_events(occurred_at DESC);
                """
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def backup_to(self, destination: str | Path) -> None:
        target = sqlite3.connect(destination)
        try:
            with self._lock:
                self._connection.backup(target)
            result = target.execute("PRAGMA integrity_check").fetchone()[0]
            if result != "ok":
                raise RuntimeError(f"backup integrity check failed: {result}")
        finally:
            target.close()

    def add_device(self, device: Device) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO devices(device_id, site, role) VALUES (?, ?, ?)
                ON CONFLICT(device_id) DO UPDATE SET site=excluded.site, role=excluded.role""",
                (device.device_id, device.site, device.role),
            )

    def devices(self) -> list[Device]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT device_id, site, role FROM devices ORDER BY device_id"
            ).fetchall()
        return [Device.model_validate(dict(row)) for row in rows]

    def device(self, device_id: str) -> Device | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT device_id, site, role FROM devices WHERE device_id = ?", (device_id,)
            ).fetchone()
        return None if row is None else Device.model_validate(dict(row))

    @staticmethod
    def _sample_values(sample: TelemetrySample) -> tuple[object, ...]:
        return (
            sample.device_id,
            sample.sequence,
            sample.timestamp.isoformat(),
            sample.cpu_pct,
            sample.memory_pct,
            sample.packet_loss_pct,
            sample.latency_ms,
            int(sample.interface_up),
        )

    def add_sample(self, sample: TelemetrySample) -> bool:
        return self.add_samples([sample])[0]

    def add_samples(self, samples: list[TelemetrySample]) -> list[bool]:
        inserted: list[bool] = []
        statement = """INSERT OR IGNORE INTO samples(
            device_id, sequence, timestamp, cpu_pct, memory_pct,
            packet_loss_pct, latency_ms, interface_up
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"""
        with self._lock, self._connection:
            for sample in samples:
                cursor = self._connection.execute(statement, self._sample_values(sample))
                inserted.append(cursor.rowcount == 1)
        return inserted

    @staticmethod
    def _to_sample(row: sqlite3.Row) -> TelemetrySample:
        values = dict(row)
        values["interface_up"] = bool(values["interface_up"])
        return TelemetrySample.model_validate(values)

    def latest(self, device_id: str) -> TelemetrySample | None:
        with self._lock:
            row = self._connection.execute(
                """SELECT * FROM samples WHERE device_id = ?
                ORDER BY timestamp DESC, sequence DESC LIMIT 1""",
                (device_id,),
            ).fetchone()
        return None if row is None else self._to_sample(row)

    def history(self, device_id: str, limit: int) -> list[TelemetrySample]:
        with self._lock:
            rows = self._connection.execute(
                """SELECT * FROM samples WHERE device_id = ?
                ORDER BY timestamp DESC, sequence DESC LIMIT ?""",
                (device_id, limit),
            ).fetchall()
        return [self._to_sample(row) for row in reversed(rows)]

    def set_alert(self, alert: Alert) -> None:
        values = (
            alert.alert_id,
            alert.device_id,
            alert.rule,
            alert.severity.value,
            alert.message,
            alert.opened_at.isoformat(),
            int(alert.active),
            json.dumps(alert.observed_value),
            None if alert.acknowledged_at is None else alert.acknowledged_at.isoformat(),
            alert.acknowledged_by,
        )
        with self._lock, self._connection:
            self._connection.execute(
                """INSERT INTO alerts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(alert_id) DO UPDATE SET
                    severity=excluded.severity, message=excluded.message,
                    opened_at=excluded.opened_at, active=excluded.active,
                    observed_value=excluded.observed_value,
                    acknowledged_at=excluded.acknowledged_at,
                    acknowledged_by=excluded.acknowledged_by""",
                values,
            )

    @staticmethod
    def _to_alert(row: sqlite3.Row) -> Alert:
        values = dict(row)
        values["active"] = bool(values["active"])
        values["observed_value"] = json.loads(values["observed_value"])
        return Alert.model_validate(values)

    def alerts(self, active_only: bool = False) -> list[Alert]:
        query = "SELECT * FROM alerts"
        if active_only:
            query += " WHERE active = 1"
        query += " ORDER BY device_id, rule"
        with self._lock:
            rows = self._connection.execute(query).fetchall()
        return [self._to_alert(row) for row in rows]

    def acknowledge_alert(self, alert_id: str, actor: str, timestamp: datetime) -> Alert | None:
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE alerts SET acknowledged_at = ?, acknowledged_by = ? WHERE alert_id = ?",
                (timestamp.isoformat(), actor, alert_id),
            )
            row = self._connection.execute(
                "SELECT * FROM alerts WHERE alert_id = ?", (alert_id,)
            ).fetchone()
        return None if row is None else self._to_alert(row)

    def statistics(self) -> PlatformStatistics:
        with self._lock:
            device_count = self._connection.execute("SELECT COUNT(*) FROM devices").fetchone()[0]
            sample_count = self._connection.execute("SELECT COUNT(*) FROM samples").fetchone()[0]
            alert_count = self._connection.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
            active_count = self._connection.execute(
                "SELECT COUNT(*) FROM alerts WHERE active = 1"
            ).fetchone()[0]
            critical_count = self._connection.execute(
                "SELECT COUNT(*) FROM alerts WHERE active = 1 AND severity = ?",
                (AlertSeverity.CRITICAL.value,),
            ).fetchone()[0]
        return PlatformStatistics(
            device_count=device_count,
            sample_count=sample_count,
            alert_count=alert_count,
            active_alert_count=active_count,
            critical_active_alert_count=critical_count,
        )

    def window_statistics(
        self, device_id: str, since: datetime, until: datetime
    ) -> WindowStatistics:
        with self._lock:
            row = self._connection.execute(
                """SELECT COUNT(*) AS sample_count,
                    AVG(cpu_pct) AS mean_cpu_pct,
                    AVG(latency_ms) AS mean_latency_ms,
                    MAX(packet_loss_pct) AS maximum_packet_loss_pct,
                    100.0 * AVG(interface_up) AS interface_availability_pct
                FROM samples
                WHERE device_id = ? AND timestamp >= ? AND timestamp <= ?""",
                (device_id, since.isoformat(), until.isoformat()),
            ).fetchone()
        return WindowStatistics(
            device_id=device_id,
            since=since,
            until=until,
            **dict(row),
        )

    def add_dead_letter(
        self,
        source: str,
        raw_payload: str,
        reason: str,
        occurred_at: datetime | None = None,
    ) -> DeadLetterEvent:
        timestamp = utc_now() if occurred_at is None else occurred_at.astimezone(timezone.utc)
        source_trimmed = source[:64]
        excerpt = raw_payload[:512]
        reason_trimmed = reason[:512]
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """INSERT INTO dead_letter_events(occurred_at, source, payload_excerpt, reason)
                VALUES (?, ?, ?, ?)""",
                (timestamp.isoformat(), source_trimmed, excerpt, reason_trimmed),
            )
            event_id = int(cursor.lastrowid)
        return DeadLetterEvent(
            event_id=event_id,
            occurred_at=timestamp,
            source=source_trimmed,
            payload_excerpt=excerpt,
            reason=reason_trimmed,
        )

    def dead_letters(self, limit: int = 100) -> list[DeadLetterEvent]:
        with self._lock:
            rows = self._connection.execute(
                """SELECT event_id, occurred_at, source, payload_excerpt, reason
                FROM dead_letter_events ORDER BY event_id DESC LIMIT ?""",
                (limit,),
            ).fetchall()
        return [DeadLetterEvent.model_validate(dict(row)) for row in rows]

    def dead_letter_count(self) -> int:
        with self._lock:
            return int(
                self._connection.execute("SELECT COUNT(*) FROM dead_letter_events").fetchone()[0]
            )
