"""Single-process SQLite ingestion journal with bounded outstanding work."""

import sqlite3
from pathlib import Path
from threading import RLock
from uuid import uuid4


class JobJournal:
    def __init__(self, database: str | Path = ":memory:"):
        self.persistent = str(database) != ":memory:"
        self.connection = sqlite3.connect(database, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        self.lock = RLock()
        with self.connection:
            self.connection.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                PRAGMA busy_timeout=5000;
                CREATE TABLE IF NOT EXISTS ingestion_jobs (
                    id TEXT PRIMARY KEY, protocol TEXT NOT NULL, payload TEXT NOT NULL,
                    status TEXT NOT NULL, error_type TEXT,
                    created_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
                );
                CREATE INDEX IF NOT EXISTS jobs_status ON ingestion_jobs(status);
            """)

    def enqueue(self, protocol: str, payload: str, capacity: int) -> str | None:
        with self.lock, self.connection:
            count = self.connection.execute(
                "SELECT count(*) FROM ingestion_jobs WHERE status IN ('pending','running')"
            ).fetchone()[0]
            if count >= capacity:
                return None
            job_id = uuid4().hex
            self.connection.execute(
                "INSERT INTO ingestion_jobs(id,protocol,payload,status) VALUES (?,?,?,'pending')",
                (job_id, protocol, payload),
            )
        return job_id

    def recover(self) -> list[dict]:
        with self.lock, self.connection:
            self.connection.execute(
                "UPDATE ingestion_jobs SET status='pending' WHERE status='running'"
            )
            rows = self.connection.execute(
                "SELECT id,protocol,payload FROM ingestion_jobs WHERE status='pending' ORDER BY rowid"
            ).fetchall()
            return [dict(row) for row in rows]

    def mark(self, job_id: str, status: str, error_type: str | None = None):
        if status not in {"running", "processed", "duplicate", "failed"}:
            raise ValueError("invalid ingestion job status")
        terminal = status != "running"
        with self.lock, self.connection:
            self.connection.execute(
                "UPDATE ingestion_jobs SET status=?, error_type=?, "
                "payload=CASE WHEN ? THEN '' ELSE payload END WHERE id=?",
                (status, error_type, terminal, job_id),
            )
            # Keep at most 1,000 terminal receipts; never prune outstanding jobs.
            self.connection.execute(
                "DELETE FROM ingestion_jobs WHERE id IN (SELECT id FROM ingestion_jobs "
                "WHERE status IN ('processed','duplicate','failed') ORDER BY rowid DESC LIMIT -1 OFFSET 1000)"
            )

    def get(self, job_id: str) -> dict | None:
        with self.lock:
            row = self.connection.execute(
                "SELECT id,status,error_type,created_at FROM ingestion_jobs WHERE id=?", (job_id,)
            ).fetchone()
            return None if row is None else dict(row)

    def close(self):
        with self.lock:
            self.connection.close()
