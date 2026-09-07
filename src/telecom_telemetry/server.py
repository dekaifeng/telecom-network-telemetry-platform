"""Command-line entry point for the persistent API service."""

from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn

from .api import create_app
from .jobs import JobJournal
from .runtime import AsyncIngestionRuntime, EventBus
from .security import SecurityManager
from .service import TelemetryService
from .sqlite_repository import SQLiteRepository


def build_persistent_app(database: str | Path):
    security = SecurityManager.from_environment()
    repository = SQLiteRepository(database)
    service = TelemetryService(repository=repository)
    bus = EventBus()
    runtime = AsyncIngestionRuntime(service, bus, journal=JobJournal(database))
    return create_app(
        service, event_bus=bus, runtime=runtime, security=security
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", type=Path, default=Path("telemetry.db"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    arguments = parser.parse_args()
    uvicorn.run(build_persistent_app(arguments.database), host=arguments.host, port=arguments.port)


if __name__ == "__main__":
    main()
