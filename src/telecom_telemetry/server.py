"""Command-line entry point for the persistent API service."""

from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn

from .api import create_app
from .security import SecurityManager
from .service import TelemetryService
from .sqlite_repository import SQLiteRepository


def build_persistent_app(database: str | Path):
    repository = SQLiteRepository(database)
    return create_app(
        TelemetryService(repository=repository), security=SecurityManager.from_environment()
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
