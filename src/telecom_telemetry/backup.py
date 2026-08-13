"""Checked SQLite backup and restore commands."""

from __future__ import annotations

import argparse
import os
import sqlite3
from pathlib import Path

from .sqlite_repository import SQLiteRepository


def integrity_check(path: str | Path) -> None:
    connection = sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True)
    try:
        result = connection.execute("PRAGMA integrity_check").fetchone()[0]
    finally:
        connection.close()
    if result != "ok":
        raise RuntimeError(f"database integrity check failed: {result}")


def create_backup(database: str | Path, output: str | Path) -> Path:
    database_path = Path(database)
    output_path = Path(output)
    if not database_path.is_file():
        raise FileNotFoundError(database_path)
    if output_path.exists():
        raise FileExistsError(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(f".{output_path.name}.{os.getpid()}.tmp")
    repository = SQLiteRepository(database_path)
    try:
        repository.backup_to(temporary)
        integrity_check(temporary)
        temporary.replace(output_path)
    finally:
        repository.close()
        temporary.unlink(missing_ok=True)
    return output_path


def restore_backup(backup: str | Path, output: str | Path) -> Path:
    backup_path = Path(backup)
    output_path = Path(output)
    if not backup_path.is_file():
        raise FileNotFoundError(backup_path)
    if output_path.exists():
        raise FileExistsError(output_path)
    integrity_check(backup_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(f".{output_path.name}.{os.getpid()}.tmp")
    source = sqlite3.connect(f"file:{backup_path.resolve()}?mode=ro", uri=True)
    target = sqlite3.connect(temporary)
    try:
        source.backup(target)
        target.close()
        target = None
        integrity_check(temporary)
        temporary.replace(output_path)
    finally:
        source.close()
        if target is not None:
            target.close()
        temporary.unlink(missing_ok=True)
    return output_path


def backup_main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    print(create_backup(arguments.database, arguments.output))


def restore_main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backup", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    print(restore_backup(arguments.backup, arguments.output))
