"""Deterministic SQLite ingestion benchmark for regression comparisons."""

from __future__ import annotations

import argparse
import json
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter

from .adapters import JsonTelemetryAdapter
from .models import Device
from .service import TelemetryService
from .sqlite_repository import SQLiteRepository


def _payload(device_id: str, sequence: int, timestamp: datetime) -> str:
    incident = sequence % 125 == 60
    return json.dumps(
        {
            "device_id": device_id,
            "timestamp": timestamp.isoformat(),
            "cpu_pct": 91.0 if incident else 35.0 + sequence % 30,
            "memory_pct": 45.0 + sequence % 20,
            "packet_loss_pct": 7.0 if incident else 0.1,
            "latency_ms": 145.0 if incident else 18.0 + sequence % 12,
            "interface_up": True,
            "sequence": sequence,
        },
        separators=(",", ":"),
    )


def run_benchmark(
    *, devices: int = 25, samples: int = 5000, batch_size: int = 250
) -> dict[str, float | int]:
    if devices <= 0 or samples <= 0 or batch_size <= 0:
        raise ValueError("devices, samples, and batch size must be positive")
    with tempfile.TemporaryDirectory() as directory:
        repository = SQLiteRepository(Path(directory) / "telemetry.db")
        service = TelemetryService(repository=repository)
        for index in range(devices):
            service.register(
                Device(device_id=f"edge-{index:03d}", site=f"site-{index % 5}", role="edge")
            )
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        payloads = [
            _payload(
                f"edge-{index % devices:03d}",
                index // devices,
                start + timedelta(seconds=index),
            )
            for index in range(samples)
        ]
        adapter = JsonTelemetryAdapter()
        began = perf_counter()
        inserted = 0
        for offset in range(0, samples, batch_size):
            _decoded, flags = service.ingest_batch(adapter, payloads[offset : offset + batch_size])
            inserted += sum(flags)
        elapsed = perf_counter() - began
        statistics = repository.statistics()
        repository.close()
    return {
        "devices": devices,
        "samples_requested": samples,
        "samples_inserted": inserted,
        "batch_size": batch_size,
        "elapsed_s": elapsed,
        "throughput_samples_per_s": inserted / elapsed,
        "alerts_created": statistics.alert_count,
        "active_alerts": statistics.active_alert_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--devices", type=int, default=25)
    parser.add_argument("--samples", type=int, default=5000)
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args()
    result = run_benchmark(
        devices=arguments.devices, samples=arguments.samples, batch_size=arguments.batch_size
    )
    serialized = json.dumps(result, indent=2) + "\n"
    if arguments.output is not None:
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(serialized, encoding="utf-8")
    print(serialized, end="")


if __name__ == "__main__":
    main()
