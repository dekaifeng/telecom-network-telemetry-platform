"""Reproducible burst and fault-injection latency benchmark against FastAPI + SQLite WAL."""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import perf_counter
from typing import Any

import httpx

from .api import create_app
from .models import Device
from .observability import MetricsRegistry
from .runtime import EventBus
from .security import Role, SecurityManager
from .service import TelemetryService
from .sqlite_repository import SQLiteRepository

BENCHMARK_API_KEY = "benchmark-operator-key-0123456789"


@dataclass(frozen=True)
class ScenarioConfig:
    name: str
    label: str
    requests: int
    concurrency: int
    fault_rate: float
    slow_consumer_delay_s: float | None
    subscriber_capacity: int = 16


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = int(rank)
    high = min(low + 1, len(sorted_values) - 1)
    weight = rank - low
    return sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight


def _valid_payload(device_id: str, sequence: int, timestamp: datetime) -> str:
    incident = sequence % 80 == 40
    return json.dumps(
        {
            "device_id": device_id,
            "timestamp": timestamp.isoformat(),
            "cpu_pct": 91.5 if incident else 34.0 + (sequence % 25),
            "memory_pct": 48.0 + (sequence % 18),
            "packet_loss_pct": 6.5 if incident else 0.2,
            "latency_ms": 135.0 if incident else 16.0 + (sequence % 10),
            "interface_up": True,
            "sequence": sequence,
        },
        separators=(",", ":"),
    )


def _malformed_payload(index: int, device_id: str) -> str:
    variant = index % 4
    if variant == 0:
        return '{"device_id": "' + device_id + '", "cpu_pct": '
    if variant == 1:
        return json.dumps(
            {
                "device_id": device_id,
                "timestamp": "2026-01-01T00:00:00",
                "cpu_pct": 40.0,
                "memory_pct": 50.0,
                "packet_loss_pct": 0.1,
                "latency_ms": 20.0,
                "interface_up": True,
                "sequence": index,
            }
        )
    if variant == 2:
        return json.dumps(
            {
                "device_id": device_id,
                "timestamp": "2026-01-01T00:00:00+00:00",
                "cpu_pct": 145.0,
                "memory_pct": 50.0,
                "packet_loss_pct": 0.1,
                "latency_ms": 20.0,
                "interface_up": True,
                "sequence": index,
            }
        )
    return json.dumps({"device_id": device_id, "sequence": index})


def _parse_prometheus_metric(text: str, metric_name: str) -> float:
    pattern = rf"^{re.escape(metric_name)}\s+([0-9eE.+\-]+)$"
    for line in text.splitlines():
        match = re.match(pattern, line.strip())
        if match:
            return float(match.group(1))
    return 0.0


async def _run_scenario(
    config: ScenarioConfig, devices: int
) -> tuple[dict[str, Any], list[float]]:
    with tempfile.TemporaryDirectory() as directory:
        repository = SQLiteRepository(Path(directory) / f"{config.name}.db")
        service = TelemetryService(repository=repository)
        for index in range(devices):
            service.register(
                Device(device_id=f"edge-{index:03d}", site=f"site-{index % 4}", role="edge")
            )

        event_bus = EventBus(subscriber_capacity=config.subscriber_capacity)
        metrics = MetricsRegistry()
        security = SecurityManager.from_plaintext_keys(
            {"bench-admin": (BENCHMARK_API_KEY, Role.ADMIN)},
            requests_per_minute=max(100_000, config.requests * 10),
        )
        app = create_app(
            service=service,
            event_bus=event_bus,
            security=security,
            metrics=metrics,
        )

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        fault_stride = round(1.0 / config.fault_rate) if config.fault_rate > 0 else 0
        workload: list[tuple[str, bool]] = []
        for idx in range(config.requests):
            device_id = f"edge-{idx % devices:03d}"
            is_fault = fault_stride > 0 and (idx % fault_stride == 0)
            if is_fault:
                workload.append((_malformed_payload(idx, device_id), True))
            else:
                workload.append(
                    (
                        _valid_payload(device_id, idx // devices, start + timedelta(seconds=idx)),
                        False,
                    )
                )

        stop_consumer = asyncio.Event()

        async def _consumer() -> None:
            async with event_bus.subscribe() as queue:
                while not stop_consumer.is_set() or not queue.empty():
                    try:
                        await asyncio.wait_for(queue.get(), timeout=0.05)
                    except asyncio.TimeoutError:
                        continue
                    if config.slow_consumer_delay_s:
                        await asyncio.sleep(config.slow_consumer_delay_s)

        consumer_task = asyncio.create_task(_consumer())
        await asyncio.sleep(0.01)

        latencies_ms: list[float] = []
        healthy_latencies_ms: list[float] = []
        ok_count = 0
        dlq_rejected = 0
        semaphore = asyncio.Semaphore(config.concurrency)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://benchmark",
            headers={"X-API-Key": BENCHMARK_API_KEY},
        ) as client:

            async def _send(payload: str, is_fault: bool) -> None:
                nonlocal ok_count, dlq_rejected
                async with semaphore:
                    t0 = perf_counter()
                    response = await client.post(
                        "/ingest",
                        json={"protocol": "json", "payload": payload},
                    )
                    elapsed_ms = (perf_counter() - t0) * 1000.0
                    latencies_ms.append(elapsed_ms)
                    if response.status_code == 200:
                        ok_count += 1
                        healthy_latencies_ms.append(elapsed_ms)
                    elif response.status_code == 422 and is_fault:
                        dlq_rejected += 1
                    else:
                        raise RuntimeError(
                            f"unexpected status {response.status_code}: {response.text}"
                        )

            wall_start = perf_counter()
            if config.concurrency == 1:
                for payload, is_fault in workload:
                    await _send(payload, is_fault)
            else:
                await asyncio.gather(*(_send(payload, is_fault) for payload, is_fault in workload))
            elapsed_s = perf_counter() - wall_start

            stop_consumer.set()
            await consumer_task

            metrics_response = await client.get("/metrics")
            metrics_text = metrics_response.text
            dlq_response = await client.get("/api/v1/dlq", params={"limit": 1000})
            dlq_visible = len(dlq_response.json())

        dlq_stored = repository.dead_letter_count()
        repository.close()

    sorted_healthy = sorted(healthy_latencies_ms)
    summary = {
        "scenario": config.name,
        "label": config.label,
        "requests": config.requests,
        "concurrency": config.concurrency,
        "fault_rate": config.fault_rate,
        "healthy_ingested": ok_count,
        "dlq_captured": dlq_stored,
        "dlq_api_visible": dlq_visible,
        "dlq_metric": int(_parse_prometheus_metric(metrics_text, "telemetry_dlq_events_total")),
        "ingested_metric": int(
            _parse_prometheus_metric(metrics_text, "telemetry_samples_ingested_total")
        ),
        "subscriber_drops": int(
            _parse_prometheus_metric(metrics_text, "telemetry_subscriber_dropped_events_total")
        ),
        "elapsed_s": round(elapsed_s, 4),
        "throughput_req_per_s": round(config.requests / elapsed_s, 2),
        "p50_ms": round(_percentile(sorted_healthy, 50.0), 3),
        "p95_ms": round(_percentile(sorted_healthy, 95.0), 3),
        "p99_ms": round(_percentile(sorted_healthy, 99.0), 3),
        "mean_ms": round(sum(sorted_healthy) / max(1, len(sorted_healthy)), 3),
    }
    return summary, sorted_healthy


def run_chaos_benchmark(
    *,
    steady_requests: int = 300,
    burst_multiplier: int = 5,
    fault_rate: float = 0.15,
    devices: int = 20,
) -> tuple[dict[str, Any], dict[str, list[float]]]:
    burst_requests = steady_requests * burst_multiplier
    configs = [
        ScenarioConfig(
            name="steady",
            label="Steady (1x)",
            requests=steady_requests,
            concurrency=1,
            fault_rate=0.0,
            slow_consumer_delay_s=None,
            subscriber_capacity=64,
        ),
        ScenarioConfig(
            name="burst_5x",
            label=f"Burst ({burst_multiplier}x)",
            requests=burst_requests,
            concurrency=burst_multiplier,
            fault_rate=0.0,
            slow_consumer_delay_s=0.015,
            subscriber_capacity=16,
        ),
        ScenarioConfig(
            name="fault_injected_burst",
            label=f"Burst ({burst_multiplier}x) + {int(fault_rate * 100)}% Faults",
            requests=burst_requests,
            concurrency=burst_multiplier,
            fault_rate=fault_rate,
            slow_consumer_delay_s=0.015,
            subscriber_capacity=16,
        ),
    ]

    async def _run_all() -> tuple[list[dict[str, Any]], dict[str, list[float]]]:
        summaries: list[dict[str, Any]] = []
        distributions: dict[str, list[float]] = {}
        for config in configs:
            summary, latencies = await _run_scenario(config, devices=devices)
            summaries.append(summary)
            distributions[config.name] = latencies
        return summaries, distributions

    summaries, distributions = asyncio.run(_run_all())
    report = {
        "devices": devices,
        "steady_requests": steady_requests,
        "burst_multiplier": burst_multiplier,
        "fault_rate": fault_rate,
        "scenarios": summaries,
    }
    return report, distributions


def save_figure(
    report: dict[str, Any], distributions: dict[str, list[float]], output_path: Path
) -> None:
    import matplotlib.pyplot as plt
    import numpy as np

    scenarios = report["scenarios"]
    labels = [item["label"] for item in scenarios]
    p50 = [item["p50_ms"] for item in scenarios]
    p95 = [item["p95_ms"] for item in scenarios]
    p99 = [item["p99_ms"] for item in scenarios]

    fig, (ax_bar, ax_cdf) = plt.subplots(1, 2, figsize=(12.2, 4.8), dpi=300)
    fig.patch.set_facecolor("white")

    x = np.arange(len(labels))
    width = 0.25
    colors = ["#2b6cb0", "#dd6b20", "#c53030"]

    bars_p50 = ax_bar.bar(x - width, p50, width, label="P50", color=colors[0], edgecolor="white")
    bars_p95 = ax_bar.bar(x, p95, width, label="P95", color=colors[1], edgecolor="white")
    bars_p99 = ax_bar.bar(x + width, p99, width, label="P99", color=colors[2], edgecolor="white")

    max_val = max(p99) if p99 else 1.0
    for bars in (bars_p50, bars_p95, bars_p99):
        for bar in bars:
            height = bar.get_height()
            ax_bar.text(
                bar.get_x() + bar.get_width() / 2.0,
                height + max_val * 0.02,
                f"{height:.1f}",
                ha="center",
                va="bottom",
                fontsize=8,
                color="#1a202c",
            )

    ax_bar.set_title("Healthy Ingest Latency Percentiles", fontsize=11.5, fontweight="bold", pad=10)
    ax_bar.set_ylabel("Latency (ms)", fontsize=10)
    ax_bar.set_xticks(x)
    ax_bar.set_xticklabels(labels, fontsize=9)
    ax_bar.set_ylim(0, max_val * 1.18)
    ax_bar.grid(axis="y", linestyle="--", alpha=0.35)
    ax_bar.spines["top"].set_visible(False)
    ax_bar.spines["right"].set_visible(False)
    ax_bar.legend(frameon=False, loc="upper left", fontsize=9)

    line_colors = {"steady": "#2b6cb0", "burst_5x": "#dd6b20", "fault_injected_burst": "#2f855a"}
    line_styles = {"steady": "-", "burst_5x": "--", "fault_injected_burst": "-."}
    x_clip = max(p99) * 1.15 if p99 else 10.0

    for item in scenarios:
        key = item["scenario"]
        values = np.asarray(distributions[key], dtype=float)
        y_cdf = np.linspace(0.0, 100.0, len(values))
        ax_cdf.plot(
            values,
            y_cdf,
            label=f"{item['label']} ({item['throughput_req_per_s']:.0f} req/s)",
            color=line_colors.get(key, "#4a5568"),
            linestyle=line_styles.get(key, "-"),
            linewidth=2.0,
        )

    ax_cdf.axhline(95.0, color="#718096", linestyle=":", linewidth=1.0, alpha=0.8)
    ax_cdf.axhline(99.0, color="#718096", linestyle=":", linewidth=1.0, alpha=0.8)
    ax_cdf.text(x_clip * 0.98, 93.2, "P95", ha="right", va="top", fontsize=8, color="#4a5568")
    ax_cdf.text(x_clip * 0.98, 98.2, "P99", ha="right", va="top", fontsize=8, color="#4a5568")

    burst_item = scenarios[1]
    fault_item = scenarios[2]
    summary_text = (
        f"Observability Counters:\n"
        f"• Burst (5x) WS Drops: {burst_item['subscriber_drops']}\n"
        f"• Fault Burst DLQ Captured: {fault_item['dlq_captured']}\n"
        f"• Fault Burst WS Drops: {fault_item['subscriber_drops']}"
    )
    ax_cdf.text(
        0.97,
        0.18,
        summary_text,
        transform=ax_cdf.transAxes,
        ha="right",
        va="bottom",
        fontsize=8.5,
        bbox={"boxstyle": "round,pad=0.45", "facecolor": "#f7fafc", "edgecolor": "#cbd5e0"},
    )

    ax_cdf.set_title("Empirical Latency CDF & Backpressure", fontsize=11.5, fontweight="bold", pad=10)
    ax_cdf.set_xlabel("Healthy Ingest Latency (ms)", fontsize=10)
    ax_cdf.set_ylabel("Cumulative Percentage (%)", fontsize=10)
    ax_cdf.set_xlim(0, x_clip)
    ax_cdf.set_ylim(0, 102)
    ax_cdf.grid(True, linestyle="--", alpha=0.35)
    ax_cdf.spines["top"].set_visible(False)
    ax_cdf.spines["right"].set_visible(False)
    ax_cdf.legend(frameon=False, loc="lower right", bbox_to_anchor=(0.98, 0.44), fontsize=8.5)

    fig.tight_layout(pad=1.6)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=300)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run burst and fault-injection latency benchmark against FastAPI + SQLite WAL."
    )
    parser.add_argument("--steady-requests", type=int, default=300)
    parser.add_argument("--burst-multiplier", type=int, default=5)
    parser.add_argument("--fault-rate", type=float, default=0.15)
    parser.add_argument("--devices", type=int, default=20)
    parser.add_argument(
        "--output-json",
        type=Path,
        default=Path("results/burst_latency_summary.json"),
    )
    parser.add_argument(
        "--output-figure",
        type=Path,
        default=Path("results/burst_latency_observability.png"),
    )
    parser.add_argument("--no-plot", action="store_true")
    args = parser.parse_args()

    report, distributions = run_chaos_benchmark(
        steady_requests=args.steady_requests,
        burst_multiplier=args.burst_multiplier,
        fault_rate=args.fault_rate,
        devices=args.devices,
    )
    serialized = json.dumps(report, indent=2) + "\n"
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(serialized, encoding="utf-8")
    if not args.no_plot and args.output_figure is not None:
        save_figure(report, distributions, args.output_figure)
    print(serialized, end="")


if __name__ == "__main__":
    main()
