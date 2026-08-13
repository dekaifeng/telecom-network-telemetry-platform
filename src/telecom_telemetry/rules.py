"""Deterministic alert evaluation and lifecycle transitions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

from .models import Alert, AlertSeverity, TelemetrySample


@dataclass(frozen=True)
class Thresholds:
    cpu_warning_pct: float = 80.0
    packet_loss_critical_pct: float = 5.0
    latency_warning_ms: float = 120.0


def _identifier(device_id: str, rule: str) -> str:
    digest = sha256(f"{device_id}:{rule}".encode()).hexdigest()[:16]
    return f"alert-{digest}"


def evaluate(sample: TelemetrySample, thresholds: Thresholds) -> list[Alert]:
    conditions: list[tuple[str, bool, AlertSeverity, str, float | bool]] = [
        (
            "interface_down",
            not sample.interface_up,
            AlertSeverity.CRITICAL,
            "management interface is down",
            sample.interface_up,
        ),
        (
            "packet_loss",
            sample.packet_loss_pct >= thresholds.packet_loss_critical_pct,
            AlertSeverity.CRITICAL,
            f"packet loss is {sample.packet_loss_pct:.1f}%",
            sample.packet_loss_pct,
        ),
        (
            "cpu_high",
            sample.cpu_pct >= thresholds.cpu_warning_pct,
            AlertSeverity.WARNING,
            f"CPU utilization is {sample.cpu_pct:.1f}%",
            sample.cpu_pct,
        ),
        (
            "latency_high",
            sample.latency_ms >= thresholds.latency_warning_ms,
            AlertSeverity.WARNING,
            f"latency is {sample.latency_ms:.1f} ms",
            sample.latency_ms,
        ),
    ]
    return [
        Alert(
            alert_id=_identifier(sample.device_id, rule),
            device_id=sample.device_id,
            rule=rule,
            severity=severity,
            message=message,
            opened_at=sample.timestamp,
            observed_value=value,
        )
        for rule, active, severity, message, value in conditions
        if active
    ]


def resolved_alert(alert: Alert, timestamp: datetime) -> Alert:
    return alert.model_copy(
        update={"active": False, "message": f"resolved at {timestamp.isoformat()}"}
    )


def stale_alert(device_id: str, now: datetime, age_seconds: float) -> Alert:
    return Alert(
        alert_id=_identifier(device_id, "device_stale"),
        device_id=device_id,
        rule="device_stale",
        severity=AlertSeverity.CRITICAL,
        message=f"no telemetry for {age_seconds:.1f} seconds",
        opened_at=now,
        observed_value=age_seconds,
    )
