"""Domain models shared by adapters, services, and the REST API."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, field_validator


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Device(BaseModel):
    model_config = ConfigDict(frozen=True)

    device_id: str = Field(min_length=1, max_length=64)
    site: str = Field(min_length=1, max_length=64)
    role: str = Field(min_length=1, max_length=32)


class TelemetrySample(BaseModel):
    model_config = ConfigDict(frozen=True)

    device_id: str = Field(min_length=1, max_length=64)
    timestamp: datetime
    cpu_pct: float = Field(ge=0.0, le=100.0)
    memory_pct: float = Field(ge=0.0, le=100.0)
    packet_loss_pct: float = Field(ge=0.0, le=100.0)
    latency_ms: float = Field(ge=0.0)
    interface_up: bool
    sequence: int = Field(ge=0)

    @field_validator("timestamp")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value.astimezone(timezone.utc)


class AlertSeverity(str, Enum):
    WARNING = "warning"
    CRITICAL = "critical"


class Alert(BaseModel):
    model_config = ConfigDict(frozen=True)

    alert_id: str
    device_id: str
    rule: str
    severity: AlertSeverity
    message: str
    opened_at: datetime
    active: bool = True
    observed_value: float | bool | None = None
    acknowledged_at: datetime | None = None
    acknowledged_by: str | None = Field(default=None, max_length=64)


class PlatformStatistics(BaseModel):
    device_count: int
    sample_count: int
    alert_count: int
    active_alert_count: int
    critical_active_alert_count: int


class WindowStatistics(BaseModel):
    device_id: str
    since: datetime
    until: datetime
    sample_count: int
    mean_cpu_pct: float | None
    mean_latency_ms: float | None
    maximum_packet_loss_pct: float | None
    interface_availability_pct: float | None


class DeadLetterEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: int
    occurred_at: datetime
    source: str = Field(min_length=1, max_length=64)
    payload_excerpt: str = Field(max_length=512)
    reason: str = Field(min_length=1, max_length=512)
