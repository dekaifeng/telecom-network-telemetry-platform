"""Protocol adapters for JSON and semicolon-delimited key-value telemetry payloads."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Any, ClassVar

from pydantic import ValidationError

from .models import TelemetrySample


class PayloadError(ValueError):
    """Raised when a protocol payload cannot be normalized safely."""


class TelemetryAdapter(ABC):
    name: ClassVar[str] = "unknown"

    @abstractmethod
    def decode(self, payload: str) -> TelemetrySample:
        """Validate and normalize one payload."""


def _sample(values: dict[str, Any]) -> TelemetrySample:
    try:
        return TelemetrySample.model_validate(values)
    except (ValidationError, ValueError, TypeError) as error:
        raise PayloadError(f"invalid telemetry payload: {error}") from error


class JsonTelemetryAdapter(TelemetryAdapter):
    name: ClassVar[str] = "json"

    def decode(self, payload: str) -> TelemetrySample:
        try:
            values = json.loads(payload)
        except json.JSONDecodeError as error:
            raise PayloadError("payload is not valid JSON") from error
        if not isinstance(values, dict):
            raise PayloadError("JSON payload must be an object")
        return _sample(values)


class KeyValueTelemetryAdapter(TelemetryAdapter):
    """Decode `key=value` fields separated by semicolons."""

    name: ClassVar[str] = "kv"

    _required: ClassVar[set[str]] = {
        "device",
        "timestamp",
        "cpu",
        "memory",
        "packet_loss",
        "latency",
        "interface_up",
        "sequence",
    }

    def decode(self, payload: str) -> TelemetrySample:
        try:
            pairs = [item.split("=", 1) for item in payload.split(";") if item]
            raw = {key.strip(): value.strip() for key, value in pairs}
        except ValueError as error:
            raise PayloadError("malformed key-value payload") from error
        missing = self._required - raw.keys()
        if missing:
            raise PayloadError(f"missing fields: {', '.join(sorted(missing))}")
        truth = {"true": True, "false": False}
        interface = raw["interface_up"].lower()
        if interface not in truth:
            raise PayloadError("interface_up must be true or false")
        return _sample(
            {
                "device_id": raw["device"],
                "timestamp": raw["timestamp"],
                "cpu_pct": raw["cpu"],
                "memory_pct": raw["memory"],
                "packet_loss_pct": raw["packet_loss"],
                "latency_ms": raw["latency"],
                "interface_up": truth[interface],
                "sequence": raw["sequence"],
            }
        )
