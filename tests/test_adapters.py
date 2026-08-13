import json

import pytest

from telecom_telemetry.adapters import JsonTelemetryAdapter, KeyValueTelemetryAdapter, PayloadError


def test_adapters_normalize_equivalent_payloads() -> None:
    values = {
        "device_id": "edge-001",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "cpu_pct": 40,
        "memory_pct": 50,
        "packet_loss_pct": 0.2,
        "latency_ms": 20,
        "interface_up": True,
        "sequence": 1,
    }
    json_sample = JsonTelemetryAdapter().decode(json.dumps(values))
    kv_sample = KeyValueTelemetryAdapter().decode(
        "device=edge-001;timestamp=2026-01-01T00:00:00+00:00;cpu=40;memory=50;"
        "packet_loss=0.2;latency=20;interface_up=true;sequence=1"
    )
    assert json_sample == kv_sample


def test_malformed_payload_is_rejected() -> None:
    with pytest.raises(PayloadError, match="missing fields"):
        KeyValueTelemetryAdapter().decode("device=edge-001;cpu=20")
