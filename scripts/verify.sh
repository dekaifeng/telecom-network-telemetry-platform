#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [[ -f .venv/bin/activate ]]; then
    . .venv/bin/activate
fi
ruff check .
pytest -q
telemetry-demo
telemetry-benchmark --devices 5 --samples 200 --batch-size 50 --output /tmp/telemetry-benchmark.json
telemetry-realtime-demo >/tmp/telemetry-realtime-demo.json
