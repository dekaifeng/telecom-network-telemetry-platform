from telecom_telemetry.benchmark import run_benchmark


def test_small_benchmark_preserves_all_samples() -> None:
    result = run_benchmark(devices=3, samples=30, batch_size=7)
    assert result["samples_inserted"] == 30
    assert float(result["throughput_samples_per_s"]) > 0.0
