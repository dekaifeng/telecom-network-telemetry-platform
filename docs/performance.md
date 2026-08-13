# Performance experiment

The deterministic benchmark generates 10,000 JSON samples for 25 fabricated
edge devices and ingests them in batches of 250 into a temporary SQLite file.
Every run uses the same payload sequence and alert incidents. Wall-clock values
are measurements on one Ubuntu 22.04 development machine, not service-level
objectives or portable production capacity claims.

| Stage | Throughput | Elapsed |
|---|---:|---:|
| Default SQLite transactions | 220 samples/s | 45.40 s |
| Active-alert index only | 161 samples/s | 62.05 s |
| Alert index + WAL/NORMAL | **10,559 samples/s** | **0.95 s** |

The alert-index-only run did not improve end-to-end performance; ordinary run
variation made it slower. A 1,000-sample `cProfile` run showed SQLite connection
transaction exits consuming approximately 83% of total runtime. WAL with
`synchronous=NORMAL` addressed that measured bottleneck and produced a 47.9x
throughput increase relative to the initial run. All 10,000 samples and 75
unique alert records were still created, with no active incident at the end of
the recovery sequence.

Raw machine-readable outputs are retained in `results/`. Re-run with:

```bash
telemetry-benchmark --devices 25 --samples 10000 --batch-size 250
```

Timing depends on storage, virtualization, load, Python, and SQLite versions.
The benchmark does not exercise HTTP networking, concurrent clients, long-term
retention, or failure recovery under abrupt power loss.
