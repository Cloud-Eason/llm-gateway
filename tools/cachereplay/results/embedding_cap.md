# Embedding in-flight cap against the lookup budget

- Generated: 2026-10-23T00:03:30Z by `tools/cachereplay -mode budget`
- Open loop (Poisson arrivals), 1000 lookups per run; each embedding call goes through `cache.LimitEmbedder` with the cap and is abandoned after the budget (150.0ms), as in the gateway. Same host and service as the latency report.
- **Served**: embedded within the budget. **Timed out**: abandoned at the budget (the request waited the full budget for nothing). **Skipped (busy)**: over the cap, skipped at once. **Added P99**: time the lookup step added to its request, over all lookups.

| Cap | Arrival rate | Served | Timed out | Skipped (busy) | Served P99 | Added P99 | Inputs embedded by the service |
|---:|---:|---:|---:|---:|---:|---:|---:|
| none | 50 req/s | 94.5% | 5.5% | 0.0% | 142.2ms | 151.2ms | 1000 |
| none | 60 req/s | 98.8% | 1.2% | 0.0% | 141.0ms | 150.5ms | 1000 |
| none | 80 req/s | 51.3% | 48.7% | 0.0% | 147.1ms | 160.1ms | 978 |
| none | 120 req/s | 2.6% | 97.4% | 0.0% | 144.3ms | 161.3ms | 616 |
| 4 | 50 req/s | 96.2% | 0.0% | 3.8% | 83.9ms | 82.3ms | 962 |
| 4 | 60 req/s | 90.5% | 0.2% | 9.3% | 114.7ms | 116.2ms | 907 |
| 4 | 80 req/s | 83.3% | 0.0% | 16.7% | 79.3ms | 78.4ms | 833 |
| 4 | 120 req/s | 63.5% | 0.0% | 36.5% | 82.4ms | 75.7ms | 635 |
| 6 | 50 req/s | 97.3% | 0.0% | 2.7% | 105.4ms | 105.3ms | 973 |
| 6 | 60 req/s | 94.6% | 0.0% | 5.4% | 115.1ms | 103.6ms | 946 |
| 6 | 80 req/s | 82.6% | 0.1% | 17.3% | 126.0ms | 125.5ms | 827 |
| 6 | 120 req/s | 62.9% | 0.3% | 36.8% | 124.4ms | 122.8ms | 632 |
| 8 | 50 req/s | 99.0% | 0.0% | 1.0% | 120.7ms | 117.6ms | 990 |
| 8 | 60 req/s | 97.3% | 0.4% | 2.3% | 134.6ms | 138.0ms | 977 |
| 8 | 80 req/s | 87.5% | 0.0% | 12.5% | 126.2ms | 122.9ms | 875 |
| 8 | 120 req/s | 64.6% | 0.6% | 34.8% | 141.6ms | 146.3ms | 652 |
| 12 | 50 req/s | 98.0% | 1.4% | 0.6% | 136.0ms | 150.7ms | 994 |
| 12 | 60 req/s | 96.9% | 2.3% | 0.8% | 145.3ms | 150.7ms | 992 |
| 12 | 80 req/s | 90.6% | 3.4% | 6.0% | 145.1ms | 150.9ms | 940 |
| 12 | 120 req/s | 59.6% | 12.7% | 27.7% | 148.8ms | 156.9ms | 723 |
