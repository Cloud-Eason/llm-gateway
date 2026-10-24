# Embedding in-flight cap against the lookup budget

- Generated: 2026-10-24T10:58:00Z by `tools/cachereplay -mode budget`
- Open loop (Poisson arrivals), 1000 lookups per run; each embedding call goes through `cache.LimitEmbedder` with the cap and is abandoned after the budget (150.0ms), as in the gateway. Same host and service as the latency report.
- **Served**: embedded within the budget. **Timed out**: abandoned at the budget (the request waited the full budget for nothing). **Skipped (busy)**: over the cap, skipped at once. **Added P99**: time the lookup step added to its request, over all lookups.

| Cap | Arrival rate | Served | Timed out | Skipped (busy) | Served P99 | Added P99 | Inputs embedded by the service |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 10 req/s | 100.0% | 0.0% | 0.0% | 54.5ms | 54.5ms | 1000 |
| 8 | 20 req/s | 100.0% | 0.0% | 0.0% | 78.3ms | 78.3ms | 1000 |
| 8 | 30 req/s | 100.0% | 0.0% | 0.0% | 114.3ms | 114.3ms | 1000 |
| 8 | 40 req/s | 99.6% | 0.0% | 0.4% | 114.7ms | 114.1ms | 996 |
| 8 | 50 req/s | 97.4% | 0.2% | 2.4% | 129.9ms | 130.0ms | 976 |
| 8 | 60 req/s | 93.0% | 1.5% | 5.5% | 142.2ms | 150.6ms | 945 |
