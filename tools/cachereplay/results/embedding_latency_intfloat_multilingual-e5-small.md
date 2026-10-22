# Embedding latency under concurrency: intfloat/multilingual-e5-small

- Generated: 2026-10-22T23:13:37Z by `tools/cachereplay`
- Embedding service: text-embeddings-inference 1.8.3 on CPU (compose `embedding` profile: no CPU limit, 2 GiB memory), max_batch_tokens 4096, max_batch_requests 8
- Host: AMD Ryzen 7 6800H with Radeon Graphics, 4 logical CPUs (shared by the embedding service and this client)
- Requests: one question per request through the gateway's TEI client (prefix "query: "), 4801 distinct self-built questions (mean 72 characters), 100 unmeasured warm-up requests and 1000 measured requests per run; closed loop with N requests in flight
- Budget: 150.0ms (`cache.embedding.timeout`; a lookup that exceeds it skips the semantic cache)

## Closed loop: N requests in flight

| In flight | Throughput | P50 | P90 | P99 | Max | Over budget | Errors |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 63 req/s | 15.0ms | 21.6ms | 39.3ms | 62.3ms | 0.0% (0/1000) | 0 |
| 2 | 74 req/s | 24.1ms | 37.4ms | 59.3ms | 80.2ms | 0.0% (0/1000) | 0 |
| 4 | 77 req/s | 49.0ms | 64.6ms | 104.2ms | 149.8ms | 0.0% (0/1000) | 0 |
| 8 | 86 req/s | 90.9ms | 109.7ms | 157.7ms | 178.6ms | 2.3% (23/1000) | 0 |
| 16 | 89 req/s | 176.1ms | 213.7ms | 266.9ms | 277.6ms | 91.9% (919/1000) | 0 |
| 32 | 91 req/s | 335.0ms | 416.2ms | 469.6ms | 479.7ms | 99.2% (992/1000) | 0 |

## Open loop: Poisson arrivals at a fixed mean rate

| Arrival rate | P50 | P90 | P99 | Max | Over budget | Errors |
|---:|---:|---:|---:|---:|---:|---:|
| 20 req/s | 15.5ms | 29.6ms | 59.8ms | 174.8ms | 0.1% (1/1000) | 0 |
| 40 req/s | 21.9ms | 47.8ms | 96.7ms | 143.2ms | 0.0% (0/1000) | 0 |
| 50 req/s | 28.8ms | 68.4ms | 139.8ms | 172.8ms | 0.7% (7/1000) | 0 |
| 60 req/s | 48.2ms | 133.8ms | 196.2ms | 249.9ms | 6.0% (60/1000) | 0 |
| 70 req/s | 91.7ms | 213.7ms | 278.3ms | 328.5ms | 31.5% (315/1000) | 0 |
| 80 req/s | 149.8ms | 292.6ms | 402.5ms | 426.1ms | 49.9% (499/1000) | 0 |
