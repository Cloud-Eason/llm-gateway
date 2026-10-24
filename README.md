> English | [中文](README.zh-CN.md)

# llm-gateway

A high-performance LLM inference gateway and observability platform (Go). Current status: **Phase 7a — usage metering through Kafka into a PostgreSQL ledger** (Phase 1: OpenAI-compatible API, streaming proxy, mock upstream, metrics framework; Phase 2: multi-tenancy, API key authentication, Admin API; Phase 3: distributed rate limiting and upstream protection; Phase 4: key pools, circuit breaking, retries and fallback; Phase 5: metrics, SLO alerting and Grafana dashboard; Phase 6: response cache — exact, singleflight and semantic, with a measured threshold). See [docs/DESIGN.md](docs/DESIGN.md) for the design document.

## Quick start

Requires **Go 1.26+** (the `go` directive in `go.mod`, dictated by dependencies such as prometheus/client_golang) and Docker Compose v2.

```bash
make tidy               # fetch dependencies
make test-race          # unit tests + race detector (no Docker needed)
make test-integration   # integration tests: testcontainers starts PG/Redis (requires Docker)

# Start with Docker: gateway + mockllm + postgres + redis-stack; the migrate container runs migrations first
export ADMIN_TOKEN=$(openssl rand -hex 32)   # if unset, the Admin API is not started
make up                    # run in the background; make logs to view logs, make down to stop everything
make up PROFILES=obs       # additionally start Prometheus (:9090) + Grafana (:3000)
make up PROFILES=metering  # additionally start Kafka + the metering consumer; the gateway then records usage
make smoke                 # smoke test: create a tenant and key via the Admin API, then verify auth, streaming, fault injection, etc.
make metering-e2e          # disruptive: pauses Kafka, sends SIGTERM to the gateway, checks every request is counted once

# make down keeps the volumes: tenants and keys (Postgres), quota usage, upstream key cooldowns and dedupe state
# (main Redis, AOF), and Prometheus data all survive the next make up. The response cache (redis-cache) is not persisted.
make reset                 # start from a clean state: delete the Postgres, Redis, Prometheus, Kafka and
                           # metering spool volumes, keep the downloaded embedding model
make reset-all             # delete every volume, including the embedding model cache (about 470 MB is
                           # downloaded again on the next start)

# Override host ports on conflicts: GATEWAY_HOST_PORT / ADMIN_HOST_PORT / MOCK_HOST_PORT / MOCK_B_HOST_PORT /
# POSTGRES_HOST_PORT / REDIS_HOST_PORT / PROMETHEUS_HOST_PORT / GRAFANA_HOST_PORT, for example:
MOCK_HOST_PORT=19000 MOCK_B_HOST_PORT=19001 REDIS_HOST_PORT=16379 make up
MOCK=http://localhost:19000 MOCK_B=http://localhost:19001 make smoke
```

Running locally (with PG/Redis started by compose): `make migrate && make run-gateway`, and `make run-mock` in another terminal.

## Usage

```bash
# 1. An admin creates a tenant and a key (the Admin API listens only on 127.0.0.1:8081; write operations require X-Admin-Actor)
A=(-H "Authorization: Bearer $ADMIN_TOKEN" -H "X-Admin-Actor: alice")
curl -s "${A[@]}" localhost:8081/admin/tenants -d '{"name":"acme"}'
curl -s "${A[@]}" localhost:8081/admin/keys -d '{"tenant_id":"<id>","name":"ci","allowed_models":["*"],"rpm_limit":60,"tpm_limit":100000}'
#    the api_key in the response is shown only this once

# 2. Any OpenAI SDK works by changing base_url
curl -s localhost:8080/v1/chat/completions -H "Authorization: Bearer sk-gw-..." \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}'
```

Admin API: `/admin/tenants`, `/admin/keys`, `/admin/keys/{id}/quota`, `/admin/usage`, `/admin/usage/upstream`, `/admin/audit`; see DESIGN.md §10.5.

Usage metering (DESIGN.md §17): every request that reaches the cache or routing produces one usage event, published to Kafka without blocking the request; `cmd/metering` adds them to `usage_daily` (per key, model and price snapshot) and `upstream_usage_daily` (every upstream attempt per upstream key, to reconcile against upstream bills).
- Exactly-once counting: events carry a gateway-generated `event_id` (not the client's `X-Request-ID`, which can repeat); the consumer deduplicates and adds up a whole batch in one PostgreSQL transaction and commits Kafka offsets only after it.
- Kafka unavailable: events go to a disk spool on a volume (1 GiB per instance) and are replayed when Kafka is back; a watchdog also spools events when a broker hangs instead of refusing connections. On shutdown, queued events are sent within the shutdown timeout, the rest spooled.
- Verified against real Kafka and PostgreSQL: a hung broker during publishing, a consumer killed between its transaction and its offset commit, SIGTERM with events still in memory — each request counted exactly once.
Disabling a key takes effect in under a second; if the Pub/Sub message is lost, the worst case is 30s (L1 TTL), and if the Redis delete fails, the worst case is 5min (L2 TTL); see §10.3.

Rate limiting (DESIGN.md §11): each key's RPM, TPM and daily/monthly token quotas are checked atomically in a single Redis Lua script; rejected requests consume no allowance.
Every response carries OpenAI-style `x-ratelimit-{limit,remaining,reset}-{requests,tokens}` headers, and a 429 carries `Retry-After`.
TPM is reserved as "prompt estimate + output limit"; when the request finishes, it is settled against the upstream's actual usage (refund the difference or charge the shortfall). On the upstream side there is a Redis token bucket (rate) and a local semaphore (concurrency); when saturated, a request waits at most 2s and then gets a 503.
When Redis fails (50ms timeout; after 5 consecutive failures the short-circuit breaker opens for 5s), the gateway falls back by default to an in-process token bucket (1/N of the allowance per instance).

Multi-instance accuracy (integration test): 3 instances sent 32422 requests within 3 seconds (about 180x the upper bound); 179 were admitted, against a theoretical upper bound of 180.
Resilience (DESIGN.md §14): each provider can be configured with multiple upstream keys (smooth weighted round-robin; 401/402/429 put a key into cooldown with a transparent key switch);
one sliding-window circuit breaker per target (failure rate + slow-call rate based on TTFT for streaming); 5xx/connection errors are retried once before the first chunk (full jitter, retry traffic ≤ 10%), while timeouts go straight to fallback;
fallback follows the alias's target chain, skipping targets that lack the capabilities the request needs (tools / json_schema / vision).
The response headers `X-Gateway-Provider`, `X-Gateway-Fallback` and `X-Gateway-Attempts` (e.g. `mock/mock-1#m1:500,mock-b/mock-1#b0:ok`) aid troubleshooting.

Measured prompt-estimate bias against DeepSeek: English estimate/actual ≈ 1.17, Chinese ≈ 1.36 (DeepSeek uses fewer tokens for Chinese). Both are overestimates and are refunded at settlement; see DESIGN.md §11.3.

Metrics: `curl localhost:8080/metrics` (`llm_*`, `gateway_auth_*`, `gateway_redis_*`, `gateway_processing_seconds`, `gateway_resilience_wait_seconds`, Go runtime metrics).

Observability (DESIGN.md §15): after `make up PROFILES=obs`, Grafana (:3000) automatically loads the "LLM Gateway" dashboard (overview / cost / cache / resilience, with `model`, `provider` and `tenant` variables).
The dashboard is generated by `tools/dashgen` (`make dashboards`); `go run ./tools/dashgen -check http://localhost:9090` checks that every panel has data.
Alerts define SLOs with multi-window, multi-burn-rate rules (availability 99.5%: counting only failures the gateway ultimately could not recover; gateway processing time 99% < 50ms; streaming TTFT 95% < 3s); rule tests: `make test-rules`.

Using a real upstream: `export DEEPSEEK_API_KEY=...` before starting, and use the model name `chat-default`.

## Layout

| Path | Description |
|---|---|
| `cmd/gateway` | Gateway entry point: `serve` (default) and `migrate up/down/status` subcommands |
| `cmd/mockllm` | Mock upstream (latency, error rate, 429s and hangs are all configurable, and can be changed at runtime) |
| `internal/openai` | OpenAI protocol types; unknown fields passed through; unified error format |
| `internal/provider` | Provider/Stream interfaces, error classification, registry, key pool (SWRR + cooldown shared via Redis) |
| `internal/provider/openaicompat` | Adapter and SSE parser shared by DeepSeek / OpenAI / mock |
| `internal/router` | Model alias → ordered target list; executor: capability matching, circuit breaking, key selection, retries, fallback |
| `internal/resilience` | Sliding-window circuit breaker, full jitter backoff, retry budget |
| `internal/api` | `/v1/chat/completions`, `/v1/models`, SSE writing, error mapping |
| `internal/server` | Middleware (request_id, access log, panic recovery), health checks, `/metrics`, graceful shutdown |
| `internal/observability` | slog logging, request_id, Prometheus metrics (all metrics defined in one place) |
| `deploy/` | Dockerfile, compose (grouped by profile), Prometheus and Grafana provisioning |
| `internal/config` | YAML + environment variables |
| `internal/auth` | API key generation and verification, L1/L2 auth cache, Pub/Sub invalidation, delayed double delete |
| `internal/admin` | Admin API: static token, X-Admin-Actor, auditing |
| `internal/store` | PostgreSQL access layer (pgx), in-transaction audit logging, goose migrations |
| `internal/ratelimit` | Token bucket Lua scripts, TPM reservation and settlement, quotas, Redis short-circuit breaker and degraded mode, upstream rate/concurrency protection |
| `internal/tokenize` | Prompt token estimation with tiktoken (o200k_base, offline encoding table) |
| `tools/dashgen` | Generates the Grafana dashboard JSON and checks panel expressions and data |
| `deploy/prometheus/rules`, `tests` | SLO recording rules and alerts, promtool rule tests |
| `tools/tokencheck` | Compares tiktoken estimates with the upstream's actual prompt_tokens (requires a real API key) |
| `internal/metering`, `cmd/metering` | Usage events: publisher with disk spool (gateway side), batch consumer into the PostgreSQL ledger |
| `internal/cache` | Response cache: exact cache, singleflight, semantic cache (RediSearch HNSW, TEI embeddings, language whitelist, embedding in-flight cap) |
| `tools/semeval` | Semantic cache threshold evaluation: dataset fetch and generation, pairwise and retrieval evaluation, language-detector check |
| `tools/cachereplay` | Embedding latency under load, abandoned-request and in-flight cap experiments |
| `loadtest/` | Load tests: compose overlay (CPU pinning, memory limits, Nginx), k6 scripts, scenario runners, committed results |
| `tools/loadreport` | Generates `docs/loadtest-report.md` from the committed load-test results |
| `tools/clockcheck` | Checks the WSL2 VM clock before measurements (rate against the host, wall-clock steps, scheduling stalls) |
| `internal/testinfra` | testcontainers for integration tests (separate schema / Redis prefix per test) |
| `migrations/` | goose SQL migrations, embedded into the binary |

## Datasets and models used in the semantic cache evaluation

The semantic cache threshold is evaluated with public datasets plus a small self-built set (DESIGN.md §16.10). Public data is not redistributed in this repository: `go run ./tools/semeval/fetch` downloads the held-out splits at evaluation time, and only checksums are committed (`tools/semeval/data/public_manifest.json`).

| Dataset | Used for | Source and license |
|---|---|---|
| Quora Question Pairs (QQP) | English pairs; retrieval filler questions | Quora, via the GLUE benchmark (`nyu-mll/glue`, config `qqp`). Use is subject to Quora's Terms of Service (non-commercial). |
| PAWS (`labeled_final`) | English adversarial pairs | Google Research, [google-research-datasets/paws](https://github.com/google-research-datasets/paws). "May be freely used for any purpose"; data source: Google LLC. Zhang, Baldridge and He, *PAWS: Paraphrase Adversaries from Word Scrambling*, NAACL 2019. |
| PAWS-X (`zh`) | Chinese pairs | Google Research, same terms as PAWS. Yang, Zhang, Tar and Baldridge, *PAWS-X: A Cross-lingual Adversarial Dataset for Paraphrase Identification*, EMNLP 2019. |
| Self-built hard negatives (`tools/semeval/data/anchors.jsonl`) | English entity / number / time-unit hard negatives | Generated for this project with DeepSeek; prompts in `tools/semeval/gen/main.go`. |

Embedding models: [intfloat/multilingual-e5-small](https://huggingface.co/intfloat/multilingual-e5-small) (MIT, default) and [BAAI/bge-small-en-v1.5](https://huggingface.co/BAAI/bge-small-en-v1.5) (MIT, English-only comparison), served by [text-embeddings-inference](https://github.com/huggingface/text-embeddings-inference). Note that multilingual-e5 lists Quora duplicate questions among its training data, so QQP results may be optimistic.

## Semantic cache evaluation results

multilingual-e5-small, test split, threshold chosen on the tune split; a 20k-entry RediSearch HNSW index. Full write-up: DESIGN.md §16.10; report and per-threshold numbers in [`tools/semeval/results/`](tools/semeval/results/).

| Set | Threshold | Correct hits | Wrong hits | False hits |
|---|---:|---:|---:|---:|
| English, QQP + self-built (pooled) | **0.993** | 19.6% | 0.9% | 0.9% |
| QQP (public) | 0.993 | 6.8% | 1.4% | 0.7% |
| Self-built hard negatives | 0.993 | 44.7% | 0.0% | 1.7% |
| PAWS / PAWS-X zh (public, adversarial) | none keeps bad hits ≤ 1% up to 0.999 | | | |

- **Correct hit**: a paraphrase finds its own cached question. **Wrong hit**: a paraphrase finds a *different* cached question (the user gets another question's answer). **False hit**: a question that must not hit (same wording, different entity / number / unit) finds any cached entry. The threshold allows at most 1% (wrong + false hits) over all queries.
- The gateway's default `semantic_threshold` is 0.993. Only English queries use the semantic cache by default (`cache.embedding.semantic_languages: [en]`); every other language uses the exact cache only. No threshold made Chinese safe on PAWS-X, and languages that were not evaluated cannot be shown safe either. The gateway warns at startup when the embedding service runs a model other than the evaluated one.
- PAWS is excluded from the English threshold: e5-small cannot tell apart sentences that only swap roles or word order, a known limitation.
- The self-built set was reviewed blind by an LLM, cross-checked by a second LLM session and confirmed by the author (96.6% agreement on 89 pairs in the last round); it is not a human-reviewed dataset.
- QQP wrong hits are pessimistic: 37 of the 38 at the chosen thresholds hit a question with the same meaning that QQP did not label as a duplicate (reviewed by an LLM, not cross-checked; numbers not adjusted).
- **bge-small-en-v1.5** (English-only alternative, threshold 0.988): pooled English correct hits 22.4% with 1.03% bad hits; self-built 52.2% correct hits (vs 44.7% for e5); PAWS false hits 8.2% at 0.999 (vs 24.8%). Thresholds differ per model and must be evaluated for each. Details: DESIGN.md §16.10.
- **Embedding latency** (multilingual-e5-small on text-embeddings-inference, CPU only, 4 vCPUs): about 15ms per question; throughput saturates near 90 embeddings/s. P99 stays within the 150ms lookup budget up to about 50 lookups/s. The default cap of 8 embedding calls in flight per gateway instance kept timeouts at or under 0.6% up to 120 lookups/s (vs 97% timed out without a cap); lookups over the cap skip the semantic cache at once. Details: DESIGN.md §16.11, [`tools/cachereplay/results/`](tools/cachereplay/results/).

![Retrieval rates against the threshold](tools/semeval/results/intfloat_multilingual-e5-small_retrieval.svg)

## Load tests

What the gateway itself costs and how it behaves under load, on one development machine (DESIGN.md §18). The core metric is the latency the gateway adds, read from its own processing-time histogram and cross-checked against the same load sent through the gateway and directly to the mock upstream. Every run uses a constant arrival rate (k6 `constant-arrival-rate`, no coordinated omission), has metering to Kafka on, is repeated at least 3 times, and checks that the usage ledger counted exactly the requests k6 completed. The load generator, the gateway and the dependencies are pinned to separate vCPUs of one 4-vCPU WSL2 VM, so the limits measured are this machine's, not the gateway's.

Full results: [`docs/loadtest-report.md`](docs/loadtest-report.md), generated by `go run ./tools/loadreport` from [`loadtest/results/`](loadtest/results/), with Grafana screenshots. Summary (median of 3 runs, range in the report; mock upstream with a fixed 50 ms latency):

| What | Result | Conditions |
|---|---|---|
| Gateway overhead, non-streaming | P50 1.3 ms; P99 5.3 / 8.1 / 13.2 ms | 150 / 300 / 450 req/s, one instance on 2 pinned vCPUs, metering on, cache off; gateway processing-time histogram, 17k–52k requests per window |
| Gateway overhead, streaming (50 tokens) | P50 1.4–1.6 ms; P99 6.4 / 7.5 / 10.5 ms | 25 / 50 / 100 streams/s; no streaming knee of the gateway below the mock's limit |
| Client latency added | P50 +2.2 ms (non-streaming), +2.5–3.0 ms (streaming) | through the gateway vs direct to the mock; P99 differences are read against the machine's noise floor (in the report) |
| Concurrent streams | ~1,000 open SSE streams, all completed; peak RSS 281 MiB | one instance, 768 MiB limit; goroutines and descriptors back to the pre-run level, heap back after a forced GC |
| Rate limiting across 3 instances | RPM: 2,399 admitted vs bound 2,400; TPM: 239,496 tokens vs bound 240,000 | 3 instances behind Nginx, 100 req/s for 3 min, identical in all 3 runs |
| Upstream failing 50% of the time | 100% client success; breaker opens, fallback serves | 150 req/s, 120 s of injected errors; also 100% with 50% hangs, each hang held for the 5 s total timeout used in that scenario (DESIGN §12 items 18–19) |
| Metering | usage ledger = requests completed, in every run (over a million requests) | Kafka publisher, batch consumer, PostgreSQL ledger |
| Cache replay | Zipf s = 1.0: 85.5% hits (23.2% semantic); semantic hit P50 27 ms vs miss 80 ms | 974-question pool, 50% paraphrased requests, from an empty cache — shows the mechanism, not a production hit rate |

The limits measured belong to this one 4-vCPU WSL2 VM (load generator, gateway, mocks and every dependency together), not to the gateway. Reproducing a run:

```bash
METERING_BROKERS=kafka:9092 ADMIN_TOKEN=... docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.loadtest.yml \
  --profile metering --profile obs up -d
loadtest/calibrate.sh                                   # the mock must not be the bottleneck (§18.4)
MODE=unary RATES="150 300 450" loadtest/baseline.sh     # through the gateway and direct to the mock, 3 runs each
loadtest/streams.sh; KIND=error loadtest/fault.sh; PART=rpm loadtest/multi.sh
go run ./tools/loadreport
```
