# LLM Gateway Design Document (v0.10, confirmed: §18 Phase 8 added)

> This document is the design baseline written before any code: overall architecture, core interfaces, data model, and key design trade-offs.
> Once confirmed, each Phase is implemented against it; any deviation found during implementation is recorded back here.

---

## 0. Environment and Scope Notes

| Item | Current state | Handling |
|---|---|---|
| Go | **Minimum 1.26** (the `go` directive in `go.mod` is authoritative; dictated by dependencies such as prometheus/client_golang); 1.27.3 is installed locally (`~/.local/go`) | The Dockerfile builds with `golang:1.27-alpine` |
| k6 | Not installed | Run it via the `grafana/k6` Docker image; no local install needed |
| Ports | Host port 9000 is taken by another project | Every host port in compose can be overridden with `*_HOST_PORT`, e.g. `MOCK_HOST_PORT=19000 make up` |
| Machine | 4 cores / 7 GB (WSL2) | The full stack (Kafka+RabbitMQ+Redis Stack+PG+Prom+Grafana+Jaeger) needs about 3–4 GB. Use **compose profiles** to start only what each Phase needs; run Kafka as a single KRaft node with a capped heap |
| Load test credibility | k6, gateway and mock compete for the same 4 cores | Use **cpuset** to pin k6, gateway and mock to different cores (default k6→0, gateway→1-2, mockllm→3, adjustable via environment variables) and state the pinning in the report; express gateway overhead as the **difference** between "direct to mock" and "through the gateway" |
| Kafka memory | — | `KAFKA_HEAP_OPTS=-Xmx512m` |

**Confirmed technology choices** (rejected options and reasons in parentheses):
- Routing: **standard library `net/http.ServeMux`** (since Go 1.22 it supports methods and path parameters such as `"POST /v1/x/{id}"`; the project minimum of 1.26 satisfies this). Phase 1 was already built on it, and we decided not to switch to chi: there are few routes, middleware is already the standard `func(http.Handler) http.Handler`, and when the Admin API and business API need different authentication we simply wrap two sub-muxes with different middleware; one fewer dependency. The reason for rejecting gin still stands (`gin.Context` wraps the ResponseWriter, making SSE flushing and disconnect detection less direct than with the standard library).
- Configuration: **koanf** (viper has global state, case-insensitive keys and heavy dependencies; koanf is lighter and easier to test)
- Kafka: **franz-go** (pure Go, fast, supports idempotent producers and consumer groups with manual commits)
- Logging: `log/slog` JSON handler
- LRU: `hashicorp/golang-lru/v2/expirable`
- Token estimation: `pkoukk/tiktoken-go` (cl100k/o200k; DeepSeek uses a different tokenizer, so this is only used for the **reservation estimate**, and the upstream usage is authoritative at settlement — which is exactly why reconciliation is needed)

---

## 1. Overall Architecture

```
                        ┌──────────────────────────── Gateway instance (×N, stateless) ─────────────────────┐
                        │                                                                                   │
Client ──HTTP/SSE──▶  RequestID → Recover → AccessLog → Metrics(inflight) → Auth → RPM rate limit           │
                        │                                                         │                         │
                        │                                              ChatHandler (parse body)             │
                        │                                                         │                         │
                        │                         ┌──── exact cache / semantic ◀──┤ hit → return / SSE replay│
                        │                         │ miss                                                    │
                        │                         ▼                                                         │
                        │          quota check + TPM reservation (Redis Lua)                                │
                        │                         ▼                                                         │
                        │   Router: alias → [ (provider, model) primary, fallback1, fallback2 ... ]         │
                        │      for each candidate:                                                          │
                        │         CircuitBreaker(provider+model) allows?                                    │
                        │           for attempt in retry(budget):                                           │
                        │               KeyPool.Pick() (skip cooling keys) → upstream limit/permit → call   │
                        │                         ▼                                                         │
                        │   TPM settle (refund/charge) / quota add / cache write / Prometheus / UsageEvent→queue│
                        └──────────────┬───────────────────────────────┬────────────────────────────────────┘
                                       │                               │ async
                                 Redis Stack                         Kafka ──▶ cmd/metering ──▶ PostgreSQL(usage_daily)
                         (rate-limit buckets/quota counters/cooldown/
                          cache/vector index/auth L2 cache + Pub/Sub invalidation)

Async: Client ─POST /v1/gateway/batches─▶ Gateway ─(write PG: batches/batch_items)─▶ RabbitMQ ─▶ cmd/worker
       worker: prefetch bounds concurrency + reuses the same upstream limits/KeyPool/breakers ─▶ results to PG ─▶ polling / webhook
```

The async batch path is `/v1/gateway/batches` (not `/v1/batches`; see §5.6).

**Stateless principle**: a gateway instance holds only two kinds of local state — (1) caches that can be lost (the auth LRU); (2) a deliberately local view (circuit breakers, see §5.3). All other shared state lives in Redis, so instances can be scaled freely.

### 1.1 Request processing order and rationale

| Order | Step | Why it sits here |
|---|---|---|
| 1 | Auth | Every later step needs the tenant/key identity |
| 2 | RPM | Depends only on identity and does not need the body parsed; as middleware it is the cheapest way to absorb a flood |
| 3 | Parse body + model permission check | Return 403 early |
| 4 | **Cache lookup** | **Before TPM**: a cache hit consumes no upstream tokens, so it should not be charged against TPM/quota (it does count toward RPM, so the cache cannot be used to hammer the endpoint) |
| 5 | Quota check + TPM reservation (§11) | Only a cache miss actually spends upstream tokens |
| 6 | Routing / circuit breaking / retry / fallback | See §5 |
| 7 | Finalization | Settlement, cache write, metrics, usage event — done in a `defer` so it runs whether the request succeeds or fails and whether or not the client disconnected |

---

## 2. Directory Layout

Minor adjustments to the originally proposed layout:

```
llm-gateway/
  cmd/{gateway,worker,metering,mockllm}/main.go
  internal/
    openai/         # OpenAI protocol types (unknown fields passed through), error format
    api/            # handlers, SSE writer, error mapping
    server/         # middleware, health checks, /metrics, graceful shutdown
    mockllm/        # mock upstream implementation (cmd/mockllm is just the entry point)
    auth/           # Authenticator, KeyStore(PG), two-level cache, Admin handler
    ratelimit/      # TokenBucket(Lua), TPM reconcile, Quota, degradation policy, upstream concurrency semaphore
    provider/       # Provider interface, openaicompat/ (shared by DeepSeek/OpenAI/mock), providertest/, KeyPool
    router/         # alias → candidate chain + fallback orchestration (breaker check → retry → pick key → next candidate)
    resilience/     # CircuitBreaker, retry/backoff primitives (called by router, provider-agnostic)
    cache/          # exact, semantic, singleflight, embedding client
    batch/          # RabbitMQ topology, producer, consumer
    metering/       # UsageEvent, Kafka publisher (with local buffer), consumer aggregation
    store/          # pgx pool, per-table repositories, transactions + audit writes (keeps SQL out of auth/metering/batch)
    admin/          # Admin API: handlers, admin token and X-Admin-Actor middleware (Phase 2)
    testinfra/      # testcontainers: PG/Redis container startup, per-test schema / Redis prefix (Phase 2)
    observability/  # metrics.go, tracing.go, logger.go
    config/
  migrations/       # goose-format 00001_init.sql ..., bundled into the binary via embed.go
  deploy/{docker-compose.yml, grafana/, prometheus/, nginx/}
  loadtest/{scripts/, data/, REPORT.md}
  docs/DESIGN.md
```

`internal/router` already exists in Phase 1 (alias → target list). Phase 4 merges the "pick candidate → circuit breaker → retry → pick key → fallback" orchestration into it: the router already owns the candidate chain, so the orchestration belongs right next to it. `resilience` only provides business-agnostic circuit breaker and backoff primitives; handlers call only the router and are unaware of fallback.

> Note: the actual Phase 1 interfaces differ slightly from the §3 draft — `Provider` methods take no `UpstreamKey` parameter (in Phase 1 each provider uses a single key). The signatures change when Phase 4 introduces the KeyPool; the code is authoritative.

---

## 3. Core Interfaces

### 3.1 OpenAI-compatible types (excerpt)

```go
package openai

type ChatCompletionRequest struct {
    Model            string          `json:"model"`
    Messages         []Message       `json:"messages"`
    Temperature      *float64        `json:"temperature,omitempty"` // pointer: distinguishes "not sent" from "0"
    TopP             *float64        `json:"top_p,omitempty"`
    MaxTokens        *int            `json:"max_tokens,omitempty"`
    Stream           bool            `json:"stream,omitempty"`
    StreamOptions    *StreamOptions  `json:"stream_options,omitempty"`
    Stop             json.RawMessage `json:"stop,omitempty"`
    Seed             *int            `json:"seed,omitempty"`
    Tools            json.RawMessage `json:"tools,omitempty"`        // passed through, not parsed
    ResponseFormat   json.RawMessage `json:"response_format,omitempty"`
    User             string          `json:"user,omitempty"`
    // Unknown fields: preserved and passed through to the upstream for compatibility
    Extra map[string]json.RawMessage `json:"-"`
}

type Message struct {
    Role    string          `json:"role"`
    Content json.RawMessage `json:"content"` // string or multimodal array, passed through
    Name    string          `json:"name,omitempty"`
    ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
    ToolCallID string          `json:"tool_call_id,omitempty"`
}

type Usage struct {
    PromptTokens     int `json:"prompt_tokens"`
    CompletionTokens int `json:"completion_tokens"`
    TotalTokens      int `json:"total_tokens"`
}

type ErrorResponse struct {
    Error struct {
        Message string  `json:"message"`
        Type    string  `json:"type"`  // invalid_request_error | authentication_error | permission_error | rate_limit_error | insufficient_quota | api_error | upstream_error
        Param   *string `json:"param"`
        Code    *string `json:"code"`
    } `json:"error"`
}
```

### 3.2 Provider

```go
package provider

// Provider adapts the protocol of one upstream vendor; it does not deal with retries, circuit breaking or key selection.
type Provider interface {
    Name() string
    ChatCompletion(ctx context.Context, key UpstreamKey, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
    ChatCompletionStream(ctx context.Context, key UpstreamKey, req *openai.ChatCompletionRequest) (Stream, error)
}

// The caller is responsible for closing a Stream; when ctx is canceled, Recv must return an error promptly and close the underlying connection.
type Stream interface {
    Recv() (*openai.ChatCompletionChunk, error) // io.EOF means normal end of stream
    Usage() *openai.Usage                        // available after the stream ends (include_usage)
    Close() error
}

type UpstreamKey struct {
    ID     string // stable ID from config (for logs/metrics; never exposes the secret)
    Secret string
}

// UpstreamError normalizes upstream errors for retry/circuit-breaker/cooldown classification.
type UpstreamError struct {
    StatusCode int
    RetryAfter time.Duration
    Kind       ErrorKind // Timeout | ConnRefused | RateLimited | QuotaExhausted | Unauthorized | Server | BadRequest | Canceled
    Err        error
}
```

DeepSeek and OpenAI both speak the OpenAI-compatible protocol and share a single `openaicompat` implementation; the differences (base URL, model names, DeepSeek's `reasoning_content` field, etc.) are handled through configuration and small hooks.

### 3.3 Key pool

```go
type KeyPool interface {
    // Pick returns a usable key; exclude is used to switch keys when retrying the same request.
    Pick(ctx context.Context, provider string, exclude map[string]bool) (UpstreamKey, error) // ErrNoKeyAvailable
    // Report updates key state based on the outcome (401/402/429 → cooldown).
    Report(ctx context.Context, provider string, key UpstreamKey, err error)
}
```

### 3.4 Circuit breaker

```go
package resilience

type State int // Closed, Open, HalfOpen

type CircuitBreaker interface {
    // Allow decides whether to let the call through; if allowed, it returns a done callback that must be called exactly once when the call finishes.
    Allow() (done func(outcome Outcome), err error) // ErrCircuitOpen / ErrTooManyProbes
    State() State
}

type Outcome struct {
    Success  bool          // whether this counts as a failure is decided by the Classifier; 4xx client errors are not failures
    Duration time.Duration // used for slow-call accounting
}
```
The `done` callback carries the **generation** captured at Allow time; after a state transition, results from an old generation are discarded (this prevents a slow request sent before Open from coming back during Half-Open and polluting the probe result — gobreaker does the same).

### 3.5 Rate limiting

See §11 (Phase 3 detailed design) for the interface and flow. Key points: RPM is a single Redis call; TPM reservation and the quota check run in the same Lua script;
`Reservation.Settle(actual)` settles on every path; upstream rate uses a Redis token bucket, and upstream concurrency uses a local semaphore.

### 3.6 Cache

```go
package cache

type Entry struct {
    Response  *openai.ChatCompletionResponse
    CreatedAt time.Time
}

type Lookup struct {
    TenantID string
    Request  *openai.ChatCompletionRequest
}

type Cache interface {
    Get(ctx context.Context, l Lookup) (*Entry, Layer, bool, error) // Layer: exact | semantic
    Set(ctx context.Context, l Lookup, e *Entry) error
}
```

### 3.7 Metering

```go
package metering

type UsageEvent struct {
    RequestID        string    `json:"request_id"`
    Timestamp        time.Time `json:"ts"`
    TenantID, APIKeyID string
    Model, Provider  string    // Model = logical alias; UpstreamModel records the real model
    UpstreamModel    string
    PromptTokens, CompletionTokens int
    LatencyMs, TTFTMs int64
    CacheHit         string    // "", "exact", "semantic"
    Fallback         bool
    Status           int
}

type Publisher interface {
    Publish(e UsageEvent) // non-blocking; when the queue is full, drop the event and count it for alerting
    Close(ctx context.Context) error
}
```

---

## 4. Data Model (PostgreSQL)

```sql
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL UNIQUE,
    status      TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','disabled')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    name            TEXT NOT NULL,
    key_hash        BYTEA NOT NULL UNIQUE,           -- SHA-256(plaintext)
    key_prefix      TEXT NOT NULL,                   -- 'sk-gw-' + first 8 chars of the random part; for display/troubleshooting only
    allowed_models  TEXT[] NOT NULL DEFAULT '{}',    -- logical aliases; '{*}' = all; empty array = no models allowed (explicit grants)
    rpm_limit       INT NOT NULL,
    tpm_limit       INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','disabled')),
    expires_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ON api_keys (tenant_id);

CREATE TABLE quotas (
    api_key_id            UUID PRIMARY KEY REFERENCES api_keys(id) ON DELETE CASCADE,
    daily_token_limit     BIGINT,   -- NULL = unlimited
    monthly_token_limit   BIGINT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only: UPDATE/DELETE/TRUNCATE are rejected by triggers (§10.5)
CREATE TABLE audit_log (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor           TEXT NOT NULL,                   -- X-Admin-Actor, self-reported by the caller (§10.6)
    actor_verified  BOOLEAN NOT NULL DEFAULT false,  -- reserved: true once we move to per-person tokens
    action          TEXT NOT NULL,                   -- tenant.create | key.update | ...
    target_type     TEXT NOT NULL,
    target_id       TEXT NOT NULL,
    before          JSONB,
    after           JSONB,
    request_id      TEXT NOT NULL,
    remote_addr     TEXT
);
CREATE INDEX ON audit_log (target_id, id DESC);
CREATE INDEX ON audit_log (actor, id DESC);

-- (The model_prices table is obsolete: prices live in the target config and a price snapshot is stored at metering time; see §16.13)

CREATE TABLE usage_daily (
    day               DATE NOT NULL,
    tenant_id         UUID NOT NULL,
    api_key_id        UUID NOT NULL,
    model             TEXT NOT NULL,   -- logical alias
    provider          TEXT NOT NULL,
    upstream_model    TEXT NOT NULL,
    request_count     BIGINT NOT NULL DEFAULT 0,
    error_count       BIGINT NOT NULL DEFAULT 0,
    cache_hit_count   BIGINT NOT NULL DEFAULT 0,
    fallback_count    BIGINT NOT NULL DEFAULT 0,
    prompt_tokens     BIGINT NOT NULL DEFAULT 0,
    completion_tokens BIGINT NOT NULL DEFAULT 0,
    cost_usd          NUMERIC(18,8) NOT NULL DEFAULT 0,
    PRIMARY KEY (day, api_key_id, model, provider, upstream_model)
);
CREATE INDEX ON usage_daily (tenant_id, day);

-- Consumer-side idempotency: dedupe by request_id; partitioned by day, old partitions DROPped periodically (retention just needs to exceed Kafka retention)
CREATE TABLE processed_events (
    request_id  TEXT NOT NULL,
    day         DATE NOT NULL,
    PRIMARY KEY (day, request_id)
) PARTITION BY RANGE (day);

CREATE TABLE batches (
    id            TEXT PRIMARY KEY,                -- 'batch_xxx'
    tenant_id     UUID NOT NULL,
    api_key_id    UUID NOT NULL,
    status        TEXT NOT NULL,                   -- validating|in_progress|completed|failed|cancelled
    priority      SMALLINT NOT NULL DEFAULT 0,
    webhook_url   TEXT,
    total         INT NOT NULL,
    completed     INT NOT NULL DEFAULT 0,
    failed        INT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at  TIMESTAMPTZ
);

CREATE TABLE batch_items (
    batch_id    TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    custom_id   TEXT NOT NULL,
    request     JSONB NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',   -- pending|succeeded|failed
    attempts    INT NOT NULL DEFAULT 0,
    response    JSONB,
    error       JSONB,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, custom_id)
);
```

**Design notes**
- **Why SHA-256 rather than bcrypt/argon2**: an API key is 32 random bytes (256 bits of entropy), so dictionary attacks do not apply; the full argument is in §10.2.
- **Key format**: `sk-gw-` + base62(32 bytes), always 49 characters. The fixed prefix lets secret scanners (e.g. GitHub secret scanning) detect leaks.
- **usage_daily is the eventually consistent ledger**; real-time quota decisions use Redis counters (see §5.2). The two can be compared through the Admin API's reconciliation.
- **Cost**: prices live in the target config. When the gateway emits a usage event, it computes the cost using the **price at that moment** and writes a price snapshot into the event; `usage_daily` stores the snapshot and is never recomputed after the fact (§16.13).

---

## 5. Key Design Decisions

### 5.1 Rate-limiting algorithm: token bucket (Redis + Lua)

The full design is in §11 (algorithm comparison and burst semantics, TPM reservation and settlement, quotas, degradation, upstream protection, response headers, tests).
Two points referenced from other sections are kept here:

- **All keys use a hash tag**: `rl:{key_id}:rpm`, `rl:{key_id}:tpm`, `quota:{key_id}:d:20261021`, `quota:{key_id}:m:202610`; on the upstream side `up:{provider:upkey_id}:rpm`, `up:{provider:upkey_id}:tpm`. All state for one key_id lands in the same slot, so a single Lua script can operate on all of it; on a standalone Redis the hash tag has no side effects, and a later move to Cluster needs no code changes.
- **local degraded mode**: falls back to an in-process token bucket with a per-instance limit of L / N, where **N is fixed in config** (`ratelimit.instances`) rather than discovered dynamically: when Redis is down is precisely when there is no reliable source of membership information.
  - **Error analysis** (global limit L, configured N, actual instance count M):
    - Balanced load and M = N: the effective global limit is L, exact.
    - Unbalanced load: if a key's traffic concentrates on k instances (e.g. long-lived connection reuse, Nginx `ip_hash`), it gets at most `k·L/N`, which is **too strict**. In the extreme single-instance case it gets only L/N.
    - M > N (scaled out without updating config): each instance allows L/N, so up to `M·L/N` gets through, which is **too lenient**.
    - M < N (scaled in / instance down): at most `M·L/N`, **too strict**.
    - Conclusion: the global limit can only be exceeded when M > N, so N should be set to the **maximum** instance count; unbalanced load only makes the limit stricter, never exceeded. This goes into the README, and the `llm_ratelimit_degraded` metric is set while degraded.

### 5.2 Two-level auth cache

- L1: in-process expirable LRU, TTL 30s; L2: Redis, TTL 5min; L3: PG. Invalid keys are negatively cached for 10s.
- **Invalidation**: update PG first → then delete from Redis → then broadcast over Pub/Sub so each instance clears L1. Pub/Sub does not guarantee delivery, so the worst-case propagation delay = L1 TTL (30s).
- What is cached is the key's "authorization snapshot", never the plaintext. The full design (rationale for the invalidation order, delayed double delete, tenant disablement) is in §10.3.

### 5.3 Circuit breaker (in-house)

> The full Phase 4 design is in §14.3; where it differs from this section, §14 takes precedence.

- Granularity: provider + upstream model. **State is local to each instance**, not stored in Redis. Rationale: (1) a circuit breaker reflects "the downstream health I observe", and having each instance decide independently is standard industry practice (gobreaker, resilience4j and Envoy outlier detection are all local); (2) shared state would add a Redis round trip to every upstream call and couple Redis failures to breaker logic. Cost: each of the N instances must accumulate enough samples on its own before it opens, which is acceptable.
- Sliding window: **time-based ring of buckets** (e.g. 10 × 1s), each bucket tracking total / failures / slow; O(1) updates, summed when the window is read.
- Open condition: requests in the window ≥ `min_requests` (so 1 failure out of 2 requests does not trip at 50%) and (failure rate ≥ `failure_rate` or slow-call ratio ≥ `slow_call_rate`).
- Open → after `open_duration` → Half-Open: allow at most `half_open_max_probes` concurrent probes; all succeed → Closed (window cleared), any failure → Open.
- **What counts as a failure**: 5xx, timeouts, connection errors. **Not** failures: 4xx client errors (the user's fault, not a sign of upstream ill health), client cancellation (ctx.Canceled), and upstream 429 (a *key-level* problem, handled by KeyPool cooldown rather than tripping the whole provider).
- Compared with **sony/gobreaker**: gobreaker counts within a fixed interval (reset to zero when `Interval` expires) plus a user-defined `ReadyToTrip(counts)`; it has no slow-call concept and no true sliding window (counts drop to zero abruptly at interval boundaries). This implementation is closer to **resilience4j**: sliding window + failure rate + slow-call rate + minimum request count. The generation mechanism is the same as gobreaker's.

### 5.4 Retry and fallback orchestration

> The full Phase 4 design is in §14 (where it differs from this section, §14 takes precedence; e.g. timeouts are not retried on the same target but fall back immediately, and a retry budget and capability matching are added).

```
for candidate in alias.chain:                     # across providers: fallback
    if breaker[candidate].open: record skip; continue
    for attempt in 0..max_retries:                # same provider: retry
        if budget insufficient for another attempt: break
        key = keypool.pick(exclude=failed keys)     # retries prefer a different key
        result = call(...)
        if ok: return
        if !retryable(err): 
            if err is a client error (400): return err   # switching provider won't help
            break                                  # e.g. key 401 with no other key → go to fallback
        sleep(full_jitter_backoff(attempt))
return 503 (all candidates unavailable) / 504 (budget exhausted by timeouts)
```
- Backoff: `sleep = rand(0, min(cap, base·2^n))` (AWS full jitter), avoiding synchronized retry storms.
- **Total timeout budget**: one deadline per request (e.g. 60s); each attempt's timeout = min(per-attempt timeout, remaining budget).
- **Retry budget (optional bonus)**: global retry volume stays under X% of normal request volume (the Finagle / gRPC retry throttling idea), so a widespread upstream outage does not amplify traffic.
- 400 does not fall back (the request itself is bad); neither do errors like context too long (unless the fallback model has a larger window — we don't take on that complexity).

**The streaming "commit point"**
- After calling `ChatCompletionStream`, **first Recv the first chunk internally** (bounded by the TTFT timeout); only once it arrives do we write the `200` response header and the first SSE event. Any failure before that can be retried or fall back, completely transparently to the client.
- Once the first byte is written the status code can no longer change; later failures end with a `data: {"error": {...}}` event and a closed connection (OpenAI clients recognize this shape).
- Client disconnect: `r.Context()` is canceled → propagates to the upstream request ctx → the upstream TCP connection closes (generation stops, billing stops). A test verifies the mock actually observes the disconnect.

**Timeout layers**
| Timeout | Implementation |
|---|---|
| Connect | `net.Dialer.Timeout` + `TLSHandshakeTimeout` |
| First token (TTFT) | Non-streaming: `Transport.ResponseHeaderTimeout`; streaming: a timer wrapping the first Recv |
| Idle between chunks | Streaming idle timer reset on every Recv (covers an upstream that hangs without disconnecting, which is often overlooked) |
| Total | context deadline |

**Key cooldown** (state in Redis: `SET cool:{provider}:{keyID} reason PX ttl`, shared by all instances)
| Upstream status | Meaning | Cooldown |
|---|---|---|
| 429 | Rate limited | Upstream `Retry-After`, otherwise 30s |
| 402 / insufficient_quota | Balance exhausted | Long cooldown (e.g. 1h), alert |
| 401 / 403 | Key invalid/revoked | Long cooldown + alert (needs manual action) |

Selection strategy: smooth weighted round robin (Nginx SWRR) with weights from config; optionally weighted dynamically by the remaining capacity of the upstream token bucket.

**If every key of a provider is in cooldown → treat the provider as unavailable and fall back to the next candidate immediately**: no retry and no backoff (cooldowns are usually seconds to hours, so a few hundred milliseconds of backoff is pointless), and it is **not counted as a circuit-breaker failure** (it is a capacity problem, not an upstream health problem; counting it would leave the breaker open after capacity returns). It is recorded as `deepseek:no_key` in the `x-gateway-attempts` response header. If the whole chain is unavailable, return 503 with `Retry-After` set to the shortest remaining cooldown across all candidates.

### 5.5 Caching

> The full Phase 6 design is in §16; where it differs from this section, §16 takes precedence (e.g. the header that explicitly opts into caching takes the values `allow` / `bypass` / `refresh`, fallback responses are not cached, and the cache uses a separate Redis instance).

**Exact cache**
- key = `SHA-256(tenantID ‖ alias ‖ canonical_json(messages) ‖ canonical(temperature, top_p, max_tokens, stop, seed, tools, response_format, ...))`. Canonical JSON: sorted keys, insignificant whitespace removed. Output-affecting parameters are **allowlisted** rather than denylisted — new parameters are part of the key by default; better to miss more often than to hit wrongly.
- Enabled when: `temperature == 0`, or the request header `x-gateway-cache: force` (all OpenAI SDKs support extra headers); `x-gateway-cache: bypass` forces a bypass.
- Only complete successful responses with `finish_reason == "stop"` are cached (`length` truncation and tool_calls depend on config).
- Streaming miss: upstream chunks are assembled while being forwarded, and the cache is written once the stream completes. Hit: the full response is split into chunks and replayed in SSE format (including `[DONE]` and the usage chunk).

**singleflight**
- In-process `x/sync/singleflight`, same key as above. It only dedupes within one instance — a cross-instance stampede costs at most N upstream calls, N = number of instances, which is acceptable; a distributed lock would add a Redis round trip to every miss.
- **Pitfall**: if the leader's client disconnects, the shared upstream call is canceled and every follower fails with it. Fix: the shared call uses a **ctx detached from the request** (with its own timeout), and waiters are reference-counted so it is canceled only after all waiters leave.
- **Only non-streaming requests share an upstream call**. When a streaming request finds an in-flight call for the same key (whether the leader is streaming or not — `stream` does not affect output, so it is not part of the cache key), it **waits for it to finish and replays from the cache**; if the leader fails or the result is not cacheable (e.g. `finish_reason=length`), the follower calls the upstream itself. The wait is capped at the TTFT timeout, after which it also calls the upstream itself.
- **Trade-off**: the follower's TTFT degrades to the leader's full generation time (e.g. 10s instead of 0.5s). In exchange we avoid implementing real-time fan-out broadcasting, which would have to handle slow consumers (does one slow client hold everyone back, or does it get its own buffer?), late joiners (already-produced chunks must be resent first) and a memory cap on the broadcast buffer — far more complexity and failure surface. Since concurrent streaming requests with the same key are rare to begin with (mostly from retries and double clicks), this degradation is acceptable; if replay data shows a significant share, we will build fan-out.

**Semantic cache**
- Redis Stack `FT.CREATE idx:semcache ON HASH PREFIX 1 sc: SCHEMA tenant TAG model TAG ctx TAG vec VECTOR HNSW 6 TYPE FLOAT32 DIM <d> DISTANCE_METRIC COSINE`.
- Query: `FT.SEARCH ... "(@tenant:{t} @model:{m} @ctx:{h})=>[KNN 1 @vec $q AS dist]"`.
- **The `ctx` tag = a hash of every message except the last user message (system prompt + history)**. Embedding only the last user message was the planned design, but without filtering by context, "What's wrong with the code above?" would match across different conversations — the most common source of false hits in semantic caching. By default it is enabled only for single-turn requests (or identical context).
- Threshold evaluation: prepare (a) paraphrase pairs (should hit) and (b) hard negatives — pairs that are semantically close but have different answers ("distance from Beijing to Shanghai" vs "distance from Beijing to Guangzhou"; should not hit). Sweep thresholds, plot hit rate / false-hit rate, and pick the point with the highest hit rate whose false-hit rate is ≤ the target (e.g. 1%). The full plan (public datasets, self-built hard negatives, retrieval evaluation) is in §16.10; the tooling lives in `tools/semeval/`.

- **TODO (Phase 6)**: `deepseek-flash` is a rolling name that is upgraded to new versions automatically (§13). For the same alias and the same request, answers before and after an upgrade may differ, so the exact cache must account for model version changes: cache entries record the response's `model` and `system_fingerprint`, and on a hit these are compared with the most recently observed version for that target; a mismatch is treated as a miss (or the version is made part of the cache key).

### 5.5.1 Embedding model
The project is evaluated English-first with Chinese as a secondary language, so the default is a **small multilingual model**: `intfloat/multilingual-e5-small` (MIT, 118M parameters, 471 MB of weights, 384 dimensions, mean pooling). For English-only deployments, `BAAI/bge-small-en-v1.5` (MIT, 33M parameters, 133 MB, 384 dimensions, CLS pooling) is the alternative. Both are BERT architectures that text-embeddings-inference serves on CPU (the compose `embedding` profile); each fits comfortably in the 7 GB development machine next to the rest of the stack. `bge-m3` (568M parameters, 1024 dimensions) is deliberately not used: it is several times larger and slower for a cache lookup that must finish within a 150 ms budget.

- **Input prefix**: E5 models expect every input to start with `query: ` (the model card: "for tasks other than retrieval, you can simply use the `query: ` prefix"); without it, similarities are skewed. The prefix is configuration (`cache.embedding.prefix`), applied by the gateway's TEI client and by the evaluation tools in exactly the same way. bge-small-en-v1.5 needs no prefix for symmetric similarity.
- The model name, dimension and prefix go into config; the vector index's `DIM` is read from config, and changing the model requires rebuilding the index.

### 5.6 Async batch processing
- **Why real-time requests do not go through MQ**: (1) latency: an extra broker hop + consumer polling raises P99 unpredictably; (2) request-reply: it needs temporary reply queues + correlation IDs with gateway instances hanging around waiting — essentially simulating RPC with MQ; (3) SSE streaming must send back chunk by chunk, and doing that over MQ is reinventing HTTP; (4) in real-time traffic, backpressure is simply 429 and clients retry on their own, so no queue buffering is needed. The value of MQ is **temporal decoupling**, which is exactly what real-time chat does not need.
- Topology: `batch.requests` (x-max-priority=10, optional) → on failure, nack to `batch.retry.{5s,30s,2m}` (TTL + DLX back to the main queue for delayed retry) → beyond `max_attempts` → `batch.dlq`.
- Steady consumption: worker concurrency is bounded by `prefetch`, and **each message takes a token from the same upstream token bucket before executing** — sharing upstream capacity with online traffic, with a configurable cap so batch work can use at most X% of upstream capacity, preventing offline jobs from crowding out online traffic (the key to load leveling).
- Idempotency: a message carries only `(batch_id, custom_id)`; the worker first checks `batch_items.status` and acks immediately if it already succeeded (RabbitMQ delivers at least once).
- **API**: `POST /v1/gateway/batches`, `GET /v1/gateway/batches/{id}`, with an inline-array request body `{"requests":[{"custom_id","body"}], "webhook_url", "priority"}`. **We do not use `/v1/batches`**: the OpenAI SDK calls that path with the semantics of the native Batch API (`input_file_id`, `/v1/files`, `output_file_id`), and the same path with different semantics would only produce confusing errors; placing it under `/v1/gateway/` makes clear it is a gateway-specific extension.
- Webhook: HMAC-SHA256 signature (`X-Gateway-Signature`), retried with exponential backoff on failure; **webhook URLs are validated against SSRF** (internal addresses forbidden) — a common interview question.

### 5.7 Usage metering
- Sending: a bounded channel inside the gateway (e.g. 10k) → a background goroutine produces in batches (franz-go idempotent producer, `acks=all`). Channel full → drop and `metering_events_dropped_total++` (alerting); **never block the request**.
- Kafka unavailable: franz-go has its own retry buffer; beyond that, events are written to a local **disk spool file** (JSONL, rotated by size) and replayed in the background after recovery. In containers the spool directory is mounted as a volume.
- Partition key: `api_key_id` (events for the same key are ordered, which helps future real-time quota stream processing).
- Consumer side: consumer group with **auto-commit disabled**; for each batch (e.g. 500 events or 1s):
  1. Begin a PG transaction;
  2. `INSERT INTO processed_events ... ON CONFLICT DO NOTHING RETURNING request_id` to filter out the new events;
  3. Aggregate only the new events in memory → `INSERT INTO usage_daily ... ON CONFLICT DO UPDATE SET x = x + EXCLUDED.x`;
  4. Commit the transaction → then commit the offset.
  
  A crash before step 4 → events are re-consumed → the dedup table blocks them → **at-least-once delivery + idempotency = effectively exactly once**.

- **The dedup table is partitioned by day and kept for 7 days**: the partition key `day` comes from the **event's own timestamp** (not consumption time), so the same request_id lands in the same partition whenever it is replayed, which is what makes dedup work. At startup and daily, metering pre-creates partitions for the next 3 days and `DROP`s partitions older than 7 days (dropping a partition is a metadata operation and does not generate masses of dead tuples the way `DELETE` does).
- **Constraint**: the Kafka topic's `retention.ms` must be less than 7 days (set to 3 days); otherwise an event whose dedup record has already been deleted could be replayed and billed twice. This constraint is written in a comment in the topic creation script.

### 5.8 Observability
- Label cardinality: a `tenant` label is acceptable (tens to hundreds within an enterprise); **never use api_key, request_id or user as labels**. With many tenants (thousands), drop the `tenant` label from `llm_cost_usd_total` and serve per-tenant cost from PG's `usage_daily` instead (Grafana queries the PG data source directly), avoiding Prometheus label cardinality blow-up; Prometheus keeps only per-model totals.
- Histogram buckets are tailored for LLMs (0.1s … 120s) rather than the default 5ms–10s. TTFT gets its own finer-grained set of buckets.
- The metrics framework is set up in Phase 1 (an injected `observability.Metrics` struct with its own Registry), and **all metrics are registered up front in Phase 1** with fixed names and labels; later phases only add instrumentation, and Phase 5 focuses on dashboards and alerts.
- Requests whose alias could not be resolved (e.g. 404 unknown model) are recorded as `model="unknown"`: label values are never taken directly from client input.
- The `status` label is the request's **final outcome**: a client that disconnects early is recorded as 499; if the upstream fails after the stream has started, the HTTP layer already sent 200, so the metric records the status code of the error event (e.g. 504) — otherwise the error rate would miss mid-stream failures.
- Known gap: a stream whose client disconnects midway gets no upstream usage, so Phase 1 does not count its tokens; Phase 3 estimates them from the number of forwarded chunks and settles accordingly.
- `/metrics` shares the port with the business API and bypasses middleware. The gateway is only exposed on the internal network; if it is ever exposed externally, `/metrics` should move to a separate port (the metrics include tenant names and costs).
- Logging: one access log line per request (request_id, tenant, alias, provider, status, latency, ttft, tokens, cache, fallback, attempts); request_id is also written to the `x-request-id` response header.

### 5.9 Response header conventions
```
x-request-id: 01J...
x-gateway-provider: deepseek
x-gateway-upstream-model: deepseek-chat
x-gateway-cache: MISS | HIT-EXACT | HIT-SEMANTIC
x-gateway-fallback: 0 | 1          (when 1, also x-gateway-attempts: deepseek:503,openai:200)
x-ratelimit-limit-requests / x-ratelimit-remaining-requests / x-ratelimit-reset-requests
x-ratelimit-limit-tokens   / x-ratelimit-remaining-tokens   / x-ratelimit-reset-tokens
Retry-After: <seconds>             (429/503 only)
```

### 5.10 Status codes
| Code | Scenario | error.type / code |
|---|---|---|
| 400 | Malformed request | invalid_request_error |
| 401 | Key missing/invalid/disabled/expired, tenant disabled | authentication_error / missing_api_key, invalid_api_key, api_key_disabled, api_key_expired, tenant_disabled (§10.4) |
| 403 | Model not in the key's allowlist | permission_error / model_not_allowed |
| 429 | RPM/TPM exceeded | rate_limit_error / rate_limit_exceeded |
| 429 | Daily/monthly quota exhausted | insufficient_quota |
| 502 | Upstream returned an unparseable/unexpected error | upstream_error |
| 503 | All candidates tripped, no key available, Redis fail-closed | service_unavailable |
| 504 | Timeout budget exhausted | upstream_timeout |

---

## 6. Configuration Example

```yaml
server:
  addr: ":8080"
  shutdown_timeout: 30s        # after SIGTERM, wait for in-flight requests (streams may take longer; forcibly closed on timeout)
redis: { addr: "redis:6379", op_timeout: 20ms }
postgres: { dsn: "${PG_DSN}" }

providers:
  deepseek:
    type: openaicompat
    base_url: https://api.deepseek.com/v1
    keys:
      - { id: ds-1, secret: "${DEEPSEEK_KEY_1}", weight: 1, rpm: 500, tpm: 1000000, max_concurrency: 50 }
    timeouts: { connect: 3s, ttft: 20s, idle: 30s, total: 120s }
  mock:
    type: openaicompat
    base_url: http://mockllm:9000/v1
    keys: [ { id: mock-1, secret: "x", weight: 1 } ]

models:
  chat-default:
    chain:
      - { provider: deepseek, model: deepseek-chat }
      - { provider: openai,   model: gpt-4o-mini }
    default_max_tokens: 1024

resilience:
  retry: { max_attempts: 2, base: 200ms, cap: 2s }
  breaker: { window: 10s, buckets: 10, min_requests: 20, failure_rate: 0.5, slow_call_threshold: 10s, slow_call_rate: 0.8, open_duration: 15s, half_open_max_probes: 3 }

ratelimit:
  on_redis_error: local        # open | closed | local
  quota_on_redis_error: open   # §11.6
  instances: 3                 # full configuration in §11.10

cache:
  exact: { enabled: true, ttl: 1h }
  semantic: { enabled: false, threshold: 0.92, ttl: 24h, embedding: { ... } }
```
Environment variable overrides: `GW_SERVER__ADDR=:9090` (a double underscore denotes nesting).

---

## 7. Proposed Phase Plan Adjustments

| Phase | Scope | Change from the original plan |
|---|---|---|
| 1 | Skeleton, config, logging, **metrics framework**, OpenAI-compatible API, mockllm, streaming proxy, idle timeout between chunks, graceful shutdown, compose profiles | ✅ Done (see §9) |
| 2 | PG + migrations + auth + Admin API | Add the `store/` layer; testcontainers integration tests start here |
| 3 | Redis rate limiting RPM/TPM/quota + upstream concurrency + degradation | — |
| 4 | KeyPool + circuit breaker + retry + fallback + fault injection | mockllm fault injection is **adjustable at runtime** via an admin endpoint (switch faults mid-load-test) |
| 5 | Dashboards + alert rules | Mostly Grafana JSON |
| 6 | Exact cache + singleflight + semantic cache + threshold evaluation | Depends on the embedding choice (TBD) |
| 7a | Kafka usage metering (§17) | Split from Phase 7 and done **before Phase 8**: publishing a usage event is part of every request's finalization, so it adds to request overhead; it must be in place before the load tests, or their numbers would not represent the final system and would have to be measured again |
| 8 | k6, multi-instance, report, README; cache hit-rate replay (§16.11, moved from Phase 6) | OTel/Jaeger optional, left for last. Multi-instance runs divide the embedding `max_in_flight` among the gateway instances (§16.11) |
| 7b | RabbitMQ batch processing (§5.6) | After Phase 8, if time allows. It is a separate API path (`/v1/gateway/batches`) that the online request path does not depend on, so adding it later does not invalidate the load-test numbers |

**About numbers**: every metric comes only from reproducible script runs under `loadtest/`, and the report records hardware, container CPU limits, mock latency configuration, k6 parameters and the git commit. Metrics that have not been measured are not reported.

---

## 8. Confirmed Decisions (v0.2)

| # | Decision | Section |
|---|---|---|
| 1 | Keep the Phase 1 code; routing stays on the standard library ServeMux; fallback orchestration is merged into `internal/router` | §0, §2 |
| 2 | Rate-limit keys all use a hash tag; debt has a floor; Retry-After = (debt + cost) ÷ refill rate | §5.1 |
| 3 | The instance count for local degradation is fixed in config, and the error bounds are documented | §5.1 |
| 4 | All keys of a provider in cooldown → unavailable, fall back immediately, not counted as a breaker failure | §5.4 |
| 5 | singleflight shares only non-streaming calls; streaming requests wait and then replay | §5.5 |
| 6 | Dedup with `ON CONFLICT DO NOTHING`, aggregating only successfully inserted events; partitioned by day, kept for 7 days | §5.7 |
| 7 | Embedding model chosen by dataset language; bge-small-zh-v1.5 for a mostly Chinese dataset | §5.5.1 |
| 8 | Batches use an inline array at the path `/v1/gateway/batches` | §5.6 |
| 9 | The DeepSeek key is used only for a few smoke tests; all load tests go through the mock | §7 |
| 10 | Kafka `KAFKA_HEAP_OPTS=-Xmx512m`; load tests pin cores with cpuset | §0 |

## 9. Implementation Status

**Phase 1 (done)**
- Kept from existing code: ServeMux, koanf, the openaicompat adapter, SSE parsing, the first-chunk commit point, canceling the upstream on disconnect, graceful shutdown.
- Added:
  - Idle timeout between chunks (`providers[].timeouts.idle`, default `min(30s, total)`): started before each `Recv` and stopped as soon as it returns, so time spent writing to the client is not counted; on timeout the stream ends with an SSE error event `upstream_idle_timeout` and the upstream is canceled. Upstream `: keep-alive` comments are skipped inside the parser and **do not reset the timer** (heartbeats without chunks still count as hung; before the first chunk the TTFT timeout applies), covered by a test against a real SSE upstream.
  - Metrics framework `internal/observability/metrics.go`: all metrics registered; Phase 1 instruments `llm_requests_total`, `llm_request_duration_seconds`, `llm_time_to_first_token_seconds`, `llm_tokens_total`, `gateway_inflight_requests`, plus Go runtime/process metrics.
  - compose profiles (default / `obs`), Prometheus (DNS service discovery, supports `--scale`) and Grafana data source/dashboard provisioning.
- Commit: `cd33d0c`, tag `phase-1`.
- Verification: `make test-race` passes; after `make up PROFILES=obs`, all 6 checks in `scripts/smoke.sh` pass, the Prometheus target is up and the Grafana data source health check passes; on SIGTERM inside the container, an in-flight stream completes fully (receives `[DONE]`) before the process exits.

**Phase 2 (done, tag `phase-2`)**
- Implemented per §10: goose migrations (`gateway migrate`, a one-shot compose container), `internal/store` (audit inside the transaction, `FOR UPDATE`, no audit entry when nothing changed), `internal/auth` (fixed 49-character keys, L1/L2/PG + singleflight, negative cache, Pub/Sub invalidation, clearing L1 on reconnect, delayed double delete, background retry on failure), `internal/admin` (separate listener, constant-time comparison, X-Admin-Actor), `/v1/models` filtering and 403.
- Access logs gain `tenant_id` and `key_prefix`; new metrics `gateway_auth_*` and `gateway_admin_auth_failures_total`.
- Verification: `make test-race` and `make test-integration` (store 7 / auth 5 / admin 2, 14 integration cases in total) all pass; with the compose stack up, `scripts/smoke.sh` passes, including 401/403, `/v1/models` filtering, disabling a key taking effect (13ms on a single instance; cross-instance Pub/Sub delivery is covered by integration tests, sub-second), and audit records.
- Deviations from the design: none. Detail confirmed during implementation — after reconnecting, go-redis delivers a new subscribe confirmation via `ChannelWithSubscriptions`; "clear L1 on reconnect" was verified in an integration test using `CLIENT KILL TYPE pubsub`.

**Phase 3 (done, tag `phase-3`)**
- Implemented per §11: `internal/ratelimit` (`reserve.lua` / `settle.lua` + shared functions; RPM/TPM/quota all pass or none do; debt floor; Retry-After formula; Redis short-circuit breaker; local/open/closed degradation; upstream Redis token bucket + local semaphore), `internal/tokenize` (tiktoken o200k_base, offline encoding tables), handler integration (reservation, `x-ratelimit-*` response headers, settlement on every path).
- Implementation findings are in §12 (go-redis `ContextTimeoutEnabled`, DeepSeek model names).
- Verification:
  - Unit tests cover the short-circuit breaker (timeouts count as failures, only one probe let through), the local token bucket, all three degradation policies, response header format, and every settlement path in the §11.4 table (including client disconnect before the first chunk and mid-stream).
  - Integration tests (real Redis, injected time) cover refill and the capacity cap, the debt floor and Retry-After (two exact values: 40s / 70s), request_too_large, all-or-nothing (no RPM consumed when TPM or quota rejects), quota accumulating actual usage, and the production path using Redis TIME.
  - **Multi-instance accuracy**: 3 Limiters each use their own connection pool, and the test first asserts that `INFO server` returns the same `run_id` for all three (confirming they hit the same Redis server, so shared state is really being tested). 24 concurrent goroutines **issued 32422 requests in 3 seconds, about 180× the upper bound** (with `-race`); 179 were allowed, against a theoretical upper bound of C + r·T = 120 + 20 × 3 = 180. Both the upper-bound and the 90% lower-bound assertions pass.
  - `CLIENT PAUSE` degradation and recovery; upstream concurrency returns 503 after waiting 150ms, and fails immediately when Retry-After exceeds the wait budget.
  - With the compose stack up, `scripts/smoke.sh` adds a 429 after RPM is exhausted (response headers and Retry-After) and quota check-before-deduct; all pass. Average Redis latency on the stack is about 0.5ms per call.
- Prompt estimation error was measured with a real DeepSeek key; results and conclusions are in §11.3.

**Phase 4 (done, tag `phase-4`)**
- Implemented per §14: `internal/resilience` (sliding-window circuit breaker, full jitter, retry budget), the key pool in `internal/provider` (SWRR + cooldown shared via Redis; Pick reads a local view synced at most once per second), the executor in `internal/router` (capability matching → circuit breaker → pick key → upstream slot → call → key switch / retry / fallback), handlers now call the executor; the Provider interface now takes the upstream key on every call.
- Executor tests (two mockllm instances as primary/backup upstreams, runtime fault injection, injected clocks for breakers and cooldowns):
  - Primary upstream at 50% errors: all 400 requests succeed (183 served by fallback); the primary received 440 requests in total = original requests × (1 + 10% retry budget);
  - Primary upstream at 100% errors: once the breaker opens, the primary's request count stops growing; half-open lets exactly one probe through, and the breaker closes after recovery;
  - Primary upstream hanging 50% of the time: after the TTFT timeout it falls back immediately, and the primary receives exactly as many requests as the original count (timeouts are not retried on the same target);
  - One key returning 429: transparent key switch, still succeeds with a zero retry budget, and the rate-limited key is tried only once; all three keys returning 429: each request makes exactly 3 upstream requests (1 + 2 key switches) and then falls back;
  - A failed probe after a 401's 1h cooldown expires is transparent to the user; capabilities: no target supports it → 400, the only supporting target is tripped → 503 + Retry-After;
  - Every failed attempt releases its upstream slot before the next attempt (acquire/release strictly alternate), and streams release on Close.
- compose adds `mockllm-b`; `scripts/smoke.sh` adds: primary at 100% errors → 200 with `X-Gateway-Fallback: 1`; both primary and backup failing → 502; one key returning 429 → served by another key, no fallback. Observed `X-Gateway-Attempts: mock/mock-1#m1:500,mock/mock-1#m0:500,mock-b/mock-1#b0:ok` (the retry switched keys, then fell back).

**Phase 5 (done, tag `phase-5`)**
- Metrics: separate buckets for the three latency types (processing-time floor of 0.1ms, denser buckets in 0.1–5ms); new `gateway_processing_seconds` (total time − upstream time − resilience wait), `gateway_resilience_wait_seconds{kind=upstream_queue|retry_backoff}`, `llm_time_to_first_content_token_seconds`, `llm_requests_recovered_total{mechanism}`, and balance / alert-threshold gauges (polling DeepSeek `/user/balance`, labeled only by key id). For upstream slots, only **actual waiting** counts as resilience wait (the Redis call when no wait is needed counts as processing time).
- Unit tests: with 2 upstream calls of 150ms each (the first returns 500 and is retried) + 2 slot queue waits of 100ms each, total time is 0.505s and processing time 4ms (`-race`); the 0.2s queue wait is recorded as 1 sample, backoff as 1 sample, and `recovered{retry}` = 1; the first content token skips the role chunk and two reasoning chunks.
- Rules: `deploy/prometheus/rules/` (19 SLO recording and burn-rate rules, 5 resilience and dependency alerts); `make test-rules` (promtool check + test, 4 fast/slow burn and SLI definition cases, 7 alert cases) all pass. Mutation testing was done: after putting 429 back into the denominator, the "429 excluded from the denominator" case fails (expected 91, got 9).
- Dashboards: `tools/dashgen` generates 27 panels (4 groups); `make dashboards` also validates the PromQL of 30 panel expressions with promtool; a unit test ensures the committed JSON matches the generator. With the compose stack up and smoke run, `dashgen -check` queries every panel: all have data except the exempted ones (cost ×2, cache ×2, balance ×1 exempt); Grafana has loaded the dashboard, and Prometheus loaded 5 groups / 24 rules, all health=ok. The "both primary and backup fail" 502 that smoke injects deliberately triggered `GatewayErrorBudgetBurnFast/Slow` under low traffic, as expected.
- Implementation findings are in §12, item 6 (Prometheus DNS service discovery refresh interval).

**Phase 6 (done, tag `phase-6`)**
- Response cache (§16): a separate Redis Stack cache instance (`maxmemory` 400mb under a 512m container limit, `allkeys-lru`); exact cache with singleflight and streaming replay; semantic cache on a RediSearch HNSW index with TEI embeddings; target prices and "cost saved" metrics; per-tenant semantic switch.
- Threshold evaluation (§16.10, `tools/semeval`): public pairs (QQP, PAWS, PAWS-X zh) plus 2,072 self-built English test pairs (1,006 hard negatives; LLM blind review, cross-checked by a second LLM session, confirmed by the author); pairwise and retrieval evaluation at 1k/5k/20k entries with Wilson intervals. multilingual-e5-small: English threshold 0.993 (correct hits 19.6%, wrong + false hits 0.9%); no safe threshold for PAWS-X zh. bge-small-en-v1.5 compared (0.988, 22.4%).
- Safety defaults from the evaluation (§16.9): `semantic_threshold` 0.993; `semantic_languages: [en]` with a measured language detector (`tools/semeval/langcheck`); a startup warning when the embedding model is not the evaluated one.
- Embedding under load (§16.11, `tools/cachereplay`): about 15ms per lookup, saturating near 90/s on 4 vCPUs; TEI drops queued requests whose client left but wastes work on in-progress batches under sustained overload; `max_in_flight` 8 per instance keeps timeouts at or under 0.6% up to 120 lookups/s.
- Tests: unit and integration tests (real Redis Stack, simulated embedding service) for the cache paths, the language whitelist and the in-flight cap; the testcontainers Redis wait was raised after one flaky start (§16.14). The hit-rate replay moved to Phase 8.

**Phase 7a (done, tag `phase-7a`)**
- Usage metering (§17): one event per request that reaches the cache or routing, built in the finalization defer with the same usage rules as settlement; `event_id` (gateway-generated) as the dedup key; price snapshots; every upstream attempt.
- Publisher: in-memory queue → idempotent franz-go producer (`acks=all`, key `event_id`) → disk spool when Kafka cannot take events (per-instance directory with a lock file, 1 GiB, 3-day max age), replay oldest first, stall watchdog for hung brokers (§12 item 7), graceful shutdown within the shutdown timeout.
- `cmd/metering`: batch consumer, one PostgreSQL transaction per batch (`processed_events` dedup + `usage_daily` + `upstream_usage_daily` + `last_used_at`), offsets committed after the transaction; daily dedup partitions kept 7 days; startup refuses a topic whose retention breaks §17.6.
- Admin: `/admin/usage` with price snapshots and cost saved, `/admin/usage/upstream`, `last_used_at` on keys. Compose profile `metering` (Kafka 3.9.1 KRaft, auto-create off, metering service), seven metering alerts with promtool tests, cost panels no longer exempt from the dashboard check.
- Verified: integration tests against real Kafka and PostgreSQL (a hung broker during publishing, a consumer killed between its transaction and its offset commit, shutdown with queued events with Kafka up and with Kafka hung, re-sent duplicates, rejected records, the retention guard); `make metering-e2e` on the compose stack: 20 requests counted once; Kafka paused, 30 more requests served normally, SIGTERM with their events still in memory → spooled → counted once after Kafka and the gateway came back (50 in total).

## 10. Phase 2 detailed design: multi-tenancy, authentication, and Admin API (v0.3, confirmed)

### 10.1 Scope

| In scope | Out of scope (and why) |
|---|---|
| PG tables tenants / api_keys / quotas / usage_daily / audit_log, goose migrations + `gateway migrate` subcommand | Multiple admin accounts, RBAC: this project focuses on high-concurrency capability, so the management plane uses a static token + audit log; limitations and upgrade path in §10.6 |
| API key auth middleware: L1 LRU + L2 Redis + PG, negative cache, Pub/Sub invalidation | Real-time `last_used_at` updates: one PG write per request is a hot-spot write; Phase 7 derives it from metering data |
| Model permission checks for `/v1/models` and chat | Enforcing rate limits and quotas (Phase 3; this phase only loads the limits into the authorization snapshot) |
| Admin API on a separate port: create/update/read tenants, keys, and quotas; usage queries; audit queries | Hard-deleting keys: keys can only be disabled, preserving foreign-key integrity of audit and usage data |
| testcontainers integration tests | — |

### 10.2 API key format and storage

- Format: `sk-gw-` + base62(32 bytes of `crypto/rand`), with the random part **left-padded with zeros to a fixed 43 characters** (`⌈256 / log₂62⌉ = 43`), 49 characters in total. The fixed length makes format validation trivial: a wrong prefix, length, or character set is an immediate 401, **without touching any cache or the database**.
- Storage: `key_hash = SHA-256(full plaintext)` (BYTEA, unique index); `key_prefix = "sk-gw-" + first 8 characters of the random part`, used to identify a key in the admin backend and logs (displayed as `sk-gw-AbCd1234…`). The first 8 characters disclose roughly 48 bits; the remaining ~208 bits are still far beyond brute-force range.
- The plaintext appears exactly once, in the creation response (sent with `Cache-Control: no-store`); it is never logged and never written to audit records (audit records only store the prefix).
- **Why SHA-256 rather than bcrypt / argon2**:
  1. **Different threat model**: slow hashes defend against offline dictionary attacks on **low-entropy passwords** — a human-chosen password may have only 30–40 bits of entropy, so making each guess 10⁵× slower matters. Our keys are 256-bit random values; even with the hash in hand, brute-forcing 2²⁵⁶ is infeasible, so slowing it down buys nothing.
  2. **No lookup by hash**: bcrypt uses a random salt per record, so the same plaintext hashes differently each time; you cannot `WHERE key_hash = $1` on an index and would have to encode a key ID in the token and verify record by record.
  3. **Latency**: bcrypt at cost=10 takes about 50ms of CPU. Even with caching, every cache miss and every invalid key pays that cost — and invalid keys are exactly what an attacker can generate at will, so a slow hash becomes a DoS amplifier.
  4. bcrypt only processes the first 72 bytes of input (our 49 bytes are unaffected, but it is a common pitfall).
  - Optional hardening: use HMAC-SHA256(server-side pepper, key) instead of bare SHA-256, so that a database leak alone does not even allow checking whether a given key is valid. Not done here: 256 bits of entropy is already sufficient, and a pepper introduces rotation problems.
- Timing side channels from the hash index lookup are not a threat: even if an attacker could infer the hash byte by byte, the plaintext cannot be recovered from the hash.

### 10.3 Authentication flow and two-level cache

```
Authorization: Bearer sk-gw-...
   │ missing ──────────────────────────────────────────▶ 401 missing_api_key
   │ bad format (prefix/length/charset) ────────────────▶ 401 invalid_api_key (no cache/DB lookup)
   ▼ h = SHA-256(key)
 L1  in-process LRU   positive TTL 30s / negative TTL 10s (two separate LRUs, configurable size)
   ▼ miss
 L2  Redis  {prefix}auth:{h}   positive TTL 5min / negative TTL 10s (value "-")
   ▼ miss (singleflight: concurrent misses for the same h query PG only once)
 L3  PG     api_keys JOIN tenants LEFT JOIN quotas WHERE key_hash = h
   ▼
 authorization snapshot Principal → status checks → stored in ctx
```

- **What is cached is an "authorization snapshot"**: key_id, key_prefix, tenant_id, tenant_name, allowed_models, rpm/tpm, daily/monthly quota, key status, tenant status, expires_at. Status checks run **after the snapshot is retrieved**, rather than treating a disabled key as "not found": this way disabled keys, expired keys, and disabled tenants get accurate error codes, and expiry is precise to the second regardless of cache TTL.
- **10s negative cache** (in both L1 and L2): prevents random keys from hammering the database; the L2 negative cache is shared across instances. 10s rather than longer because the negative cache only absorbs floods and does not need long memory. Newly created keys are never hit by a stale negative entry, since nobody can guess them in advance.
- **Redis unavailable**: skip L2 and go straight to PG (PG is the source of truth for auth, so there is no fail-open issue). **PG also unavailable**: requests that hit L1 pass as usual; misses return 503.
- **singleflight**: when a hot key's L1 entry expires, concurrent requests on the same instance produce only one L2/PG lookup.

**Invalidation order** (when disabling a key, changing limits/model permissions, or disabling a tenant):

1. **Update PG first** (in the same transaction as the audit record, see §10.5) and commit;
2. **Then delete Redis** `auth:{h}`;
3. **Then PUBLISH** `{prefix}auth:invalidate`; each instance deletes its L1 entry on receipt.

Rationale: when each step runs, the level below it must already hold the new value. If the cache were deleted before updating PG, a request between the delete and the commit would refill the cache with the old value; if PUBLISH came before the Redis delete, an instance could clear L1 and immediately read the old value back from Redis.

A classic cache-aside race still remains: an instance reads the old value from PG **before** step 1 and writes it to Redis **after** step 2, leaving the old value in L2 for up to 5 minutes, where other instances may also read it into L1. The countermeasure is **delayed double delete**:

4. About **1s** after step 3, **asynchronously** (background goroutine, not blocking the Admin response) delete from Redis again, **and publish to Pub/Sub again after the delete** — the second broadcast is necessary: during the race some instances may already have read the old value into L1, and deleting Redis alone does not clear them. 1s is far longer than one PG query plus one Redis write (milliseconds), enough to cover the race window.

**Propagation delay (documented in the docs and README)**:
- Normal case: sub-second (takes effect when the PUBLISH arrives).
- **Pub/Sub does not guarantee delivery** (messages sent while an instance is disconnected from Redis are simply lost, with no replay): that instance keeps using the old snapshot in L1 until it expires, so **worst-case propagation delay = L1 TTL = 30s**.
- Step 2's Redis delete fails (still failing after 3 synchronous retries): PG is already committed and is not rolled back. The Admin response returns `"cache_invalidation": "degraded"`, a counter is incremented for alerting, and the delete is handed to a **background retry** (exponential backoff 1s→30s, followed by one more Pub/Sub publish on success). Background retries last at most one L2 TTL (5min) — after that the old entry has expired naturally and deleting it is pointless. So even if Redis stays unavailable, the worst-case propagation delay is L2 TTL = 5min.
- Background tasks (delayed double delete, failure retries) are awaited on graceful shutdown or cancelled when the shutdown timeout hits; tasks lost in a process crash are covered by the TTL.
- After reconnecting to Redis, an instance proactively flushes its entire L1: this shrinks the worst case for "messages lost while disconnected" from 30s to the reconnect time, at the cost of one round of cache refills.

**Tenant disable**: update the tenant status in a single transaction, then look up the hashes of all of the tenant's keys, batch-delete their Redis entries with a pipeline, and broadcast a single `tenant:<id>` message; each instance scans L1 and deletes that tenant's entries (O(L1 size), acceptable since disabling a tenant is rare).

### 10.4 Status codes and model permissions

| Case | Status | code |
|---|---|---|
| No Authorization header / not Bearer | 401 | `missing_api_key` |
| Bad format or not found | 401 | `invalid_api_key` |
| Key disabled | 401 | `api_key_disabled` |
| Key expired | 401 | `api_key_expired` |
| Tenant disabled (all its keys invalid) | 401 | `tenant_disabled` |
| Alias exists but is not in the key's allowed_models | 403 | `model_not_allowed` |
| Alias does not exist | 404 | `model_not_found` (already in Phase 1) |

- Disabled, expired, and tenant-disabled all use 401 rather than 403: from the caller's point of view, the key **is no longer a valid credential**, and the right action is to switch keys, not to request permission.
- **Why it is fine to expose the specific reason (`api_key_disabled` / `api_key_expired` / `tenant_disabled`) instead of collapsing it into `invalid_api_key`**: keys are 256-bit random strings and cannot be enumerated, so an attacker cannot probe their way to a "this key is disabled" response — anyone who sees the specific reason already holds the key, so no extra information leaks. Meanwhile, legitimate users can tell for themselves whether to ask an admin for renewal or to switch keys, reducing troubleshooting cost. (Contrast: username + password logins return a uniform "invalid username or password" because usernames can be enumerated.)
- 403 is used only for "valid credential, but not authorized for this resource". The 403/404 distinction lets a caller holding a valid key learn that an alias exists; this is acceptable on a corporate intranet. To hide it, everything can return 404 (one config line); off by default.
- `allowed_models` is a list of logical aliases; an empty array means no permissions at all (explicit grants, deny by default).
- `["*"]` means **all current and future aliases**: model aliases added to the config later are automatically available to that key without editing it. This is a deliberate trade-off — suitable for internal platform keys; keys that need strict cost control should list specific aliases so that newly added expensive models are not opened up automatically. Aliases in the grant list need not currently exist (grant first, launch the model later is allowed).
- `/v1/models` returns `allowed_models ∩ currently available aliases`.

### 10.5 Admin API

**Listener and authentication**
- A separate `http.Server`, configured via `admin.addr`, default `127.0.0.1:8081`. It shares the graceful shutdown flow with the main port.
- A Docker caveat: if the container binds `127.0.0.1`, the host cannot reach it even through port mapping (the container's loopback is not the host's loopback). So in compose the container sets `GATEWAY_ADMIN__ADDR=:8081` and the port mapping is `127.0.0.1:8081:8081`, **exposing it only on the host's loopback**.
- **Port isolation is just an extra layer; the real defense is the token**: other containers on the compose network (mockllm, prometheus, etc.) can still reach `gateway:8081` directly. Port isolation reduces exposure (not discoverable by scans from the host's network), not access control; any process that can reach 8081 must still hold the admin token to do anything.
- `admin.token` is injected via config (`${ADMIN_TOKEN}`). **If it is not set, the Admin listener does not start** (fail-safe); a token shorter than 32 characters causes startup to fail.
- Comparison: SHA-256 both sides, then compare with `crypto/subtle.ConstantTimeCompare`. Hashing first is needed because `ConstantTimeCompare` returns immediately when the lengths differ, leaking the token length.
- `Authorization: Bearer <admin token>`; failures return 401 and increment `gateway_admin_auth_failures_total`.

**Endpoints**

| Method | Path | Description | Audit action |
|---|---|---|---|
| POST | `/admin/tenants` | Create tenant | `tenant.create` |
| GET | `/admin/tenants` | List | — |
| PATCH | `/admin/tenants/{id}` | Change status (active/disabled), name | `tenant.update` |
| POST | `/admin/keys` | Create key; **the only time the plaintext is returned** | `key.create` |
| GET | `/admin/keys?tenant_id=` | List (prefix only) | — |
| GET | `/admin/keys/{id}` | Details | — |
| PATCH | `/admin/keys/{id}` | Change name / allowed_models / rpm / tpm / status / expires_at | `key.update` |
| PUT | `/admin/keys/{id}/quota` | Set daily/monthly token quota | `key.quota.update` |
| GET | `/admin/usage?tenant_id=&key_id=&from=&to=` | Query `usage_daily` (empty before Phase 7) | — |
| GET | `/admin/audit?actor=&target_id=&action=&before_id=&limit=` | Query the audit log (cursor pagination by descending id) | — |

Errors use the OpenAI error schema. PATCH uses JSON merge semantics (only fields present are changed).

**Audit log**

- Every write operation must carry `X-Admin-Actor` (`^[A-Za-z0-9._@-]{1,64}$`); if missing or invalid, return 400 and **do not perform the change**. Reads do not require it and are not audited.
- **The audit record and the business change are in the same PG transaction**:
  ```
  BEGIN
    SELECT ... FROM api_keys WHERE id = $1 FOR UPDATE      -- value before the change (row lock)
    UPDATE api_keys SET ... RETURNING ...                  -- value after the change
    INSERT INTO audit_log (actor, action, target, before, after, request_id, ...)
  COMMIT
  → then invalidate caches in the order from §10.3
  ```
  - Why the same transaction is required: with two separate writes, if the business change commits and the audit write fails, you get an **untracked change**; if the audit is written first and the business change rolls back, you get a **phantom change record**. A single transaction guarantees "change ⇔ record".
  - Why `FOR UPDATE`: when two admins modify the same key concurrently, each audit record's before is exactly the value it overwrote, so before/after chain end to end into a complete history — a prerequisite for rolling back based on audit records.
- **Append-only**: a `BEFORE UPDATE OR DELETE` row-level trigger + a `BEFORE TRUNCATE` statement-level trigger (TRUNCATE does not fire row-level triggers, so it needs its own), both raising an exception directly, covered by integration tests. The triggers also apply to the table owner.
- **What the triggers are for: preventing mistakes, not malicious DBAs**. Anyone with owner or superuser privileges can `ALTER TABLE ... DISABLE TRIGGER`, `DROP TRIGGER`, or edit the data files directly. Real tamper resistance requires (documented only, not implemented):
  1. **Role separation**: migrations run as the owner role; the gateway's runtime role has only `INSERT, SELECT` on audit_log; DBA accounts are separate from application operations accounts.
  2. **External append-only storage**: replicate audit records asynchronously to storage that cannot be modified after writing (e.g. S3 with Object Lock, a separate logging system), or hash-chain the records (each record contains the hash of the previous one), so tampering with any record is detectable.
- Audit record contents: `actor`, `action`, `target_type`, `target_id`, `before`/`after` (JSONB, sensitive fields store only the prefix), `request_id` (links to the access log), `remote_addr`, `at`.
- **Value** (three layers to cover in interviews):
  1. **Why it is needed**: traceability (who changed which key's TPM from X to Y, and when), rollback (before is the rollback target value), compliance (a trail for permission and limit changes).
  2. **Why it shares the transaction with the business change**: see above.
  3. **Limitations and upgrade path**: see §10.6.

### 10.6 Known limitation: the actor is self-reported by the caller

- `X-Admin-Actor` is **not verified**: anyone holding the admin token can fill in any name. The audit log answers "what was done in whose name", but **does not provide non-repudiation**. Suitable for trusted internal environments (a few operators, token distributed via a secrets management system).
- The schema already leaves room for an upgrade: besides `audit_log.actor` there is `actor_verified BOOLEAN`, currently always false.
- Upgrade path:
  1. **One token per person**: add `admin_tokens(id, actor, token_hash, created_at, revoked_at)`; the actor is derived from the token, `actor_verified = true`, and the header is no longer read. Only the Admin auth middleware changes; audit write logic stays the same.
  2. **SSO integration**: put an identity proxy such as oauth2-proxy in front of the Admin API to inject a verified identity header; the gateway trusts only requests coming from the proxy (mTLS or network isolation).
  3. When tamper resistance is needed: replicate the audit log asynchronously to append-only external storage (e.g. S3 with Object Lock), or hash-chain the records.

### 10.7 Migrations

- Tool: **goose v3**. Why it over golang-migrate: up/down live in the same `.sql` file (`-- +goose Up` / `-- +goose Down`), easy to review at a glance; the Provider API natively supports `embed.FS` and Postgres advisory locks (only one process runs when several migrate at once); it connects via pgx's `database/sql` driver, no CGO needed.
- Files: `migrations/00001_init.sql` (tenants, api_keys, quotas, usage_daily, audit_log and triggers); `//go:embed *.sql` in `migrations/embed.go` bundles them into the binary. Later phases each append their own migration files (Phase 7's processed_events, batches; prices are not stored in the database, see §16.13).
- Subcommand: `gateway [-config path] migrate up|down|status`; with no subcommand it is equivalent to `serve`.
- compose: `migrate` is a one-shot container (same image, `command: [migrate, up]`), and `gateway` depends on it with `condition: service_completed_successfully`. **The gateway does not migrate automatically on startup**: multiple instances starting together would migrate concurrently; and when rolling back the gateway version, the old binary should not touch the new schema.
- From this phase on, PG and Redis are required to run the gateway and move into the default profile: default = gateway + mockllm + postgres + redis-stack + migrate. There is no "auth disabled" mode (such switches are too easily turned on in production by mistake). Benchmark load tests use a key that hits L1, and auth overhead itself counts as gateway overhead.

### 10.8 Testing

- **Unit tests** (no Docker needed): key generation and format validation, the Authenticator's layered lookup logic (PG and Redis injected as fakes through interfaces), status code mapping, constant-time admin token comparison, actor validation. Parts that depend on real Redis behavior (TTL, Pub/Sub delivery and disconnects) are not simulated with miniredis; they are all tested against real Redis in integration tests.
- **Integration tests** (testcontainers): files carry the `//go:build integration` build tag. `make test` / `make test-race` run only unit tests and need no Docker; `make test-integration` runs with `-tags integration -p 2` (`-p 2` limits the number of concurrent test processes, and thus the number of PG/Redis container sets alive at once, to fit a dev machine with 7GB of memory).
  - Each package that needs containers (`internal/store`, `internal/auth`, `internal/admin`) starts **one set** of PG + Redis in its own `TestMain`, shared by all tests in the package. Each Go package is a separate test process and cannot share containers across packages, so sharing is per package; the container startup logic lives in `internal/testinfra`.
  - **PG isolation: one schema per test** (`CREATE SCHEMA t_<random>`, `search_path` set in the connection parameters, all migrations run in that schema, `DROP SCHEMA ... CASCADE` in `t.Cleanup`). Why not "transaction rollback": the code under test opens and commits its own transactions (the audit record must commit with the business change), so wrapping it in a never-committed outer transaction would change the behavior under test and could not test post-commit invalidation logic.
  - **Redis isolation**: all Redis keys **and Pub/Sub channel names** carry a configurable prefix (`redis.key_prefix`, used in production to let several environments share one Redis); each test uses a random prefix. Channel names must be prefixed too: Pub/Sub is not isolated per DB and broadcasts across the whole Redis instance, so without a prefix parallel tests would receive each other's invalidation messages, causing intermittent false passes or false failures.
  - Key cases: migrations up/down/up can be repeated; UPDATE/DELETE/TRUNCATE on the audit table are rejected; audit before/after are correct after modifying a key; no audit record is written when the business change fails; after a key is disabled, another Authenticator instance (simulating another gateway instance) invalidates immediately once Pub/Sub delivers; with Pub/Sub disconnected, invalidation happens when the L1 TTL expires; after a tenant is disabled, all its keys return 401 `tenant_disabled`; the PG query count does not increase while the negative cache is in effect.

### 10.9 New configuration and metrics

```yaml
postgres:
  dsn: ${PG_DSN:-postgres://gateway:gateway@localhost:5432/gateway?sslmode=disable}
  max_conns: 20
redis:
  addr: ${REDIS_ADDR:-localhost:6379}
  key_prefix: "gw:"
  op_timeout: 50ms
auth:
  l1_size: 10000
  l1_ttl: 30s
  l2_ttl: 5m
  negative_ttl: 10s
admin:
  addr: 127.0.0.1:8081
  token: ${ADMIN_TOKEN:-}          # if empty, the Admin API does not start
```

New metrics: `gateway_auth_requests_total{result=ok|missing|invalid|disabled|expired|tenant_disabled|forbidden_model}`, `gateway_auth_cache_lookups_total{layer=l1|l2|db, result=hit|miss|negative}`, `gateway_admin_auth_failures_total`, `gateway_auth_invalidations_total{source=pubsub|reconnect_flush}`.

The access log gains `tenant_id` and `key_prefix` fields: the auth middleware writes these two values into the "per-request log field container" created by the RequestID middleware, and the access log reads them when the request finishes (the access log middleware sits outside auth, so it cannot read the auth result directly from ctx).

### 10.10 Deliverables and verification

- Code: `internal/store` (pgxpool, repository, transactions + audit), `internal/auth` (key generation, Authenticator, cache, invalidation subscriber), `internal/admin` (handlers, token/actor middleware), `migrations/`, and `cmd/gateway` gains the migrate subcommand and a second listener.
- `scripts/smoke.sh` now first creates a tenant and key through the Admin API, runs the original checks with that key, and adds: no key → 401, after disable → 401 (measuring time to take effect), model not permitted → 403, `/v1/models` filtering.
- Commits: one commit for Phase 2 + tag `phase-2`.

## 11. Phase 3 detailed design: distributed rate limiting, quotas, and upstream protection (v0.4, confirmed)

### 11.1 Scope and position in the request path

```
auth → parse body → model permission
     → (Phase 6 cache: on a hit, do a single RPM check and return directly)
     → estimate tokens → [RPM + TPM reservation + daily/monthly quota check] (one Lua script, all-or-nothing)
     → [upstream RPM/TPM token buckets (Redis)] → [upstream concurrency semaphore (local)]
     → call upstream
     → defer: settlement (runs on every path, §11.4)
```

- **RPM, TPM, and quota are checked in the same Lua script; if any one fails, nothing is deducted, and rejected requests do not consume RPM**. Reasons:
  1. **Avoid cascading rejections**: if RPM were already deducted when TPM rejects, the client retries per Retry-After and each retry consumes another RPM; by the time TPM recovers, RPM may have been exhausted by those retries — "rejected because you were rejected".
  2. **Accurate Retry-After**: only requests actually admitted change state, so when the client waits Retry-After and retries, the state matches what Retry-After was computed from.
  3. Rejected requests are counted separately in `llm_ratelimit_rejections_total{dimension}`. The cost of a rejected request itself (one Lua call) is small; pure request floods are the job of connection-level protection (LB, connection limits).
- The combined check needs the body parsed first (to know the TPM reservation amount), so the checkpoint comes after parsing; parsing + auth (L1 hit) cost microseconds, which is acceptable.
- **Cache-hit requests** (Phase 6) skip the combined script above (no upstream tokens spent, no TPM or quota deducted), but do go through a separate RPM-only deduction — otherwise cache-hit requests would be entirely unconstrained by rate limiting.
- `/v1/models` does not count toward RPM: it only reads the L1 cache and its cost is negligible; counting it would let clients' model list refreshes eat into the budget for chat requests.

### 11.2 Algorithm comparison and choice

| Algorithm | State | Max admitted in any 60s window | Weighted (deduct N at once) and refund | Problem |
|---|---|---|---|---|
| Fixed window counter | 1 counter | **2L**, concentrated in a very short span around the window boundary | Weighting is easy (INCRBY); refunds work but may land in the wrong window | Boundary spike: L admitted at 59.9s and another L at 60.1s |
| Sliding window log | One record per request (ZSET) | **L** (exact) | Weighting requires summing records, O(n); refunds must locate the original record | O(L) memory; for TPM, L is hundreds of thousands of tokens — infeasible |
| Sliding window counter | 2 counters | About L (approximation assuming uniform distribution in the previous window) | Weighting is easy; refunds may cross windows, compounding approximation error | Approximate; large error under bursty traffic |
| **Token bucket** | Balance + timestamp | **C + r·60s** (C is bucket capacity / burst, r is refill rate) | Reservation, refund, and debt are all just additions/subtractions on the balance | Only controls long-run average rate + burst cap; does not guarantee ≤ L in every rolling window |

**Choice: token bucket**. The core TPM operation is "reserve by estimate, then refund the difference or charge the shortfall"; a token bucket's state is a single balance, so refunds and debt are plain arithmetic. The other algorithms either cannot do weighted refunds or have unacceptable memory cost.

**Semantics and value of burst (bucket capacity C)**:
- In a token bucket, "60 RPM" means a **long-run average rate** r = 60/minute, while C determines **how much can be spent instantly after being idle**. The two parameters control two different things, which a fixed window conflates.
- C = L (`burst_ratio = 1.0`, the default): after a minute idle, L requests can be sent immediately, matching users' intuition of "L per minute"; the cost is up to 2L in any rolling 60s (full bucket L + refill L), the same as a fixed window, but not concentrated in a single instant.
- C = 0.1L: smoother traffic, at most 1.1L in any 60s; but for TPM, **a single request whose reservation exceeds C can never pass**, so large requests get hurt.
- Hence per-dimension configuration: `rpm_burst_ratio`, `tpm_burst_ratio`, both defaulting to 1.0. Keeping TPM at 1.0 means "a single request may not exceed the TPM limit", consistent with OpenAI's semantics. C = max(1, ⌈L × ratio⌉).
- A request whose reservation exceeds C gets 429 `request_too_large` immediately, **without Retry-After** (it will never pass no matter how long it waits). The message states **the reservation for this request (prompt estimate + output limit) and the bucket capacity**, and suggests lowering `max_tokens`, e.g.: `Request needs 9120 tokens (prompt ~1120 + max_tokens 8000) but the TPM bucket holds at most 8000. Reduce max_tokens.`

### 11.3 TPM reservation

- Reservation = estimated prompt tokens + output limit.
  - Output limit: if the request carries `max_tokens` / `max_completion_tokens`, use it (capped at the model's max output); **otherwise use `min(model max_output_tokens, ratelimit.default_max_tokens)`**. We do not reserve the model's maximum because many clients never send max_tokens, and reserving the maximum (possibly 8k–32k) would make TPM utilization very low; the default is a trade-off between precision and utilization, and settlement corrects the error.
- Prompt estimation: `tiktoken-go` (o200k_base encoding) + a fixed per-message overhead (matching the OpenAI cookbook's method). An offline BPE loader embeds the encoding table in the binary — a distroless container cannot, and should not, download the encoding table at runtime.
- **DeepSeek uses its own tokenizer, so tiktoken's estimate has a systematic error for it** (especially noticeable for Chinese text). The estimate is used only for reservation; **the real usage returned by the upstream at settlement time is authoritative**.

**Measurements (2026-10-22, `tools/tokencheck`, 18 single-turn samples, prompt_tokens returned by DeepSeek)**: first measured with the old name `deepseek-chat`; re-running with the current official name `deepseek-flash` (thinking mode disabled) gave **exactly identical** prompt_tokens for every one of the 18 samples, with the response reporting version `deepseek-flash` (system_fingerprint `e72d3c7f663d3e1383b00b3884cb4501`), indicating both names pointed at the same backend at the time. Differences with thinking mode enabled are in §13.1.

| Language | Samples | Estimate/actual mean (range) | Fit: actual ≈ a × estimate + b | R² |
|---|---:|---|---|---:|
| English | 6 | 1.169 (1.018 ~ 1.600) | a = 1.016, b = −3.7 | 0.9999 |
| Chinese | 7 | 1.363 (1.149 ~ 1.600) | a = 0.873, b = −4.9 | 0.989 |
| Mixed Chinese/English | 2 | 1.149 | (too few samples, not interpreted) | — |
| Code | 3 | 1.025 (0.974 ~ 1.118) | (too few samples, not interpreted) | — |
| All | 18 | 1.218 (0.974 ~ 1.600) | a = 0.919, b = −2.0 | 0.967 |

- **a (tokenizer difference)**: for English a ≈ 1.02, the two tokenizers are nearly identical; for Chinese a ≈ 0.87, DeepSeek's tokenizer is more economical on Chinese, producing about 13% fewer tokens than o200k for the same Chinese text.
- **b (template overhead)**: b is **negative** for both English and Chinese (−3.7, −4.9), meaning the fixed overhead in the estimation formula (reply priming 3 + per message 3 + role 1 = 7) is **larger** than DeepSeek's actual template overhead. Expressed in content tokens: English actual ≈ 1.016 × content + 3.4; single messages "Hello" and "你好" both have an actual value of 5 (content 1 + overhead 4), so DeepSeek's per-message template overhead is about 4 tokens.
- **Conclusion: do not add a fixed overhead to the reservation formula** (for thinking mode see §13.1; same conclusion). A negative b means the current formula already overestimates rather than underestimates; the error goes in the "over-reserve, refund later" direction, which is the safe direction. Nor do we lower the formula for DeepSeek: for a typical request (prompt 100 + output limit 1024), the prompt overestimate is about 3–30 tokens, under 3% of the total reservation, which is dominated by the output limit; the configuration complexity of per-provider calibration coefficients is not worth it.
- Limitations: all samples are single-turn, single-message, so per-message overhead in multi-turn conversations was not measured separately; there are too few mixed and code samples to interpret their fits. The raw report is generated by `tools/tokencheck`; re-measuring only requires running that tool.

### 11.4 Settlement: covering every path

Settlement (settle) is registered in the handler with `defer`, and `sync.Once` guarantees it runs only once. Rules:

| Path | Actual usage used for settlement |
|---|---|
| Completed normally, with upstream usage | `prompt_tokens + completion_tokens` |
| Completed normally but upstream returned no usage | Keep the reservation unchanged (conservative) |
| **Upstream error before generation**: non-2xx, connection failure, upstream rate limit/concurrency wait timeout (503) | **0, full refund** |
| **Client disconnects before the first chunk, TTFT timeout** | **Keep the prompt estimate, refund only the output limit portion**: the request has already reached the upstream, which may have processed (and billed) the prompt |
| **Mid-stream disconnect** (client disconnect or upstream error), usage chunk received | Use usage |
| Mid-stream disconnect, no usage | `estimated prompt + number of content chunks forwarded` (for mainstream upstreams one content chunk ≈ one token) |

- **Independent context**: when the client disconnects, the request context is already cancelled; calling Redis with it would certainly fail and the refund would be lost. Settlement uses `context.WithoutCancel(ctx)` with a short 1s timeout (`ratelimit.settle_timeout`).
- On refund the balance is capped at C; on overuse, debt is allowed down to a floor of `-max_debt` (default `max_debt = C`, i.e. `max_debt_ratio = 1.0`). The portion cut off by the floor only affects the rate-limit penalty; quota counters still accumulate the full actual usage.
- If the settlement write to Redis fails: only log and record a metric, no retry. Under-refunded tokens are replenished naturally over time and are never permanently lost.
- Upstream-side token buckets (§11.7) are settled with the same rules.

### 11.5 Daily/monthly quotas: check first, charge actual usage afterward

- **Check**: in the same script as the TPM reservation, read `quota:{key_id}:d:YYYYMMDD` and `quota:{key_id}:m:YYYYMM`; reject when usage ≥ limit (429, `insufficient_quota`); **no reservation**.
- **Charge**: at settlement, `INCRBY` both counters by actual usage (in the same script as the TPM refund).
- **Failed charge writes are not retried** (same as TPM refunds, only logs and metrics): the quota counters in Redis may be **too low**, i.e. quota enforcement is looser. **PG is authoritative for accurate usage** ("enforcement vs. accounting" in §11.6).
- Periods are split by UTC, and key names are computed by the gateway from its local clock (Redis Lua has no date functions); a period is recorded wrong only within a few seconds around midnight and only if instance clocks are skewed, which is negligible. TTL = end of period plus 1 day.
- **Overrun bound**: quota is checked only at request start, so multiple concurrent requests on the same key can all pass while "usage < limit" and each add their usage. So **maximum overrun = number of concurrent requests on that key × max usage per request** (max usage per request = prompt + output limit). For internal corporate quotas this bound is acceptable; precision would require reservation.
- **Behavior difference on crash** (why "charge afterward" rather than "reserve"):
  - Charge afterward: if the gateway crashes after the upstream returns but before the charge, that usage is **not counted toward the quota** (undercounting, at most the requests in flight at the moment of the crash). Errs in the user's favor.
  - Reserve: on a crash the reservation is **never settled**, so the user's quota is consumed out of thin air and cannot be recovered until the period ends (a whole month!). TPM buckets refill over time and self-heal; quota counters do not.
  - In both cases the true spend is determined by Phase 7 metering data and the upstream bill; the quota is a "brake", not a ledger.
- Redis data loss (restart without persistence) resets quota counters to zero. Enabling AOF (everysec) is recommended.
- **Future improvement (after Phase 7)**: when a counter is missing or after Redis recovers, rebuild today's and this month's quota counters from `usage_daily`, eliminating undercounting from restarts, failures, and failed writes.

### 11.6 Redis failures and degradation

- Each Redis call times out after **50ms** (`redis.op_timeout`, existing config).
- **Redis short-circuit breaker**: after 5 consecutive failures, **short-circuit for 5s** — during this time Redis is not called and requests go straight to the degraded logic, so each request does not waste 50ms waiting.
  - **Call timeouts count as failures** (a stuck Redis is more common than refused connections, and hurts latency more); business results such as `redis.Nil` do not count as failures.
  - After the cooldown it enters half-open, **admitting only one probe request**; other requests continue on the degraded path until the probe returns; on success it recovers, on failure it short-circuits for another 5s. This is a simple "consecutive failure count" breaker; Phase 4 implements a sliding-window failure-rate circuit breaker for upstreams. The needs differ (Redis failures are usually all-or-nothing, so consecutive failures are enough to decide).
- Degradation policy (`ratelimit.on_redis_error`):
  - `local` (default, RPM/TPM): in-process token buckets, per-instance limit = L / N, where N is the configured `ratelimit.instances`; error analysis in §5.1.
  - `open` / `closed`: admit / return 503.
- Quota (`ratelimit.quota_on_redis_error`): **default `open`**. Reason: closed would make Redis a single point of failure for the whole gateway; while open, spend is still constrained by the local TPM buckets, so **the per-key overrun bound = TPM × outage duration in minutes**, which is bounded. Deployments needing strict billing can switch to closed.
- **Distinguish "enforcement" from "accounting"**:
  - **Enforcement** (quota counters in Redis): decides whether this request is admitted — the "brake". It loosens during Redis failures and failed writes, possibly letting users use somewhat more.
  - **Accounting** (Phase 7: per-request usage event → Kafka → metering → PG `usage_daily`): records how much was actually used — the "ledger". It does not go through Redis, so usage during a Redis outage is still fully written to PG, and **the bill is accurate**.
  - So the effect of "loosened quota enforcement" is "may use more", not "used more and it cannot be traced"; the loosened portion can be computed precisely from PG afterward.
- Metrics:
  - `gateway_redis_op_duration_seconds{op}`: histogram, buckets 0.5ms–100ms, to check whether the 50ms timeout is reasonable (P99 near 50ms means the timeout is too tight or Redis is overloaded).
  - `llm_ratelimit_degraded`: gauge, 1 while in degraded mode (registered in Phase 1).
  - `gateway_redis_breaker_state`: gauge, 0=closed, 1=open.
  - `llm_ratelimit_rejections_total{dimension=rpm|tpm|request_too_large|quota_daily|quota_monthly|upstream}`.

### 11.7 Upstream protection

- **Upstream rate (RPM/TPM) lives in Redis**: each upstream key has two token buckets `up:{provider:upkey_id}:rpm` / `:tpm`, with limits from config (the quota the upstream provider grants that key), shared across instances, using the same Lua scripts and settlement rules as the user side. When a bucket is empty, wait if Retry-After does not exceed the remaining wait budget; otherwise return 503 (Phase 4 first tries other keys in the key pool).
- **Upstream concurrency limits use a local semaphore**: permits per instance = ⌈max_concurrency / N⌉.
- **Why not a distributed semaphore**:
  1. **Hot-path cost**: two extra Redis round trips (acquire, release) per upstream call.
  2. **Permit leaks**: permits held by a crashed instance are never released and can only be reclaimed via a lease TTL; streaming requests may last minutes, so leases need periodic renewal (heartbeats), and choosing the TTL is a dilemma between "leak duration" and "renewal overhead".
  3. **Failure coupling**: when Redis is unavailable, a distributed semaphore either blocks all upstream calls or degrades to a local semaphore — in which case you might as well use a local one from the start.
  4. **Good enough**: the concurrency limit is protective, so an approximation suffices; if it is ever exceeded, the upstream returns 429 and the key pool's cooldown covers it.
  - Cost: under uneven load one instance may exhaust its permits while others sit idle, so actual total concurrency is below the configured value (conservative); as long as N ≥ the actual number of instances, the limit is never exceeded.
- **When saturated, wait at most 2s** (`upstream.acquire_timeout`, and no more than the request's remaining timeout budget); on timeout return **503** `upstream_capacity_exhausted` + `Retry-After: 1`, **not 429**: 429 means "you (this key) exceeded your limit", whereas here gateway/upstream capacity is insufficient and the caller did nothing wrong; returning 429 would make clients think they need to slow down and would pollute user-side rate-limit metrics.
- Waiting absorbs short spikes; it is not unbounded so that requests do not pile up in the gateway (each waiting request holds a connection and a goroutine).

### 11.8 Response headers

All chat responses (success and 429) carry both groups of OpenAI-style headers:

```
x-ratelimit-limit-requests: 60          x-ratelimit-limit-tokens: 150000
x-ratelimit-remaining-requests: 59      x-ratelimit-remaining-tokens: 149000
x-ratelimit-reset-requests: 1s          x-ratelimit-reset-tokens: 400ms
Retry-After: 2                          (429 / 503 only)
```

- remaining = floor of the balance after this deduction, 0 when in debt; reset = time to refill the bucket `(C − balance) / r`, formatted like OpenAI (`1s`, `6m0s`, `20ms`).
- Retry-After is in whole seconds, rounded up: `ceil((cost − balance) / r)`; when the balance is negative this is "(debt + this cost) ÷ refill rate".
- Streaming requests write these headers when the first chunk is committed (the reservation completes before calling the upstream).
- On rejection both groups reflect the **undeducted** state (rejected requests change no state).

### 11.9 Lua scripts

- `token_bucket.lua` (single bucket: upstream RPM/TPM, RPM on Phase 6 cache hits): KEYS = [bucket]; ARGV = [rate (per ms), capacity, cost, now_ms].
- `reserve.lua` (RPM + TPM + quota check): KEYS = [RPM bucket, TPM bucket, daily counter, monthly counter]; ARGV = [rate and capacity of both buckets, TPM cost, daily limit, monthly limit, now_ms]; checks everything first, then deducts everything; if any dimension fails, no state is modified, and it returns which dimension failed and its Retry-After.
- `settle.lua` (TPM refund/extra charge + quota accumulation): KEYS same as above; ARGV = [delta, actual usage, capacity, max_debt, period TTL, now_ms].
- Return values are uniformly `{allowed, remaining, retry_after_ms, reset_ms, dimension}`.
- **Time**: in production `now_ms` is passed as an empty string and the script calls `redis.call('TIME')` (all instances share Redis's clock, avoiding tokens appearing or vanishing due to clock drift between instances); **tests inject `now_ms`** to verify the refill, debt, and Retry-After math precisely. Both paths run the same script; only the line that reads the time differs.
- All keys carry the hash tag `{key_id}` (§5.1), ensuring the keys accessed by one script are in the same slot.
- Scripts are invoked with `EVALSHA`, automatically falling back to `SCRIPT LOAD` on `NOSCRIPT` (already implemented by go-redis's `redis.Script`).

### 11.10 Configuration

```yaml
ratelimit:
  instances: 3              # N: local degradation and the upstream concurrency semaphore both split by 1/N; set to the max instance count
  rpm_burst_ratio: 1.0
  tpm_burst_ratio: 1.0
  max_debt_ratio: 1.0       # debt floor = -C × ratio
  default_max_tokens: 4096  # when the request has no max_tokens: min(model max_output_tokens, this value)
  on_redis_error: local     # local | open | closed (RPM/TPM)
  quota_on_redis_error: open
  redis_breaker: { failures: 5, open_for: 5s }
  settle_timeout: 1s
upstream:
  acquire_timeout: 2s
providers:
  - name: deepseek
    limits: { rpm: 500, tpm: 1000000, max_concurrency: 50 }   # applies to each upstream key of this provider
models:
  - name: chat-default
    max_output_tokens: 8192
```

### 11.11 Testing

- **Lua scripts are tested on real Redis** (integration tests, injected time): refill rate and capacity cap; debt floor; Retry-After formula; rejection without Retry-After when cost > C; TPM and quota all-or-nothing (TPM is not deducted when quota is exhausted); settlement refunds do not exceed C; quota counters accumulate actual usage.
- **Multi-instance accuracy**: 3 Limiters (each with its own Redis connection, simulating 3 gateway instances) concurrently send requests for the same key in real time for T seconds. **Request pressure must clearly exceed the limit** (send rate at least 3× the refill rate, total sent far above C + r·T); otherwise the lower-bound assertion is meaningless — under light load the admitted count is below the limit anyway. Assertions:
  - Total admitted **≤ C + r·T** (upper bound: concurrency did not break through the rate limit);
  - Total admitted ≥ 0.9 × (C + r·T) (lower bound: concurrency races did not cause under-admission).
- **Degradation and recovery**: use `CLIENT PAUSE` to make Redis temporarily unresponsive and verify 50ms timeout counted as failure → consecutive failures → short-circuit → local mode (gauge = 1) → after the pause ends only one probe request reaches Redis → recovery on success.
- **Unit tests**: local token bucket, short-circuit breaker, response header format, token estimation, and handler settlement on every path (a fake Limiter asserts the actual usage passed to settle: 0 for disconnect before the first chunk, "estimated prompt + chunk count" for a mid-stream disconnect, 0 for upstream errors).
- **End-to-end**: smoke adds "send requests until 429, check response headers and Retry-After". Load tests with multiple gateway instances + Nginx are done with k6 in Phase 8.

### 11.12 Deliverables and commits

`internal/ratelimit` (embedded Lua scripts, Redis implementation, local implementation, short-circuit breaker, Reservation), `internal/tokenize` (tiktoken estimation), handler integration and response headers, upstream guard, config, metrics; committed in several commits by module, finally tagged `phase-3`.

## 12. Implementation findings

Problems discovered during implementation and testing that were not anticipated in the design phase.

1. **go-redis v9 by default does not apply the context deadline to connection reads/writes** (Phase 3).
   - Symptom: `ContextTimeoutEnabled` defaults to `false`, in which case the context deadline only applies to stages like "waiting for the connection pool", while network reads/writes still use the client's `ReadTimeout` / `WriteTimeout` (default 3s). The rate limiter's 50ms `op_timeout` therefore had no effect, and when Redis stalled every request waited the full 3s.
   - How it was found: the `CLIENT PAUSE` integration test asserts that every call returns within 300ms.
   - Fix: both the gateway (`cmd/gateway`) and test (`internal/testinfra`) Redis clients set `ContextTimeoutEnabled: true`.
   - Side effect: **timed-out connections are discarded** (a connection interrupted mid-read/write is in an unknown state and cannot be returned to the pool). When Redis slows down, many requests time out, the pool repeatedly closes and recreates connections, and new connections add load to an already slow Redis. **The Redis short-circuit breaker mitigates exactly this**: after 5 consecutive failures Redis is not touched for 5s, the pool stops churning, and after the cooldown only one probe request establishes a connection.
2. **go-redis delivers a new subscription confirmation after reconnecting** (Phase 2). After automatic reconnection and resubscription, `PubSub.ChannelWithSubscriptions()` receives another `*redis.Subscription`, which can be used to detect "was disconnected and may have lost invalidation messages" and flush L1. Verified in integration tests with `CLIENT KILL TYPE pubsub`.
3. **DeepSeek's model names have changed** (found during Phase 3 measurements). `GET /v1/models` returns only `deepseek-flash` and `deepseek-v4-pro`, no longer including the configured `deepseek-chat`, yet requests with `deepseek-chat` still succeed. Per the official docs, `deepseek-flash` is the current name (currently served by V4.1-Flash), and `deepseek-v4-flash` and `deepseek-chat` are legacy compatibility names; the base_url is `https://api.deepseek.com`. Config updated, see §13.
4. **DeepSeek thinking mode adds a fixed 26 tokens in front of the prompt** (§13.1). With thinking enabled, every one of the 18 samples had prompt_tokens +26, independent of language and length.
5. **The total request budget cannot equal the primary target's total timeout** (Phase 4). The design's "shared total timeout budget = the alias's total timeout" was initially implemented as the primary target's total timeout; when a non-streaming request's primary target hangs, it waits until that target's own total timeout, by which point the whole budget is exhausted and there is no time left for fallback (streaming requests have the TTFT timeout and are unaffected). Fix: add an alias-level `models[].timeout` (default: the maximum of the targets' total timeouts), and configure the primary target's total to be smaller than it, leaving time for fallback.
6. **Prometheus DNS service discovery refreshes only every 30s by default** (Phase 5). In compose Prometheus starts before the gateway, so the first resolution fails to find `gateway` and the target is only discovered on the next refresh; by the time of the end-to-end check, smoke had already finished and every panel showed "no data". The dashboard data check exists precisely for this — it reports both "not scraped" and "metric does not exist" as failures. Fix: `dns_sd_configs.refresh_interval: 5s` (which also helps when scaling multiple instances).
7. **The idempotent Kafka producer keeps records in memory for as long as a broker hangs** (Phase 7a).
   - Symptom: with the broker paused (`docker pause`: connections stay open, nothing answers), 300 published events stayed in the producer for 45 seconds and none reached the spool, although `RecordDeliveryTimeout` was 3 seconds in the test.
   - Cause: with idempotence on, franz-go never fails a record that was sent in a request without a response — it cannot know whether the broker wrote it, and failing it could break sequence numbers — so it retries the same batch. The delivery timeout only applies to records never sent, or whose request got a response. `AbortBufferedRecords` waits for the same safe point, so it blocked too. A broker that refuses connections (stopped) does not have the problem: the records are never sent and time out normally.
   - Fix: a stall watchdog (§17.3) replaces the Kafka client when nothing has been acknowledged for `StallTimeout` (15s) while records are buffered; closing the old client fails every record it holds, and their callbacks spool them. The idempotent producer stays on.
8. **A topic is not described right after it is created** (Phase 7a). `DescribeTopicConfigs` right after `CreateTopic` sometimes returned `UNKNOWN_TOPIC_OR_PARTITION` (the metadata had not propagated); the startup check retries it briefly.
9. **The WSL2 wall clock jumps** (Phase 7a). A shutdown seemed to overrun its 30-second budget by about 3.3 seconds when measured from log timestamps; the same run measured with Go's monotonic clock took 29.0 seconds (30s minus the 1-second spool reserve). A side-by-side check showed the wall clock jumping 3.2 seconds ahead of the monotonic clock during the 45-second window (the WSL2 VM resyncing its time). **Durations must be measured with a monotonic clock** — `time.Since`, k6's own timers — never by subtracting log or container timestamps; this applies to the Phase 8 load tests.

10. **The WSL2 VM's clock runs about 10% slow** (Phase 8, before any measurement). With the `tsc` clock source (`tsc_known_freq`, the frequency reported by Hyper-V), 60 s of the VM's monotonic clock took 67.0–67.1 s on the Windows host clock (two measurements, ratio 1.100 and 1.109). The VM's wall clock is stepped forward by about 3.2 s every 30 s to catch up (the jumps of item 9); the monotonic clock is not corrected. So every duration measured inside the VM — k6 latencies and arrival rates, the mock's configured latencies, the gateway's timeouts — is in seconds about 10% longer than real ones. Comparisons inside the VM (through the gateway vs direct) are unaffected; absolute numbers are not. Handling is decided before the first measurement (§18.5). After a WSL restart the ratio was 1.075–1.078. The wall clock has **two** correction sources: `systemd-timesyncd`, and the kernel's Hyper-V time sync (`hv_utils`, parameter `timesync_implicit=Y`: "treat SAMPLE as SYNC when clock is behind"). With only `systemd-timesyncd` stopped, a single step of 2.2–2.4 s remained every 30 s (all of the ~7.5% drift); with `timesync_implicit` also set to `N`, a 120 s watch showed no step. But by then the clock ran at the right rate (ratio 0.9996 and 1.0003 over two 60 s windows; why it changed is not known), so there was nothing to correct and the absence of steps does not prove which source stepped it. Both stay paused during measurements, and each run still records its own ratio and is voided by a step.
11. **The stall watchdog fired after an idle period** (Phase 8 wiring run). It measured "no acknowledgement for `stall_timeout`" from the last acknowledgement, so the first records after an idle period longer than the timeout looked stalled as soon as they were buffered. It now measures from when records start waiting (the moment something is buffered while nothing was). An integration test with a long linger reproduces the false trigger without the fix and passes with it.

12. **The mock's stream timing drifted** (Phase 8, calibration wiring run). Each chunk slept the interval after the previous one, so every timer's overshoot (about 0.9 ms in the VM) added up: 50 chunks took 1,224 ms instead of 1,180, 500 chunks 10,634 ms instead of 10,180 — failing §18.4's +5% bound at 5 requests/s, with no load. Chunks are now paced against absolute deadlines from the start of the stream (1,181.5 and 10,179.6 ms after the fix); a unit test with 200 chunks fails without it.

13. **The first mock calibration failed because of core 3, not the mock** (Phase 8). Kafka's compose healthcheck (`kafka-broker-api-versions.sh`) starts a JVM every 5 s; one run takes 2.9 CPU-seconds and 4.1 s, so on the single shared core it kept core 3 busy more than half the time with no traffic at all (Kafka sampled at 1% between checks and 60–90% during them). The mock, on the same core, missed its bounds from the lowest rates: unary P99 55.3 ms at 100 requests/s (bound 55) with the mock itself at 4% CPU, 50-token streams failing at 200/s, 500-token streams at 25/s. The load-test overlay now runs the real check only until it first succeeds and then answers from a marker file (Kafka idles at a few percent). The same run showed the mock reaching its 128 MiB limit at 500+ open long streams; its limit is now 256 MiB (§18.6). k6 reached its 1536 MiB limit at 100 long streams/s (about 1,000 open, 1,500 pre-allocated VUs); the streaming scenario now gives it 2048 MiB. The first calibration's results are kept under `loadtest/results/_superseded/calibration-1/` and are not used by the report.

14. **The mock's stream capacity on a shared core** (Phase 8, second calibration). Every chunk is a JSON encode, a write and a flush; on core 3 the mock served 500-token streams at 25/s (about 12,500 chunks/s, mock at 45% CPU) within bounds and failed at 50/s (25,000 chunks/s, 91%). 50-token streams passed at 100/s and failed at 200/s (P99 1,251 and 1,297 ms in two runs, bound 1,239). Scenario 2 as first designed needed 25,000–50,000 chunks/s; it now uses 100 tokens at 200 ms (§18.7).
15. **A latency floor the gateway cannot be blamed for** (Phase 8, second calibration). Direct to the mock, unary 50 ms: P50 51.0 ms at every rate, but P99 53.8 ms at 100/s and 64.6 ms at 200/s, with core 3 at 18% CPU and the slow requests spread evenly in time. A diagnostic run at 200/s with the mock alone on core 2 and a stall detector on every core (`clockcheck -stalls`: wake-ups at least 5 ms late; 11–26 per core in 230 s) gave P99 60.0 ms: 1.82% of requests took over 55 ms (excess median 10.7 ms, max 38 ms), and only 49 of those 436 overlapped a detected stall on any core. So sharing core 3 explains a part of the tail, vCPU stalls a smaller part, and the rest (k6, the Go runtimes, the VM's network path) was not separated further. The bound of §18.4 is not relaxed: the direct-to-mock P99 at each rate is recorded as this machine's measurement noise floor (§18.4).

16. **One stall the watchdog should not have seen** (Phase 8, overnight runs). At 08:31:5x UTC the stall watchdog replaced the Kafka client within about 2–5 s of traffic resuming after about 60 s idle (between the streaming knee search and the first baseline run); one event went to the spool and was replayed, nothing was lost, and it fell outside every measured window. Item 11's fix resets the timer when records are buffered after an empty buffer, so a replacement within seconds means the buffer was not empty or the timer was not reset — neither fits the metrics (no acknowledgements during the idle period, no wall-clock step). The gateway's logs were lost with its container. An integration test with idle periods longer than the client's idle-connection timeout (reconnect after idle) does not reproduce it. The stall log now carries what is needed to explain the next one: time since the last progress and what it was (an acknowledgement, records buffered after empty, a replacement), the buffered and waiting record counts, since when the oldest record has waited, and the client's last 64 events (franz-go's info log, broker connects and disconnects, produce and metadata round trips). Reproduction on the load-test stack (`loadtest/stallrepro.sh`, 2026-10-24): three cycles of the same sequence — a streaming ramp to 200/s, run.sh's metering checks without traffic, then unary at 150/s — gave no stall and no stall log line, and every run's metering was exact (results in `loadtest/results/_repro/`). The cause stays open; the diagnostics remain in place for the next occurrence.

17. **Overnight runs: three judgments the design had not pinned down** (Phase 8). (a) The streaming knee search through the gateway (25–200/s) showed P99 1.19–1.21 s up to 125/s, 1.24 s at 150/s and 1.42 s at 200/s, where the mock alone already fails its bound; the gateway's own knee is not reachable with this mock, and the measured streaming rates stay at 25/50/100. (b) In scenario 2 goroutines and descriptors stayed at baseline + the idle upstream pool (about 512 and 256) for 70–90 s after the last stream and then returned exactly to baseline: the idle-connection timeout, not a leak; the return check became two-stage. Heap in use stayed above its pre-run value in five of nine runs (e.g. about 65 → 165 MiB at 50/s) with no allocation going on: garbage not yet collected, not necessarily a leak; the heap is now judged after a forced collection. (c) The unary knee search, driven to 1,500 requests/s, left `GatewayProcessingBudgetBurn` firing from then on (long windows), so it was already firing during the fault-injection runs; knee searches now come last. A Prometheus DNS-discovery target of a removed instance (gateway-3, kept after its name stopped resolving) also raised a spurious `GatewayDown`; `loadtest/multi.sh` restarts Prometheus after the multi-instance runs.
18. **Hung unary requests wait for the total timeout** (Phase 8, fault injection with 50% hangs, 2026-10-24). The TTFT timeout applies to streams only (§14), so a unary request to a hung upstream waits for the target's total timeout — 60 s for the mock — before the breaker or the fallback serves it. Every client request still got a 200, but hung ones took about 60 s, and at 150/s about 75 hung requests per second needed some 4,500 VUs; k6 had 1,600 (peaking at about 730 MiB and a full core) and dropped 5,815–9,439 iterations per run, so all three runs are invalid (§18.1; kept in `loadtest/results/_invalid/fault-hang-r150/`). Breaker and fallback did work: 13,000–13,700 attempts in runs 1–2 skipped the open breaker. A valid run needs a decision: a lower rate for this part, a shorter total timeout for the mock target, or a time-to-first-byte timeout for unary requests (which changes the gateway).
   - Resolution for the measurement: the hang runs use the mock targets' timeouts of `loadtest/configs/hang.env` (total 5 s, idle 5 s) instead of the repository's 60 s, recorded in each run's manifest; a hung unary request then ends after about 5 s and falls back. The repository default stays 60 s because scenario 2's streams last about 20 s and the total timeout covers a whole stream.
   - **Recorded improvement, not implemented**: the gateway could call the upstream in streaming mode for non-streaming requests too and assemble the response itself, so that unary requests get the TTFT (and idle) timeouts: a hung upstream would then be detected after the TTFT timeout (5 s for the mock) instead of the total timeout, and the breaker would react as fast as it does for streams. It needs the upstream to support streaming for every target, the usage block of the final chunk (`stream_options.include_usage`) for settlement, and care that fallbacks and the cache still see one complete response.
   - **Recorded improvement, not implemented**: streaming and non-streaming requests share one total timeout per target, but need opposite values. A stream should be allowed to run long, since TTFT and idle timeouts already catch a hung or stalled upstream; a unary request has only the total timeout to detect a hang, so it should be short (seconds above the upstream's normal generation time). Direction: configure the two separately (e.g. `timeouts.total_stream` and `timeouts.total_unary`).
19. **A flapping breaker raises no alert** (Phase 8, fault injection with 50% hangs and a 5 s total timeout, 2026-10-24). With hangs the primary's breaker opened 20–35 s after the fault (errors: 15–30 s, since an error fails at once and a hang only when its total timeout expires) and then cycled: 15 s open, half-open with 3 probes, reopened by a probe that hung — never open for long, and in two of three runs closed 10–15 s before the fault ended when 3 probes happened to succeed. `CircuitBreakerOpen` requires the state to stay open for 1 minute, so it fired in every error run and in no hang run, although the upstream was failing throughout. Clients were unaffected (100% success via fallback). **Recorded, not changed**: an alert on the rate of breaker openings or on time spent not closed over a window would catch a flapping breaker.

## 13. DeepSeek integration adjustments: model name and thinking mode

- Upstream model: `chat-default`'s primary target changes to `deepseek-flash`, with base_url changed to `https://api.deepseek.com` (official docs). `deepseek-flash` is a rolling name that upgrades automatically; its impact on caching is recorded in the Phase 6 to-do list in §5.5.
- Thinking mode is **enabled** by default upstream. The gateway adds **target-level default parameters** `models[].targets[].params`: when calling that target, only top-level fields the client did not send are filled in, and **explicit client values are never overridden** (including an explicit `null` for unknown fields); `model`, `messages`, `stream`, `stream_options` are reserved fields and are rejected during config validation.
  - `chat-default`: the DeepSeek target injects `thinking: {type: disabled}`;
  - `chat-reasoning` (new): injects `thinking: {type: enabled}`, and separately sets `max_output_tokens: 32768`, `default_max_tokens: 16384`.
  - **Why on the target rather than the alias**: `thinking` is a DeepSeek-specific parameter; on the alias it would be carried over to OpenAI on fallback, causing a 400 (unknown parameter). On the target it is injected only when calling DeepSeek. Vendor-specific parameters the client sends itself are still forwarded as-is; their handling on fallback is described in §14.5.
- The alias-level `default_max_tokens` overrides the global default (the output limit reserved when the request has no max_tokens).

### 13.1 Impact of thinking mode (measured, 2026-10-22, deepseek-flash)

**prompt** (`tools/tokencheck -thinking enabled`, 18 samples): every sample's prompt_tokens is **exactly 26 more** than with thinking disabled; the fitted a is unchanged (English 1.016, Chinese 0.873), and b goes from −3.7 / −4.9 to +22.3 / +21.1. That is, thinking mode prepends a fixed 26-token template to the prompt.

**Streaming latency and output** (`tools/thinkprobe`, 3 questions, max_tokens 2048, 1 run per mode):

| # | thinking | First chunk | First content chunk | completion_tokens (of which reasoning) |
|---|---|---:|---:|---:|
| 1 | Off | 431ms | 973ms | 35 |
| 1 | On | 407ms | 1255ms | 92 (55) |
| 2 | Off | 432ms | 1144ms | 186 |
| 2 | On | 337ms | 1235ms | 106 (58) |
| 3 | Off | 308ms | 776ms | 382 |
| 3 | On | 435ms | 1178ms | 180 (67) |

The sample is tiny and only indicates direction; it is not a performance conclusion. Assessment:

- **TTFT**: the gateway's TTFT means "the first chunk", and reasoning content (`reasoning_content`) is also delivered as chunks, so TTFT is essentially unchanged with thinking enabled (300–440ms), and neither the TTFT timeout nor the inter-chunk idle timeout is falsely triggered by reasoning — the purpose of both timeouts is to determine whether the upstream is still alive, and reasoning chunks prove it is. But **the first answer character the user perceives arrives later** (100–480ms later in this sample; much later for hard questions). The Phase 5 dashboard adds "time to first content token" as a user-experience metric, separate from TTFT.
- **TPM reservation**: reasoning tokens count toward `completion_tokens`. The real risk is **output length**, not the prompt: reasoning on hard questions can run from thousands to tens of thousands of tokens, so reserving the global 4096 would badly underestimate and produce large debt at settlement (truncated by the floor). Hence `chat-reasoning` sets `default_max_tokens: 16384` separately. Cost: keys whose TPM is below 16384 + prompt will get `request_too_large` if they do not send max_tokens, with an error message suggesting a smaller max_tokens — this is intentional; reasoning requests should control their output limit explicitly.
- **Fixed prompt overhead**: in thinking mode b ≈ +22: DeepSeek's actual fixed overhead is about 4 + 26 = 30 tokens while the formula estimates 7, underestimating by about 23 tokens. **Still no fixed overhead added**: a thinking request's reservation is at least prompt + 16384, so 22 tokens is under 0.2% and settlement corrects it; adding a special case to the formula for one mode of one vendor is not worth it.
- **Settlement error**: when usage is present, settlement uses the real values, which already include reasoning tokens, so there is no error. For a mid-stream disconnect the estimate is "prompt estimate + chunks forwarded", and reasoning chunks are counted too, so the estimation method still applies.
- **Other**: `chat-default` disables thinking by default, so ordinary chats do not unknowingly pay for reasoning tokens and get slower answers; callers that need reasoning explicitly choose `chat-reasoning` or pass `thinking` in the request.

## 14. Phase 4 detailed design: key pool, circuit breaking, retry, and fallback (v0.5, confirmed)

### 14.1 Orchestration overview (`internal/router`)

```
Execute(req):                                     # user-side rate limiting (§11) is done before this; reserve only once
  deadline = now + route total timeout              # shared by all attempts, backoffs, and fallbacks
  for target in route.Targets:
      if required capabilities ⊄ target.capabilities: record skip(capability); continue      # §14.5
      if breaker[target].Allow() rejects:          record skip(circuit_open); continue
      retries = 0
      loop:
          key = keypool.Pick(target.provider, exclude keys that already failed for this request)   # all cooling down → skip(no_key), next target
          lease = upstreamGuard.Acquire(...)       # upstream rate + concurrency (§11.7); saturated → skip(capacity)
          result = call(target, key, remaining budget)
          lease.Release(actual usage of this attempt)   # each attempt settled separately; concurrency slot returned immediately
          keypool.Report(key, result)               # 429/401/402 → cool down this key
          breaker.Record(result)                    # which failures count: see §14.3
          if success (streaming: first chunk received): return
          if key-level error and key switches for this request < 2: switch key and resend (no backoff, not counted toward retries or retry budget); continue
          if !retryable(result) or retries ≥ 1 or retry budget insufficient or remaining budget insufficient: break
          retries++; sleep(full_jitter(retries))
  return 503 (nothing available, Retry-After = earliest cooldown/breaker recovery time) or 504 (budget exhausted)
```

- The handler only calls `router.Execute` and knows nothing about retries or fallback; the `resilience` package only provides business-agnostic primitives: circuit breaker, backoff, retry budget.
- The **streaming commit point** (Phase 1) is unchanged: retry or fallback is only possible before the first chunk is written to the client; any later failure ends with an SSE error event.

### 14.2 Key pool

**Where remaining-quota data could come from (measured)**:
- DeepSeek responses have **no rate-limit-related response headers at all** (measured 2026-10-22; only `x-ds-trace-id` and the like); the balance endpoint `GET /user/balance` returns a **monetary amount** (`total_balance` etc.) and `is_available`, not rate quota.
- OpenAI returns `x-ratelimit-remaining-requests/tokens` on every response, but it is only known after a call, and the value between two calls is stale; there is also no usable balance API.
- The gateway's own upstream token bucket (Phase 3, Redis) knows "how much we have left according to the configured quota", but that reflects the **configured value**, not the upstream's real remaining quota.

**Conclusion: no "weighting by remaining quota"; use smooth weighted round-robin (SWRR, weights from config) + cooldown**. Reasons: for the main upstream, DeepSeek, remaining rate quota simply is not available; OpenAI's header data lags, and weighting by it would oscillate across instances (every instance sees the same key with lots of headroom at the same time and they all rush to it); and "not enough quota" is already covered by two mechanisms — the upstream token bucket blocks requests beyond the configured quota before the call, and cooldown is the backstop when the upstream actually returns 429. The balance endpoint is used only for **alerting** (Phase 5: alert when DeepSeek reports `is_available=false` or the balance drops below a threshold) and plays no part in selection.

**Cooldown** (state stored in Redis, shared across instances; falls back to in-process cooldown when Redis is unavailable):

| Upstream response | Meaning | Cooldown |
|---|---|---|
| 429 | Rate limited | **Short cooldown**: use `Retry-After` if present, otherwise 1s; **grows exponentially on consecutive 429s**: 1s, 2s, 4s … capped at 60s. The consecutive count resets after one success |
| 402 / insufficient_quota | Balance exhausted | **Long cooldown, 30min** + alert (recovers automatically within 30min after top-up, or can be cleared manually via the Admin API) |
| 401 / 403 | Key invalid or revoked | **Long cooldown, 1h** + alert. Not disabled permanently: the first request after the cooldown ends is the probe, so a recovered key comes back automatically without anyone having to remember to clear it |

- **When all keys are cooling down, the provider is treated as unavailable**: fall back directly (§8 decision 4), no retry, not counted as a breaker failure; `Retry-After` is the earliest cooldown end.
- 401/402/429 are **key-level** problems and **do not count toward the circuit breaker**: one rate-limited key does not mean the provider is unhealthy, and counting it would let one exhausted key trip the breaker for the whole provider.
- **"Key switch" and "retry" are different things**:
  - A key-level error (401 / 402 / 429) is a problem with **this key**: cool it down, then **immediately resend with another key within the same provider** (no backoff).
  - A key switch **does not count** toward "at most 1 retry per target" and **does not consume** retry budget — the retry budget exists to prevent amplifying traffic during an upstream failure, and during a key switch the upstream itself is healthy.
  - But **at most 2 key switches per request**: when every key gets 429 (e.g. the whole account is rate limited), unbounded key switching would amplify one request into N upstream requests and add to the upstream pressure. After 2 switches it is handled as an ordinary failure (fallback to another provider is possible).
  - **The probe after a 401 cooldown expires** is just an ordinary user request: if the key is still invalid, the request is transparently resent with another key per the rules above, so **the user request does not fail because the probe failed**; the key goes back into the 1h cooldown.
  - `Pick` excludes keys that have already failed for this request; other retries (5xx, connection errors) also prefer a different key.
- Config: `providers[].keys: [{id, secret, weight}]`; the `api_keys` shorthand is kept (ids `0`, `1`…, weight 1). The key `id` appears in logs, metrics, and Redis keys; the secret does not.
- Metrics: `llm_upstream_key_cooldowns_total{provider, reason=rate_limited|quota|auth}`, `llm_upstream_keys_available{provider}` (gauge).

### 14.3 Circuit breaker (`internal/resilience`, in-house)

- **Granularity**: provider + upstream model (i.e. one target). State is **local to each instance**; see §5.3 for the rationale.
- **Window**: a time-based sliding window, a ring of 10 one-second buckets (`window: 10s`); each bucket records total / failures / slow; O(1) updates, reads sum the unexpired buckets. Compared with a count-based window, a time window does not judge on results from minutes ago when traffic is low.
- **Open condition**: requests in the window ≥ `min_requests` (default 20), and failure rate ≥ 50% **or** slow-call rate ≥ 80%. The minimum request count avoids "1 failure out of 2 requests trips the breaker".
- **Slow calls**:
  - **Streaming is judged by TTFT**: TTFT > `slow_call_ttft` (default 10s) is a slow call. Total stream duration depends on output length and says nothing about upstream health.
  - **Non-streaming**: the upstream only returns response headers after generation finishes, so latency also depends on output length; by default there is **no** slow-call judgment (`slow_call_unary: 0`), only the failure rate; a threshold can be configured per target when needed.
- **Open → half-open**: after `open_duration` (default 15s) the breaker goes half-open and admits at most `half_open_probes` (default 3) concurrent probe requests; it closes (clearing the window) only if **all succeed**, and **any failure** reopens it immediately. During half-open, requests beyond the probe slots are treated as "open" (fall back directly).
- **The result of a streaming request is reported at the first chunk** (success + TTFT), releasing the half-open probe slot, rather than at the end of the stream: otherwise a stream lasting several minutes would hold the probe slot the whole time.
  - A **mid-stream failure** after the first chunk **appends one more failure** to the sliding window: it only counts toward failure-rate statistics (this call then has both a success and a failure in the window, slightly overstating the total, but a mid-stream failure is itself a sign of an unhealthy upstream); it **does not affect half-open probe logic** — the probe was already judged successful at the first chunk, and the appended failure does not reopen a half-open breaker.
- **For models with only non-streaming traffic** (or a target that only sees non-streaming requests), since non-streaming has no slow-call judgment by default, the breaker decides **only on errors and timeouts** (`Timeout` counts as a failure).
- **generation**: every state transition increments the generation; `Allow` records the generation, and a report whose generation does not match is discarded — this prevents "a slow request sent before the breaker opened returns during half-open" from polluting the probe result.
- **Counted as failures**: `Server` (5xx and in-stream error events), `Timeout` (connect/TTFT/idle/total timeout), `Connection`, `Protocol` (unparseable response).
- **Not counted**: `RateLimited`, `Quota`, `Auth` (key-level, handled by the key pool), `BadRequest` (a problem with the request itself; every upstream would behave the same), `Canceled` (client disconnected).
- Metric: `llm_circuit_breaker_state{provider, model}` (0 closed / 1 half_open / 2 open); state transitions are logged.

**Comparison with sony/gobreaker**:

| | sony/gobreaker | This implementation |
|---|---|---|
| Statistics window | In the Closed state, counts are **reset wholesale** every `Interval` (tumbling window); all failures just before a reset are lost | **Sliding window** of 10 × 1s ring buckets, smooth expiry |
| Open condition | User-defined `ReadyToTrip(counts)`, typically N consecutive failures | Failure rate + **slow-call rate** + minimum request count (close to resilience4j) |
| Slow calls | Not supported | Supported; streaming judged by TTFT |
| Half-open | `MaxRequests` requests; closes after `MaxRequests` consecutive successes | Same semantics (`half_open_probes`) |
| Result attribution | generation mechanism | Same (borrowed from gobreaker) |
| Failure classification | `IsSuccessful(err)` callback | Explicit classification by `UpstreamError.Kind` |

Why not use gobreaker directly: slow calls (especially TTFT-based) and a sliding window are required; an in-house implementation is about 200 lines, and every state transition can be explained fully.

### 14.4 Retry

- **Retry only before the first chunk** (non-streaming requests have no partial output, so any retryable error can be retried).
- **Retryable on the same target** (consumes retry count and budget): `Server` (5xx), `Connection` (connection refused, connection reset, stream truncated before the first chunk) — these are usually transient, and resending over a new connection (and key) has a good chance of succeeding.
- **Not retried on the same target; fall back directly**: `Timeout` (connect/TTFT timeout) — the upstream is slow, retrying in place will most likely still be slow and also burns the shared timeout budget.
- **Resend with another key** (not a retry, see §14.2): `RateLimited`, `Quota`, `Auth`.
- **Neither retried nor fallen back**: `BadRequest` (a problem with the request itself), `Canceled` (client already disconnected).
- **Backoff**: exponential backoff + **full jitter**: `sleep = rand(0, min(cap, base × 2^attempt))`, base 100ms, cap 2s; at most 2 attempts per target (i.e. 1 retry). Full jitter spreads retries from multiple clients/instances over time, so they do not hit a just-recovered upstream in sync.
- **Shared total timeout budget**: the whole request (all attempts, backoffs, fallbacks) shares one deadline — the alias's `models[].timeout`, or, if not configured, the maximum of the target providers' total timeouts (added during implementation, see §12 item 5); per-attempt timeout = min(target's total timeout, remaining budget); no retry when the remaining budget cannot cover one backoff + one TTFT. Budget exhausted returns 504.
- **Retry budget (against retry storms)**: each target has a local token-bucket-style budget — each **original request** deposits 0.1 tokens, each **retry** withdraws 1, plus a floor of `min_retries_per_sec` (default 5) per second (so retries still work at low traffic). Effect: during a widespread upstream outage, retry traffic is at most **10%** of normal traffic, instead of "every request retries once" doubling the load. Same idea as Finagle's RetryBudget / gRPC's retry throttling. Falling back to another target does not consume retry budget (it goes to a different upstream).
- **Retries may cause double billing**: on a timeout or dropped connection, the upstream may already have processed (and billed) the first request; only the response never arrived. LLM generation is not idempotent and there is no way to confirm. How the gateway handles it:
  - User-side TPM/quota is settled against the usage of the **final successful attempt**; failed attempts are not billed to the user (the failure is the gateway's/upstream's problem);
  - Upstream-side token buckets settle each attempt separately per §11.4 (a timed-out attempt keeps the prompt estimate);
  - Phase 7 metering events record every attempt (`attempts` field), and the estimated cost of failed attempts is summed separately, to explain the "upstream bill > metering total" gap during financial reconciliation;
  - The retry cap (1 per target) and retry budget (10%) both bound this cost.

### 14.5 Fallback

- **Capability matching**: targets configure `capabilities` (e.g. `[tools, json_schema, vision, reasoning]`), and the request's needs are derived from the request body: `tools`/`tool_choice` → `tools`; `response_format.type = json_schema` → `json_schema` (`json_object` is treated as `json_mode`); `image_url` in messages → `vision`.
  - A target lacking a required capability is **skipped** and not attempted (an attempt would only yield a 400 or a semantically wrong answer). Recorded as `skip(capability)`.
  - **No target under the alias supports** the required capability: return **400** `model_capability_unsupported` with a message listing the missing capabilities — this is a mismatch between request and alias, and retrying is pointless. This check uses config only and is done before orchestration starts.
  - **Some target supports it but is temporarily unavailable** (breaker open, all keys cooling down, upstream capacity saturated): return **503** + `Retry-After` (the earliest recovery time among those targets: remaining breaker open time, earliest cooldown end), because retrying later may succeed.
  - Primary target qualifies, fallback target does not: after the primary fails, that fallback target is skipped; `skip(capability)` shows up in `x-gateway-attempts`.
  - **Vendor-specific parameters sent by the client** (e.g. `thinking`) are forwarded as-is to every target. Falling back to a vendor that does not recognize them may yield a 400; for this, a target can configure `drop_params: [thinking]` to delete those fields before calling it. Target-level `params` (§13) are injected only into that target anyway.
- **Integration with Phase 3 rate limiting**:
  - **User side**: reservation happens only once before orchestration (alias level); fallback does not reserve again; final settlement uses the usage of the successful attempt (failed attempts are not billed to the user, see §14.4).
  - **Upstream side**: each attempt does its own `Acquire` for **that attempt's target + key**; when the attempt ends (success or failure) it **immediately** `Release`s and settles against that attempt's actual usage, before backing off or switching — no concurrency slot is held during backoff, and after switching provider, the old upstream's tokens and slots have already been returned.
  - A target's upstream capacity is saturated (`Acquire` times out): recorded as `skip(capacity)`, fall back directly instead of waiting out the remaining budget on this target.
- **Response headers and metrics**:
  - `X-Gateway-Provider` / `X-Gateway-Upstream-Model`: the target that finally served the request;
  - `X-Gateway-Fallback: 1` (when a fallback happened);
  - `X-Gateway-Attempts`: a record of every attempt and skip, e.g. `deepseek/deepseek-flash#k0:502,deepseek/deepseek-flash#k1:timeout,openai/gpt-4o-mini:skip(capability)`; contains only key ids, never secrets;
  - `llm_fallback_total{from, to}` (provider names), `llm_upstream_attempts_total{provider, model, outcome}`.

### 14.6 Configuration

```yaml
providers:
  - name: deepseek
    keys:
      - { id: k0, secret: "${DEEPSEEK_API_KEY:-}", weight: 1 }
    cooldown: { rate_limited_base: 1s, rate_limited_max: 60s, quota: 30m, auth: 1h }
resilience:
  retry: { max_attempts: 2, base: 100ms, cap: 2s, budget_ratio: 0.1, min_retries_per_sec: 5 }
  breaker: { window: 10s, buckets: 10, min_requests: 20, failure_rate: 0.5,
             slow_call_ttft: 10s, slow_call_unary: 0s, slow_call_rate: 0.8,
             open_duration: 15s, half_open_probes: 3 }
models:
  - name: chat-default
    targets:
      - { provider: deepseek, model: deepseek-flash, capabilities: [tools, json_mode], params: {...} }
      - { provider: openai, model: gpt-4o-mini, capabilities: [tools, json_mode, json_schema, vision], drop_params: [thinking] }
```

### 14.7 Testing

- **Injectable clock**: the breaker's window and open/close transitions, cooldown expiry and exponential growth, and retry-budget refill are all driven by an injected `Now`; unit tests never sleep.
- **Unit tests**: breaker state machine (minimum requests, failure rate, slow-call rate, half-open probe slots, close only when all succeed, generation discards stale results, error kinds not counted as failures); SWRR distribution; cooldown durations and exponential growth on consecutive 429s; full-jitter value range; retry-budget cap; capability matching and `drop_params`.
- **Orchestration tests** (`internal/router`, two mockllm instances as primary/backup upstreams, started directly as httptest servers via `internal/mockllm.Server`, with faults injected at runtime via `SetConfig`):
  1. Primary upstream with **50% errors**: assert final success rate ≥ 99%, fallback occurred, and total requests reaching the primary ≤ original requests × (1 + 10%) + floor (retry budget in effect).
  2. Primary upstream with **100% errors**: the breaker opens after `min_requests`, subsequent requests **no longer reach** the primary (its request count stops growing) and are all served by the backup; after `open_duration` only `half_open_probes` probes reach the primary; it closes once the primary recovers.
  3. Primary upstream with **50% hangs (timeouts)**: after a TTFT timeout there is no retry on the primary, fall back directly; total latency does not exceed the alias's total timeout budget.
  4. **429 and key switching**: one of two keys keeps returning 429 → that key cools down, requests transparently move to the other key and succeed, no retry budget is consumed, the breaker does not open; all three keys return 429 → each request sends at most 3 upstream requests (1 + 2 key switches), then falls back.
  4b. **Failed 401 probe**: a 401 key whose cooldown expired is picked and still returns 401 → transparently switch to another key, the user request succeeds, and the key cools down for another 1h.
  4c. **Capabilities**: no target supports it → 400; the only supporting target has its breaker open → 503 + Retry-After.
  5. **Streaming**: failure before the first chunk → fallback succeeds; failure after the first chunk → SSE error event, no fallback.
  6. **Upstream slots**: the upstream concurrency slot is returned immediately after each attempt (other requests can use it during backoff).
- **End-to-end**: smoke adds "after mockllm injects 100% errors, the request is served by the backup upstream and the response headers contain `X-Gateway-Fallback: 1`"; compose adds a second mock upstream, `mockllm-b`. The k6 fault-injection load test is in Phase 8.

### 14.8 Deliverables and commits

`internal/resilience` (circuit breaker, backoff, retry budget), the key pool in `internal/provider`, orchestration in `internal/router`, the handler switched to call the orchestrator, config, metrics, a second mock in compose; committed in several commits by module, finally tagged `phase-4`.

## 15. Phase 5 detailed design: metrics, SLO alerting, and dashboard (v0.6, confirmed)

### 15.1 Histogram buckets

The default buckets (5ms ~ 10s) are wrong at both ends for this gateway: full LLM requests often exceed 10s (reasoning mode, long outputs, alias timeouts up to 360s), so everything above 10s piles into +Inf; meanwhile the gateway's own overhead is usually sub-millisecond, and there is no resolution below 5ms. So the three kinds of latency are designed separately:

| Metric | Buckets (seconds) | Rationale |
|---|---|---|
| `llm_request_duration_seconds` total latency | 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600 | Covers up to 10 minutes (headroom above the 360s alias timeout); roughly doubling above one second |
| `llm_time_to_first_token_seconds` / `llm_time_to_first_content_token_seconds` | 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 20, 30, 60 | Measured TTFT is 300~450ms (§13.1), so buckets are densest there; covers up to 1 minute, above the TTFT timeout cap (30s) |
| `gateway_processing_seconds` gateway processing time | 0.0001, 0.0002, 0.0003, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1 | The normal path is sub-millisecond (L1 auth + one Redis Lua call ≈ 0.5ms, measured in §11): lower bound 0.1ms, **denser between 0.1ms and 5ms**, since "latency added by the gateway itself" in the load-test report needs resolution there; 50ms is the SLO threshold |
| `gateway_resilience_wait_seconds` resilience wait | 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5 | Upstream slot queuing is at most 2s, a single backoff at most 2s (cap) |

- Quantiles come from `histogram_quantile` with linear interpolation within a bucket, so **the error is bounded by the width of the bucket**; therefore bucket boundaries are placed on SLO thresholds (TTFT's 1s / 3s and the 50ms processing threshold are all bucket boundaries), and the SLO judgment itself is not affected by interpolation error.
- Label cardinality: total latency `{model, provider, stream}`, TTFT `{model, provider}`, processing time `{model, stream}`, resilience wait `{model, kind}`; buckets × aliases × providers, far below any level worth worrying about.
- No Prometheus native histograms: classic histograms have the most consistent support across promtool rule tests, Grafana, and query tools, and their buckets are deterministic, which makes it easy to align SLO thresholds with bucket boundaries.

### 15.2 New metrics

| Metric | Type | Description |
|---|---|---|
| `gateway_processing_seconds{model, stream}` | histogram | **Gateway processing time = total latency − upstream time − resilience wait**, covering only the gateway's own work (auth, rate limiting, token estimation, routing and orchestration, serialization). **Used for the SLO and for "latency added by the gateway itself" in the load-test report**: it does not grow when the upstream fails, and reflects only processing efficiency. Upstream time is the sum of wall-clock time each attempt held an open connection (for streaming, until the stream ends); in streaming requests "writing to the client" and "reading from the upstream" interleave, so write time is counted as upstream time — slow clients are bounded separately by `stream_write_timeout`. |
| `gateway_resilience_wait_seconds{model, kind}` | histogram | **Resilience wait**, `kind` = `upstream_queue` (queuing for upstream rate/concurrency slots) or `retry_backoff` (backoff before a retry). Each request records one total per kind (not recorded when 0). Shown in the resilience panel: when it grows, the upstream is rate limiting or failing, not the gateway getting slower. |
| `llm_time_to_first_content_token_seconds{model, provider}` | histogram | Time from receiving the request to writing the first **content** chunk (non-empty `delta.content` or `delta.tool_calls`) to the client. Difference from TTFT: TTFT includes the role chunk and reasoning chunks (`reasoning_content`) and reflects whether the upstream is alive; the first content token reflects when the user starts seeing the answer (§13.1 measured it 100~480ms later in thinking mode). |
| `llm_requests_recovered_total{model, mechanism}` | counter | Requests that succeeded but went through at least one failed attempt, `mechanism` = `key_switch` / `retry` / `fallback` (whichever finally took effect). These requests **are not errors**, but are shown separately to expose the upstream's real health. |
| `llm_upstream_balance{provider, key_id, currency}`, `llm_upstream_available{provider, key_id}`, `llm_upstream_balance_alert_threshold{provider}` | gauge | For providers with a configured balance endpoint, each upstream key is polled every 5 minutes (DeepSeek `/user/balance`; per §14.2, balance is used only for alerting). **Keys appear in labels only as key ids**; secrets never appear in any metric or log. The alert threshold comes from config (`providers[].balance.alert_below`) and is exported as a gauge for the alert rule to compare against — changing the threshold only requires changing gateway config, not the alert rule. On poll failure the last value is kept and `llm_upstream_balance_poll_failures_total{provider, key_id}` is incremented. |

### 15.3 Definition of the error rate (availability SLI)

```
errors = requests where the gateway returned 5xx (including requests whose stream had started and ended with an SSE error event, recorded in metrics as the corresponding 5xx)
total  = all chat requests − 429 (rate limit/quota rejections) − 499 (client disconnected)
SLI    = 1 − errors / total
```

- **5xx counts as an error**: 502 (upstream error), 503 (all targets unavailable, Redis fail-closed), and 504 (timeout) all mean the service failed to complete a request it should have completed.
- **User 429s are not errors and are excluded from the denominator**: they are the rate-limit policy working correctly; including them would let a rate-limited key retrying frantically "inflate" availability.
- **499 is excluded from the denominator**: the client gave up; it cannot count as a success, nor is it a service failure.
- **Other 4xx (400/401/403/404) count as successes**: the gateway correctly rejected an invalid request.
- **Requests where the upstream failed but which were recovered by a key switch, retry, or fallback count as successes**, but are shown separately via `llm_requests_recovered_total` and `llm_upstream_attempts_total{outcome!="ok"}`: the user did not notice a failure, but the upstream is degrading, which is an early signal for circuit breaking and capacity planning.
- So **the availability SLO counts the failures the gateway ultimately could not recover**: it measures the gateway's resilience (whether it can complete requests via key switch, retry, or fallback when the upstream fails), not the upstream's own availability; for upstream availability, look at the failure ratio of `llm_upstream_attempts_total`.

### 15.4 SLOs and multi-window, multi-burn-rate alerting

**SLOs (initial values, to be calibrated after the Phase 8 load tests and a period of operation)**:

| SLO | Target | Window |
|---|---|---|
| Availability | 99.5% (error budget 0.5%) | 30 days |
| Gateway processing time | 99% of requests have `gateway_processing_seconds` < 50ms | 30 days |
| Streaming TTFT | 95% of streaming requests have TTFT < 3s | 30 days (depends on upstream; ticket-level alerts only) |

**Burn rate**: `burn rate = error rate in the window ÷ (1 − SLO)`. A burn rate of 1 means the error budget is used up in exactly 30 days. Following the combination recommended in chapter 5 of the Google SRE Workbook:

| Severity | Long window | Short window | Burn rate | Meaning |
|---|---|---|---|---|
| page | 1h | 5m | 14.4 | 2% of the monthly budget consumed within 1 hour |
| page | 6h | 30m | 6 | 5% of the monthly budget consumed within 6 hours |
| ticket | 1d | 2h | 3 | 10% consumed within 1 day |
| ticket | 3d | 6h | 1 | 10% consumed within 3 days; at this rate the budget will be exceeded by month end |

- **Why two windows**: with only the long window, the alert keeps firing long after recovery (the long window still contains the outage's errors); with only the short window, brief blips cause false alarms. The alert fires only when **both** windows exceed the threshold: the long window ensures "enough budget really was consumed", the short window ensures "it is still happening", and the alert clears within minutes of recovery.
- Error rates are precomputed per window with **recording rules** (`slo:availability_errors:ratio_rate5m` … `ratio_rate3d`); alert rules only compare, so queries are cheap and both rule groups share them.
- The gateway processing-time SLO works the same way ("slow request" = processing time ≥ 50ms), with ticket level only. It excludes resilience wait, so upstream failures do not trigger it falsely.

**Other alerts**:

| Alert | Condition | Severity | Notes |
|---|---|---|---|
| `GatewayErrorBudgetBurnFast` / `GatewayErrorBudgetBurnSlow` | First two rows / last two rows of the table above | page / ticket | Split into two alert names so rule tests can assert explicitly "ticket only, no page" |
| `CircuitBreakerOpen` | `max by (provider, model) (llm_circuit_breaker_state) == 2` for 1m | warning | State is local to each instance; take the max across instances |
| `UpstreamAllKeysCoolingDown` | `max by (provider) (llm_upstream_keys_available) == 0` **and** `sum by (provider) (rate(llm_upstream_attempts_total{outcome="skip_no_key"}[5m])) > 0`, for 1m | critical | The gauge alone gives false alarms: it is only updated when a key is picked, so without traffic it stays at 0; hence the extra condition "requests really are being skipped for lack of a key" |
| `RateLimiterRedisDegraded` | `max (llm_ratelimit_degraded) == 1` for 2m | warning | Rate limiting has degraded to local 1/N with lower precision; quota enforcement is relaxed (§11.6) |
| `UpstreamBalanceLow` | `llm_upstream_balance < on (provider) group_left llm_upstream_balance_alert_threshold` or `llm_upstream_available == 0` | warning | Threshold comes from gateway config (gauge), see §15.2 |
| `GatewayDown` | `up{job="gateway"} == 0` for 1m | critical | |

- Compose does not deploy Alertmanager or notification channels: alerts are visible on Prometheus's Alerts page and in Grafana; hooking up Alertmanager only requires adding an `alerting` section to `prometheus.yml`.

### 15.5 Rule tests

- Rule files: `deploy/prometheus/rules/slo.yml` (recording rules + burn-rate alerts), `deploy/prometheus/rules/alerts.yml` (the other alerts).
- Test files: `deploy/prometheus/tests/*.yml`, run with `promtool test rules`. `input_series` builds time series, and `alert_rule_test` asserts that an alert **will** or **will not** fire at a given time, and its labels when it fires:
  - Fast burn: 20% error rate (burn rate 40) for 10 minutes → the 1h/5m group fires a page;
  - Brief blip: 20% error rate for only 3 minutes → does not fire (once the short window passes, the long window is below threshold);
  - Recovery: after the outage ends, the 5m window clears quickly, but the 6h/30m group only drops once the 30m short window slides past the outage — still firing 20 minutes after the outage ends, gone at 35 minutes (the test asserts both times);
  - Slow burn: 1% error rate (burn rate 2) for 1 day → only the ticket fires, not the page;
  - 429 and 499 do not affect the SLI: the error rate is unchanged under heavy 429s;
  - A breaker open for less than 1 minute does not alert; all keys cooling down without traffic does not alert.
- Running: `make test-rules` uses `promtool` from the `prom/prometheus` image (`promtool check rules` + `promtool test rules`); no local install required.

### 15.6 Dashboard (configuration as code)

- One dashboard, "LLM Gateway", JSON file `deploy/grafana/dashboards/llm-gateway.json`, loaded automatically with compose (provisioning was set up in Phase 1, `allowUiUpdates: false`).
- The JSON is generated by `tools/dashgen` (Go): panels are described in code with consistent units, colors, and layout; `make dashboards` regenerates it; unit tests assert that **the committed JSON matches the generated output** (so nobody edits only the JSON or only the generator), and that every panel's PromQL parses with the Prometheus parser.
- Variables: `model`, `provider` (label values from `llm_requests_total`), `tenant` (from `llm_cost_usd_total`, applies only to cost panels — other metrics have no tenant label, per the cardinality constraint in §5.8).
- Panels are in four groups:

| Group | Panels |
|---|---|
| Overview | QPS (by status code), availability SLI and remaining error budget, P50/P95/P99 total latency, P95 of TTFT and first content token, gateway processing time P50/P99, in-flight requests, goroutine count |
| Cost | Token rate by model (prompt / completion), spend by model and tenant (`llm_cost_usd_total`, data from Phase 7 on; with many tenants, served from PG's `usage_daily` instead, §5.8) |
| Cache | Placeholder (Phase 6): hit rate trend, hits by layer (exact / semantic) |
| Resilience | Circuit breaker state timeline, fallback rate (from → to), recovered requests (by mechanism), **resilience wait P95 (by kind)**, upstream attempts by outcome, key cooldowns and available key count, rate-limit rejections by dimension, Redis degradation state and Redis latency P99, upstream balance |

### 15.7 Testing and delivery

- Unit tests: instrumentation of the new metrics (processing time = total latency − upstream time − resilience wait, with upstream failures and backoff excluded from processing time; first content token skips role and reasoning chunks; recovered `mechanism` attribution), balance polling (httptest simulating `/user/balance`), dashboard generation and PromQL parsing.
- Rule tests: `make test-rules`.
- End-to-end: bring up the compose stack (`obs` profile), run smoke to generate traffic, then query every dashboard panel's expression via the Prometheus API and assert that each returns data. **Exemptions** (annotated on the panel and listed explicitly in the check script): all cache-group panels (no data until Phase 6), the spend-by-tenant/model panels (`llm_cost_usd_total` is written from Phase 7 on), and upstream balance (the mock upstream in compose has no balance endpoint). Confirm via the Grafana API that the dashboard is loaded.
- Commits: metrics, rules and tests, dashboard generator and JSON, docs, in several commits, finally tagged `phase-5`.

## 16. Phase 6 detailed design: response cache (v0.8, confirmed)

### 16.1 Position in the request path

```
auth → parse → model permission → cache eligibility (§16.5)
   ├─ not eligible / bypass ─────────────────────────────▶ original path (§11 reservation → §14 orchestration)
   └─ look up exact cache → (on miss, if semantic cache enabled) look up semantic cache
        ├─ hit: charge RPM only (single-bucket script, §11.1) → replay (non-streaming returns directly / streaming replays as SSE)
        └─ miss: reserve RPM+TPM+quota → singleflight (§16.8) → executor → write cache (async, §16.6)
```

- Hits are **not charged TPM or quota** (no upstream tokens were spent), but **are charged RPM** (otherwise cache hits would escape rate limiting entirely).
- The cache only serves responses produced by **the alias's primary target** (§16.3); on replay the response header is `X-Gateway-Cache: HIT-EXACT | HIT-SEMANTIC | MISS | BYPASS`, and `X-Gateway-Provider` is the source of the original response.

### 16.2 Separate cache Redis instance

- The cache lives in a **separate Redis Stack instance**, `redis-cache`: `maxmemory 400mb` (compose default, configurable) + `maxmemory-policy allkeys-lru`.
  - `maxmemory` must stay **below the container memory limit, with headroom** (compose: 400mb under `mem_limit: 512m`, about 80%). `maxmemory` counts only the dataset; the process also needs memory for client buffers, the RediSearch index structures, and fragmentation. If `maxmemory` is at or above the limit, a full cache gets the container OOM-killed before `allkeys-lru` eviction ever starts — the cache goes down instead of evicting. `CACHE_MAXMEMORY` and `mem_limit` are raised together.
- Rate limiting, quota counters, auth L2, and key cooldowns stay on the **main instance**, `redis`, explicitly configured with `maxmemory-policy noeviction`.
- **Why**: `maxmemory` and the eviction policy are **instance-level** and cannot be set per key prefix.
  - Sharing one instance with `allkeys-lru`: once cache writes push memory to the limit, LRU evicts **any** key — including rate-limit token buckets (an evicted bucket is recreated full, effectively resetting the limit and letting more through), today's quota counters (quota reset to zero), and key cooldown state (a cooling-down key gets used again). The cache would crowd out correctness.
  - Sharing one instance with `noeviction`: when memory is full, **every write** fails with OOM, including the rate-limit scripts, and the gateway enters rate-limit degraded mode. The cache would take rate limiting down.
  - Once separated: a full cache instance only evicts old cache entries (exactly how a cache should behave), and the main instance's memory is used only by bounded state (a few buckets and counters per key, all with TTLs).
- When the cache instance is unavailable: a lookup timeout (`op_timeout` 50ms) is treated as a miss and failed writes are dropped — the cache never affects request success. For the semantic cache's vector index (RediSearch), when a key is evicted the corresponding document is automatically removed from the index.
- Config: `cache.redis.addr` (when empty, the main instance is used — for local development only, with a warning at startup).

### 16.3 Fallback responses are not cached

- **Only responses from the primary target are cached**: responses produced by a fallback target are not cached; a primary-target response that succeeded after a key switch or retry is cached as usual (the model did not change).
- Why: fallback is degraded mode. Caching fallback responses would extend the impact of an upstream outage to the whole TTL (after the primary target recovers, users would still get the backup model's answers for hours), and the cache for one alias would mix outputs from different models.
- Cost: while the primary target is down, the cache hit rate for new requests drops (only entries written before the outage can hit) — acceptable, since users are going through fallback during the outage anyway.
- Cache entries still record their source (`provider/model` and version), for debugging and for the version comparison in §16.4.

### 16.4 Model versions

- Each target tracks its "most recently observed version" = `model` + `system_fingerprint` from the response (upstreams without a fingerprint use `model` only). The gateway updates its local value on every successful primary-target response; on change it writes `{prefix}cachever:{provider/model}` on the cache instance, and other instances sync every 10s.
- Cache entries store the version at write time; **a hit whose version differs from the target's current version is treated as a miss** (and the entry is deleted along the way). After a rolling name like `deepseek-flash` is upgraded to a new version, old answers are no longer returned.
- Risk: some upstreams' `system_fingerprint` flips between backend nodes, which would invalidate the cache frequently. The metric `llm_cache_version_changes_total{target}` is added to watch for this; if a target's version flaps frequently, it can be configured per target with `cache_version_source: model`, so only the `model` field determines the version.
- Known observation: across 36 DeepSeek requests on 2026-10-22, the fingerprint stayed the same (§11.3).

### 16.5 Cache key and eligibility

**cache key** = SHA-256(cache schema version ‖ tenant ID ‖ alias ‖ primary target ID ‖ normalized **effective request body**)

- **Effective request body**: the client request + default parameters injected by the primary target (`params`, e.g. `thinking: {type: disabled}`) − the primary target's `drop_params`, i.e. exactly the request sent to the primary target (with the `model` field replaced by the target ID). A client that omits `thinking` and one that explicitly sends `thinking: {type: disabled}` send the same content upstream and get the same key; `thinking: {type: enabled}` gets a different one.
- **Excluded** fields (do not affect output): `stream`, `stream_options`, `user`. **All other fields participate**, including fields the gateway does not recognize — new parameters participate in the key by default; better to miss more than to hit wrongly.
- **Normalization principle: if the upstream would see different content after parsing, the cache is not shared**. So only semantically meaningless JSON-level normalization is done:
  - Object keys sorted lexicographically, insignificant whitespace between keys and values removed: per RFC 8259, JSON object keys are unordered, and the upstream parses both into the same object;
  - Numbers as the text the upstream actually sees: numeric fields the gateway knows (`temperature` etc.) are parsed and re-serialized by the gateway, so `0.7` and `0.70` reach the upstream as the same value and give the same key; fields the gateway does not recognize are passed through as-is with numbers kept verbatim (`json.Number`, never via float), so different source text (`1` vs `1.0`) gives different keys;
  - **No** Unicode NFC normalization: two NFC-equivalent strings look identical but have different code point sequences, the tokenizer may split them into different tokens, and the upstream sees different input;
  - **No** single-text-part collapsing: `[{"type":"text","text":"hi"}]` and `"hi"` are different JSON, and the upstream's templating is not guaranteed to produce the same input;
  - **No** trimming of leading/trailing whitespace and no case changes: these all change the prompt the upstream sees.
  - Cost: a few requests that "look the same" cannot share the cache, so the hit rate is slightly lower; in exchange, the cache never returns an answer, because of normalization, that the upstream might otherwise have answered differently.
- **Tenant isolation**: the tenant ID is in the key, and the semantic cache filters by a tenant tag; different tenants never share cache.
- The cache key does not include the API key ID: different keys of the same tenant share the cache (they belong to the same organization).

**Eligibility (when to read/write the cache)**:

- Output at `temperature = 0` is **not fully deterministic** either: the order of GPU floating-point operations, server-side dynamic batching, and MoE routing all make identical inputs occasionally produce different outputs; vendor docs only claim "mostly deterministic". **Caching makes it fully deterministic** — within the TTL, the same request always gets the same answer. For most use cases that is good (consistent, cheap), but it changes semantics: for example, a caller hoping to get a different answer by retrying would find retries ineffective.
- So eligibility is defined as:
  - Request header `X-Gateway-Cache: allow`: **the client explicitly allows caching**, regardless of temperature (the caller accepts "same request, same answer");
  - Request header `X-Gateway-Cache: bypass`: neither read nor write;
  - Request header `X-Gateway-Cache: refresh`: do not read, but write (force-refresh a cache entry);
  - No header: use the cache only when `temperature` is **explicitly 0** (when temperature is omitted the upstream default is usually 1; not cached); an alias can disable this rule with `cache.exact.implicit_temperature_zero: false` and accept only explicit allow.
  - All OpenAI SDKs support `extra_headers`, so no request body changes are needed.
- Alias-level switch `models[].cache.exact.enabled` (on by default) and TTL (default 1h).

### 16.6 Writes and what is not cached

- Writes happen **asynchronously** after the response completes (bounded queue; when full, drop and count), adding no request latency.
- **Not cached**:
  - Error responses (anything non-200, including streams that started and then ended with an error event);
  - Incomplete streams: upstream disconnected mid-stream, client disconnected mid-stream, no `[DONE]` received;
  - Responses whose `finish_reason` is not one of `stop`, `length`, `tool_calls` — especially `content_filter` (a filtered response should not be returned repeatedly, and filtering policy may change); `length` can be cached because `max_tokens` is in the key, so the same request would be truncated the same way anyway;
  - Responses from a fallback target (§16.3);
  - `n > 1` where any choice fails the conditions above.
- Stored content: the full response JSON (including usage), source target, version, write time; **the raw prompt is not stored separately** (the key is a hash; the semantic cache stores only the vector).

### 16.7 Replay on hit

- **Non-streaming**: return the cached response JSON with `id` replaced by a new `chatcmpl-…` and `created` set to the current time (so clients that dedupe by id do not treat two requests as one).
- **Streaming**: split the cached full response into SSE chunks and replay them with no artificial delay:
  1. Role chunk (`delta.role = "assistant"`);
  2. Content split into `delta.content` chunks of about 32 characters each (tool calls as a single `delta.tool_calls` chunk);
  3. A chunk carrying `finish_reason`;
  4. **A usage chunk only if the client requested `stream_options.include_usage`** (same rule as on a miss; see Phase 1's stream forwarding);
  5. `data: [DONE]`.
- The usage values are the original response's usage (the tokens this request "would have" consumed); gateway metering (Phase 7) records a hit as zero cost and tracks "cost saved" separately.
- On a hit both TTFT and first-content-token time are tiny; the metrics carry a `cache_hit` dimension so SLO panels can tell them apart.

### 16.8 singleflight

- **In-process coalescing only**, keyed by cache key.
- **No cross-instance distributed lock**: cross-instance duplicate calls are at most N, the instance count (N is small); a distributed lock would add one Redis round trip on every miss, waiters would have to wait for the lock to time out if the holding instance crashes, and a "wait–poll–call it yourself after timeout" protocol would have to be implemented. A bounded, small duplication cost replaces a latency paid on every request and a new failure mode.
- **Non-streaming**: the first request (leader) calls the upstream with a **context detached from the request** (`context.WithoutCancel` + alias timeout), and the result is distributed to all waiters; the upstream call is canceled only when the **waiter count** drops to 0 (all clients disconnected). This avoids "the leader's client disconnects, so all waiters fail with it".
- **Streaming**:
  - When a call with the same key is in progress (whether the leader is streaming or not, since `stream` is not in the key), a streaming request **waits for it to finish and replays from the result**; the wait is capped at the primary target's TTFT timeout, after which it calls the upstream itself.
  - When no call is in progress, the streaming request becomes the leader itself: it forwards to its own client while assembling the full response, then distributes it to waiters and writes the cache when done. A streaming leader uses its own request context (a client disconnect aborts the upstream call); in that case waiters receive "leader failed" and each call the upstream themselves.
  - Trade-off (same as §5.5): a waiter's TTFT degrades to the leader's full generation time, in exchange for not needing real-time fan-out broadcasting (slow consumers, catch-up for late joiners, memory caps on broadcast buffers).
- Rate limiting for waiters: waiters have already reserved RPM+TPM; after getting the leader's result they settle with **actual usage 0** (no upstream tokens consumed), the same effect as a cache hit; upstream slots are held only by the leader.
- When the leader's result is not cacheable (error, incomplete, fallback), waiters **each call the upstream themselves** instead of reusing an error.

### 16.9 Semantic cache

- **Off by default**. Alias config `models[].cache.semantic: off | opt_in | on`: `off` disables it; `opt_in` applies only to tenants with semantic caching enabled (`tenants.semantic_cache` field, modifiable via the Admin API, included in the authorization snapshot); `on` applies to all tenants. Eligibility is the same as §16.5 (explicit allow or temperature = 0).
- **Queried only on an exact-cache miss**; only the **last user message** is embedded, and a normalized hash of everything else (system prompt, history, all parameters) is used as a `ctx` tag for exact filtering: only requests that are "identical except for the last question" can semantically hit each other (§5.5; prevents "What's wrong with the code above?" from hitting across different conversations).
- **Embedding service**: compose's `embedding` profile runs text-embeddings-inference (CPU) + `intfloat/multilingual-e5-small` (384 dimensions, `query: ` prefix, §5.5.1).
- **Same prefix on both sides**: lookups and index writes get their vectors from the same `TEI` client, which prepends `cache.embedding.prefix` exactly once (a write reuses the vector computed at lookup time, or recomputes it through the same client). Stored and query vectors therefore always share the `query: ` prefix, as E5 requires for symmetric similarity. The evaluation tools (`tools/semeval`) apply the same prefix, so measured similarities match production. The gateway calls it with a **short timeout** (default 150ms); on timeout or error it **skips the semantic cache** (treated as a miss), without affecting the request.
- **Vector index**: on the cache instance, `FT.CREATE {prefix}semcache ON HASH PREFIX 1 {prefix}sc: SCHEMA tenant TAG alias TAG ctx TAG version TAG vec VECTOR HNSW 6 TYPE FLOAT32 DIM 384 DISTANCE_METRIC COSINE`; query `(@tenant:{t} @alias:{a} @ctx:{h} @version:{v})=>[KNN 1 @vec $q AS dist]`, similarity = 1 − cosine distance; it is a hit if ≥ the alias's threshold (`models[].cache.semantic_threshold`, default **0.993**: the English retrieval threshold from the §16.10 evaluation of multilingual-e5-small; it is model-specific and must be re-evaluated when the embedding model or prefix changes).
- **Language whitelist**: only queries in a language listed in `cache.embedding.semantic_languages` (default **`[en]`**; supported values `en`, `zh`) may use the semantic cache. Queries in **any other language** use **the exact cache only** — no embedding call, no semantic lookup, and no semantic document is written for them.
  - **Why a whitelist**: the threshold was evaluated for English only (§16.10). Chinese was evaluated and failed (no threshold up to 0.999 keeps PAWS-X false hits under 1%); every other language was not evaluated at all, and **a language that was not evaluated cannot be shown safe either**. A deny-list of known-bad languages would leave all of those open by default.
  - **Detection** (`cache.Language`, on the last user message): `zh` when there are at least as many Han characters as Latin-script words (so "如何用 Python 读取 CSV 文件" counts as Chinese; Japanese with many kanji too). `en` when every letter is ASCII, at least one *strong* English function word appears (the, what, how, does, you, of, …: rare outside English), and strong plus *weak* function words (is, do, I, a, to, in, on, …: shared with German, Spanish, Portuguese, Dutch, …) make up at least 20% of the words. Anything else is "other" and is not in any whitelist. A statistical detector (whatlanggo) was tried first and rejected: it recognized only 78.8% of QQP questions as English, because short questions carry little trigram signal.
  - **Measured** with `tools/semeval/langcheck`: recognized as English — 98.8% of the self-built questions, 97.0% of QQP questions, 87.8% of PAWS sentences (Wikipedia, often with non-ASCII names); wrongly accepted as English — 5 of 10,793 PAWS-X German, Spanish and French sentences (0.05%; all quote English names, e.g. "Frederick Brown war President of the Council"; 4 more accepted ones are English sentences in the data). The word lists were chosen on PAWS-X test sentences and then checked on the unseen validation split: 4 of about 6,000 German, Spanish and French sentences passed there (0.07%), the same order as on the test split. Errors fall on the safe side by design: an English question that is not recognized only loses the semantic cache (about 3% of QQP questions, e.g. "Is India preparing for a war?"); text with any non-ASCII letter is never English, so non-Latin scripts can never pass.
  - Adding a language to the whitelist requires running the §16.10 evaluation for it with the chosen model (e.g. bge-small-zh-v1.5 for Chinese, §5.5.1).
- **Evaluated-model check**: at startup the gateway asks the embedding service which model it serves (TEI `GET /info`). If it is not `intfloat/multilingual-e5-small` with the `query: ` prefix — the combination `semantic_threshold` and `semantic_languages` were evaluated with — it logs a config warning that the threshold must be re-evaluated (`tools/semeval`); similarities are not comparable across models. The check never blocks startup (the service may still be loading the model).
- **Writes to the vector index happen asynchronously** after the response completes, reusing the embedding already computed at lookup (no second call); the write queue is bounded, and when full, drop and count.
- Metric: `llm_cache_embedding_seconds{result=ok|timeout|error}`.

### 16.10 Semantic cache threshold evaluation

The evaluation is **English-first, Chinese second**. Two evaluations are run; **the threshold is set by the retrieval evaluation, with the pairwise evaluation as a reference**. Data and tooling live in `tools/semeval/`; embeddings are obtained by calling the embedding service directly (not through the gateway), with the same input prefix as the gateway. Results are written into DESIGN.md and the README.

**Datasets**

| Source | Language | Content | Used for | License |
|---|---|---|---|---|
| QQP (Quora Question Pairs, GLUE `qqp`) | English | Human-labeled duplicate / non-duplicate question pairs; negatives are topically related questions | pairs (validation rows 0–5,999 tune, 6,000–11,999 test); retrieval filler (distinct training questions) | Quora's Terms of Service, non-commercial use. Not redistributed: fetched at evaluation time |
| PAWS (`labeled_final`, Wikipedia) | English | Human-labeled adversarial pairs built by word swapping and back-translation: very high lexical overlap, meaning often changed by word order or role swaps | pairs (validation = tune, test = test, 8,000 each) | "May be freely used for any purpose", acknowledgement of Google appreciated |
| PAWS-X (`zh`) | Chinese | Human translations of PAWS evaluation pairs | pairs (validation = tune, test = test, 2,000 each) | Same as PAWS |
| Self-built supplement | English (Chinese later) | Categories the public sets lack: **entity/place substitution, different numbers, different time/unit/range** | pairs + retrieval queries | Generated with DeepSeek for this project; prompts committed with the data |

- **Public data is never committed.** `tools/semeval/fetch` downloads held-out splits (validation/test) from the Hugging Face datasets-server and writes them to a git-ignored directory; the committed `public_manifest.json` records row counts and SHA-256 checksums so the evaluation is reproducible. Training splits are used only as retrieval filler (unlabeled index padding), never as labeled pairs.
- **Chinese datasets beyond PAWS-X are deferred** (future work): LCQMC, BQ Corpus and AFQMC (as packaged by C-MTEB on Hugging Face) are released for research use by their original authors (LCQMC and BQ require an application form), and the C-MTEB copies carry no license field. PAWS-X provides a clearly licensed Chinese evaluation in the meantime.
- **What the public sets do not cover**: QQP negatives are mostly "related but different" questions; PAWS negatives are word-order and role changes. Neither systematically tests the failure modes that matter most for a cache of user questions: the same question about a **different entity** ("…from Beijing to Shanghai" vs "…to Guangzhou"), a **different number** ("budget of $500" vs "$1,500"), or a **different time/unit/range** ("return within 7 days" vs "within 30 days"). These three categories are generated with DeepSeek (English): anchor questions across 40 topics, each with 2 paraphrases and one hard negative per category; then rule checks (deduplication, length, the negative must stay lexically close to the anchor; a `number` negative must replace a number rather than add one; years and dates belong to `time_unit`). Test-set target: **≥ 1,000 self-built hard negatives**.
- **Reproducibility**: the raw model responses are committed (`gen_cache/`, `regen_cache/`), so the dataset can be rebuilt without calling the API. Public datasets are still never committed.
- **Public data check**: QQP, PAWS and PAWS-X are already human-labeled; a small random sample per source and label is checked only to confirm that no label direction was loaded reversed, and visible label noise is recorded.
- **Review of the self-built set: LLM blind review, cross-checked by a second LLM session, confirmed by the author** (not a human review):
  1. **Label rule** (adopted 2026-10-23, replacing the earlier "is the cached answer to A directly correct for B?"): a hard negative is valid unless B's answer is **necessarily** the same as A's.
     - *Necessarily the same → label wrong, removed*: the changed element cannot affect the answer by the nature of the question — an amount or count in a policy question, a number the steps do not depend on, a meaningless added qualifier, an equivalent unit or notation (nits vs cd/m², 1 hour vs 60 minutes).
     - *Coincidentally the same → kept as a hard negative*: the question is about a different object (entity, product, version, year, place) whose facts happen to match (Southwest vs JetBlue online check-in, m5 vs c5 vCPUs, Outlook 2019 vs 2021).
     - Asking for the same fact in a different unit ("in Fahrenheit" vs "in Celsius", "how many days" vs "how many weeks") is a different answer.
     - Why: labels no longer depend on the reviewer's factual knowledge (most low-confidence verdicts in the first cross-check came from exactly that), and a cache that matches a question about a different object has made a false hit even when the answer happens to be right.
  2. **Ill-formed questions are removed**: something that does not exist, a false premise, or a question that cannot be answered without unstated context or is incoherent.
  3. **Process**:
     - Rounds 1–2: a stratified sample (50 pairs per category) is reviewed blind (shuffled, labels hidden); a category with more than 10% `wrong` is analyzed and regenerated (round 2 regenerated `number` and `time_unit`). The regeneration prompt asks for a short answer to both questions; those answers only filter and leave an audit trail — they do not establish that a label is correct.
     - Cross-check: every `wrong`/`unsure` pair plus 20 random `ok` pairs per round (recorded seed) were judged by a second, independent LLM session and confirmed by the author (`human_check.md`). Agreement on the `wrong` and `ok` pairs: **54/58 = 93.1%, under the earlier rule**; `unsure` pairs got a verdict on the label itself and are counted separately.
     - Filter (`tools/semeval/gen -filter`, `filter_report.md`): (a) the cross-check decisions, re-applied under the new rule (`review_decisions.tsv`); (b) an LLM well-formedness check of every question (deepseek-flash), each flag adjudicated by the reviewer because about a quarter of the flags are wrong (`check_adjudication.tsv`; a blind sample of 50 flagged and 50 unflagged questions is in `check_audit.md`); (c) a full blind review of every `number` and `time_unit` pair under the new rule, with paraphrase decoys (`full_review.tsv`).
     - Two earlier attempts to let the LLM check also judge labels removed many valid pairs (e.g. treating "in meters" vs "in feet" as the same answer) and were abandoned; labels are judged only by reviews.
     - Round 3: a sample of the filter's decisions is cross-checked the same way (`human_check_round3.md`), under the new rule: **86/89 = 96.6% agreement** (removed pairs 30/30, kept pairs 29/30, well-formedness adjudications 18/20, pairs re-kept under the new rule 9/9). The 3 disagreements were all marked low confidence and were resolved in favor of the cross-check, with reasons recorded in `full_review.tsv` and `check_adjudication.tsv`.

| Cross-check | Rule | Pairs | Agreement |
|---|---|---:|---:|
| Rounds 1–2 (LLM review of stratified samples) | earlier rule | 58 (`wrong` + `ok` rows) | 93.1% |
| Round 3 (filter decisions) | "necessarily same" | 89 | 96.6% |

  4. The report states this exactly: "self-built data reviewed blind by an LLM, cross-checked by a second LLM session and confirmed by the author; X% agreement on N pairs" — never "human-reviewed".
- The evaluation runs only after the round 3 cross-check is complete.

**Statistical power**: with n = 1,000 negatives, the Wilson 95% interval for an observed 0.5% false-hit rate has an upper bound of about 1.2%; for 0 observed, about 0.4%. Every reported false-hit rate carries its Wilson interval. The public test sets are large (QQP test ≈ 3,800 negatives, PAWS test ≈ 4,460, PAWS-X zh test ≈ 1,100).

**Pairwise evaluation**: cosine similarity for each pair; sweep thresholds on the tuning set (0.500 ~ 0.999, step 0.001; E5 similarities are compressed towards the top, so the range had to reach 0.999) and pick "**the highest hit rate subject to false-hit rate ≤ 1%**"; report hit rate and false-hit rate on the test set with Wilson intervals, **separately for each source** (QQP, PAWS, self-built by category, PAWS-X zh).

**Retrieval evaluation (the basis for choosing the threshold)**: the pairwise evaluation only answers "are these two sentences alike"; the production question is "in an index full of past questions, is the nearest neighbor the right one". The larger the index, the more neighbors surround a hard negative, and the higher the false-hit rate.

- Index: the anchor side of every evaluated pair plus **filler questions taken from the datasets themselves** (distinct QQP training questions, never generated), in the same RediSearch HNSW index as production. Measured at **1k, 5k and 20k entries**.
- Queries: the B side of every pair, searched against the index (KNN 1). At threshold t:
  - **Correct hit**: a paraphrase query whose top-1 is its own anchor, with similarity ≥ t. Rate over paraphrase queries.
  - **Wrong hit**: a paraphrase query whose top-1 is a **different** entry, with similarity ≥ t. The user asked a question the cache could answer, but gets the answer to another question — worse than a miss. Rate over paraphrase queries.
  - **False hit**: a hard-negative query whose top-1 (any entry) has similarity ≥ t. The user asked a different question and gets a cached answer to something else. Rate over hard-negative queries.
  - **Bad hits / all** = (wrong hits + false hits) / all queries: the quantity the threshold choice limits to 1%.
  - Pairwise uses the same idea without an index: **hit rate** = paraphrase pairs with similarity ≥ t / paraphrase pairs; **false-hit rate** = hard-negative pairs with similarity ≥ t / hard-negative pairs.
- Data hygiene: pairs whose two texts are identical after normalization are dropped (they score 1.0 with any model; PAWS-X zh has about 80 per split, a few labeled 0). A query whose own text is already in the index is skipped: the exact cache answers it before the semantic one. PAWS reuses most sentences across pairs, so this removes about 2/3 of its queries at 20k; the first run counted these as wrong hits at similarity 1.0000.
- Caveat: a QQP filler question can be a genuine (unlabeled) duplicate of a query; such matches are counted as wrong/false hits, which makes the retrieval numbers conservative. Every QQP wrong hit at the chosen thresholds is audited (results below); the audit is reported as a bias note and does not change any number.
- **Threshold choice**: on the **largest index size**, choose the highest correct-hit rate subject to (false hits + wrong hits) ≤ 1%. In production, filtering by tenant, alias and context hash (§16.9) shrinks the candidate set far below the whole index, so this threshold is conservative.

**Reporting**

- Results are reported **separately for the public datasets and the self-built hard negatives**, and the pairwise and retrieval thresholds side by side.
- **English and Chinese each get their own best threshold**, and the report states whether they differ meaningfully (overlapping intervals or not). If they differ, the alias-level `semantic_threshold` is set per deployment language; a single multilingual threshold is used only if the difference is within the noise.
- **Removed `unsure` pairs**: the filter removed the 17 pairs the review could not decide; this may make the self-built test set slightly easier, and the effect is limited (17 of about 1,000 test negatives at most).
- **Contamination caveat**: the multilingual-e5 model card lists Quora duplicate questions (150k pairs) among its fine-tuning data, and BGE models are trained on similar public pair collections. Results on QQP (and possibly PAWS) may therefore be **optimistic** compared with real user traffic; the self-built set, generated for this project, is the least likely to have been seen in training, and its numbers carry more weight in the threshold decision.
- Optional comparison: the English evaluation is repeated with `bge-small-en-v1.5` to show what an English-only deployment would choose.

**Results: multilingual-e5-small** (`query: ` prefix, text-embeddings-inference 1.8.3; full report `tools/semeval/results/intfloat_multilingual-e5-small.md`, numbers per threshold in `..._curves.csv`). Test split at the threshold chosen on the tune split; Wilson 95% intervals.

Retrieval, largest index per language (the basis for the threshold):

| Set | Index | Threshold | Correct hits | Wrong hits | False hits | Bad hits / all |
|---|---:|---:|---|---|---|---|
| **English: QQP + self-built (pooled)** | 20k | **0.993** | 19.6% [18.2, 21.0] | 0.9% [0.6, 1.3] (29/3,166) | 0.9% [0.7, 1.2] (44/4,806) | 0.9% (73/7,972) |
| QQP (public) | 20k | 0.993 | 6.8% [5.8, 8.0] | 1.4% [1.0, 2.0] | 0.7% [0.5, 1.0] | 0.9% [0.7, 1.2] |
| Self-built | 20k | 0.993 | 44.7% [41.7, 47.7] | 0.0% [0.0, 0.4] | 1.7% [1.1, 2.7] (17/1,006) | 0.8% [0.5, 1.3] |
| PAWS (public, adversarial) | 20k | none ≤ 1% (0.999 shown) | 7.7% [6.3, 9.3] | 19.2% [17.1, 21.5] | 24.8% [22.6, 27.1] | 22.2% [20.6, 23.8] |
| PAWS-X zh (public, adversarial) | 5k | none ≤ 1% (0.999 shown) | 2.2% [1.3, 3.5] | 6.1% [4.5, 8.1] | 8.5% [6.8, 10.5] | 7.4% [6.2, 8.8] |

Pairwise, for reference: English QQP + self-built 0.992 (hit 22.1%, false hit 0.9% [0.7, 1.2]); QQP alone 0.987 (13.1%, 1.2%); self-built alone 0.995 (30.5%, 0.3% — entity 0/480, number 0/144, time/unit 3/382); PAWS and PAWS-X zh: no threshold up to 0.999 meets 1% (at 0.999, false hits 4.9% and 2.9%). The pairwise and retrieval thresholds agree to 0.001 for English. HNSW top-1 equalled exact (brute-force) top-1 for 100% of queries at every size.

Curves (test split; log scale; the 1% limit dotted): [pairwise](../tools/semeval/results/intfloat_multilingual-e5-small_pairwise.svg), [retrieval](../tools/semeval/results/intfloat_multilingual-e5-small_retrieval.svg).

![Retrieval rates against the threshold](../tools/semeval/results/intfloat_multilingual-e5-small_retrieval.svg)

Findings:

- **Threshold grid**: rerunning with a 0.0005 step moved every chosen threshold by at most 0.0005, and no bad-hit rate changed beyond its interval; hit rates moved by up to 3.3 points (self-built 44.7% vs 48.0%, overlapping intervals). A 0.001 step is fine enough; the curves are steep here — the correct-hit rate changes by several points per 0.001 — so thresholds need three decimals, and the similarity histogram is bucketed per 0.001 above 0.99 (§16.12).
- **English threshold = 0.993**, chosen on QQP + self-built pooled. **PAWS is excluded from the pooled English threshold** and reported as a known limitation: its negatives are word-order and role swaps of Wikipedia sentences ("X is owned by A and Y by B" vs the reverse), which e5-small cannot separate at any threshold. This is a judgment, made after seeing the results: such pairs are rare among repeated user questions, but a question that differs only by swapped roles can be served the wrong answer.
- **Chinese: the semantic cache is not enabled** (§16.9 language whitelist, default `[en]`). No threshold up to 0.999 keeps PAWS-X false hits under 1%. PAWS-X is adversarial, like PAWS, so this is not a measurement on ordinary Chinese questions — but there is no non-adversarial Chinese evaluation to show it safe (no QQP-like set, no Chinese self-built set yet), so the default is the exact cache only. The Chinese retrieval index is 5k, because the only Chinese filler is the other split's PAWS-X sentences (about 3,600).
- **Self-built vs public**: the self-built set yields the most hits (44.7%) at almost no wrong hits — its paraphrases are close rewrites of short questions — while its false hits (1.7%) are higher than QQP's (0.7%): hard negatives that change one entity, number or unit are harder than QQP's "related but different" questions. QQP, which e5 saw in training (contamination caveat above), has a much lower hit rate (6.8%) at 20k, because many QQP paraphrases are loose ("What are ways I can make money online?" vs "What's the easiest way to make money online?").
- **QQP wrong-hit audit**: every QQP wrong hit at the chosen thresholds (38 at 5k and 20k; fewer than the planned sample of 50, so all were audited) was judged against one question: is the entry that was hit the same question as the query? **37/38 were the same question** (30/31 distinct pairs), differing only in wording ("How can I upload my profile picture in Quora?" vs "How do I upload my profile picture on Quora?"); one asked for more ("Who is better … and why?"). Reviewed by an LLM (Claude) looking only at the query and the hit, not cross-checked; verdicts with text hashes in `tools/semeval/data/qqp_wrong_hit_audit.tsv`. This is reported as a bias note only — QQP's labels are incomplete, so its wrong-hit rate is pessimistic — and **no number above is adjusted**.

**Comparison: bge-small-en-v1.5** (English only; no prefix, CLS pooling; same data, method and hardware; full report `tools/semeval/results/BAAI_bge-small-en-v1.5.md`). Thresholds are not comparable across models — each model has its own similarity scale — so each is chosen on its own tune split:

| English, 20k index (test split) | multilingual-e5-small | bge-small-en-v1.5 |
|---|---|---|
| QQP + self-built pooled: threshold | 0.993 | 0.988 |
| — correct hits | 19.6% [18.2, 21.0] | 22.4% [21.0, 23.9] |
| — wrong hits / false hits | 0.9% / 0.9% | 1.2% / 0.9% |
| — bad hits / all | 0.92% (73/7,972) | 1.03% (82/7,972) |
| QQP: correct hits / bad hits | 6.8% / 0.9% | 7.3% / 1.1% |
| Self-built: correct hits / false hits | 44.7% / 1.7% | 52.2% [49.2, 55.1] / 1.5% |
| PAWS: false hits at 0.999 | 24.8% | 8.2% |
| Pairwise, QQP + self-built: hit / false hit | 22.1% / 0.9% | 26.0% / 0.8% |

- **Self-built**: bge-small-en hits significantly more (52.2% vs 44.7%; the intervals do not overlap) at a similar false-hit rate; entity negatives are its weakest category (pairwise 4/480 false hits vs 0/480 for e5).
- **Pooled English**: bge-small-en hits a little more, but the intervals touch, so the difference is not established; its test bad-hit rate (1.03%) lands just over the 1% target that its tune split met — the usual tune/test variation, at the edge of the limit.
- **PAWS**: bge-small-en separates word-order and role swaps much better (8.2% false hits at 0.999 vs 24.8%), though still no threshold meets 1%.
- Contamination caveat as above: BGE's training data includes Quora duplicate pairs too.
- **Decision: the default stays multilingual-e5-small; bge-small-en-v1.5 is recorded as a candidate, not adopted.** bge-small-en is stronger on the self-built set and on PAWS, and with the language whitelist at `[en]` the multilingual model's Chinese support is not used by the semantic cache, while bge-small-en is smaller (33M parameters, 133 MB vs 118M, 471 MB). But the threshold chosen on its tune split (0.988) gives 1.03% bad hits on the test split, over the 1% limit. Moving the threshold to make the test split pass would be tuning on the test set, so the evaluation does not support switching. A future switch needs a fresh, untouched test split (or more data) on which the tune-split threshold meets the limit; then: `EMBEDDING_MODEL=BAAI/bge-small-en-v1.5`, `prefix: ""`, its own `semantic_threshold`, `cache.EvaluatedModel`/`EvaluatedPrefix`, and re-running the latency and cap measurements (§16.11). A Chinese deployment needs its own model and evaluation either way (§5.5.1).

### 16.11 Hit rate on a replay dataset

- **Moved to Phase 8** (decided at the end of Phase 6): the hit-rate replay runs through the whole stack (gateway, mock upstream, cache instance, embedding service), which is what Phase 8's load-test setup (k6, CPU pinning, recorded configuration) provides; a separate replay driver now would duplicate it. Phase 6 measured the embedding service itself — latency, abandoned requests and the in-flight cap, below.
- Hit rate depends entirely on the request distribution, so **no single number is reported**. The replay experiment (mock upstream) states its assumptions explicitly:
  - Unique question pool size K, total requests N, and the question selection distribution (uniform, Zipf s = 1.0, Zipf s = 1.2);
  - Paraphrase ratio (what fraction of repeated requests are paraphrases rather than verbatim; only the semantic cache can hit these);
  - Fraction of requests with temperature = 0 / explicit allow;
  - Relationship between TTL and replay duration.
- Output is a table: for each distribution, exact hit rate / semantic hit rate / total hit rate / latency of hits vs misses, with the note that "the hit rate of real traffic has to be observed in production; replay results only show that the mechanism works as intended".
- These results feed the Phase 8 load-test report (scenario 5); any numbers on a resume can only come from measurements here.

**Embedding latency under load** (`go run ./tools/cachereplay`, report `tools/cachereplay/results/embedding_latency_intfloat_multilingual-e5-small.md`): multilingual-e5-small on text-embeddings-inference 1.8.3, CPU only, on the 4-vCPU development machine (Ryzen 7 6800H under WSL2, shared with the client); one self-built question per request (mean 72 characters) through the gateway's own TEI client; 1,000 measured requests per run.

| Open loop (Poisson arrivals) | P50 | P99 | Over the 150ms budget |
|---:|---:|---:|---:|
| 20 req/s | 15.5ms | 59.8ms | 0.1% |
| 40 req/s | 21.9ms | 96.7ms | 0% |
| 50 req/s | 28.8ms | 139.8ms | 0.7% |
| 60 req/s | 48.2ms | 196.2ms | 6.0% |
| 70 req/s | 91.7ms | 278.3ms | 31.5% |
| 80 req/s | 149.8ms | 402.5ms | 49.9% |

- A single request takes about 15ms (P99 about 40ms). Throughput saturates at **about 90 embeddings/s** (closed loop with 16–32 in flight); past that, added latency is queueing.
- **On this machine the 150ms budget holds up to about 50 semantic lookups per second** (P99 140ms). From about 60/s, a growing share of lookups time out and fall back to a miss, as designed; near saturation the latency varies widely between runs (a repeat at 80/s had P50 480ms).
- Only requests that reach the semantic layer call the embedding service (eligible, exact-cache miss, language not skipped), so the gateway request rate it supports is higher than this by the inverse of that share.
- **Does the embedding service keep computing lookups the gateway has abandoned?** Tested with `tools/cachereplay -mode abandon` (`results/abandoned_requests.md`): 400 requests sent at once, each abandoned after 150ms. Only 15 inputs ever reached an inference batch; the other 385 were dropped from the queue when their clients disconnected, and the service was idle 300ms after the burst. So text-embeddings-inference 1.8.3 **does not compute requests that are still queued when the client leaves**. But under **sustained** overload it does waste work: a request already in a batch is computed even if its client gives up before the batch finishes. At 120 lookups/s with no cap, the service embedded 616 inputs while only 26 lookups (2.6%) finished within budget — about 96% of its work was for lookups that had already timed out.
- **In-flight cap** (`cache.embedding.max_in_flight`, default **8** per gateway instance; `-1` disables it): an embedding call over the cap fails at once (`cache.LimitEmbedder`), and the lookup skips the semantic cache without waiting (`skipped_busy`). A timed-out lookup costs its request the full 150ms for nothing; a skipped one costs nothing. The calls refresh-mode writes make share the same cap.
  - **Choosing the value**: Little's law gives in-flight = throughput × latency ≈ 90/s × 0.15s ≈ 13 — but that bounds the **mean** latency at the budget, so about half the lookups would still exceed it. The cap must be lower for the tail, and was chosen by measurement (`tools/cachereplay -mode budget`, `results/embedding_cap.md`; open loop, 1,000 lookups per run, each abandoned at 150ms as in the gateway):

| Cap | Timed out at 50 / 60 / 80 / 120 lookups/s | Served within budget at 120/s | Added P99 at 120/s |
|---:|---|---:|---:|
| none | 5.5% / 1.2% / 48.7% / 97.4% | 2.6% | 161ms |
| 4 | 0.0% / 0.2% / 0.0% / 0.0% | 63.5% | 76ms |
| 6 | 0.0% / 0.0% / 0.1% / 0.3% | 62.9% | 123ms |
| **8** | 0.0% / 0.4% / 0.0% / 0.6% | **64.6%** | 146ms |
| 12 (≈ Little's law) | 1.4% / 2.3% / 3.4% / 12.7% | 59.6% | 157ms |

  - 8 serves the most lookups within budget while keeping timeouts at or under 0.6% at every rate tested; it also equals the service's `max_batch_requests`. With the cap, the inputs the service embeds match the lookups served, so it no longer does work nobody waits for. Single runs near saturation vary (the uncapped 50/s run timed out 5.5% here and 0.7% in the latency run), so the table shows the pattern rather than exact rates.
  - **The cap is per gateway instance.** The service's capacity is shared: when N gateway instances use one embedding service, each instance gets the total divided by N, rounded down and at least 1 (8 in total: 4 each with two instances, 2 each with three or four). Otherwise N instances together keep up to 8 × N calls in flight, which is the uncapped behaviour above. **The Phase 8 multi-instance load tests set `max_in_flight` this way.** The total assumes this service's throughput (about 90/s on 4 vCPUs); on other hardware, or with several embedding replicas, re-run `-mode budget`.

### 16.12 Metrics

| Metric | Description |
|---|---|
| `llm_cache_lookups_total{layer, result}` | `layer` = exact / semantic; `result` = hit / miss / version_mismatch / skipped (not eligible, embedding timeout, cache instance unavailable) / skipped_language (semantic layer only: the query's language is not in `semantic_languages`, §16.9) / skipped_busy (semantic layer only: the embedding in-flight cap was reached, §16.11) |
| `llm_cache_hits_total{layer}` | Registered in Phase 1; hits by layer |
| `llm_cache_saved_tokens_total{model, type}`, `llm_cache_saved_cost_usd_total{model}` | Tokens and cost saved by hits, computed from the original response's usage and the target's prices (§16.13) |
| `llm_cache_embedding_seconds{result}` | Embedding latency (including timeouts; calls skipped by the in-flight cap are not observed) |
| `llm_cache_semantic_similarity{outcome}` | Similarity distribution of the nearest neighbor in semantic lookups, `outcome` = hit / miss. Buckets are denser near the threshold (one per 0.01 from 0.80 to 0.99, one per 0.001 from 0.99 to 1.00, where the evaluated threshold 0.993 sits): the hit distribution shows how far hits are from the threshold, and the part of misses close to the threshold suggests the threshold may be too high |
| `llm_cache_coalesced_total{model}` | Requests coalesced by singleflight that did not call the upstream |
| `llm_cache_write_dropped_total{layer}` | Number of drops because the async write queue was full |
| `llm_cache_version_changes_total{target}` | Number of target version changes (§16.4) |

The dashboard's cache group (the Phase 5 placeholder panels) is replaced with: hit rate by layer, cost saved, embedding latency P95, similarity distribution (hit/miss overlaid), and coalesced requests; the data check no longer exempts the cache group.

### 16.13 Prices

- **Prices live in target config (`models[].targets[].price`) as the long-term approach**; no `model_prices` table is created (the table in §4 is dropped). Prices follow the upstream model and are reviewed and released together with routing config; price changes are rare, so changing config and doing a rolling release is enough.
- Three items, all **per million tokens, in USD** (for upstreams priced in another currency, converted at the exchange rate at configuration time, noted in the config):
  - `input_cache_hit`: input tokens that hit the upstream's prompt cache (DeepSeek's `prompt_cache_hit_tokens`, OpenAI's `prompt_tokens_details.cached_tokens`);
  - `input_cache_miss`: all other input tokens;
  - `output`: output tokens. **Reasoning tokens in thinking mode are priced as output** — they are already included in `completion_tokens` (`completion_tokens_details.reasoning_tokens` is just a breakdown of it) and are not priced separately.
- When upstream usage does not return a cache-hit breakdown, all input is priced at `input_cache_miss` (higher, conservative). `openai.Usage` gains parsing for these optional fields.
- **Phase 7 metering** **saves a price snapshot** when writing usage events and `usage_daily` (events carry the three prices and the computed cost; `usage_daily` includes prices in its grouping, so a price change within a day produces two rows), and **does not recompute later with the latest prices**: historical bills reflect the prices actually in effect at the time, and changing config does not rewrite past costs.
- Cache "cost saved" is likewise computed from the original response's usage breakdown and the prices in effect at the time.

### 16.14 Testing

- Unit tests: normalization (key order, NFC, single-text-part collapsing, verbatim numbers, excluded fields, target default parameters included in the key); eligibility (allow / bypass / refresh / temperature); not-cached cases; streaming replay (include_usage controls the usage chunk, `[DONE]`, tool calls); version mismatch treated as a miss; singleflight (non-streaming waiter counting, the leader's client disconnecting does not affect waiters, the upstream call is canceled only when all waiters leave, streaming wait-then-replay, waiters each call the upstream when the leader fails); semantic cache skipped on timeout.
- Integration tests (real Redis Stack): exact cache read/write and TTL; eviction on an `allkeys-lru` instance; vector index creation, KNN queries, filtering by tenant/ctx/version, evicted keys disappearing from the index; the embedding service is simulated with httptest (fixed vectors), and only the evaluation uses the real model.
- **Test containers**: each package starts its own Postgres and Redis Stack in `TestMain` (`internal/testinfra`). The testcontainers Redis module waits only 10 seconds for the port (Postgres gets 60); under `go test -race -p 2 ./...` a run failed once with "external check … context deadline exceeded" although Redis had logged that it was ready — Docker was slow to answer, not Redis. The Redis wait is raised to 2 minutes (same checks, inside `Main`'s 3-minute limit); a rerun of the failed package passed, and so did the full suite afterwards.
- End-to-end: compose adds `redis-cache` (default) and `embedding` (profile); smoke adds a hit on a repeated temperature=0 request, `bypass`, and streaming hit replay; the dashboard data check covers the cache group.

### 16.15 Deliverables and commits

Cache Redis instance and config; target prices and usage breakdown parsing; exact cache; singleflight; streaming replay; semantic cache and embedding client; tenant switch (migration + Admin API); metrics and dashboard; `tools/semeval` (dataset generation, pairwise and retrieval evaluation, run after the dataset is reviewed); `tools/cachereplay` (embedding latency, abandoned requests, in-flight cap; the hit-rate replay moved to Phase 8, §16.11). Several commits; after the evaluation and embedding measurements are written into the docs, tag `phase-6`.

## 17. Phase 7a detailed design: usage metering (v0.9, confirmed)

Scope: every request the gateway serves produces one usage event; events go through Kafka to `cmd/metering`, which keeps the ledger in PostgreSQL (`usage_daily`, plus an upstream-side ledger for reconciliation). This builds on §3.7, §4, §5.7, §11.6 ("enforcement vs. accounting"), §14.4 (attempts) and §16.13 (price snapshots); where this section differs from those, this section applies. Out of scope: RabbitMQ batches (7b), rebuilding Redis quota counters from `usage_daily` (§11.5, later), serving per-tenant cost from PG in Grafana (§5.8, only needed with thousands of tenants).

### 17.1 Which requests produce an event

- **Every request that reaches the cache lookup or routing** (step 4 onward in §1.1): upstream successes and failures, cache hits (exact and semantic), singleflight followers, and client disconnects. Emitted once, in the finalization `defer` (§1.1 step 7), after user-side settlement, so it sees the final outcome.
- **Not metered**: requests rejected before that — authentication (401), model permission (403), invalid body (400), RPM/TPM/quota rejections (429). They consume no upstream tokens; they are counted in Prometheus already.

### 17.2 The event

JSON, one Kafka record per event, `schema_version` for evolution:

| Field | Meaning |
|---|---|
| `event_id` | **Deduplication key**: 128-bit random ID generated by the gateway for each request it meters. Not the request ID (below). |
| `request_id` | Correlation only (logs, `X-Request-ID`). The gateway reuses a valid client-supplied `X-Request-ID` (`internal/server/middleware.go`, to correlate logs across systems), so it is **not unique**: an SDK that sends a fixed ID, a client retry with the same ID, or a deliberate reuse would make distinct requests share it. Deduplicating on it would silently drop real usage — under-billing that a client could even trigger on purpose. |
| `ts` | UTC time the request finished; its **UTC date** is the `day` of `usage_daily` and of the dedup partition — the same day boundary as the Phase 3 daily quota periods (§11.5, split by UTC), so a day in the ledger and a day of quota cover the same requests. |
| `tenant_id`, `api_key_id`, `model` | Who, and the logical alias. |
| `status`, `error_type`, `stream`, `latency_ms`, `ttft_ms` | Outcome as returned to the client. |
| `cache` | `""`, `exact`, `semantic`, or `coalesced` (singleflight follower). |
| `provider`, `upstream_model`, `fallback` | The target that served it (empty when every attempt failed; for a cache hit, the original response's). |
| `usage` | `prompt`, `cached_prompt` (upstream prompt-cache hits), `completion` (reasoning included, §16.13) and `source`: `reported` (the upstream's usage) or `estimated` — when no usage came back (failure, client disconnect mid-stream), the same rules as user-side settlement (§11.4): prompt estimate, plus content chunks received for a stream cut off mid-way. Zero for cache hits and coalesced requests. |
| `price` | **Snapshot** of the served target's price at that moment (`input_cache_hit`, `input_cache_miss`, `output`, USD per million tokens, §16.13). |
| `cost_usd` | Cost of `usage` at `price`; 0 for cache hits and coalesced requests. |
| `cost_saved_usd` | For cache hits: the original response's usage at the current price (§16.7); otherwise 0. |
| `attempts[]` | **Every upstream attempt** (§14.4): `provider`, `upstream_model`, `key_id` (the gateway's upstream key ID, never the secret), `outcome` (as in `X-Gateway-Attempts`), `usage` (the request's usage for the attempt that served it; for a failed one, estimated on its own, **independent of what the user is charged**: 0 when the upstream answered with a 4xx — it rejected the request before processing it — otherwise the prompt estimate, since a timeout, a 5xx or a dropped connection may have been processed and billed although no response arrived; refined during implementation). The serving attempt of a stream cut off after its first chunk (upstream failure, idle timeout, client gone) is recorded with outcome `partial` and the prompt estimate plus the forwarded chunks, the same estimate as settlement (§11.4). Then `price` snapshot and `est_cost_usd`. Skipped targets (breaker open, capability) are not attempts. |

- **Costs are never recomputed with later prices.** The event carries the price snapshot; the consumer computes `cost_usd` from the event's own tokens and snapshot in `NUMERIC` (exact, equal to the gateway's float value up to rounding) and stores the snapshot in the grouping key of `usage_daily`, so a price change within a day yields a second row (§16.13). Changing prices in config never changes past costs.
- The user is billed for the **final successful attempt only** (§14.4); failed attempts appear only in the upstream ledger (§17.5), which is what explains "upstream bill > metered total". A request that failed on every attempt is billed by the settlement rules (§11.4, often 0) and priced at the target that was tried last.
- Size: about 1 KB of JSON with two attempts.

### 17.3 Publishing in the gateway: never blocks the request

`metering.Publisher.Publish(e)` only does a non-blocking send into a bounded in-memory queue; the request never waits for Kafka or the disk.

- **Tier 1, in-memory queue**: `metering.buffer_events` (default **10,000** events, about 10 MB). A background goroutine takes events from it and hands them to the franz-go producer with `TryProduce` (non-blocking): idempotent producer, `acks=all`, linger 50ms, lz4 compression, `RecordDeliveryTimeout` 30s. **Record key `event_id`**: metering needs no ordering (aggregation is a sum, `last_used_at` a max), and a random key spreads events evenly over partitions, while `api_key_id` would put one busy key's whole load on one partition (this replaces the `api_key_id` key of §5.7).
- **Tier 2, disk spool** (when Kafka is unavailable): a record goes to the spool when the producer's own buffer is full (`MaxBufferedRecords` 10,000 reached, `TryProduce` returns `ErrMaxBuffered`) or when its delivery fails after franz-go's retries. The spool is append-only JSONL segments of 16 MB in `metering.spool_dir`, **on a mounted volume** so it survives container restarts. **Each gateway instance needs its own path** (with several instances, a per-instance subdirectory or volume); two instances in one directory would replay and delete each other's segments. The publisher takes an exclusive lock file in the directory at startup and refuses to start if another process holds it, capped at `metering.spool_max_bytes` (default **1 GiB**, about 1 million events: close to 3 hours of a 100 req/s outage).
- **Hung broker (stall watchdog, added during implementation, §12 item 7)**: when records are buffered and Kafka has acknowledged nothing for `metering.stall_timeout` (default 15s; it must exceed Kafka's normal acknowledgement latency under load), the publisher replaces its Kafka client with a new one (a new producer session) and closes the old one, which fails every record it held; their callbacks spool them. Without this, an idempotent producer keeps in-flight records in memory for the whole outage of a broker that hangs rather than refuses connections. A record the broker did write is then sent twice and deduplicated by `event_id`. Exposure to a crash (SIGKILL) during such an outage is about `stall_timeout` plus the request timeout's worth of events, instead of the whole outage. Every replacement increments `gateway_metering_stalls_total` and raises the `MeteringKafkaStalled` warning; the Phase 8 load tests check that it stays at 0 under load (a busy but healthy broker must not trigger it).
- **Replay**: once a produce succeeds again, a replayer sends the spool oldest segment first (`ProduceSync` in batches) and deletes a segment after every record in it is acknowledged. A crash mid-segment re-sends records that were already acknowledged; the consumer drops those duplicates by `event_id` (§17.4). Replayed and fresh events interleave; that is harmless because aggregation is a sum and `last_used_at` a max.
- **When full: drop the new event, keep what is buffered**, and count it.
  - Queue full (the producer goroutine cannot keep up): `gateway_metering_events_total{result="dropped_buffer_full"}`.
  - Spool full: `{result="dropped_spool_full"}`. Dropping the newest keeps the spool a plain append-only FIFO; dropping the oldest instead would lose the same number of events and need rewriting segments.
  - Spooled events older than `metering.spool_max_age` (default **3 days**) are not replayed but moved to a `rejected/` file and counted as `{result="dropped_too_old"}`: past that age the consumer could no longer deduplicate them safely (§17.6), so replaying could double count. The file keeps them for manual reconciliation.
- **Graceful shutdown**: after the HTTP server has stopped accepting requests and the in-flight ones have finished (so their events are already queued), the publisher stops accepting, sends everything left in the in-memory queue to Kafka and waits for acknowledgements; whatever is not acknowledged in time — or everything, if Kafka is unreachable — is written to the spool, then the spool is closed. **This time counts against the gateway's shutdown timeout** (`server.shutdown_timeout`): the publisher gets what is left of it after the HTTP shutdown, minus a reserve of 1 second for writing the remainder to the spool, so an unreachable Kafka cannot delay exit past the timeout and still loses nothing. Events still in the queue are lost only if the process is killed (SIGKILL) before it gets there.
- **Disabled** when `metering.brokers` is empty (local development without the `metering` profile): `Publish` is a no-op and startup logs a warning.
- **Metrics**: `gateway_metering_events_total{result=sent|spooled|replayed|dropped_buffer_full|dropped_spool_full|dropped_too_old}`, gauges `gateway_metering_queue_events`, `gateway_metering_spool_bytes` and `gateway_metering_spool_limit_bytes` (the configured cap, for the alert ratio). `llm_cost_usd_total{model, tenant}` (registered in Phase 1) is incremented here with the event's `cost_usd`, so the dashboard's cost panels get data without waiting for the consumer.
- **Alerts**:
  - `MeteringEventsDropped` (critical): any increase of a `dropped_*` result in 5 minutes. Usage has been lost; the ledger is short by that count.
  - `MeteringSpooling` (warning): spool non-empty for 5 minutes — Kafka is unreachable from that instance.
  - `MeteringSpoolFilling` (critical): spool above 50% of `spool_max_bytes` for 1 minute.
  - `MeteringConsumerLag` (warning): consumer lag above 10,000 events for 10 minutes, or no offset commit for 5 minutes while lag is above 0 — the ledger is behind.
  - `MeteringRejectedEvents` (warning): the consumer rejected events (invalid, or too old to deduplicate), §17.4.
  - `MeteringConsumerDown` (critical): `cmd/metering` not scraped as up for 2 minutes (added during implementation).
  - `MeteringKafkaStalled` (warning): the stall watchdog replaced a Kafka client in the last 10 minutes.
  - All seven are in `deploy/prometheus/rules/alerts.yml` with promtool tests (firing and non-firing cases).

### 17.4 Consuming: deduplicate and add up in one transaction, then commit the offset

`cmd/metering` (its own binary and container, `/metrics` and `/healthz` on its own port). franz-go consumer group `metering`, **auto-commit disabled**. **Events are processed in batches, one transaction per batch** — not one transaction per event: at Phase 8's request rates a commit per event (a round trip and an fsync each) would fall behind the producers and the lag would keep growing. For each polled batch (up to 500 records or 1 second):

1. Decode. A record that does not decode, fails validation, or whose `day` is outside the dedup window (older than the oldest partition, or more than 3 days ahead) is **rejected**: inserted into `metering_rejected` (raw record, reason, topic/partition/offset) in the same transaction and counted, so one bad record never blocks a partition and nothing is silently lost.
2. Begin a PG transaction.
3. `INSERT INTO processed_events (day, event_id) SELECT … FROM unnest(…) ON CONFLICT DO NOTHING RETURNING event_id` — only events not seen before come back.
4. Aggregate **only those** in memory by the ledger keys, then `INSERT … ON CONFLICT DO UPDATE SET col = col + EXCLUDED.col` into `usage_daily` and `upstream_usage_daily` (§17.5).
5. `UPDATE api_keys SET last_used_at = greatest(last_used_at, $ts)` for the keys in the new events (one statement per batch; this is how Phase 2 deferred `last_used_at`, §10).
6. Commit the transaction; **then** commit the Kafka offsets of the batch (synchronous commit).

A crash or failure anywhere before step 6's offset commit means the batch is delivered again; step 3 returns nothing for events already counted, so nothing is added twice: at-least-once delivery plus idempotent processing. On a partition revoke during a rebalance, the consumer finishes or abandons the in-flight batch before releasing the partition; either way the dedup table makes redelivery safe. Metrics: `metering_events_total{result=new|duplicate|rejected}`, `metering_batch_seconds`, `metering_consumer_lag` (from the group's committed offsets), `metering_last_commit_timestamp_seconds`.

### 17.5 Tables (migration `00003_metering.sql`)

- **`usage_daily`** (the user-side ledger; the table from §4 is empty and is altered): adds `cached_prompt_tokens`, `cost_saved_usd`, `estimated_usage_count`, and the **price snapshot** `price_input_cache_hit`, `price_input_cache_miss`, `price_output` (`NUMERIC`), which join the primary key: `(day, api_key_id, model, provider, upstream_model, price_input_cache_hit, price_input_cache_miss, price_output)`. `tenant_id` stays a column with its index. Requests that failed on every attempt use `provider = ''`. Cache hits and coalesced requests count in `request_count`/`cache_hit_count` with zero tokens and cost, and add `cost_saved_usd`.
- **`upstream_usage_daily`** (the upstream-side ledger, for reconciliation): one row per `(day, provider, upstream_model, upstream key_id, outcome, price snapshot)` with `attempts`, tokens and `est_cost_usd`, filled from every event's `attempts[]`. Its total per upstream key should match that key's bill; the difference from `usage_daily` is the cost of failed attempts. `GET /admin/usage/upstream?from=&to=` serves it next to the existing `GET /admin/usage`.
- **`processed_events (day DATE, event_id UUID, PRIMARY KEY (day, event_id)) PARTITION BY RANGE (day)`**; `event_id` is stored as `UUID` (16 bytes) rather than text.
- **`metering_rejected`**: rejected records (§17.4).

### 17.6 Dedup partitions: one per day, kept 7 days

- `day` comes from the **event's own `ts`**, not the time it is consumed, so every copy of an event — redelivered by Kafka or re-sent from a gateway spool — lands in the same partition.
- `cmd/metering` creates partitions for today and the next 3 days at startup and every hour, and `DROP`s partitions older than **7 days** (dropping is a metadata operation, unlike a `DELETE` that leaves dead tuples).
- **Why 7 days is enough**, and the constraints that keep it so: a duplicate can only appear while a copy can still be delivered. Kafka keeps records for its retention (**3 days**, `retention.ms` on the `usage-events` topic); a gateway re-sends spooled events up to `spool_max_age` (**3 days**) after their `ts`. So the last possible copy arrives within 3 + 3 = 6 days of `ts`, inside the 7-day window. `cmd/metering` **enforces this at startup**: it reads the topic's `retention.ms` and refuses to start if `retention + spool_max_age ≥ dedup retention` — a comment alone (§5.7) would not stop a later config change from breaking it.
- Size: one row per request. At 100 req/s that is 8.6 million rows a day, about 60 million over 7 days (on the order of 5 GB with the index); dropping whole partitions keeps it bounded.

### 17.7 Kafka and deployment

- Compose profile `metering`: Kafka (apache/kafka 3.9, single-node KRaft, exact tag pinned at implementation) with `KAFKA_HEAP_OPTS=-Xmx512m` and `mem_limit: 1g` (§0), and `metering` (the consumer). The topic `usage-events` (6 partitions, retention 3 days; replication 1 here — 3 with `min.insync.replicas=2` in production) is created by `cmd/metering` at startup if missing.
- Gateway config: `metering.brokers`, `metering.topic`, `metering.buffer_events`, `metering.spool_dir`, `metering.spool_max_bytes`, `metering.spool_max_age`. Each gateway container mounts its own spool volume.
- The cost panels' exemption in the dashboard data check (§15) is removed: `llm_cost_usd_total` now has data.
- **Who creates the topic: `cmd/metering`, and only it.** At startup it creates `usage-events` if missing (`metering.consumer.topic_partitions`, `topic_retention`), then reads the topic's retention back and refuses to start if §17.6 does not hold — whether it created the topic or found one. The gateway never creates topics, and **broker auto-creation is disabled**: a gateway publishing before `cmd/metering` has run would otherwise auto-create the topic with the broker's 7-day default retention, which then fails the startup guard. With auto-creation off, such early events fail with `UNKNOWN_TOPIC_OR_PARTITION`, go to the spool and are replayed once the topic exists. In compose the order normally avoids even that: `metering` waits for a healthy Kafka, the gateway waits for the migrations. Verified on an empty environment (`make reset`, then `make up PROFILES=metering,obs`, then `make smoke`): the topic was created with `retention.ms=259200000` (3 days), all 21 smoke events were sent, none spooled, no stall.
- Implementation notes: The gateway's spool is the named volume `gateway-spool`; because of its lock file, `docker compose --scale gateway=N` with that one volume fails to start, so **Phase 8's multi-instance setup gives each instance its own spool volume**. `make up PROFILES=metering` sets `METERING_BROKERS=kafka:9092` for the gateway; `make reset` also deletes the Kafka and spool volumes (their offsets and events belong to the ledger being reset).

### 17.8 Tests

- **Graceful shutdown**: with events in the in-memory queue, the gateway receives SIGTERM; every event must end up either acknowledged by Kafka or in the spool (and later counted once). Run with Kafka up and with Kafka paused, and the shutdown must finish within `server.shutdown_timeout` both times.
- **Unit**: building the event (reported vs estimated usage per §11.4, cache hits and coalesced at zero cost with `cost_saved_usd`, the price snapshot, failed attempts with prompt estimates, skipped targets left out, `event_id` unique even when `X-Request-ID` repeats); `Publish` never blocks (full queue → dropped and counted); spool segment rotation, cap and drop-newest, replay order and deletion, the max-age rejection; NUMERIC cost from the snapshot.
- **Integration** (testcontainers: Kafka and PostgreSQL):
  - **Kafka outage and recovery**: with the gateway publisher running, Kafka is paused (`docker pause`, which keeps its mapped port, unlike stop/start), N events are published, the spool is checked to hold them; Kafka is resumed; the consumer must end with exactly N events counted and totals equal to the expected sums — **nothing lost, nothing counted twice**. A variant kills the replayer mid-segment so some events are sent twice; the totals must not change.
  - **Consumer restart after the transaction but before the offset commit**: a fault hook makes the consumer exit right after step 6's transaction commit; a new consumer in the same group receives the same batch again; `usage_daily` must be unchanged and `metering_events_total{result="duplicate"}` must equal the batch size.
  - The same `event_id` in different batches and partitions is counted once; two different events with the same `request_id` are both counted.
  - Partition maintenance: partitions created ahead, old ones dropped; an event older than the window goes to `metering_rejected`, not into `usage_daily`.
  - The startup guard refuses a topic whose retention breaks §17.6.
- **End-to-end**: smoke with the `metering` profile checks that the smoke tenant's requests, its cache hits and the upstream attempts reach `/admin/usage` and `/admin/usage/upstream`. `scripts/metering_e2e.sh` (`make metering-e2e`, disruptive) runs the outage and SIGTERM scenario on the real stack: requests counted once; Kafka paused while requests continue; SIGTERM with events in memory; after Kafka and the gateway are back, every request counted exactly once.

### 17.9 Follow-up (after 7a)

- **Rebuild quota counters from the ledger**: after a Redis failure or data loss, today's and this month's quota counters (§11.5) can be rebuilt from `usage_daily`, which uses the same UTC day and the same token amounts as quota charging (the final attempt's usage, or the §11.4 estimate). The rebuilt value is a lower bound — events still in Kafka or in a spool are not in the ledger yet — so it is taken as the maximum of the counter and the ledger. Not part of 7a; noted here and in §11.5.

### 17.10 Deliverables and commits

Migration `00003_metering.sql`; `internal/metering` (event, publisher with queue and spool, consumer); event emission in the gateway's finalization; `cmd/metering`; compose profile and Prometheus scrape target; alert rules and rule tests; `/admin/usage/upstream`; dashboard check update; tests above. Several commits; after the outage and restart tests pass and the results are written into the docs, tag `phase-7a`.

## 18. Phase 8 detailed design: load tests and report (v0.10, confirmed)

Goal: measure what the gateway itself costs and how it behaves under load, on one development machine, with numbers that can be reproduced and defended. Not a goal: the largest absolute QPS this machine can push (§18.2). Everything runs against the final system: metering on (§17), cache on where the scenario uses it. The hit-rate replay moved here from Phase 6 (§16.11).

### 18.1 Load model: constant arrival rate

- k6 (the `grafana/k6` image, pinned version) uses the **`constant-arrival-rate`** executor for every measured run: requests start at a fixed rate whatever the response times, with enough pre-allocated VUs to keep that rate. Searching for the saturation point uses `ramping-arrival-rate`, which is also open-model; closed-model executors (fixed VUs looping) are not used for measurements.
- **Why this avoids coordinated omission**: in a closed model each VU waits for its response before sending the next request. When the system stalls, the generator sends fewer requests exactly while latency is high, so the slow period is under-sampled and the percentiles look better than what users at that arrival rate would see. With a fixed arrival rate the requests keep arriving during the stall, each one carries the stall in its latency, and the tail is measured as users would experience it.
- **The open model's own check**: if k6 runs out of VUs it cannot start requests on time and reports `dropped_iterations`. A run with any dropped iterations did not apply the intended load; it is marked invalid and the run is repeated with more VUs (or the rate is above saturation, which is itself the result of a saturation search).

### 18.2 What one machine can and cannot show

- Load generator, gateway, mock upstreams and every dependency share one 4-vCPU / 7.76 GiB WSL2 VM (Ryzen 7 6800H). Absolute throughput depends on that machine and says little about production hardware, there is no real network between components, and the host (Windows, WSL2) adds noise.
- So the **core metric is the latency the gateway adds**: the same load sent **through the gateway** and **directly to the mock upstream**, at the same arrival rate; the difference is the gateway's overhead. Rates are reported, but as the conditions of a measurement, not as the result.
- **CPU pinning** (`cpuset`) keeps the generator, the gateway and the rest from competing for the same cores. Default allocation, stated in every report table:

| Scenario | Core 0 | Cores 1–2 | Core 3 |
|---|---|---|---|
| Baseline, streaming, fault injection | k6 | gateway | mock upstreams, Redis ×2, PostgreSQL, Kafka, metering, Prometheus, Grafana |
| Multi-instance rate limiting | k6 | gateway-1, gateway-2, gateway-3 (sharing the two cores) | Nginx, mock upstreams, dependencies |
| Cache replay | k6 | gateway-1 (core 1); TEI (core 2) | TEI (shared), gateway-2, dependencies |

  Core 3 is shared on purpose: the gateway's own work includes waiting on Redis and Kafka, which run there. Per-container CPU is sampled every second (`docker stats`); a run in which core 3's containers together exceed 80% of a core is flagged in the report, because the dependencies, not the gateway, may then be the bottleneck.
- **Core 3 is expected to be the bottleneck often.** One core serves the mocks, both Redis instances, PostgreSQL, Kafka, the metering consumer and Prometheus, so the saturation point found here is very likely theirs. The report says so plainly: **the measured limits are limits of this whole machine, not of the gateway**, and the gateway's own cost is read from its overhead (§18.3), not from where the curve bends.
- **Pinning inside WSL2 does not isolate the host**: `cpuset` binds containers to the VM's vCPUs, but those vCPUs are scheduled by Windows alongside every Windows process. Background activity on the host can still slow a run; repeats (§18.5) and the requirement that the machine is idle (§18.5) limit this but cannot exclude it, and the report states it.

### 18.3 Gateway overhead, measured two ways

- **External**: k6 latency through the gateway minus k6 latency direct to the mock, at the same rate and mock configuration (P50, P95, P99, P99.9).
- **Internal**: `gateway_processing_seconds` (Phase 5: total time minus upstream time minus resilience waits) over the same window.
- **What each one means.** Percentiles do not subtract: the P99 through the gateway minus the P99 direct to the mock is the gateway's effect on the overall P99, **not the P99 of the gateway's overhead** — the slowest gateway requests need not coincide with the slowest mock responses, and the two runs are separate samples. So:
  - **the gateway's overhead percentiles come from the internal histogram** `gateway_processing_seconds` (per-request time spent in the gateway itself), taken over the measured window as `histogram_quantile` of the bucket increases. Its resolution is the bucket layout (0.1 ms up to 5 ms, then 7.5, 10, 20, 50 ms, §15): each percentile is reported with the bucket it falls in, not with false precision;
  - **the external difference is reported as the overall impact** on the latency a client sees (P50, P95, P99, P99.9 through the gateway vs direct);
  - the two are **cross-checked only for order of magnitude**: the external difference also contains the extra HTTP hop, the gateway's upstream connection handling and the scheduling of the response, so they are not expected to match. A difference of an order of magnitude is investigated before any number is used. The report states this distinction next to the numbers.

### 18.4 The mock must not be the bottleneck

Before any gateway measurement, k6 drives the mock upstream directly at increasing rates, with the same pinning and the same dependencies running. The mock passes if its latency stays within a small margin of its configured latency (non-streaming: configured latency + 5 ms at P99; streaming: P99 of the whole stream within 5% of TTFT + (tokens − 1) × interval — k6 reads a stream only when it completes and the mock sends its headers at once, so the TTFT itself is not visible from k6 and an overrun of it shows in the total; plus no dropped iterations, no failed requests and every stream ending in `[DONE]`). Groups (`loadtest/calibrate.sh`): unary 50 ms; 50-token streams (baseline); 100-token streams at 200 ms, about 20 s (scenario 2, rates holding ~250/500/1,000 open streams) up to at least the highest rate used in the gateway runs. The rates and margins are in the report; a rate the mock cannot serve is not used. **Noise floor**: where unary latency direct to the mock misses its bound with the mock not saturated (no dropped iterations, CPU well below a core; §12 item 15), the bound is not relaxed: the direct-to-mock P99 at that rate is reported as this machine's measurement noise floor, the gateway's overhead is taken from the internal histogram (§18.3), and every external through-gateway vs direct difference is reported against that floor. A streaming rate that misses its bound is not used.

### 18.5 Measurement discipline

- **Monotonic clocks**: durations come from k6's timers (Go monotonic clock) and the gateway's histograms, never from subtracting log or container timestamps — the WSL2 wall clock jumped 3.2 s during a 45 s window in Phase 7a (§12 item 9). Prometheus query windows are wall-clock, so they are padded and the warm-up is cut off with margin.
- **Clock validity** (§12 items 9–10): k6 computes request durations from wall-clock timestamps, so a step of the VM's wall clock during a run adds the step to every request in flight. Each run records the clock source, the VM/host clock ratio (VM monotonic clock against the Windows clock, read through PowerShell at the start and end of the run) and every wall-clock step; **a step while k6 runs voids the run** — its files are kept under an `-invalid` name, the report ignores them, and the run is repeated. `tools/clockcheck` checks the clock before a measurement group (`-ratio`, `-steps`). If the VM clock's rate is off (ratio not near 1.00), both wall-clock corrections are paused during measurement groups — `systemd-timesyncd` and the Hyper-V implicit time sync (`/sys/module/hv_utils/parameters/timesync_implicit` = `N`; together they step the clock every ~30 s, §12 item 10) — and the host does not sleep (resuming from sleep triggers an explicit Hyper-V time sync, which the parameter does not stop; the void rule above still catches it), so every duration is consistently in VM time; absolute numbers are then reported twice — in VM time and converted to real time with the run's measured ratio (valid because the VM clock was shown to run uniformly slow: the mock's 50 ms measured 52.0 ms inside the VM and 58.5 ms from Windows). Ratios between runs (through the gateway vs direct) need no conversion.
- **Warm-up**: 30 s at the target rate before each measured window (connection pools, auth caches, JIT-free but cache-warm), excluded via k6 tags.
- **Idle machine, confirmed by the author**: before each group of latency measurements (the mock calibration and every scenario), the author is notified and the group starts only after the author confirms the computer is otherwise idle. Short low-rate runs that only check that scripts and wiring work are not measurements and produce no report numbers.
- **Repeats**: each configuration runs **at least 3 times**; the report shows the **median** and the **range (min–max)** of each statistic over the runs. With 3 runs this is a spread, not a confidence interval, and is labelled as such.
- **Manifest per run** (JSON, next to the raw results): git commit and dirty flag, Go, k6, Docker and image versions, CPU model, `nproc`, cpuset and memory limit of each container, gateway config overrides, mock config, k6 options, scenario, run index, start and end times.
- **Health checks in every run**: no dropped iterations; `gateway_metering_stalls_total` stays 0 and no metering event is dropped (the stall watchdog must not fire on a busy but healthy Kafka, §17.3); after the run the metering consumer's lag returns to 0 and **`usage_daily` holds exactly as many requests as k6 completed for the run's tenant** — a metering-exactness check under load in every scenario.

### 18.6 Memory budget and profiles

Docker gets 7.76 GiB; the budget leaves at least 1 GiB for the VM, dockerd and page cache. Limits (MiB) per scenario; the gateway, mocks and metering service get limits for the first time:

| Container | Baseline / fault | Streaming | Multi-instance | Cache replay |
|---|---:|---:|---:|---:|
| k6 | 1024 | 2048 | 1024 | 512 |
| gateway (each) | 512 | 768 | 384 ×3 | 384 ×2 |
| Nginx | — | — | 64 | 64 |
| mockllm, mockllm-b | 256 ×2 | 256 ×2 | 256 ×2 | 256 ×2 |
| PostgreSQL | 384 | 384 | 384 | 384 |
| Redis (main) | 256 | 256 | 256 | 256 |
| Redis (cache) | 512 | 512 | 512 | 512 |
| Kafka | 1024 | 1024 | 1024 | 1024 |
| metering | 128 | 128 | 128 | 128 |
| Prometheus | 512 | 512 | 512 | 512 |
| Grafana | 256 | 256 | 256 | — (started after the runs for screenshots) |
| TEI (embedding) | — | — | — | 2048 |
| **Total** | **5120** | **6400** | **5824** | **6720** |

- Profiles: every scenario uses `metering,obs` plus a `loadtest` overlay (`deploy/docker-compose.loadtest.yml`: k6, cpusets, memory limits, and for multi-instance Nginx and gateway-2/-3 with their own spool volumes, §17.7). **TEI (`embedding`) runs only in the cache-replay scenario.**
- k6 memory grows with VUs (one per in-flight request); the streaming scenario, with up to 1,000 open streams, gets the most.

### 18.7 Scenarios

Mock configuration unless stated: non-streaming **fixed latency 50 ms with no jitter** (overhead measurements need a constant reference, so that any spread in the external numbers comes from the gateway or the machine, not from the mock); streaming TTFT 200 ms, 20 ms between chunks, 50 tokens.

**Sample sizes**: every percentile in the report carries its sample count *n*. A measured window must hold **n ≥ 10,000 requests, so that about 100 samples lie above the P99** (the P99.9 then rests on about 10 samples and is reported as indicative only); its length is therefore max(120 s, 10,000 / rate) — e.g. 120 s at 100 requests/s or more, 200 s at 50 requests/s. The internal histogram's count over the window is reported the same way. Windows that end up below that are reported with their *n* and marked as such.

1. **Baseline** (single instance): non-streaming and streaming, cache off (no `temperature: 0`), metering on. A `ramping-arrival-rate` search finds the knee (the rate where through-gateway P99 starts to rise); measured runs at 25%, 50% and 75% of it, each through the gateway and direct to the mock. Reports overhead (§18.3), throughput, CPU and memory per container. **Unary knee rule**, settled during the measurements after the search had run: the highest stage whose P99 is at most twice the lowest stage's, with no dropped iterations and no failures (600/s; iterations were dropped from 800/s); the report states this and shows the whole curve. **Streaming** is measured at 25, 50 and 100 per second, inside the range the mock was verified for (§18.4: 50-token streams pass at 100/s and fail at 200/s): the streaming knee search through the gateway (§12 item 17) showed no rise of the P99 that could be told apart from the mock's own limit, so the report says that **no streaming knee of the gateway was observed within the range the mock can serve**, and claims none. **Order**: knee searches run after the other scenarios — driving the gateway past its knee breaches the processing-time SLO for many requests, and the burn-rate alerts, which look at windows of hours to days, keep firing for hours afterwards (§12 item 17).
2. **Streaming under concurrency**: long, slow streams (**100 tokens at 200 ms**, about 20 s each) at arrival rates that hold about 250, 500 and 1,000 streams open (Little's law: rate = streams / duration: 12.5, 25 and 50 per second). **This scenario measures what many concurrent connections cost**, not chunk throughput: its chunks are ten times slower than a real LLM's, because the mock, on the shared core 3, serves about 12,500 chunks/s and the first design (500 tokens at 20 ms) needed 25,000–50,000 (§12 item 14). Chunk throughput is covered by the 50-token streams of the baseline scenario. The report states both. Reports gateway RSS, `go_memstats_heap_inuse_bytes`, `go_goroutines` and open file descriptors during the plateau, and whether each returns to its pre-run baseline, judged in two stages because the gateway keeps idle upstream connections (`max_idle_conns_per_host` 256, closed after `IdleConnTimeout` 90 s; each holds one descriptor and two goroutines): **within 60 s** after the last stream, goroutines at most baseline + 2 × 256 and descriptors at most baseline + 256, each +5%; **by the end of the 90 s recovery window** (the idle timeout plus one 5 s scrape), goroutines and descriptors back to baseline ±5%; and **heap in use after a forced garbage collection** (Admin API `POST /admin/debug/gc`, called before the run and after the recovery window) within 10% of the pre-run value, also taken after a forced collection. Heap in use read from `/metrics` includes garbage that an idle process has no reason to collect (the Go runtime collects on allocation, and otherwise only every two minutes), so it measures uncollected memory and cannot tell a leak; only the 50/s runs (about 1,000 streams) were repeated with the forced collection (§12 item 17). RSS may stay higher because the Go runtime returns memory to the OS lazily, so it is reported but not judged. (The first statement, back to baseline within 60 s, did not allow for the idle pool: in every run goroutines and descriptors sat at baseline + the pool until 70–90 s and then returned exactly, §12 item 17.) TTFT comes from the gateway's TTFT histogram: k6's HTTP client reads a streamed response only when it completes, so it measures the whole stream.
3. **Multi-instance rate-limiting accuracy through Nginx**: three gateway instances behind Nginx (round robin, keep-alive, `proxy_buffering off` for SSE), `ratelimit.instances: 3`, embedding cap divided by instances. One key with RPM 600 driven at 100 requests/s for 3 minutes, then one key with a TPM limit and token-heavy requests. Reports admitted requests (and tokens) against the theoretical bound (rate × time + burst), and the 429 rate per instance.
4. **Fault injection**: the primary mock with 50% errors (`error_rate: 0.5`), then separately 50% hangs (`hang_rate: 0.5`, timeouts), changed at runtime mid-run; the backup mock healthy. Unary requests through the gateway at **150 requests/s** (25% of the unary knee); after the 30 s warm-up, **60 s healthy, 120 s with the fault, 120 s after it is removed** (`loadtest/fault.sh`). Alerts that were already firing when a run started are listed separately and not counted as fired by the fault. **The hang runs use a 5 s total timeout for the mock targets** (`loadtest/configs/hang.env`) instead of the repository's 60 s: a hung unary request is detected only by the total timeout, so its length sets how fast failures reach the breaker; the report compares the breaker's reaction with the error runs (§12 item 18). Reports client-visible success rate, latency by outcome, retries and fallbacks, breaker state over time, which alerts fired, and time to recover after the fault is removed. The upstream ledger (`upstream_usage_daily`) must show the failed attempts.
5. **Cache replay** (moved from Phase 6, §16.11): a pool of K questions (the self-built English evaluation questions, with their paraphrases), requests chosen by uniform, Zipf s = 1.0 and Zipf s = 1.2 distributions, a stated paraphrase ratio and `temperature: 0`; two gateway instances with `max_in_flight` 4 each (8 divided by 2). TEI is pinned to fewer cores than in Phase 6, so its capacity is re-measured first (`cachereplay -mode budget`) and the arrival rate is kept below it. Reports exact, semantic and total hit rate per distribution, latency of hits vs misses, `skipped_busy` and embedding timeouts, with the note that real traffic's hit rate has to be observed in production.

### 18.8 Results, report and what goes on a résumé

- **Layout**: `loadtest/` holds the k6 scripts, the compose overlay, Nginx config and a runner (`loadtest/run.sh <scenario> <run>`) that applies the configuration, runs k6, and collects into `loadtest/results/<scenario>/<run-id>/`: the k6 summary (`--summary-export`, with P50/P90/P95/P99/P99.9/max), k6's per-request output (CSV, gzipped), Prometheus extracts for the run window (a fixed list of PromQL queries saved as JSON), the `docker stats` samples and the manifest.
- **What is committed**: scripts, configs, manifests, k6 summaries, Prometheus extracts, `docker stats` samples and the generated report. The per-request CSVs are large (on the order of 100 MB for all runs compressed) and stay out of git; they are attached as an archive to the `phase-8` release. The report is generated only from the committed files, so it can be regenerated by anyone.
- **Report generator**: `tools/loadreport` reads the results tree and writes `docs/loadtest-report.md` — one table per scenario with median and range over runs, the cross-check of §18.3, the health checks of §18.5 per run, and the environment from the manifests. No number in the report is typed by hand.
- **Screenshots**: Grafana panels for each scenario's best run, rendered through the Grafana image renderer from the stored Prometheus data after the runs (the renderer does not run during measurements), saved under `docs/loadtest/`. Their time ranges are the absolute ones in the run's manifest (`time_range.grafana`, epoch milliseconds on the VM's wall clock, which stamps the Prometheus samples), never relative ranges such as "last 30 minutes": with the clock corrections paused the VM falls behind the Windows host, so a relative range evaluated by a browser on Windows would be shifted.
- **Last section, "Numbers for a résumé"**: each number with its conditions next to it — for example "gateway overhead P99 *x* ms at *r* requests/s, single instance on 2 pinned vCPUs, measured as through-gateway minus direct-to-mock latency and cross-checked with the gateway's processing-time histogram, median of 3 runs". A number without its conditions is not listed.

### 18.9 Deliverables and commits

`deploy/docker-compose.loadtest.yml`, Nginx config, k6 scripts per scenario, `loadtest/run.sh`, `tools/loadreport`, the mock calibration, the five scenarios with 3+ runs each, `docs/loadtest-report.md` and screenshots, README summary. Several commits; tag `phase-8` after the report is generated from committed results.

## 19. Phase 7b detailed design: async batches over RabbitMQ (DRAFT, not confirmed)

**Status: draft for review. Nothing here is implemented; every decision below is open until confirmed.** This expands §5.6 (topology and API, already in the plan) and the tables of §4; where they differ, this section is the proposal.

Scope: clients submit many non-streaming chat requests at once and collect the results later. The gateway stores them, a separate worker executes them at a pace the upstreams can absorb, and the results come back by polling or a signed webhook. Out of scope: the OpenAI file-based Batch API (§5.6: the path stays `/v1/gateway/batches`), streaming items, embeddings.

### 19.1 Why real-time requests do not go through the queue

The arguments of §5.6 stand, and Phase 8 adds numbers to them:

- **Latency.** The gateway adds about 1.3 ms at P50 on the request path (§18, report). A broker hop, a consumer poll and a reply path would add more than the whole gateway costs today, and their tail would depend on queue depth.
- **Request-reply over a queue is RPC rebuilt badly**: reply queues, correlation IDs, gateway instances holding the client connection while they wait. Streaming (SSE) would have to be relayed chunk by chunk.
- **Backpressure already exists**: a 429 with `Retry-After` from the distributed limiter (§11), accurate across instances (§18 scenario 3). An interactive caller wants an answer now or a clear "not now", not a place in a queue.
- What a queue buys is **temporal decoupling**: work that may finish minutes later, at a rate the upstream chooses. That is exactly the batch case and not the chat case.

### 19.2 API

- `POST /v1/gateway/batches` — body `{"requests": [{"custom_id", "body"}], "webhook_url"?, "metadata"?}`; `body` is a non-streaming chat request (`stream: true` is rejected). Header `Idempotency-Key` (optional): a retried submission with the same key and tenant returns the original batch instead of creating a second one.
- Validation **at submission, synchronously**: API key, tenant and key status, `allowed_models` for every item's alias, request shape, unique `custom_id`s, at most `batch.max_items` (proposed 10,000) and `batch.max_body_bytes` per submission. A batch either is accepted whole or rejected with the first invalid items listed; nothing is enqueued for a rejected batch.
- `GET /v1/gateway/batches/{id}` — status (`validating | in_progress | completed | failed | cancelling | cancelled`), counts, timestamps. Tenant-scoped: another tenant's batch is a 404.
- `GET /v1/gateway/batches/{id}/results?after=<custom_id>&limit=` — items with `status`, `response` or `error`, paginated by `custom_id`.
- `POST /v1/gateway/batches/{id}/cancel` — items not yet started are cancelled; items in flight finish and are recorded.
- Results are kept `batch.retention` (proposed 7 days) after completion, then deleted by a periodic job.

### 19.3 Storage and enqueueing: a transactional outbox

The tables of §4 (`batches`, `batch_items`), plus: `batches.idempotency_key` (unique per tenant), `batch_items.enqueued_at`, `batch_items.lease_until`, `batch_items.next_attempt_at`.

Writing PostgreSQL and publishing to RabbitMQ are two systems: publishing inside the request can leave rows without messages (crash after commit) or messages without rows (crash before commit). So:

1. The submission inserts the batch and all items **in one transaction** and returns `202` with the batch id. It does not touch RabbitMQ.
2. A **dispatcher** in `cmd/worker` repeatedly claims unpublished items (`SELECT ... WHERE enqueued_at IS NULL ... FOR UPDATE SKIP LOCKED LIMIT 500`), publishes one message per item with **publisher confirms**, and sets `enqueued_at` after the confirms. Several dispatchers can run; `SKIP LOCKED` keeps them apart.
3. A crash between the confirm and the update publishes the item again; the worker's idempotency (§19.6) makes that harmless.

The message carries only `(batch_id, custom_id, attempt)`; the request body stays in PostgreSQL, so messages are small and a body is never in two places.

### 19.4 Topology

- Exchange `batch` (direct). Queue `batch.requests`: a **quorum queue** (replicated, durable; poison messages bounded by `x-delivery-limit`). Quorum queues give up the classic queues' `x-max-priority` of §5.6; if priority is needed, two queues (`batch.requests.high`, `.normal`) consumed in a fixed ratio replace it. Proposed: no priority in 7b.
- Delayed retry: `batch.retry.5s`, `batch.retry.30s`, `batch.retry.2m`, `batch.retry.10m` — queues with a message TTL and a dead-letter exchange back to `batch.requests`, so a retry waits without a timer in the worker. `Retry-After` from an upstream picks the smallest retry queue at least that long.
- `batch.dlq`: messages past `batch.max_attempts` (proposed 5) or rejected as malformed. Each DLQ entry's item is marked `failed` with its last error; the DLQ is for inspection and replay (Admin API: list, requeue one item or all of a batch), not for automatic processing. Alert on DLQ depth > 0 for 10 minutes.
- RabbitMQ runs as a compose profile (`batch`), image pinned like the others; its Prometheus endpoint (`rabbitmq_prometheus`) is scraped.

### 19.5 Workers consume at the upstreams' pace

- **Concurrency** is bounded by the channel's `prefetch` (proposed 16 per worker): at most that many items in flight per worker, whatever the queue depth.
- **Rate**: before calling an upstream, each item acquires a permit from the **same `UpstreamGuard`** that protects the providers' RPM/TPM and concurrency for online traffic (§11.7) — batches and online requests share one upstream budget, as they share the upstream accounts.
- **Online first**: batch items additionally draw from a **batch share bucket** per provider (`batch.max_share`, proposed 50% of the provider's RPM/TPM). Online traffic is never limited by the share; batch work can never take more than the share, and takes less when online traffic already uses the provider's permits. This is the load levelling: a 10,000-item batch drains at a steady rate set by configuration, not as a burst.
- **Waiting is cheap for batches**: where an online request gives up after `acquire_timeout` (2 s), a batch item waits up to `batch.acquire_timeout` (proposed 30 s), and if still refused, goes to a retry queue instead of failing.
- Tenant-level limits: batch items count toward the tenant's **monetary quota** (§11.5) like online requests, but **not toward the key's real-time RPM/TPM**, which exist to protect interactive use. A per-tenant cap on items in flight (`batch.max_in_flight_per_tenant`) keeps one tenant's batch from occupying every worker. (Open question.)

### 19.6 Execution, retries and idempotency

- **Claim**: `UPDATE batch_items SET status='running', lease_until=now()+$lease, attempts=attempts+1 WHERE (batch_id, custom_id)=... AND (status IN ('pending','retrying') OR (status='running' AND lease_until < now())) RETURNING request`. No row: the item is done, cancelled or held by another worker under a live lease → ack and drop the message. RabbitMQ delivers at least once; the claim makes execution at most once per lease.
- **Execute** through the gateway's own `router.Executor.Unary`: alias resolution, key pool, breakers, per-target retry with jitter and budget, fallback (§14), the response cache when the item is eligible (§16.5). The worker builds its own executor; breakers are a local view per process, as on every gateway instance (§5.3).
- **Classify the outcome** (`UpstreamError.Kind`, §14):
  - success → store `response`, `status='succeeded'`, ack;
  - retryable (429, 5xx, timeout, every target's breaker open, permit refused) → `status='retrying'`, publish to the matching retry queue with `attempt+1`, then ack the original;
  - not retryable (400 invalid request, 413 too large, content policy) → `status='failed'` with the error, ack;
  - `attempt` reaching `batch.max_attempts` → `status='failed'`, message to `batch.dlq`.
- The executor's own retries are seconds-scale and cover one request; the queue's retries are minutes-scale and cover outages longer than a request's budget. The two do not multiply blindly: an item that exhausted its in-request retries counts one queue attempt.
- **Known limit**: a worker that dies after the upstream answered but before the result is stored makes the item run again after its lease expires. The upstream is then called twice and both calls are real usage; both are metered (§19.8). Exactly-once upstream execution is not possible without upstream support and is not claimed.
- **Batch completion**: the item update increments `batches.completed` or `failed` in the same transaction; the transaction that brings `completed + failed + cancelled` to `total` sets the batch's final status and schedules the webhook.

### 19.7 Results and webhook

- Polling: §19.2. Results are read from `batch_items`; no result is ever only in a message.
- **Webhook** on the batch's final status (`completed`, `failed`, `cancelled`): `POST webhook_url` with `{batch_id, status, counts}` — never the results themselves (the receiver fetches them with its API key, so a leaked webhook URL leaks nothing).
- **Signature**: `X-Gateway-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, t + "." + body)>`, with a per-tenant webhook secret shown once at creation (like API keys, §10.2). Receivers reject timestamps older than 5 minutes (replay).
- **Delivery**: through its own queue `batch.webhook` with the same retry-queue pattern, exponential up to about 24 h; outcome per attempt stored on the batch. A 2xx ends it; nothing else does.
- **SSRF**: the URL must be `https` (configurable for local development), with no credentials in it. At delivery, the host is resolved and **every address is checked** against loopback, private, link-local (including `169.254.169.254`), unique-local and multicast ranges; the check runs again in the dialer's `Control` hook on the address actually connected, so DNS rebinding between check and connect does not get through. Redirects are not followed. Timeouts: 5 s connect, 10 s total.

### 19.8 What is reused

| Concern | Reused component | Batch-specific part |
|---|---|---|
| Authentication and authorization | `auth` at submission (key, tenant, `allowed_models`) | the worker re-reads key and tenant status before each item; a disabled key or tenant cancels the batch's remaining items |
| Upstream protection | `ratelimit.UpstreamGuard` (provider RPM/TPM, concurrency) | batch share bucket; longer acquire wait; refusal → retry queue |
| Tenant quota | `ratelimit` quota check and settlement (§11.4) | no key RPM/TPM; per-tenant in-flight cap |
| Resilience | `router.Executor` (key pool, breakers, retry budget, fallback) | queue-level retries and DLQ |
| Cache | `cache.Lookup` / write-back for eligible items | none |
| Metering | `metering.KafkaPublisher`, one usage event per execution, as online (§17) | event field `batch_id` (additive; `schema_version` unchanged since consumers ignore unknown fields — to be checked against the consumer's validation) |
| Observability | metrics registry, logging, request IDs (`request_id` = `batch_id/custom_id/attempt`) | `batch_items_total{result}`, `batch_item_attempts`, `batch_oldest_pending_seconds`, queue depths from RabbitMQ, webhook delivery outcomes; alerts on DLQ depth and on the oldest pending item's age |

### 19.9 Verification (proposed)

- Integration tests (testcontainers RabbitMQ + PostgreSQL): a worker killed mid-item (lease expiry, item completed once); duplicate deliveries; outbox dispatcher crash between confirm and update; retry-queue timing and `Retry-After`; DLQ after `max_attempts` and requeue from the Admin API; cancellation with items in flight; webhook signature, retries, and the SSRF rules (private, link-local, rebinding).
- Load (on the Phase 8 setup): a 10,000-item batch submitted while the unary baseline runs at 300/s — the batch must drain at no more than its share, and the online overhead must stay within the Phase 8 range at that rate; metering exact for both.

### 19.10 Open questions

1. Batch share default (50%?) and whether it is per provider or per upstream key.
2. Do batch items consume the key's RPM/TPM, or only the tenant quota (proposed: quota only)?
3. Priority: none in 7b, or two queues?
4. Result retention (7 days?) and the maximum items per batch (10,000?).
5. Webhook secret per tenant or per batch.
