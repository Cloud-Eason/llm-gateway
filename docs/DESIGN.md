# LLM Gateway 设计文档（v0.7，已确认）

> 本文档是写代码之前的设计基线：整体架构、核心接口、数据模型、关键设计取舍。
> 确认后各 Phase 按此实现；实现中如有偏离，回到这里更新。

---

## 0. 环境与范围提醒

| 项 | 现状 | 处理 |
|---|---|---|
| Go | **最低 1.26**（以 `go.mod` 的 go 指令为准，由 prometheus/client_golang 等依赖决定）；本机装的是 1.27.3（`~/.local/go`） | Dockerfile 构建镜像为 `golang:1.27-alpine` |
| k6 | 未安装 | 用 `grafana/k6` Docker 镜像跑，不必本机安装 |
| 端口 | 宿主机 9000 被其他项目占用 | compose 中宿主机端口均可用 `*_HOST_PORT` 覆盖，如 `MOCK_HOST_PORT=19000 make up` |
| 机器 | 4 核 / 7 GB（WSL2） | 全套组件（Kafka+RabbitMQ+Redis Stack+PG+Prom+Grafana+Jaeger）约 3–4 GB。用 **compose profiles** 按 Phase 启动；Kafka 用 KRaft 单节点 + 限制 heap |
| 压测可信度 | k6、网关、mock 同机争抢 4 核 | 用 **cpuset** 把 k6、网关、mock 绑定到不同的核（默认 k6→0、gateway→1-2、mockllm→3，可通过环境变量调整），报告中写明绑核方案；网关开销用“直连 mock vs 经网关”的**差值**表达 |
| Kafka 内存 | — | `KAFKA_HEAP_OPTS=-Xmx512m` |

**技术选型确认**（括号内为放弃的选项及原因）：
- 路由：**标准库 `net/http.ServeMux`**（Go 1.22 起支持 `"POST /v1/x/{id}"` 方法与路径参数，项目最低版本 1.26 满足）。Phase 1 已用它实现，决定不换 chi：路由数量少，中间件本来就是标准 `func(http.Handler) http.Handler`，Admin API 与业务 API 需要不同认证时用两个子 mux 分别包中间件即可；少一个依赖。放弃 gin 的理由不变（`gin.Context` 包装 ResponseWriter，SSE flush/断开检测不如原生直观）。
- 配置：**koanf**（viper 有全局状态、key 大小写不敏感、依赖重；koanf 更轻且易测试）
- Kafka：**franz-go**（纯 Go、性能好、支持幂等 producer 和 consumer group 手动提交）
- 日志：`log/slog` JSON handler
- LRU：`hashicorp/golang-lru/v2/expirable`
- Token 估算：`pkoukk/tiktoken-go`（cl100k/o200k；DeepSeek 分词器不同，只作为**预扣估算**，最终以上游 usage 对账为准——这正是需要 reconcile 的原因）

---

## 1. 整体架构

```
                        ┌──────────────────────────── Gateway 实例 (×N, 无状态) ────────────────────────────┐
                        │                                                                                   │
Client ──HTTP/SSE──▶  RequestID → Recover → AccessLog → Metrics(inflight) → Auth → RPM 限流                 │
                        │                                                         │                         │
                        │                                              ChatHandler (解析 body)              │
                        │                                                         │                         │
                        │                         ┌──── 精确缓存 / 语义缓存 ◀─────┤ hit → 直接返回/SSE回放  │
                        │                         │ miss                                                    │
                        │                         ▼                                                         │
                        │          配额检查 + TPM 预扣 (Redis Lua)                                          │
                        │                         ▼                                                         │
                        │   Router: alias → [ (provider, model) 主 , fallback1, fallback2 ... ]             │
                        │      for each candidate:                                                          │
                        │         CircuitBreaker(provider+model) 允许?                                      │
                        │           for attempt in retry(budget):                                           │
                        │               KeyPool.Pick() (跳过冷却 key) → 上游限流/并发许可 → Provider 调用   │
                        │                         ▼                                                         │
                        │   TPM 对账(多退少补) / 配额累加 / 写缓存 / Prometheus / UsageEvent→本地队列       │
                        └──────────────┬───────────────────────────────┬────────────────────────────────────┘
                                       │                               │ async
                                 Redis Stack                         Kafka ──▶ cmd/metering ──▶ PostgreSQL(usage_daily)
                         (限流桶/配额计数/冷却/缓存/向量索引/       
                          auth 二级缓存 + Pub/Sub 失效通知)          

异步: Client ─POST /v1/gateway/batches─▶ Gateway ─(写 PG: batches/batch_items)─▶ RabbitMQ ─▶ cmd/worker
       worker: prefetch 控制并发 + 复用同一套上游限流/KeyPool/熔断 ─▶ 结果写 PG ─▶ 轮询 / webhook
```

异步批处理路径为 `/v1/gateway/batches`（不是 `/v1/batches`，见 §5.6）。

**无状态原则**：网关实例只有两类本地状态——(1) 可丢失的缓存（auth LRU）；(2) 有意为之的本地视角（熔断器，见 §5.3）。其余共享状态全部在 Redis，所以可以随意 scale。

### 1.1 请求处理顺序及理由

| 顺序 | 步骤 | 为什么在这个位置 |
|---|---|---|
| 1 | Auth | 后面所有步骤都需要 tenant/key 身份 |
| 2 | RPM | 只依赖身份，不需要解析 body；放中间件里最便宜地挡住洪峰 |
| 3 | 解析 body + 模型权限检查 | 403 早返回 |
| 4 | **缓存查询** | **在 TPM 之前**：命中缓存不消耗上游 token，不应扣 TPM/配额（但计入 RPM，防止用缓存刷接口） |
| 5 | 配额检查 + TPM 预扣（§11） | 缓存未命中才真正要花上游 token |
| 6 | 路由/熔断/重试/fallback | 见 §5 |
| 7 | 收尾 | 对账、写缓存、指标、usage event —— 用 `defer` 保证无论成功失败、客户端是否断开都执行 |

---

## 2. 目录结构

在你给出的结构上微调：

```
llm-gateway/
  cmd/{gateway,worker,metering,mockllm}/main.go
  internal/
    openai/         # OpenAI 协议类型（未知字段透传）、错误格式
    api/            # handler、SSE writer、错误映射
    server/         # 中间件、健康检查、/metrics、优雅关闭
    mockllm/        # mock 上游实现（cmd/mockllm 只是入口）
    auth/           # Authenticator、KeyStore(PG)、两级缓存、Admin handler
    ratelimit/      # TokenBucket(Lua)、TPM reconcile、Quota、降级策略、上游并发信号量
    provider/       # Provider 接口、openaicompat/（DeepSeek/OpenAI/mock 共用）、providertest/、KeyPool
    router/         # alias → 候选链 + fallback 编排（熔断判断 → 重试 → 选 key → 下一个候选）
    resilience/     # CircuitBreaker、Retry/backoff 原语（被 router 调用，不感知 provider）
    cache/          # exact、semantic、singleflight、embedding client
    batch/          # RabbitMQ topology、producer、consumer
    metering/       # UsageEvent、Kafka publisher(带本地缓冲)、consumer 聚合
    store/          # pgx 连接池、各表 repository、事务 + 审计写入（避免 auth/metering/batch 各自散落 SQL）
    admin/          # Admin API：handler、admin token 与 X-Admin-Actor 中间件（Phase 2）
    testinfra/      # testcontainers：PG/Redis 容器启动、每个测试独立 schema / Redis 前缀（Phase 2）
    observability/  # metrics.go、tracing.go、logger.go
    config/
  migrations/       # goose 格式 00001_init.sql ...，embed.go 打包进二进制
  deploy/{docker-compose.yml, grafana/, prometheus/, nginx/}
  loadtest/{scripts/, data/, REPORT.md}
  docs/DESIGN.md
```

`internal/router` 已在 Phase 1 存在（别名 → 目标列表），Phase 4 把“选候选 → 熔断 → 重试 → 选 key → fallback”的编排合并进去：router 本来就拥有候选链，编排放在它旁边最自然；`resilience` 只提供与业务无关的熔断器和退避原语，handler 只调用 router，不感知 fallback。

> 注：Phase 1 的实际接口与 §3 草案略有差异——`Provider` 方法不带 `UpstreamKey` 参数（Phase 1 每个 provider 只用一个 key）。Phase 4 引入 KeyPool 时再改接口签名，以代码为准。

---

## 3. 核心接口定义

### 3.1 OpenAI 兼容类型（节选）

```go
package openai

type ChatCompletionRequest struct {
    Model            string          `json:"model"`
    Messages         []Message       `json:"messages"`
    Temperature      *float64        `json:"temperature,omitempty"` // 指针：区分“未传”和“0”
    TopP             *float64        `json:"top_p,omitempty"`
    MaxTokens        *int            `json:"max_tokens,omitempty"`
    Stream           bool            `json:"stream,omitempty"`
    StreamOptions    *StreamOptions  `json:"stream_options,omitempty"`
    Stop             json.RawMessage `json:"stop,omitempty"`
    Seed             *int            `json:"seed,omitempty"`
    Tools            json.RawMessage `json:"tools,omitempty"`        // 透传，不解析
    ResponseFormat   json.RawMessage `json:"response_format,omitempty"`
    User             string          `json:"user,omitempty"`
    // 未知字段：保留并透传给上游，保证兼容性
    Extra map[string]json.RawMessage `json:"-"`
}

type Message struct {
    Role    string          `json:"role"`
    Content json.RawMessage `json:"content"` // string 或多模态数组，透传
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

// Provider 是对一个上游厂商的协议适配，不关心重试、熔断、key 选择。
type Provider interface {
    Name() string
    ChatCompletion(ctx context.Context, key UpstreamKey, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
    ChatCompletionStream(ctx context.Context, key UpstreamKey, req *openai.ChatCompletionRequest) (Stream, error)
}

// Stream 由调用方负责 Close；ctx 取消时 Recv 必须尽快返回错误并关闭底层连接。
type Stream interface {
    Recv() (*openai.ChatCompletionChunk, error) // io.EOF 表示正常结束
    Usage() *openai.Usage                        // 结束后可用（include_usage）
    Close() error
}

type UpstreamKey struct {
    ID     string // 配置中的稳定 ID（日志/指标用，不暴露 secret）
    Secret string
}

// UpstreamError 统一上游错误，供重试/熔断/冷却分类。
type UpstreamError struct {
    StatusCode int
    RetryAfter time.Duration
    Kind       ErrorKind // Timeout | ConnRefused | RateLimited | QuotaExhausted | Unauthorized | Server | BadRequest | Canceled
    Err        error
}
```

DeepSeek 与 OpenAI 都是 OpenAI 兼容协议，共用一个 `openaicompat` 实现，差异（base URL、模型名、DeepSeek 的 `reasoning_content` 字段等）用配置/小钩子处理。

### 3.3 Key 池

```go
type KeyPool interface {
    // Pick 返回一个可用 key；exclude 用于同一请求重试时换 key。
    Pick(ctx context.Context, provider string, exclude map[string]bool) (UpstreamKey, error) // ErrNoKeyAvailable
    // Report 根据结果更新 key 状态（401/402/429 → 冷却）。
    Report(ctx context.Context, provider string, key UpstreamKey, err error)
}
```

### 3.4 熔断器

```go
package resilience

type State int // Closed, Open, HalfOpen

type CircuitBreaker interface {
    // Allow 判断是否放行；放行时返回 done 回调，调用结束后必须调用一次。
    Allow() (done func(outcome Outcome), err error) // ErrCircuitOpen / ErrTooManyProbes
    State() State
}

type Outcome struct {
    Success  bool          // 是否计为失败由 Classifier 决定，4xx 客户端错误不算失败
    Duration time.Duration // 用于慢调用统计
}
```
`done` 回调里携带 Allow 时的 **generation**，状态切换后旧 generation 的结果被丢弃（避免 Open 之前发出的慢请求在 Half-Open 期间回来污染探测结果——gobreaker 也是这么做的）。

### 3.5 限流

接口与流程见 §11（Phase 3 详细设计）。要点：RPM 一次 Redis 调用；TPM 预扣与配额检查在同一个 Lua 脚本里；
`Reservation.Settle(actual)` 在所有路径上对账；上游速率用 Redis 令牌桶，上游并发用本地信号量。

### 3.6 缓存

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

### 3.7 计量

```go
package metering

type UsageEvent struct {
    RequestID        string    `json:"request_id"`
    Timestamp        time.Time `json:"ts"`
    TenantID, APIKeyID string
    Model, Provider  string    // Model = 逻辑别名；UpstreamModel 记录真实模型
    UpstreamModel    string
    PromptTokens, CompletionTokens int
    LatencyMs, TTFTMs int64
    CacheHit         string    // "", "exact", "semantic"
    Fallback         bool
    Status           int
}

type Publisher interface {
    Publish(e UsageEvent) // 非阻塞；队列满则丢弃并计数告警
    Close(ctx context.Context) error
}
```

---

## 4. 数据模型（PostgreSQL）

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
    key_hash        BYTEA NOT NULL UNIQUE,           -- SHA-256(明文)
    key_prefix      TEXT NOT NULL,                   -- 'sk-gw-' + 随机部分前 8 位，仅用于展示/排查
    allowed_models  TEXT[] NOT NULL DEFAULT '{}',    -- 逻辑别名；'{*}' = 全部；空数组 = 不允许任何模型（显式授权）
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
    daily_token_limit     BIGINT,   -- NULL = 不限
    monthly_token_limit   BIGINT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 只允许追加：UPDATE/DELETE/TRUNCATE 由触发器拒绝（§10.5）
CREATE TABLE audit_log (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor           TEXT NOT NULL,                   -- X-Admin-Actor，调用方自报（§10.6）
    actor_verified  BOOLEAN NOT NULL DEFAULT false,  -- 预留：升级为每人独立 token 后为 true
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

-- （model_prices 表已作废：单价放在目标配置里，计量时保存单价快照，见 §16.13）

CREATE TABLE usage_daily (
    day               DATE NOT NULL,
    tenant_id         UUID NOT NULL,
    api_key_id        UUID NOT NULL,
    model             TEXT NOT NULL,   -- 逻辑别名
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

-- 消费端幂等：按 request_id 去重；按天分区，定期 DROP 旧分区（保留 > Kafka retention 即可）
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

**设计说明**
- **为什么 SHA-256 而不是 bcrypt/argon2**：API key 是 32 字节随机数（256 bit 熵），不存在字典攻击；详细论证见 §10.2。
- **Key 格式**：`sk-gw-` + base62(32 bytes)，固定 49 字符。固定前缀方便 secret scanner（如 GitHub secret scanning）识别泄漏。
- **usage_daily 是最终一致的账本**，实时配额判断用 Redis 计数器（见 §5.2）；两者通过 Admin API 的“对账”可以比对。
- **成本**：单价放在目标配置里，网关在生成用量事件时按**当时的单价**计算成本并把单价快照写进事件，`usage_daily` 保存快照，不事后重算（§16.13）。

---

## 5. 关键设计决策

### 5.1 限流算法：令牌桶（Redis + Lua）

完整设计见 §11（算法对比与 burst 语义、TPM 预扣与对账、配额、降级、上游保护、响应头、测试）。
这里保留跨章节引用的两点：

- **Key 命名统一使用 hash tag**：`rl:{key_id}:rpm`、`rl:{key_id}:tpm`、`quota:{key_id}:d:20261021`、`quota:{key_id}:m:202610`；上游侧 `up:{provider:upkey_id}:rpm`、`up:{provider:upkey_id}:tpm`。同一个 key_id 的状态落在同一 slot，单个 Lua 脚本可以同时操作它们；单机 Redis 下 hash tag 无副作用，今后切 Cluster 不用改代码。
- **local 降级模式**：退化为进程内令牌桶，每实例限额 = L / N，**N 用配置写死**（`ratelimit.instances`），不做动态发现：Redis 挂掉时恰恰没有可靠的成员信息来源。
  - **偏差分析**（全局限额 L，配置 N，实际实例 M）：
    - 负载均衡且 M = N：有效全局限额 = L，准确。
    - 负载不均：某个 key 的流量集中在 k 个实例上（如长连接复用、Nginx `ip_hash`），它最多拿到 `k·L/N`，**偏严**。最极端的单实例情况只有 L/N。
    - M > N（扩容后没改配置）：各实例都允许 L/N，最多放行 `M·L/N`，**偏松**。
    - M < N（缩容/实例宕机）：最多 `M·L/N`，**偏严**。
    - 结论：只有 M > N 时会超出全局限额，所以 N 应配置为**最大**实例数；负载不均只会导致偏严、不会超限。这些写入 README，并在降级期间打 `llm_ratelimit_degraded` 指标。

### 5.2 两级认证缓存

- L1：进程内 expirable LRU，TTL 30s；L2：Redis，TTL 5min；L3：PG。无效 key 负缓存 10s。
- **失效**：先改 PG → 再删 Redis → 再 Pub/Sub 广播，各实例清 L1；Pub/Sub 不保证送达，最坏生效延迟 = L1 TTL（30s）。
- 缓存的是 key 的“授权快照”，不缓存明文。完整设计（失效顺序的理由、延迟双删、租户停用）见 §10.3。

### 5.3 熔断器（自研）

> Phase 4 的完整设计见 §14.3；与本节不一致之处以 §14 为准。

- 粒度：provider + 上游模型。**状态在每个实例本地**，不放 Redis。理由：(1) 熔断是“我观察到的下游健康度”，每个实例独立判断是业界通行做法（gobreaker、resilience4j、Envoy outlier detection 都是本地的）；(2) 共享状态意味着每次上游调用都多一次 Redis 往返，且 Redis 故障会和熔断逻辑耦合。代价：N 个实例各自需要累积足够样本才会打开，可以接受。
- 滑动窗口：**基于时间的环形桶**（如 10 个 × 1s），每桶记录 total / failures / slow；O(1) 更新，读窗口时求和。
- 打开条件：窗口内请求数 ≥ `min_requests`（避免 2 个请求失败 1 个就 50% 熔断）且（失败率 ≥ `failure_rate` 或 慢调用比例 ≥ `slow_call_rate`）。
- Open → `open_duration` 后 → Half-Open：最多放行 `half_open_max_probes` 个并发探测；全部成功 → Closed（清空窗口），任一失败 → Open。
- **什么算失败**：5xx、超时、连接错误。**不算**：4xx 客户端错误（用户的错，不代表上游不健康）、客户端取消（ctx.Canceled）、上游 429（这是 *key 级*问题，交给 KeyPool 冷却，而不是把整个 provider 熔断）。
- 与 **sony/gobreaker** 对比：gobreaker 使用固定间隔内的计数（`Interval` 到期清零）+ 用户自定义 `ReadyToTrip(counts)`，没有慢调用概念，没有真正的滑动窗口（间隔边界计数突然归零）。本实现更接近 **resilience4j**：滑动窗口 + 失败率 + 慢调用率 + 最小请求数。generation 机制与 gobreaker 相同。

### 5.4 重试与 Fallback 编排

> Phase 4 的完整设计见 §14（与本节不一致之处以 §14 为准，例如：超时不在同一目标上重试、直接 fallback；增加重试预算与能力匹配）。

```
for candidate in alias.chain:                     # 跨 provider：fallback
    if breaker[candidate].open: record skip; continue
    for attempt in 0..max_retries:                # 同 provider：retry
        if budget 不够下一次尝试: break
        key = keypool.pick(exclude=已失败 key)      # 重试优先换 key
        result = call(...)
        if ok: return
        if !retryable(err): 
            if err 是客户端错误(400): return err   # 换 provider 也没用
            break                                  # 如 key 401 但无其他 key → 去 fallback
        sleep(full_jitter_backoff(attempt))
return 503 (all candidates unavailable) / 504 (budget exhausted by timeouts)
```
- 退避：`sleep = rand(0, min(cap, base·2^n))`（AWS full jitter），避免同步重试风暴。
- **总超时预算**：整个请求一个 deadline（如 60s），每次尝试的超时 = min(单次超时, 剩余预算)。
- **重试预算（可选加分项）**：全局重试量不超过正常请求量的 X%（Finagle/gRPC retry throttling 思路），上游大面积故障时不放大流量。
- 400 不 fallback（请求本身有问题）；上下文过长这类错误也不 fallback（除非 fallback 模型窗口更大——不做这个复杂度）。

**流式的“提交点”**
- 调用 `ChatCompletionStream` 后**先在内部 Recv 第一个 chunk**（受 TTFT 超时约束），拿到后才写 `200` 响应头和第一个 SSE 事件。在此之前的任何失败都可以重试/fallback，对客户端完全透明。
- 一旦写出第一个字节，就不能改状态码，后续失败以 `data: {"error": {...}}` 事件 + 关闭连接结束（OpenAI 客户端能识别这种形态）。
- 客户端断开：`r.Context()` 取消 → 传递给上游请求 ctx → 上游 TCP 连接关闭（停止生成，停止计费）。用测试验证 mock 端确实收到断开。

**超时分层**
| 超时 | 实现 |
|---|---|
| 连接 | `net.Dialer.Timeout` + `TLSHandshakeTimeout` |
| 首 token (TTFT) | 非流式：`Transport.ResponseHeaderTimeout`；流式：计时器包裹第一次 Recv |
| chunk 间空闲 | 流式每次 Recv 重置的空闲计时器（上游卡住但不断开的情况，经常被忽略） |
| 总超时 | context deadline |

**Key 冷却**（状态在 Redis：`SET cool:{provider}:{keyID} reason PX ttl`，所有实例共享）
| 上游状态 | 含义 | 冷却 |
|---|---|---|
| 429 | 速率限制 | 上游 `Retry-After`，否则 30s |
| 402 / insufficient_quota | 余额耗尽 | 长冷却（如 1h），告警 |
| 401 / 403 | key 无效/被吊销 | 长冷却 + 告警（需要人工处理） |

选择策略：平滑加权轮询（Nginx SWRR），权重来自配置；可选按“上游令牌桶剩余量”动态加权。

**某个 provider 的所有 key 都在冷却 → 视为该 provider 不可用，直接 fallback 到下一个候选**：不重试、不退避（冷却通常以秒到小时计，退避几百毫秒没有意义），也**不计入熔断器失败**（这是额度问题，不是上游健康问题，计入会让额度恢复后熔断器仍然打开）。响应头 `x-gateway-attempts` 中记为 `deepseek:no_key`。整条链都不可用时返回 503，`Retry-After` 取所有候选中最早结束的冷却剩余时间。

### 5.5 缓存

> Phase 6 的完整设计见 §16；与本节不一致之处以 §16 为准（例如显式允许缓存的请求头取值为 `allow` / `bypass` / `refresh`，fallback 响应不缓存，缓存使用独立的 Redis 实例）。

**精确缓存**
- key = `SHA-256(tenantID ‖ alias ‖ canonical_json(messages) ‖ canonical(temperature, top_p, max_tokens, stop, seed, tools, response_format, ...))`。canonical JSON：键排序、去掉无关空白。**白名单**影响输出的参数而不是黑名单——新增参数默认参与 key，宁可少命中也不能错命中。
- 启用条件：`temperature == 0`，或请求头 `x-gateway-cache: force`（OpenAI SDK 都支持 extra headers）；`x-gateway-cache: bypass` 可强制绕过。
- 只缓存 `finish_reason == "stop"` 的完整成功响应（`length` 截断、tool_calls 视配置）。
- 流式未命中：上游 chunk 边转发边拼装，完整结束后写缓存。命中：把完整响应切成若干 chunk 按 SSE 格式回放（包括 `[DONE]` 和 usage chunk）。

**singleflight**
- 进程内 `x/sync/singleflight`，key 同上。只做单实例去重——跨实例的击穿最多 N 次上游调用，N=实例数，可接受；做分布式锁会给每个 miss 加 Redis 往返。
- **陷阱**：leader 的客户端断开会取消共享的上游调用，导致所有 follower 一起失败。解决：共享调用使用**脱离请求的 ctx**（自带超时），并对等待者引用计数，全部等待者都离开才取消。
- **只有非流式请求共享上游调用**。流式请求遇到同 key 的进行中调用（无论 leader 是流式还是非流式——`stream` 不影响输出，所以不进入 cache key）时，**等待其完成后从缓存回放**；leader 失败或结果不可缓存（如 `finish_reason=length`）时，follower 自己调用上游。等待上限为 TTFT 超时，超时后也自己调用。
- **取舍**：follower 的 TTFT 退化为 leader 的完整生成时长（比如 10s 而不是 0.5s），换来的是不需要实现实时 fan-out 广播——后者要处理慢消费者（一个慢客户端拖住所有人还是给它单独缓冲？）、晚加入者（需要先补发已产生的 chunk）、广播缓冲区的内存上限，复杂度和出错面都大得多。考虑到同 key 并发的流式请求本身是少数（主要来自重试和重复点击），这个退化可以接受；如果回放数据显示占比显著，再做 fan-out。

**语义缓存**
- Redis Stack `FT.CREATE idx:semcache ON HASH PREFIX 1 sc: SCHEMA tenant TAG model TAG ctx TAG vec VECTOR HNSW 6 TYPE FLOAT32 DIM <d> DISTANCE_METRIC COSINE`。
- 查询：`FT.SEARCH ... "(@tenant:{t} @model:{m} @ctx:{h})=>[KNN 1 @vec $q AS dist]"`。
- **`ctx` 标签 = 除最后一条用户消息之外所有消息（system prompt + 历史）的哈希**。只对最后一条用户消息做 embedding 是计划里的设计，但如果不按上下文过滤，“上面那段代码有什么问题？”在不同对话里会互相命中——这是语义缓存最常见的错命中来源。默认只对单轮（或上下文完全相同）启用。
- 阈值评测：准备 (a) 改写对（应命中）(b) 语义相近但答案不同的对（“北京到上海的距离” vs “北京到广州的距离”，不应命中）。扫描阈值 0.80–0.98，输出命中率 / 误命中率曲线，选择误命中率 ≤ 目标值（如 1%）下命中率最高的点。数据集与脚本放 `loadtest/semantic/`。

- **待办（Phase 6）**：`deepseek-flash` 是滚动名称，会自动升级到新版本（§13）。同一个别名、同一个请求，升级前后的回答可能不同，精确缓存需要考虑模型版本变化：缓存条目记录响应中的 `model` 与 `system_fingerprint`，命中时与该目标最近一次观测到的版本比较，不一致则视为未命中（或把版本纳入 cache key）。

### 5.5.1 Embedding 模型
按评测数据集的语言选择：数据集以中文为主 → `BAAI/bge-small-zh-v1.5`（512 维，CPU 可跑），由 HuggingFace text-embeddings-inference 在 compose 的 `embedding` profile 中提供；若以英文为主则换 `bge-small-en-v1.5`。模型名和维度写进配置，向量索引的 `DIM` 从配置读取，换模型需要重建索引。

### 5.6 异步批处理
- **为什么实时请求不走 MQ**：(1) 延迟：多一跳 broker + 消费者轮询，P99 增加且不可控；(2) request-reply：需要临时回复队列 + correlation ID，网关实例要挂着等，等于用 MQ 模拟 RPC；(3) SSE 流式要逐 chunk 回传，MQ 做这个就是在重新发明 HTTP；(4) 实时场景的背压就是 429，客户端自己会重试，不需要队列缓冲。MQ 的价值是**时间解耦**，实时聊天恰恰不需要时间解耦。
- 拓扑：`batch.requests`（x-max-priority=10，可选）→ 失败时 nack 到 `batch.retry.{5s,30s,2m}`（TTL + DLX 回到主队列，实现延迟重试）→ 超过 `max_attempts` → `batch.dlq`。
- 匀速消费：worker 的并发由 `prefetch` 控制，**每条消息执行前从同一个上游令牌桶取令牌**——与在线流量共享上游额度，并可配置批处理只能使用上游额度的 X%，避免离线任务挤占在线流量（削峰填谷的关键）。
- 幂等：消息只带 `(batch_id, custom_id)`，worker 先查 `batch_items.status`，已成功则直接 ack（RabbitMQ 是至少一次投递）。
- **接口**：`POST /v1/gateway/batches`、`GET /v1/gateway/batches/{id}`，请求体为内联数组 `{"requests":[{"custom_id","body"}], "webhook_url", "priority"}`。**不使用 `/v1/batches`**：OpenAI SDK 会按原生 Batch API 的语义（`input_file_id`、`/v1/files`、`output_file_id`）调用那个路径，路径相同但语义不同只会产生让人困惑的错误；放在 `/v1/gateway/` 下明确表示这是网关自有扩展。
- Webhook：HMAC-SHA256 签名（`X-Gateway-Signature`），失败指数退避重试；**webhook URL 做 SSRF 校验**（禁止内网地址），面试常问。

### 5.7 用量计量
- 发送：网关内有界 channel（如 10k）→ 后台 goroutine 批量 produce（franz-go 幂等 producer，`acks=all`）。channel 满 → 丢弃并 `metering_events_dropped_total++`（告警），**绝不阻塞请求**。
- Kafka 不可用：franz-go 自身有重试缓冲；超出后写本地**磁盘 spool 文件**（JSONL，按大小滚动），恢复后后台重放。容器场景下 spool 目录挂卷。
- 分区键：`api_key_id`（同一 key 的事件有序，便于未来做实时配额流处理）。
- 消费端：consumer group，**关闭自动提交**；每批（如 500 条或 1s）：
  1. 开 PG 事务；
  2. `INSERT INTO processed_events ... ON CONFLICT DO NOTHING RETURNING request_id` 过滤出新事件；
  3. 只对新事件内存聚合 → `INSERT INTO usage_daily ... ON CONFLICT DO UPDATE SET x = x + EXCLUDED.x`；
  4. 提交事务 → 再提交 offset。
  
  崩溃在 4 之前 → 重新消费 → 去重表挡住 → **至少一次投递 + 幂等 = 效果上恰好一次**。

- **去重表按天分区，保留 7 天**：分区键 `day` 取自**事件自带的时间戳**（不是消费时间），同一个 request_id 无论何时被重放都落进同一个分区，去重才成立。metering 启动时及每天预建未来 3 天的分区，并 `DROP` 7 天前的分区（DROP 分区是元数据操作，不像 `DELETE` 那样产生大量死元组）。
- **约束**：Kafka topic 的 `retention.ms` 必须小于 7 天（设为 3 天），否则可能重放出一条去重记录已被删除的事件而重复计费。这条约束写在 topic 创建脚本的注释里。

### 5.8 可观测性
- 标签基数控制：`tenant` 标签可接受（企业内部几十到几百）；**绝不用 api_key、request_id、user 作标签**。租户数量多时（上千），`llm_cost_usd_total` 去掉 `tenant` 标签，租户维度的成本统计改由 PG 的 `usage_daily` 提供（Grafana 直接查 PG 数据源），避免 Prometheus 标签基数膨胀；Prometheus 只保留按模型的总量。
- Histogram buckets 针对 LLM 定制（0.1s … 120s），而不是默认的 5ms–10s。TTFT 单独一组更细的桶。
- 指标在 Phase 1 就搭好框架（`observability.Metrics` 结构体注入，独立 Registry），**全部指标在 Phase 1 一次性注册**，名称和标签固定；各阶段只埋点，Phase 5 集中做 dashboard 和告警。
- 未解析出别名的请求（如 404 未知模型）记为 `model="unknown"`：标签值绝不直接取客户端输入。
- `status` 标签是请求的**最终结果**：客户端提前断开记 499；流已开始后上游失败，HTTP 层已经是 200，指标里记 error 事件对应的状态码（如 504），否则错误率会漏掉流中途失败。
- 已知缺口：客户端中途断开的流拿不到上游 usage，Phase 1 不计 token；Phase 3 按已转发的 chunk 数估算并对账。
- `/metrics` 与业务接口同端口、不经过中间件。网关只在内网暴露；若对外开放，`/metrics` 应移到独立端口（指标里有租户名和成本）。
- 日志：每个请求一条 access log（request_id、tenant、alias、provider、status、latency、ttft、tokens、cache、fallback、attempts），request_id 也写入响应头 `x-request-id`。

### 5.9 响应头约定
```
x-request-id: 01J...
x-gateway-provider: deepseek
x-gateway-upstream-model: deepseek-chat
x-gateway-cache: MISS | HIT-EXACT | HIT-SEMANTIC
x-gateway-fallback: 0 | 1          (1 时附带 x-gateway-attempts: deepseek:503,openai:200)
x-ratelimit-limit-requests / x-ratelimit-remaining-requests / x-ratelimit-reset-requests
x-ratelimit-limit-tokens   / x-ratelimit-remaining-tokens   / x-ratelimit-reset-tokens
Retry-After: <seconds>             (仅 429/503)
```

### 5.10 状态码
| 码 | 场景 | error.type / code |
|---|---|---|
| 400 | 请求格式错误 | invalid_request_error |
| 401 | key 缺失/无效/禁用/过期、租户停用 | authentication_error / missing_api_key, invalid_api_key, api_key_disabled, api_key_expired, tenant_disabled（§10.4） |
| 403 | 模型不在 key 的白名单 | permission_error / model_not_allowed |
| 429 | RPM/TPM 超限 | rate_limit_error / rate_limit_exceeded |
| 429 | 日/月配额耗尽 | insufficient_quota |
| 502 | 上游返回无法解析/非预期错误 | upstream_error |
| 503 | 所有候选熔断、无可用 key、Redis fail-closed | service_unavailable |
| 504 | 超时预算耗尽 | upstream_timeout |

---

## 6. 配置示例

```yaml
server:
  addr: ":8080"
  shutdown_timeout: 30s        # SIGTERM 后等待进行中请求（流式请求可能更长，超时后强制关闭）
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
  instances: 3                 # 完整配置见 §11.10

cache:
  exact: { enabled: true, ttl: 1h }
  semantic: { enabled: false, threshold: 0.92, ttl: 24h, embedding: { ... } }
```
环境变量覆盖规则：`GW_SERVER__ADDR=:9090`（双下划线表示层级）。

---

## 7. 阶段计划调整建议

| Phase | 内容 | 相对原计划的调整 |
|---|---|---|
| 1 | 骨架、配置、日志、**指标框架**、OpenAI 兼容接口、mockllm、流式转发、chunk 间空闲超时、优雅关闭、compose profiles | ✅ 已完成（见 §9） |
| 2 | PG + migrations + 认证 + Admin API | 加 `store/` 层；testcontainers 集成测试从这里开始 |
| 3 | Redis 限流 RPM/TPM/配额 + 上游并发 + 降级 | — |
| 4 | KeyPool + 熔断 + 重试 + fallback + 故障注入 | mockllm 故障注入通过 admin 端点**运行时可调**（压测中途切换故障） |
| 5 | Dashboard + 告警规则 | 主要是 Grafana JSON |
| 6 | 精确缓存 + singleflight + 语义缓存 + 阈值评测 | 依赖 embedding 选型（待定） |
| 7 | Kafka 计量 + RabbitMQ 批处理 | 这个 Phase 最大，可能拆成 7a/7b |
| 8 | k6、多实例、报告、README | OTel/Jaeger 作为可选，放最后 |

**关于数字**：所有指标只来自 `loadtest/` 下可复现的脚本运行结果，报告记录硬件、容器 CPU 限额、mock 延迟配置、k6 参数和 git commit。没有跑过的指标不写。

---

## 8. 已确认的决策（v0.2）

| # | 决策 | 位置 |
|---|---|---|
| 1 | 沿用 Phase 1 代码；路由保持标准库 ServeMux；fallback 编排合并进 `internal/router` | §0、§2 |
| 2 | 限流 key 统一 hash tag；欠账设下限；Retry-After = (欠账 + cost) ÷ 补充速率 | §5.1 |
| 3 | local 降级的实例数用配置写死，文档写明偏差 | §5.1 |
| 4 | provider 所有 key 冷却 → 不可用，直接 fallback，不计熔断失败 | §5.4 |
| 5 | singleflight 只共享非流式调用；流式等待后回放 | §5.5 |
| 6 | 去重 `ON CONFLICT DO NOTHING`，只累加插入成功的；按天分区保留 7 天 | §5.7 |
| 7 | embedding 按数据集语言选，中文为主用 bge-small-zh-v1.5 | §5.5.1 |
| 8 | Batch 内联数组，路径 `/v1/gateway/batches` | §5.6 |
| 9 | DeepSeek key 只做少量冒烟测试，压测全部走 mock | §7 |
| 10 | Kafka `KAFKA_HEAP_OPTS=-Xmx512m`；压测用 cpuset 绑核 | §0 |

## 9. 实现状态

**Phase 1（已完成）**
- 沿用已有代码：ServeMux、koanf、openaicompat 适配器、SSE 解析、首 chunk 提交点、断开取消上游、优雅关闭。
- 新增：
  - chunk 间空闲超时（`providers[].timeouts.idle`，默认 `min(30s, total)`）：每次 `Recv` 前启动、返回后立即停表，写客户端的耗时不计入；超时后以 SSE error 事件 `upstream_idle_timeout` 结束并取消上游。上游的 `: keep-alive` 注释在解析器内部跳过，**不会重置计时器**（只发心跳不发 chunk 仍算卡住；首个 chunk 之前由 TTFT 负责），有用真实 SSE 上游的测试覆盖。
  - 指标框架 `internal/observability/metrics.go`：全部指标已注册，Phase 1 埋点 `llm_requests_total`、`llm_request_duration_seconds`、`llm_time_to_first_token_seconds`、`llm_tokens_total`、`gateway_inflight_requests` 和 Go runtime/进程指标。
  - compose profiles（默认 / `obs`），Prometheus（DNS 服务发现，支持 `--scale`）与 Grafana 数据源/dashboard provisioning。
- 提交：`cd33d0c`，tag `phase-1`。
- 验证：`make test-race` 全部通过；`make up PROFILES=obs` 后 `scripts/smoke.sh` 6 项检查通过，Prometheus target 为 up，Grafana 数据源健康检查通过；容器内 SIGTERM 时进行中的流完整结束（收到 `[DONE]`）后进程才退出。

**Phase 2（已完成，tag `phase-2`）**
- 按 §10 实现：goose 迁移（`gateway migrate`，compose 一次性容器）、`internal/store`（事务内审计、`FOR UPDATE`、无变化不写审计）、`internal/auth`（固定 49 位 key、L1/L2/PG + singleflight、负缓存、Pub/Sub 失效、重连清空 L1、延迟双删、失败后台重试）、`internal/admin`（独立监听、常量时间比较、X-Admin-Actor）、`/v1/models` 过滤与 403。
- 访问日志增加 `tenant_id`、`key_prefix`；新增 `gateway_auth_*`、`gateway_admin_auth_failures_total` 指标。
- 验证：`make test-race` 与 `make test-integration`（store 7 / auth 5 / admin 2，共 14 个集成用例）全部通过；compose 起栈后 `scripts/smoke.sh` 通过，包括 401/403、`/v1/models` 过滤、禁用 key 生效（单实例 13ms；跨实例的 Pub/Sub 送达由集成测试覆盖，亚秒级）、审计记录。
- 与设计的出入：无。实现中确认的细节——go-redis 重连后会通过 `ChannelWithSubscriptions` 投递新的 subscribe 确认，用 `CLIENT KILL TYPE pubsub` 在集成测试中验证了“重连即清空 L1”。

**Phase 3（已完成，tag `phase-3`）**
- 按 §11 实现：`internal/ratelimit`（`reserve.lua` / `settle.lua` + 公共函数，RPM/TPM/配额全过或全不过；欠账下限；Retry-After 公式；Redis 短路器；local/open/closed 降级；上游 Redis 令牌桶 + 本地信号量）、`internal/tokenize`（tiktoken o200k_base，离线编码表）、handler 接入（预扣、`x-ratelimit-*` 响应头、所有路径对账）。
- 实现中发现的问题见 §12（go-redis 的 `ContextTimeoutEnabled`、DeepSeek 模型名）。
- 验证：
  - 单元测试覆盖短路器（超时计为失败、只放行一个探测）、本地令牌桶、三种降级策略、响应头格式、§11.4 表中每条对账路径（含客户端在首 chunk 前/流中途断开）。
  - 集成测试（真实 Redis，注入时间）覆盖补充与容量上限、欠账下限与 Retry-After（40s / 70s 两个精确值）、request_too_large、全过或全不过（TPM 或配额拒绝时不消耗 RPM）、配额按实际累加、生产路径使用 Redis TIME。
  - **多实例准确性**：3 个 Limiter 各用独立的连接池，测试先断言三者的 `INFO server` 返回同一个 `run_id`（确认连的是同一个 Redis 服务器，测的确实是共享状态）。24 个并发 goroutine 在 3 秒内**共发起 32422 次请求，约为上界的 180 倍**（开启 `-race`），放行 179 次，理论上界 C + r·T = 120 + 20 × 3 = 180。上界与 90% 下界断言都通过。
  - `CLIENT PAUSE` 降级与恢复；上游并发等待 150ms 后 503、Retry-After 超过等待预算时立即失败。
  - compose 起栈后 `scripts/smoke.sh` 新增 RPM 打满后 429（响应头与 Retry-After）、配额先检查后扣减，全部通过；栈上 Redis 平均延迟约 0.5ms/次。
- 用真实 DeepSeek key 测量了 prompt 估算偏差，结果与结论见 §11.3。

**Phase 4（已完成，tag `phase-4`）**
- 按 §14 实现：`internal/resilience`（滑动窗口熔断器、full jitter、重试预算）、`internal/provider` 的 Key 池（SWRR + Redis 共享冷却，Pick 读本地视图、最多每秒同步一次）、`internal/router` 的编排器（能力匹配 → 熔断 → 选 key → 上游名额 → 调用 → 换 key / 重试 / fallback）、handler 改为调用编排器；Provider 接口改为每次调用传入上游 key。
- 编排器测试（两个 mockllm 作为主/备上游，运行时故障注入，熔断器与冷却的时钟注入）：
  - 主上游 50% 错误：400 个请求全部成功（183 个由 fallback 服务），主上游共收到 440 次请求 = 原始请求 × (1 + 10% 重试预算)；
  - 主上游 100% 错误：熔断打开后主上游请求数不再增长，半开只放一个探测，恢复后关闭；
  - 主上游 50% 挂起：TTFT 超时后直接 fallback，主上游收到的请求数等于原始请求数（超时不在同一目标重试）；
  - 一把 key 429：透明换 key，零重试预算下照样成功，被限流的 key 只被尝试一次；三把 key 全部 429：每个请求恰好 3 次上游请求（1 + 换 2 次）后 fallback；
  - 401 冷却 1h 到期后的探测失败对用户透明；能力：无目标支持 → 400，唯一支持的目标熔断 → 503 + Retry-After；
  - 每次失败的尝试先归还上游名额再进行下一次（acquire/release 严格交替），流在 Close 时归还。
- compose 增加 `mockllm-b`；`scripts/smoke.sh` 新增：主上游 100% 错误 → 200 且 `X-Gateway-Fallback: 1`；主备都失败 → 502；一把 key 429 → 由另一把 key 服务、不 fallback。实测 `X-Gateway-Attempts: mock/mock-1#m1:500,mock/mock-1#m0:500,mock-b/mock-1#b0:ok`（重试换了 key，再 fallback）。

**Phase 5（已完成，tag `phase-5`）**
- 指标：三类耗时分别分桶（处理开销下限 0.1ms、0.1~5ms 加密）；新增 `gateway_processing_seconds`（总耗时 − 上游耗时 − 容错等待）、`gateway_resilience_wait_seconds{kind=upstream_queue|retry_backoff}`、`llm_time_to_first_content_token_seconds`、`llm_requests_recovered_total{mechanism}`、余额与告警阈值 gauge（DeepSeek `/user/balance` 轮询，标签只含 key id）。上游名额只把**真正的等待**计为容错等待（无需等待时的 Redis 调用算处理开销）。
- 单元测试：上游 150ms × 2 次（第一次 500 后重试）+ 名额排队 100ms × 2 时，总耗时 0.505s、处理开销 4ms（`-race`），排队等待 0.2s 记为 1 个样本、退避记为 1 个样本、`recovered{retry}` = 1；首个正文 token 跳过角色 chunk 与两个推理 chunk。
- 规则：`deploy/prometheus/rules/`（19 条 SLO 记录与燃烧率规则、5 条容错与依赖告警），`make test-rules`（promtool check + test，4 个快/慢燃烧与 SLI 口径用例、7 个告警用例）全部通过；做过变异测试：把 429 放回分母后，“429 不进分母”用例失败（期望 91，得到 9）。
- Dashboard：`tools/dashgen` 生成 27 个面板（4 组），`make dashboards` 同时用 promtool 校验 30 个面板表达式的 PromQL；单元测试保证已提交的 JSON 与生成器一致。compose 起栈、跑完 smoke 后 `dashgen -check` 查询所有面板：豁免之外全部有数据（成本 ×2、缓存 ×2、余额 ×1 豁免）；Grafana 已加载 dashboard，Prometheus 加载 5 组 24 条规则、全部 health=ok。smoke 故意注入的“主备都失败”502 在低流量下触发了 `GatewayErrorBudgetBurnFast/Slow`，符合预期。
- 实现中发现的问题见 §12 第 6 条（Prometheus DNS 服务发现的刷新间隔）。

## 10. Phase 2 详细设计：多租户、认证与 Admin API（v0.3，已确认）

### 10.1 范围

| 做 | 不做（及原因） |
|---|---|
| PG 表 tenants / api_keys / quotas / usage_daily / audit_log，goose 迁移 + `gateway migrate` 子命令 | 多管理员账号、RBAC：本项目重点是高并发能力，管理面用静态 token + 审计日志，局限与升级路径见 §10.6 |
| API Key 认证中间件：L1 LRU + L2 Redis + PG，负缓存，Pub/Sub 失效 | `last_used_at` 实时更新：每个请求写一次 PG 是热点写，Phase 7 由计量数据推导 |
| `/v1/models` 与 chat 的模型权限检查 | 限流和配额的执行（Phase 3，本阶段只把限额读进授权快照） |
| 独立端口的 Admin API：租户、key、配额的增改查，用量查询，审计查询 | 硬删除 key：只能禁用，保证审计和用量数据的外键完整 |
| testcontainers 集成测试 | — |

### 10.2 API Key 格式与存储

- 格式：`sk-gw-` + base62(32 字节 `crypto/rand`)，随机部分**左补零到固定 43 位**（`⌈256 / log₂62⌉ = 43`），总长 49。固定长度让格式校验很简单：前缀、长度、字符集任一不对直接 401，**不查任何缓存和数据库**。
- 存储：`key_hash = SHA-256(完整明文)`（BYTEA，唯一索引）；`key_prefix = "sk-gw-" + 随机部分前 8 位`，用于在后台和日志里识别是哪个 key（展示为 `sk-gw-AbCd1234…`）。前 8 位约公开 48 bit，剩余约 208 bit 仍远超暴力破解范围。
- 明文只在创建接口的响应里出现一次（响应带 `Cache-Control: no-store`），不写日志、不进审计记录（审计里只记 prefix）。
- **为什么用 SHA-256 而不用 bcrypt / argon2**：
  1. **威胁模型不同**：慢哈希是为了对抗**低熵密码**的离线字典攻击——人设的密码可能只有 30~40 bit 熵，每次猜测变慢 10⁵ 倍就有意义。我们的 key 是 256 bit 随机数，即使拿到哈希，暴力枚举 2²⁵⁶ 也不可行，加慢没有任何收益。
  2. **无法按哈希查找**：bcrypt 每条记录有随机盐，同一明文每次哈希结果不同，无法 `WHERE key_hash = $1` 走索引，只能在 token 里额外编码 key ID 再逐条验证。
  3. **延迟**：bcrypt cost=10 约 50ms CPU。即使有缓存，每次缓存未命中和每个无效 key 都要付这个代价，而且无效 key 恰恰是攻击者可以任意制造的——慢哈希会成为放大 DoS 的工具。
  4. bcrypt 只处理前 72 字节输入（本例 49 字节不受影响，但这是常见坑）。
  - 可选加固：用 HMAC-SHA256(服务端 pepper, key) 代替裸 SHA-256，数据库单独泄露时连“验证某个 key 是否有效”都做不到。本项目不做，因为 256 bit 熵已经足够，pepper 还会带来轮换问题。
- 按哈希查索引的时序侧信道不构成威胁：攻击者即使能逐字节推断出哈希值，也无法从哈希反推出明文。

### 10.3 认证流程与两级缓存

```
Authorization: Bearer sk-gw-...
   │ 缺失 ─────────────────────────────────────────────▶ 401 missing_api_key
   │ 格式不对（前缀/长度/字符集）─────────────────────────▶ 401 invalid_api_key（不查缓存/DB）
   ▼ h = SHA-256(key)
 L1  进程内 LRU   正向 TTL 30s / 负向 TTL 10s（两个独立 LRU，容量可配）
   ▼ miss
 L2  Redis  {prefix}auth:{h}   正向 TTL 5min / 负向 TTL 10s（值为 "-"）
   ▼ miss（singleflight：同一个 h 的并发未命中只查一次 PG）
 L3  PG     api_keys JOIN tenants LEFT JOIN quotas WHERE key_hash = h
   ▼
 授权快照 Principal → 校验状态 → 放入 ctx
```

- **缓存的是“授权快照”**：key_id、key_prefix、tenant_id、tenant_name、allowed_models、rpm/tpm、日/月配额、key 状态、租户状态、expires_at。状态检查在**取出快照之后**做，而不是把禁用的 key 当成“不存在”：这样禁用、过期、租户停用能返回准确的错误码，过期时间也能精确到秒，不受缓存 TTL 影响。
- **负缓存 10s**（L1 和 L2 都有）：防止拿随机 key 打穿数据库，L2 的负缓存让多个实例共享。10s 而不是更长，是因为负缓存只防洪峰，不需要长期记住。新建的 key 不会被负缓存误伤，因为没人能提前猜到它。
- **Redis 不可用**：跳过 L2，直接走 PG（认证的数据源是 PG，不存在 fail-open 问题）。**PG 也不可用**：L1 命中的请求照常通过，未命中的返回 503。
- **singleflight**：热门 key 的 L1 同时过期时，同一实例上的并发请求只会产生一次 L2/PG 查询。

**失效顺序**（禁用 key、修改限额/模型权限、停用租户时）：

1. **先改 PG**（与审计记录在同一事务内，见 §10.5），提交；
2. **再删 Redis** `auth:{h}`；
3. **再 PUBLISH** `{prefix}auth:invalidate`，各实例收到后删 L1。

顺序的理由：每一步执行时，它的下一级必须已经是新值。如果先删缓存再改 PG，删除和提交之间的请求会把旧值重新填回缓存；如果先 PUBLISH 再删 Redis，实例清掉 L1 后可能立刻从 Redis 读回旧值。

仍然存在一个经典的缓存旁路（cache-aside）竞态：某个实例在步骤 1 **之前**从 PG 读到旧值，在步骤 2 **之后**才写入 Redis，结果旧值在 L2 留存最多 5 分钟，还可能被其他实例读进 L1。对策是**延迟双删**：

4. 步骤 3 之后**约 1s**，**异步**（后台 goroutine，不阻塞 Admin 响应）再删一次 Redis，**删除后再发一次 Pub/Sub**——第二次广播是必要的：竞态期间可能已有实例把旧值读进了 L1，只删 Redis 清不掉它们。1s 远大于一次 PG 查询加一次 Redis 写入的耗时（毫秒级），足以覆盖竞态窗口。

**生效延迟（写入文档和 README）**：
- 正常情况：亚秒级（PUBLISH 到达即生效）。
- **Pub/Sub 不保证送达**（实例与 Redis 断线期间的消息直接丢失，没有重放）：此时该实例的 L1 继续使用旧快照直到过期，**最坏生效延迟 = L1 TTL = 30s**。
- 步骤 2 删除 Redis 失败（同步重试 3 次仍失败）：PG 已提交，不回滚。Admin 响应里返回 `"cache_invalidation": "degraded"` 并计数告警，同时交给**后台重试**（指数退避 1s→30s，成功后补发一次 Pub/Sub）。后台重试最多持续一个 L2 TTL（5min）——超过之后旧条目已自然过期，再删没有意义。因此即使 Redis 持续不可用，最坏生效延迟也是 L2 TTL = 5min。
- 后台任务（延迟双删、失败重试）在优雅关闭时等待完成或随关闭超时取消；进程崩溃时丢失的任务由 TTL 兜底。
- 实例重连 Redis 后主动清空整个 L1：把“断线丢消息”的最坏情况从 30s 缩短为重连耗时，代价只是一次缓存回源。

**租户停用**：同一事务内更新租户状态，然后查出该租户所有 key 的哈希，pipeline 批量删除 Redis 中的条目，再广播一条 `tenant:<id>` 消息，各实例遍历 L1 删除该租户的条目（O(L1 大小)，停用租户是低频操作，可以接受）。

### 10.4 状态码与模型权限

| 情况 | 状态码 | code |
|---|---|---|
| 没有 Authorization 头 / 不是 Bearer | 401 | `missing_api_key` |
| 格式不对或查不到 | 401 | `invalid_api_key` |
| key 被禁用 | 401 | `api_key_disabled` |
| key 已过期 | 401 | `api_key_expired` |
| 租户被停用（其下所有 key 失效） | 401 | `tenant_disabled` |
| 别名存在但不在 key 的 allowed_models 中 | 403 | `model_not_allowed` |
| 别名不存在 | 404 | `model_not_found`（Phase 1 已有） |

- 禁用、过期、租户停用都用 401 而不是 403：从调用方看，这把 key **已经不是有效凭证**，正确的处理是换 key，而不是申请权限。
- **为什么可以区分具体原因（`api_key_disabled` / `api_key_expired` / `tenant_disabled`）而不统一成 `invalid_api_key`**：key 是 256 位随机串，无法枚举，攻击者不可能靠试探拿到“某个 key 被禁用了”这种回应——能看到具体原因的人本来就持有这个 key，所以不泄露额外信息；同时合法用户可以自己判断是该找管理员续期、还是该换 key，减少排查成本。（对比：用户名 + 密码登录统一返回“用户名或密码错误”，是因为用户名可以枚举。）
- 403 仅用于“凭证有效、但无权使用这个资源”。403 和 404 的区别会让持有有效 key 的调用方知道某个别名存在；企业内网可以接受。如需隐藏，可以统一返回 404（一行配置），默认不开启。
- `allowed_models` 是逻辑别名列表；空数组表示无任何权限（显式授权，默认拒绝）。
- `["*"]` 表示**当前和将来的全部别名**：之后在配置里新增的模型别名会自动对这个 key 开放，不需要逐个修改 key。这是有意的取舍——适合内部平台型的 key；需要严格控制成本的 key 应该列出具体别名，新增昂贵模型时不会被自动放开。授权列表中的别名不要求当前存在（允许先授权、后上线模型）。
- `/v1/models` 返回 `allowed_models ∩ 当前可用的别名`。

### 10.5 Admin API

**监听与认证**
- 独立的 `http.Server`，配置 `admin.addr` 默认 `127.0.0.1:8081`。与业务端口共享优雅关闭流程。
- Docker 中的注意点：容器内如果绑定 `127.0.0.1`，宿主机通过端口映射也访问不到（容器的 loopback 不是宿主机的 loopback）。因此 compose 中容器内设 `GATEWAY_ADMIN__ADDR=:8081`，端口映射写成 `127.0.0.1:8081:8081`，**只在宿主机的 loopback 上暴露**。
- **端口隔离只是额外的一层，真正的防线是 token**：compose 网络内的其他容器（mockllm、prometheus 等）仍然能直接访问 `gateway:8081`。端口隔离减少的是暴露面（不会被宿主机所在网络扫描到），而不是访问控制；任何能到达 8081 的进程都必须持有 admin token 才能操作。
- `admin.token` 由配置注入（`${ADMIN_TOKEN}`）。**未配置时不启动 Admin 监听**（fail-safe），长度不足 32 字符时拒绝启动。
- 比较：两边各取 SHA-256 后用 `crypto/subtle.ConstantTimeCompare` 比较。先哈希是因为 `ConstantTimeCompare` 在两边长度不同时会立即返回，泄露 token 长度。
- `Authorization: Bearer <admin token>`；失败返回 401，并计数 `gateway_admin_auth_failures_total`。

**接口**

| 方法 | 路径 | 说明 | 审计 action |
|---|---|---|---|
| POST | `/admin/tenants` | 创建租户 | `tenant.create` |
| GET | `/admin/tenants` | 列表 | — |
| PATCH | `/admin/tenants/{id}` | 修改状态（active/disabled）、名称 | `tenant.update` |
| POST | `/admin/keys` | 创建 key，**唯一一次返回明文** | `key.create` |
| GET | `/admin/keys?tenant_id=` | 列表（只有 prefix） | — |
| GET | `/admin/keys/{id}` | 详情 | — |
| PATCH | `/admin/keys/{id}` | 修改 name / allowed_models / rpm / tpm / status / expires_at | `key.update` |
| PUT | `/admin/keys/{id}/quota` | 设置日/月 token 配额 | `key.quota.update` |
| GET | `/admin/usage?tenant_id=&key_id=&from=&to=` | 查 `usage_daily`（Phase 7 之前为空） | — |
| GET | `/admin/audit?actor=&target_id=&action=&before_id=&limit=` | 查审计日志（按 id 倒序做游标分页） | — |

错误格式沿用 OpenAI error schema。PATCH 使用 JSON merge 语义（只改出现的字段）。

**审计日志**

- 所有写操作必须带 `X-Admin-Actor`（`^[A-Za-z0-9._@-]{1,64}$`），缺失或不合法返回 400，**不执行修改**。读操作不要求、不审计。
- **审计与业务修改在同一个 PG 事务里**：
  ```
  BEGIN
    SELECT ... FROM api_keys WHERE id = $1 FOR UPDATE      -- 修改前的值（行锁）
    UPDATE api_keys SET ... RETURNING ...                  -- 修改后的值
    INSERT INTO audit_log (actor, action, target, before, after, request_id, ...)
  COMMIT
  → 然后按 §10.3 的顺序失效缓存
  ```
  - 为什么必须在同一个事务：分两步写时，业务提交后审计写失败，会留下**无人知晓的修改**；先写审计、业务回滚，会留下**虚假的修改记录**。同一事务保证“有修改 ⇔ 有记录”。
  - 为什么用 `FOR UPDATE`：两个管理员并发修改同一个 key 时，每条审计记录的 before 都是被它覆盖的那个值，before/after 能首尾相连地串起完整历史——这是基于审计记录做回滚的前提。
- **只允许追加**：`BEFORE UPDATE OR DELETE` 行级触发器 + `BEFORE TRUNCATE` 语句级触发器（TRUNCATE 不触发行级触发器，必须单独加），都直接抛异常，有集成测试覆盖。触发器对表的 owner 同样生效。
- **触发器的定位：防误操作，不防恶意 DBA**。拥有 owner 或超级用户权限的人可以 `ALTER TABLE ... DISABLE TRIGGER`、`DROP TRIGGER`，或者直接改数据文件。真正防篡改需要（只写文档，不实现）：
  1. **角色拆分**：迁移用 owner 角色；网关运行时角色对 audit_log 只有 `INSERT, SELECT`；DBA 账号与应用运维账号分离。
  2. **外部只追加存储**：审计记录异步复制到写入后不可修改的存储（如开启 Object Lock 的 S3、独立的日志系统），或对记录做哈希链（每条记录包含上一条的哈希），篡改任何一条都能被发现。
- 审计记录内容：`actor`、`action`、`target_type`、`target_id`、`before`/`after`（JSONB，敏感字段只记 prefix）、`request_id`（与访问日志关联）、`remote_addr`、`at`。
- **价值**（面试时讲三层）：
  1. **为什么需要**：可追溯（谁在何时把哪个 key 的 TPM 从 X 改成了 Y）、可回滚（before 就是回滚的目标值）、合规（权限和额度变更留痕）。
  2. **为什么和业务修改同一事务**：见上。
  3. **局限与升级路径**：见 §10.6。

### 10.6 已知局限：actor 是调用方自报的

- `X-Admin-Actor` **不经过验证**：任何持有 admin token 的人都可以填写任意名字。审计日志能回答“以谁的名义做了什么”，但**不能防抵赖**。适合内部可信环境（少数运维、token 走密钥管理系统分发）。
- 表结构已经为升级预留：`audit_log.actor` 之外还有 `actor_verified BOOLEAN`，当前恒为 false。
- 升级路径：
  1. **每人一个 token**：新增 `admin_tokens(id, actor, token_hash, created_at, revoked_at)`，actor 由 token 推导，`actor_verified = true`，不再读请求头。改动只在 Admin 认证中间件，审计写入逻辑不变。
  2. **接入 SSO**：Admin API 前面放 oauth2-proxy 之类的身份代理，由它注入经过验证的身份头，网关只信任来自代理的请求（mTLS 或网络隔离）。
  3. 需要防篡改时：审计日志异步复制到只追加的外部存储（如开启对象锁的 S3），或者对记录做哈希链。

### 10.7 迁移

- 工具：**goose v3**。选它而不是 golang-migrate 的理由：up/down 写在同一个 `.sql` 文件里（`-- +goose Up` / `-- +goose Down`），评审时一目了然；Provider API 原生支持 `embed.FS` 和 Postgres advisory lock（多个进程同时迁移时只有一个在执行）；通过 pgx 的 `database/sql` 驱动连接，不需要 CGO。
- 文件：`migrations/00001_init.sql`（tenants、api_keys、quotas、usage_daily、audit_log 及触发器），`migrations/embed.go` 中 `//go:embed *.sql` 打包进二进制。后续阶段各自追加迁移文件（Phase 7 的 processed_events、batches；单价不入库，见 §16.13）。
- 子命令：`gateway [-config path] migrate up|down|status`；不带子命令时等同于 `serve`。
- compose：`migrate` 是一次性容器（同一个镜像，`command: [migrate, up]`），`gateway` 依赖它 `condition: service_completed_successfully`。**网关启动时不自动迁移**：多实例同时启动时会并发迁移；而且回滚网关版本时，不应该让旧二进制碰新 schema。
- 从本阶段起，PG 和 Redis 是网关运行的必需组件，移入默认 profile：默认 = gateway + mockllm + postgres + redis-stack + migrate。不提供“关闭认证”的模式（这种开关很容易被误开到生产上）。基准压测用 L1 命中的 key，认证开销本身也计入网关开销。

### 10.8 测试

- **单元测试**（不需要 Docker）：key 生成与格式校验、Authenticator 的分层查找逻辑（PG 和 Redis 通过接口注入 fake）、状态码映射、admin token 常量时间比较、actor 校验。涉及 Redis 真实行为的部分（TTL、Pub/Sub 送达与断线）不用 miniredis 模拟，统一放到集成测试里用真实 Redis 测。
- **集成测试**（testcontainers）：文件带 `//go:build integration` 构建标签。`make test` / `make test-race` 只跑单元测试，不需要 Docker；`make test-integration` 加 `-tags integration -p 2` 运行（`-p 2` 限制同时运行的测试进程数，也就限制了同时存在的 PG/Redis 容器套数，适配 7GB 内存的开发机）。
  - 每个需要容器的包（`internal/store`、`internal/auth`、`internal/admin`）在自己的 `TestMain` 里启动**一套** PG + Redis，供包内所有测试共用。Go 的每个包是独立的测试进程，无法跨包共享容器，所以按包共享；容器启动逻辑放在 `internal/testinfra`。
  - **PG 隔离：每个测试一个独立 schema**（`CREATE SCHEMA t_<随机>`，在连接参数里设置 `search_path`，在该 schema 中执行全部迁移，`t.Cleanup` 时 `DROP SCHEMA ... CASCADE`）。不用“事务回滚”的原因：被测代码本身会开启并提交事务（审计必须和业务同事务提交），外层包一个永不提交的事务会改变被测行为，也测不到提交后的失效逻辑。
  - **Redis 隔离**：所有 Redis key **和 Pub/Sub 频道名**都带可配置前缀（`redis.key_prefix`，生产环境用于多个环境共用一个 Redis），每个测试使用随机前缀。频道名也必须带前缀：Pub/Sub 不按 DB 隔离、对整个 Redis 实例广播，不带前缀时并行测试会收到彼此的失效消息，出现偶发的假通过或假失败。
  - 关键用例：迁移 up/down/up 可重复执行；审计表的 UPDATE/DELETE/TRUNCATE 被拒绝；修改 key 后审计 before/after 正确；业务失败时审计也不写入；禁用 key 后另一个 Authenticator 实例（模拟另一个网关实例）在 Pub/Sub 送达后立即失效；Pub/Sub 断开时 L1 TTL 到期后失效；租户停用后其下所有 key 返回 401 `tenant_disabled`；负缓存期间 PG 查询次数不增加。

### 10.9 新增配置与指标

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
  token: ${ADMIN_TOKEN:-}          # 为空则不启动 Admin API
```

新增指标：`gateway_auth_requests_total{result=ok|missing|invalid|disabled|expired|tenant_disabled|forbidden_model}`、`gateway_auth_cache_lookups_total{layer=l1|l2|db, result=hit|miss|negative}`、`gateway_admin_auth_failures_total`、`gateway_auth_invalidations_total{source=pubsub|reconnect_flush}`。

访问日志增加 `tenant_id`、`key_prefix` 字段：认证中间件在 RequestID 中间件创建的“请求级日志字段容器”里写入这两个值，访问日志在请求结束时读取（访问日志中间件在认证之外层，直接从 ctx 读不到认证结果）。

### 10.10 交付与验证

- 代码：`internal/store`（pgxpool、repository、事务 + 审计）、`internal/auth`（key 生成、Authenticator、缓存、失效订阅）、`internal/admin`（handler、token/actor 中间件）、`migrations/`、`cmd/gateway` 增加 migrate 子命令和第二个监听。
- `scripts/smoke.sh` 改为先通过 Admin API 创建租户和 key，再用这个 key 跑原来的检查，并新增：无 key 401、禁用后 401（测量生效时间）、模型无权限 403、`/v1/models` 过滤。
- 提交：Phase 2 一个提交 + tag `phase-2`。

## 11. Phase 3 详细设计：分布式限流、配额与上游保护（v0.4，已确认）

### 11.1 范围与请求链路中的位置

```
auth → 解析 body → 模型权限
     → （Phase 6 缓存：命中时只做一次 RPM 检查后直接返回）
     → 估算 tokens → [RPM + TPM 预扣 + 日/月配额检查]（一个 Lua 脚本，全过或全不过）
     → [上游 RPM/TPM 令牌桶（Redis）] → [上游并发信号量（本地）]
     → 调用上游
     → defer: 对账（所有路径都执行，§11.4）
```

- **RPM、TPM、配额在同一个 Lua 脚本里检查，任何一项不通过就全部不扣，被拒绝的请求不消耗 RPM**。理由：
  1. **避免连锁拒绝**：如果 TPM 拒绝时 RPM 已经扣了，客户端按 Retry-After 重试，每次重试又消耗一个 RPM，TPM 恢复时 RPM 可能已经被这些重试耗尽，出现“因为被拒绝而继续被拒绝”。
  2. **Retry-After 准确**：只有真正放行的请求才改变状态，客户端按 Retry-After 等待后重试时，状态与计算 Retry-After 时一致。
  3. 被拒绝的请求单独用 `llm_ratelimit_rejections_total{dimension}` 统计。被拒绝请求本身的开销（一次 Lua 调用）很小；纯粹的请求洪泛属于连接层防护（LB、连接数限制）的职责。
- 合并检查需要先解析 body（要知道 TPM 预扣量），所以检查点在解析之后；解析 + 认证（L1 命中）的开销是微秒级，可以接受。
- **缓存命中的请求**（Phase 6）不经过上面的合并脚本（不花上游 token，不扣 TPM 和配额），但会单独做一次只检查 RPM 的扣减——否则命中缓存的请求完全不受限流约束。
- `/v1/models` 不计入 RPM：它只读 L1 缓存，开销可以忽略，计入反而会让客户端的模型列表刷新挤占对话请求的额度。

### 11.2 算法对比与选择

| 算法 | 状态 | 任意 60s 窗口内最多放行 | 加权（一次扣 N）与退还 | 问题 |
|---|---|---|---|---|
| 固定窗口计数 | 1 个计数器 | **2L**，且集中在窗口边界前后的极短时间内 | 加权容易（INCRBY），退还可以但可能退到错误的窗口 | 边界突刺：59.9s 放 L 个、60.1s 再放 L 个 |
| 滑动窗口日志 | 每个请求一条记录（ZSET） | **L**（精确） | 加权需要逐条求和，O(n)；退还要定位到原来那条记录 | 内存 O(L)；TPM 下 L 是几十万 token，不可行 |
| 滑动窗口计数 | 2 个计数器 | 约 L（假设上一窗口内均匀分布的近似） | 加权容易；退还可能跨窗口，近似误差叠加 | 近似；突发流量下误差大 |
| **令牌桶** | 余额 + 时间戳 | **C + r·60s**（C 为桶容量 burst，r 为补充速率） | 预扣、退还、欠账都只是对余额的加减法 | 只控制长期平均速率 + 突发上限，不保证任意滚动窗口内 ≤ L |

**选择令牌桶**：TPM 的核心操作是“按估算预扣、事后多退少补”，令牌桶的状态就是一个余额，退还和欠账都是加减法；其余算法要么做不到加权退还，要么内存不可接受。

**burst（桶容量 C）的语义与取值**：
- 令牌桶里的“60 RPM”含义是**长期平均速率** r = 60/分钟，C 决定**闲置之后能瞬间用掉多少**。两个参数控制两件不同的事，而固定窗口把它们混在一起。
- C = L（`burst_ratio = 1.0`，默认）：闲置一分钟后可以立刻发 L 个请求，符合用户对“每分钟 L 个”的直觉；代价是任意滚动 60s 内最多 2L（满桶 L + 补充 L），与固定窗口相同，但不会集中在一个瞬间。
- C = 0.1L：流量更平滑，任意 60s 内最多 1.1L；但对 TPM 来说，**单个请求的预扣量超过 C 就永远无法通过**，大请求会被误伤。
- 因此按维度配置：`rpm_burst_ratio`、`tpm_burst_ratio`，默认都是 1.0。TPM 保持 1.0 意味着“单请求不超过 TPM 限额”这一条与 OpenAI 的语义一致。C = max(1, ⌈L × ratio⌉)。
- 预扣量大于 C 的请求直接返回 429 `request_too_large`，**不带 Retry-After**（等多久都不会通过）。message 写明**本次预扣量（prompt 估算 + 输出上限）、桶容量**，并提示调小 `max_tokens`，例如：`Request needs 9120 tokens (prompt ~1120 + max_tokens 8000) but the TPM bucket holds at most 8000. Reduce max_tokens.`

### 11.3 TPM 预扣

- 预扣量 = 估算的 prompt tokens + 输出上限。
  - 输出上限：请求带了 `max_tokens` / `max_completion_tokens` 时取它（不超过模型的最大输出）；**没带时取 `min(模型 max_output_tokens, ratelimit.default_max_tokens)`**。不按模型上限预扣，是因为很多客户端从不传 max_tokens，按上限（可能 8k~32k）预扣会让 TPM 利用率极低；默认值是精度和利用率之间的取舍，对账会修正误差。
- prompt 估算：`tiktoken-go`（o200k_base 编码）+ 每条消息的固定开销（与 OpenAI cookbook 的计算方式一致）。用离线 BPE 加载器把编码表 embed 进二进制——distroless 容器运行时不能、也不应该去下载编码表。
- **DeepSeek 用自己的分词器，tiktoken 的估算对它有系统误差**（中文文本尤其明显）。估算只用于预扣，**以对账时上游返回的真实 usage 为准**。

**实测（2026-10-22，`tools/tokencheck`，18 条单轮样本，DeepSeek 返回的 prompt_tokens）**：最初用旧名称 `deepseek-chat` 测量；改用官方当前名称 `deepseek-flash`（思考模式关闭）重跑后，18 条样本的 prompt_tokens **逐条完全相同**，响应中的版本为 `deepseek-flash`（system_fingerprint `e72d3c7f663d3e1383b00b3884cb4501`），说明两个名称当时指向同一个后端。思考模式开启时的差异见 §13.1。

| 语言 | 样本数 | 估算/实际 均值（范围） | 拟合 实际 ≈ a × 估算 + b | R² |
|---|---:|---|---|---:|
| 英文 | 6 | 1.169（1.018 ~ 1.600） | a = 1.016，b = −3.7 | 0.9999 |
| 中文 | 7 | 1.363（1.149 ~ 1.600） | a = 0.873，b = −4.9 | 0.989 |
| 中英混合 | 2 | 1.149 | （样本太少，不解读） | — |
| 代码 | 3 | 1.025（0.974 ~ 1.118） | （样本太少，不解读） | — |
| 全部 | 18 | 1.218（0.974 ~ 1.600） | a = 0.919，b = −2.0 | 0.967 |

- **a（分词差异）**：英文 a ≈ 1.02，两个分词器几乎一致；中文 a ≈ 0.87，DeepSeek 的分词器对中文更省，同样的中文文本比 o200k 少约 13% 的 token。
- **b（模板开销）**：英文、中文的 b 都是**负数**（−3.7、−4.9），即估算公式里的固定开销（回复引导 3 + 每条消息 3 + 角色 1 = 7）比 DeepSeek 实际的模板开销**多**。换算到内容 token：英文 实际 ≈ 1.016 × 内容 + 3.4，单条 “Hello”、“你好” 的实际值都是 5（内容 1 + 开销 4），DeepSeek 单条消息的模板开销约 4 个 token。
- **结论：不在预扣公式里增加固定开销**（思考模式除外的情况见 §13.1，结论相同）。b 为负说明现有公式已经高估，而不是低估；误差方向是“多预扣、事后退还”，是安全的方向。也不为 DeepSeek 下调公式：典型请求（prompt 100 + 输出上限 1024）中，prompt 部分的高估约 3 ~ 30 个 token，不到预扣总量的 3%，而预扣量主要由输出上限决定；引入按 provider 的校准系数带来的配置复杂度不值得。
- 局限：样本都是单轮单条消息，多轮对话的每条消息开销没有单独测量；混合和代码样本太少，拟合结果不解读。原始报告由 `tools/tokencheck` 生成，重新测量只需运行该工具。

### 11.4 对账：覆盖所有路径

对账（settle）在 handler 中用 `defer` 注册，`sync.Once` 保证只执行一次。规则：

| 路径 | 用于对账的实际用量 |
|---|---|
| 正常完成，有上游 usage | `prompt_tokens + completion_tokens` |
| 正常完成但上游没返回 usage | 保持预扣量不变（保守） |
| **上游生成前出错**：非 2xx、连接失败、上游限流/并发等待超时（503） | **0，全额退还** |
| **首个 chunk 之前客户端断开、TTFT 超时** | **保留 prompt 估算量，只退还输出上限部分**：请求已经发到上游，上游可能已经处理（并计费）了 prompt |
| **流中途断开**（客户端断开或上游出错），已收到 usage chunk | 用 usage |
| 流中途断开，没有 usage | `估算 prompt + 已转发的内容 chunk 数`（主流上游一个内容 chunk 约等于一个 token） |

- **独立 context**：客户端断开时请求 context 已经取消，用它调用 Redis 必然失败，退款就丢了。对账使用 `context.WithoutCancel(ctx)` 加 1s 短超时（`ratelimit.settle_timeout`）。
- 退款时余额不超过 C；超额时允许欠账，余额下限为 `-max_debt`（默认 `max_debt = C`，即 `max_debt_ratio = 1.0`）。被下限截掉的部分只影响限速惩罚，配额计数按实际用量完整累加。
- 对账写 Redis 失败：只记日志和指标，不重试。少退的令牌会随时间自然补充，不会永久损失。
- 上游侧的令牌桶（§11.7）用同样的规则对账。

### 11.5 日/月配额：先检查，事后按实际扣

- **检查**：在 TPM 预扣的同一个脚本里，读取 `quota:{key_id}:d:YYYYMMDD` 和 `quota:{key_id}:m:YYYYMM`，已用量 ≥ 限额时拒绝（429，`insufficient_quota`）；**不预扣**。
- **扣减**：对账时按实际用量 `INCRBY` 两个计数器（与 TPM 退还在同一个脚本里）。
- **扣减写入失败时不重试**（与 TPM 退还一样，只记日志和指标）：Redis 中的配额计数可能**偏低**，即配额执行偏松。**准确用量以 PG 为准**（§11.6 的“执行与计账”）。
- 周期按 UTC 划分，key 名由网关根据本机时间计算（Redis Lua 没有日期函数）；只有跨零点前后几秒、且实例间时钟有偏差时才会记错周期，可以忽略。TTL = 周期结束后再留 1 天。
- **超额上限**：配额只在请求开始时检查，同一个 key 的多个并发请求可以在“已用量 < 限额”时同时通过，各自把用量加上去。因此**最大超额 = 该 key 的并发请求数 × 单请求最大用量**（单请求最大用量 = prompt + 输出上限）。对企业内部配额来说这个上限可以接受；需要精确时只能预扣。
- **崩溃时的行为差异**（选择“事后扣”而非“预扣”的原因）：
  - 事后扣：网关在上游返回后、扣减前崩溃，这次用量**不计入配额**（少计，最多是崩溃瞬间进行中的那些请求）。偏向用户。
  - 预扣：崩溃时预扣**永远不会被对账**，用户的配额被凭空占用，直到周期结束（一个月！）都无法恢复。TPM 桶会随时间补充、能自愈，配额计数器不会。
  - 两种情况下真实花费都以 Phase 7 的计量数据和上游账单为准；配额是“刹车”，不是账本。
- Redis 数据丢失（无持久化重启）会把配额计数清零。建议开启 AOF（everysec）。
- **后续改进（Phase 7 之后）**：计数器不存在或 Redis 恢复后，从 `usage_daily` 重建当天和当月的配额计数，消除重启、故障和写入失败带来的偏低。

### 11.6 Redis 故障与降级

- 每次 Redis 调用超时 **50ms**（`redis.op_timeout`，已有配置）。
- **Redis 短路器**：连续失败 5 次后**短路 5s**——这段时间内不再调用 Redis，直接走降级逻辑，避免每个请求都白等 50ms。
  - **调用超时计为失败**（Redis 卡住比直接拒绝连接更常见，也更伤延迟）；`redis.Nil` 这类业务结果不算失败。
  - 冷却结束后进入半开状态，**只放行一个探测请求**，其余请求在探测返回之前继续走降级逻辑；探测成功则恢复，失败则再短路 5s。这是一个简单的“连续失败计数”短路器；Phase 4 实现的是针对上游、基于滑动窗口失败率的熔断器，两者需求不同（Redis 故障通常是全有或全无，连续失败足以判断）。
- 降级策略（`ratelimit.on_redis_error`）：
  - `local`（默认，RPM/TPM）：进程内令牌桶，每实例限额 = L / N，N 为配置的 `ratelimit.instances`，偏差分析见 §5.1。
  - `open` / `closed`：放行 / 返回 503。
- 配额（`ratelimit.quota_on_redis_error`）：**默认 `open`**。理由：closed 会让 Redis 成为整个网关的单点；而 open 期间花费仍然受本地 TPM 桶约束，**每个 key 的超额上限 = TPM × 故障持续分钟数**，是有界的。需要严格计费的部署可以改成 closed。
- **区分“执行”和“计账”**：
  - **执行**（Redis 中的配额计数）：决定这个请求能不能放行，是“刹车”。Redis 故障、写入失败时会放宽，可能让用户多用一些。
  - **计账**（Phase 7：每个请求的 usage event → Kafka → metering → PG `usage_daily`）：记录实际用了多少，是“账本”。它不经过 Redis，Redis 故障期间的用量仍然完整写入 PG，**账单是准确的**。
  - 所以“配额执行放宽”的影响是“可能多用”，而不是“多用了却查不到”；放宽的部分事后可以从 PG 精确算出。
- 指标：
  - `gateway_redis_op_duration_seconds{op}`：直方图，桶 0.5ms ~ 100ms，用来观察 50ms 超时是否合理（P99 接近 50ms 时说明超时设得太紧或 Redis 过载）。
  - `llm_ratelimit_degraded`：gauge，处于降级模式时为 1（Phase 1 已注册）。
  - `gateway_redis_breaker_state`：gauge，0=closed，1=open。
  - `llm_ratelimit_rejections_total{dimension=rpm|tpm|request_too_large|quota_daily|quota_monthly|upstream}`。

### 11.7 上游保护

- **上游速率（RPM/TPM）放 Redis**：每个上游 key 两个令牌桶 `up:{provider:upkey_id}:rpm` / `:tpm`，限额来自配置（上游官方给这个 key 的额度），多实例共享，与用户侧使用同一套 Lua 脚本和对账规则。桶空时，如果 Retry-After 不超过剩余等待预算就等待，否则返回 503（Phase 4 会先尝试 Key 池里的其他 key）。
- **上游并发限制用本地信号量**：每实例许可数 = ⌈max_concurrency / N⌉。
- **为什么不做分布式信号量**：
  1. **热路径开销**：每次上游调用都要多两次 Redis 往返（获取、释放）。
  2. **许可泄漏**：实例崩溃时它持有的许可永远不会释放，只能靠租约 TTL 回收；而流式请求可能持续几分钟，租约必须定期续期（心跳），TTL 的选择是“泄漏时长”和“续期开销”之间的两难。
  3. **故障耦合**：Redis 不可用时，分布式信号量要么阻塞全部上游调用，要么退化成本地信号量——那不如一开始就用本地的。
  4. **够用**：并发限制是保护性的，近似即可；万一超了，上游会返回 429，由 Key 池冷却兜底。
  - 代价：负载不均时某个实例的许可用满、其他实例空闲，实际总并发低于配置值（偏保守）；只要 N ≥ 实际实例数，就不会超过上限。
- **打满时最多等待 2s**（`upstream.acquire_timeout`，且不超过请求剩余的超时预算），超时返回 **503** `upstream_capacity_exhausted` + `Retry-After: 1`，**而不是 429**：429 的语义是“你（这个 key）超过了你的限额”，而这里是网关/上游的容量不足，调用方没有做错任何事；返回 429 会让客户端误以为自己需要降速，也会污染用户侧的限流指标。
- 等待用于吸收短暂尖峰；不无限等待，是为了不让请求在网关里堆积（每个等待的请求都占着一个连接和一个 goroutine）。

### 11.8 响应头

所有 chat 响应（成功和 429）都带 OpenAI 格式的两组响应头：

```
x-ratelimit-limit-requests: 60          x-ratelimit-limit-tokens: 150000
x-ratelimit-remaining-requests: 59      x-ratelimit-remaining-tokens: 149000
x-ratelimit-reset-requests: 1s          x-ratelimit-reset-tokens: 400ms
Retry-After: 2                          （仅 429 / 503）
```

- remaining = 本次扣减后余额的下取整，欠账时为 0；reset = 桶补满所需时间 `(C − 余额) / r`，格式与 OpenAI 相同（`1s`、`6m0s`、`20ms`）。
- Retry-After 为整数秒，向上取整：`ceil((cost − 余额) / r)`，余额为负时即“(欠账额 + 本次 cost) ÷ 补充速率”。
- 流式请求在首个 chunk 提交时一并写出这些头（预扣在调用上游之前就完成了）。
- 被拒绝时两组都反映**未扣减**的状态（被拒绝的请求不改变任何状态）。

### 11.9 Lua 脚本

- `token_bucket.lua`（单桶：上游 RPM/TPM、Phase 6 缓存命中时的 RPM）：KEYS = [桶]；ARGV = [速率(每毫秒), 容量, cost, now_ms]。
- `reserve.lua`（RPM + TPM + 配额检查）：KEYS = [RPM 桶, TPM 桶, 日计数器, 月计数器]；ARGV = [两个桶的速率与容量, TPM cost, 日限额, 月限额, now_ms]；先全部检查、再全部扣减，任一维度不通过则不修改任何状态，并返回是哪个维度及其 Retry-After。
- `settle.lua`（TPM 退还/补扣 + 配额累加）：KEYS 同上；ARGV = [delta, 实际用量, 容量, max_debt, 周期 TTL, now_ms]。
- 返回值统一为 `{allowed, remaining, retry_after_ms, reset_ms, dimension}`。
- **时间**：生产路径中 `now_ms` 传空字符串，脚本内调用 `redis.call('TIME')`（多实例共用 Redis 的时钟，避免实例间时钟漂移导致令牌凭空增减）；**测试注入 `now_ms`** 以精确验证补充、欠账、Retry-After 的数学。两条路径执行同一个脚本，只有取时间这一行不同。
- 所有 key 带 hash tag `{key_id}`（§5.1），保证同一个脚本访问的 key 在同一 slot。
- 脚本用 `EVALSHA` 调用，`NOSCRIPT` 时自动 `SCRIPT LOAD`（go-redis 的 `redis.Script` 已实现）。

### 11.10 配置

```yaml
ratelimit:
  instances: 3              # N：local 降级与上游并发信号量都按 1/N 分摊；应配置为最大实例数
  rpm_burst_ratio: 1.0
  tpm_burst_ratio: 1.0
  max_debt_ratio: 1.0       # 欠账下限 = -C × ratio
  default_max_tokens: 4096  # 请求没带 max_tokens 时：min(模型 max_output_tokens, 此值)
  on_redis_error: local     # local | open | closed（RPM/TPM）
  quota_on_redis_error: open
  redis_breaker: { failures: 5, open_for: 5s }
  settle_timeout: 1s
upstream:
  acquire_timeout: 2s
providers:
  - name: deepseek
    limits: { rpm: 500, tpm: 1000000, max_concurrency: 50 }   # 对该 provider 的每个上游 key 生效
models:
  - name: chat-default
    max_output_tokens: 8192
```

### 11.11 测试

- **Lua 脚本在真实 Redis 上测**（集成测试，注入时间）：补充速率与容量上限；欠账下限；Retry-After 公式；cost > C 时拒绝且不带 Retry-After；TPM 与配额“全过或全不过”（配额耗尽时 TPM 不被扣减）；对账的退还不超过 C；配额计数按实际累加。
- **多实例准确性**：3 个 Limiter（各自独立的 Redis 连接，模拟 3 个网关实例）用真实时间并发请求同一个 key，持续 T 秒。**请求压力明显大于限额**（发送速率至少为补充速率的 3 倍，且总发送量远超 C + r·T），否则下界断言没有意义——欠载时放行数本来就小于限额。断言：
  - 放行总数 **≤ C + r·T**（上界：限流没有被并发击穿）；
  - 放行总数 ≥ 0.9 × (C + r·T)（下界：并发竞态没有导致少放行）。
- **降级与恢复**：用 `CLIENT PAUSE` 让 Redis 暂时不响应，验证 50ms 超时计为失败 → 连续失败 → 短路 → 本地模式（gauge = 1）→ 暂停结束后只有一个探测请求访问 Redis → 成功后恢复。
- **单元测试**：本地令牌桶、短路器、响应头格式、token 估算，以及 handler 在各条路径上的对账（用 fake Limiter 断言 settle 的实际用量：首 chunk 前断开为 0、流中途断开为“估算 prompt + chunk 数”、上游错误为 0）。
- **端到端**：smoke 增加“连续请求直到 429，检查响应头与 Retry-After”。多网关实例 + Nginx 的压测在 Phase 8 用 k6 完成。

### 11.12 交付与提交

`internal/ratelimit`（Lua 脚本 embed、Redis 实现、本地实现、短路器、Reservation）、`internal/tokenize`（tiktoken 估算）、handler 接入与响应头、上游 guard、配置、指标；按模块分几次提交，最后打 tag `phase-3`。

## 12. 实现中发现的问题

记录实现和测试中发现的、在设计阶段没有预料到的问题。

1. **go-redis v9 默认不让 context 的截止时间作用于连接读写**（Phase 3）。
   - 现象：`ContextTimeoutEnabled` 默认为 `false`，此时传入的 context 截止时间只在“等待连接池”等阶段生效，网络读写仍使用客户端的 `ReadTimeout` / `WriteTimeout`（默认 3s）。限流设计的 50ms `op_timeout` 实际不生效，Redis 卡住时每个请求都会等满 3s。
   - 发现方式：`CLIENT PAUSE` 集成测试断言每次调用都在 300ms 内返回。
   - 修复：网关（`cmd/gateway`）与测试（`internal/testinfra`）的 Redis 客户端都设置 `ContextTimeoutEnabled: true`。
   - 副作用：**超时的连接会被丢弃**（读写到一半的连接状态未知，不能放回池中复用）。Redis 变慢时，大量请求超时，导致连接池反复关闭、重建连接，新建连接本身又给已经很慢的 Redis 增加负担。**Redis 短路器正好缓解了这个问题**：连续失败 5 次后 5s 内不再访问 Redis，连接池不再被反复重建，冷却后也只有一个探测请求去建立连接。
2. **go-redis 断线重连后会投递新的订阅确认**（Phase 2）。`PubSub.ChannelWithSubscriptions()` 在自动重连、重新订阅之后会再收到一条 `*redis.Subscription`，可以据此判断“曾经断线、可能丢失了失效消息”，从而清空 L1。用 `CLIENT KILL TYPE pubsub` 在集成测试中验证。
3. **DeepSeek 的模型名已经变化**（Phase 3 测量时发现）。`GET /v1/models` 只返回 `deepseek-flash` 和 `deepseek-v4-pro`，不再包含配置中的 `deepseek-chat`，但用 `deepseek-chat` 发请求仍然成功。按官方文档，`deepseek-flash` 是当前名称（目前由 V4.1-Flash 提供服务），`deepseek-v4-flash`、`deepseek-chat` 为兼容旧名称；base_url 为 `https://api.deepseek.com`。已更新配置，见 §13。
4. **DeepSeek 思考模式在 prompt 前固定增加 26 个 token**（§13.1）。18 条样本在开启思考后 prompt_tokens 逐条 +26，与语言和长度无关。
5. **请求总预算不能等于首选目标的总超时**（Phase 4）。设计中“共享总超时预算 = 别名的总超时”最初实现为首选目标的总超时；非流式请求的首选目标挂起时，会一直等到它自己的总超时，此时整个预算已经耗尽，没有时间 fallback（流式请求有 TTFT 超时，不受影响）。修复：增加别名级 `models[].timeout`（默认取各目标总超时的最大值），并在配置中让首选目标的 total 小于它，为 fallback 留出时间。
6. **Prometheus 的 DNS 服务发现默认 30s 才刷新一次**（Phase 5）。compose 中 Prometheus 先于网关启动，第一次解析不到 `gateway`，要等下一次刷新才发现目标；端到端检查时 smoke 已经跑完，所有面板都“没有数据”。dashboard 数据检查正是为此而设——它把“没有抓取到”和“指标不存在”都报告为失败。修复：`dns_sd_configs.refresh_interval: 5s`（多实例扩缩容时同样受益）。

## 13. DeepSeek 接入调整：模型名与思考模式

- 上游模型：`chat-default` 的主目标改为 `deepseek-flash`，base_url 改为 `https://api.deepseek.com`（官方文档）。`deepseek-flash` 是滚动名称，会自动升级，对缓存的影响记入 §5.5 的 Phase 6 待办。
- 官方默认**开启**思考模式。网关增加**目标级默认参数** `models[].targets[].params`：调用该目标时只补客户端没有传的顶层字段，**客户端显式传入时不覆盖**（包括对未知字段显式传 `null`）；`model`、`messages`、`stream`、`stream_options` 为保留字段，配置校验时拒绝。
  - `chat-default`：DeepSeek 目标注入 `thinking: {type: disabled}`；
  - `chat-reasoning`（新增）：注入 `thinking: {type: enabled}`，并单独设置 `max_output_tokens: 32768`、`default_max_tokens: 16384`。
  - **为什么挂在目标上而不是别名上**：`thinking` 是 DeepSeek 专有参数，挂在别名上会被 fallback 带到 OpenAI，导致 400（未知参数）。挂在目标上只在调用 DeepSeek 时注入。客户端自己传入的厂商专有参数仍然会原样转发，fallback 时的处理见 §14.5。
- 别名级 `default_max_tokens` 覆盖全局默认值（请求没带 max_tokens 时的预扣输出上限）。

### 13.1 思考模式的影响（实测，2026-10-22，deepseek-flash）

**prompt**（`tools/tokencheck -thinking enabled`，18 条样本）：每条样本的 prompt_tokens 都比关闭时**正好多 26**；拟合结果 a 不变（英文 1.016、中文 0.873），b 从 −3.7 / −4.9 变为 +22.3 / +21.1。即思考模式在 prompt 前加了一段固定 26 token 的模板。

**流式时延与输出**（`tools/thinkprobe`，3 个问题，max_tokens 2048，每种模式各 1 次）：

| # | thinking | 首个 chunk | 首个正文 chunk | completion_tokens（其中推理） |
|---|---|---:|---:|---:|
| 1 | 关闭 | 431ms | 973ms | 35 |
| 1 | 开启 | 407ms | 1255ms | 92（55） |
| 2 | 关闭 | 432ms | 1144ms | 186 |
| 2 | 开启 | 337ms | 1235ms | 106（58） |
| 3 | 关闭 | 308ms | 776ms | 382 |
| 3 | 开启 | 435ms | 1178ms | 180（67） |

样本很少，只用来判断方向，不作为性能结论。评估：

- **TTFT**：网关的 TTFT 指的是“第一个 chunk”，推理内容（`reasoning_content`）也是 chunk，所以开启思考后 TTFT 基本不变（300~440ms），TTFT 超时和 chunk 间空闲超时都不会被推理过程误触发——这两个超时的目的就是判断上游是否还活着，推理 chunk 证明它活着。但**用户感受到的“首个回答字”会晚**（本组样本晚 100~480ms，难题会晚得多）。Phase 5 的 dashboard 增加“首个正文 token 时间”作为体验指标，与 TTFT 分开。
- **TPM 预扣**：推理 token 计入 `completion_tokens`。真正的风险在**输出长度**而不是 prompt：难题的推理可能有数千到上万 token，按全局 4096 预扣会严重低估，对账时产生大额欠账（被下限截断）。因此 `chat-reasoning` 单独设置 `default_max_tokens: 16384`。代价：TPM 低于 16384 + prompt 的 key 不传 max_tokens 就会收到 `request_too_large`，错误信息会提示调小 max_tokens——这是有意的，推理请求本来就应该显式控制输出上限。
- **prompt 的固定开销**：思考模式下 b ≈ +22：DeepSeek 实际的固定开销约为 4 + 26 = 30 个 token，而公式按 7 估算，估算偏低约 23 个 token。**仍然不加固定开销**：思考请求的预扣量至少是 prompt + 16384，22 个 token 不到 0.2%，对账会修正；为一个厂商的一种模式在公式里加特例不值得。
- **对账偏差**：有 usage 时对账用真实值，推理 token 已包含在内，没有偏差。流中途断开时按“prompt 估算 + 已转发 chunk 数”估算，推理 chunk 也被计数，估算方法同样适用。
- **其他**：`chat-default` 默认关闭思考，避免普通对话在不知情的情况下支付推理 token、并且回答变慢；需要推理的调用方显式选择 `chat-reasoning`，或在请求里传 `thinking`。

## 14. Phase 4 详细设计：Key 池、熔断、重试与 Fallback（v0.5，已确认）

### 14.1 编排总览（`internal/router`）

```
Execute(req):                                     # 用户侧限流（§11）在此之前完成，只预扣一次
  deadline = now + route 总超时                     # 所有尝试、退避、fallback 共享
  for target in route.Targets:
      if 请求需要的能力 ⊄ target.capabilities: 记录 skip(capability); continue      # §14.5
      if breaker[target].Allow() 拒绝:            记录 skip(circuit_open); continue
      retries = 0
      loop:
          key = keypool.Pick(target.provider, 排除本请求已失败的 key)   # 全部冷却 → skip(no_key)，换下一个 target
          lease = upstreamGuard.Acquire(...)       # 上游速率 + 并发（§11.7）；打满 → skip(capacity)
          result = call(target, key, 剩余预算)
          lease.Release(本次尝试的实际用量)        # 每次尝试单独对账、立即归还并发名额
          keypool.Report(key, result)               # 429/401/402 → 冷却该 key
          breaker.Record(result)                    # 计入失败的种类见 §14.3
          if 成功（流式：拿到首个 chunk）: return
          if key 级错误 and 本请求换 key 次数 < 2: 换 key 重发（不退避、不计入重试次数与重试预算）; continue
          if !可重试(result) or retries ≥ 1 or 重试预算不足 or 剩余预算不够: break
          retries++; sleep(full_jitter(retries))
  return 503（全部不可用，Retry-After = 最早的冷却/熔断恢复时间）或 504（预算耗尽）
```

- handler 只调用 `router.Execute`，不感知重试与 fallback；`resilience` 包只提供与业务无关的熔断器、退避、重试预算原语。
- **流式的提交点**（Phase 1）不变：只有在向客户端写出首个 chunk 之前才能重试或 fallback；之后的失败以 SSE error 事件结束。

### 14.2 Key 池

**剩余额度的数据来源（实测）**：
- DeepSeek 的响应**没有任何限流相关的响应头**（2026-10-22 实测，只有 `x-ds-trace-id` 等）；余额接口 `GET /user/balance` 返回的是**金额**（`total_balance` 等）和 `is_available`，不是速率额度。
- OpenAI 在每个响应里返回 `x-ratelimit-remaining-requests/tokens`，但只有调用之后才知道，两次调用之间的值是旧的；也没有可用的余额 API。
- 网关自己的上游令牌桶（Phase 3，Redis）知道“按配置的额度，我们还剩多少”，但它反映的是**配置值**，不是上游的真实剩余。

**结论：不做“按剩余额度加权”，采用平滑加权轮询（SWRR，权重来自配置）+ 冷却**。原因：主力上游 DeepSeek 根本拿不到剩余速率额度；OpenAI 的头部数据是滞后的，按它加权会在多实例间来回震荡（所有实例同时看到同一个 key 剩余多，同时涌向它）；而“额度不够”这件事已经由两层机制覆盖——上游令牌桶在调用前挡住超出配置额度的请求，上游真的返回 429 时由冷却兜底。余额接口只用于**告警**（Phase 5：DeepSeek `is_available=false` 或余额低于阈值时告警），不参与选择。

**冷却**（状态存 Redis，多实例共享；Redis 不可用时退化为进程内冷却）：

| 上游响应 | 含义 | 冷却 |
|---|---|---|
| 429 | 速率限制 | **短冷却**：有 `Retry-After` 用它，否则 1s；**连续 429 指数增加**：1s、2s、4s … 上限 60s。成功一次后连续计数清零 |
| 402 / insufficient_quota | 余额耗尽 | **长冷却 30min** + 告警（充值后最多 30min 自动恢复，或通过 Admin 接口手动解除） |
| 401 / 403 | key 无效或被吊销 | **长冷却 1h** + 告警。不永久停用：冷却结束后的第一个请求就是探测，key 恢复后自动生效，不需要人工记得去解除 |

- **全部 key 冷却时视为 provider 不可用**，直接 fallback（§8 决策 4），不重试、不计入熔断失败，`Retry-After` 取最早结束的冷却。
- 401/402/429 是 **key 级**问题，**不计入熔断器**：一个 key 被限流不代表 provider 不健康，计入会让一个耗尽的 key 把整个 provider 熔断。
- **“换 key”与“重试”是两回事**：
  - key 级错误（401 / 402 / 429）说明的是**这个 key** 的问题，冷却该 key 后，**在同一 provider 内换一个 key 立即重发**（不退避）。
  - 换 key **不计入**“每个目标最多重试 1 次”，**不消耗**重试预算——重试预算是为了防止上游故障时放大流量，而换 key 时上游本身是健康的。
  - 但**每个请求最多换 2 次 key**：所有 key 都被 429 时（例如整个账号被限流），无上限地换 key 会把一个请求放大成 N 个上游请求，反而加重上游压力。换满 2 次后按普通失败处理（可以 fallback 到其他 provider）。
  - **401 冷却到期后的探测**就是一个普通用户请求：如果 key 仍然无效，按上面的规则透明地换到其他 key 重发，**用户请求不会因为探测失败而失败**；该 key 重新进入 1h 冷却。
  - `Pick` 排除本请求已经失败过的 key；其余重试（5xx、连接错误）也优先换 key。
- 配置：`providers[].keys: [{id, secret, weight}]`；保留 `api_keys` 简写（id 为 `0`、`1`…，权重 1）。key 的 `id` 出现在日志、指标和 Redis key 里，secret 不出现。
- 指标：`llm_upstream_key_cooldowns_total{provider, reason=rate_limited|quota|auth}`、`llm_upstream_keys_available{provider}`（gauge）。

### 14.3 熔断器（`internal/resilience`，自研）

- **粒度**：provider + 上游模型（即一个 target）。状态**每个实例本地**，理由见 §5.3。
- **窗口**：基于时间的滑动窗口，10 个 1s 的桶组成环形数组（`window: 10s`），每个桶记录 total / failures / slow，O(1) 更新，读取时对未过期的桶求和。相比“按请求数”的窗口，时间窗口在低流量时不会拿几分钟前的旧结果做判断。
- **打开条件**：窗口内请求数 ≥ `min_requests`（默认 20），且 失败率 ≥ 50% **或** 慢调用率 ≥ 80%。最小请求数避免“2 个请求失败 1 个就熔断”。
- **慢调用**：
  - **流式按 TTFT 判断**：TTFT > `slow_call_ttft`（默认 10s）即为慢调用。流的总时长取决于输出长度，不能反映上游健康度。
  - **非流式**：上游生成完才返回响应头，耗时同样取决于输出长度，默认**不做**慢调用判断（`slow_call_unary: 0`），只看失败率；需要时可按目标单独配置阈值。
- **打开 → 半开**：`open_duration`（默认 15s）后进入半开，最多放行 `half_open_probes`（默认 3）个并发探测请求；**全部成功**才关闭（清空窗口），**任一失败**立即重新打开。半开期间超出探测名额的请求按“打开”处理（直接 fallback）。
- **流式请求的结果在首个 chunk 时上报**（成功 + TTFT），释放半开的探测名额，而不是等整个流结束：否则一个持续几分钟的流会一直占着探测名额。
  - 首个 chunk 之后的**流中途失败**，再向滑动窗口**追加一次失败**：只计入失败率统计（这次调用在窗口里同时有一次成功和一次失败，略微高估了总数，但中途失败本身就是上游不健康的信号）；**不影响半开状态的探测逻辑**——探测在首个 chunk 时已经判定成功，追加的失败不会让半开重新打开。
- **只有非流式流量的模型**（或某个 target 上只有非流式请求），由于非流式默认不做慢调用判断，熔断器**只根据错误和超时**（`Timeout` 计入失败）判断。
- **generation**：每次状态切换 generation +1，`Allow` 时记下 generation，上报时不一致就丢弃——避免“打开之前发出的慢请求在半开期间返回”污染探测结果。
- **计入失败**：`Server`（5xx 及流中 error 事件）、`Timeout`（连接/TTFT/空闲/总超时）、`Connection`、`Protocol`（响应无法解析）。
- **不计入**：`RateLimited`、`Quota`、`Auth`（key 级，交给 Key 池）、`BadRequest`（请求本身的问题，换哪个上游都一样）、`Canceled`（客户端断开）。
- 指标：`llm_circuit_breaker_state{provider, model}`（0 closed / 1 half_open / 2 open），状态切换时打日志。

**与 sony/gobreaker 的对比**：

| | sony/gobreaker | 本实现 |
|---|---|---|
| 统计窗口 | Closed 状态下按 `Interval` 周期**整体清零**的计数（翻滚窗口），清零瞬间之前的失败全部丢失 | 10 × 1s 环形桶的**滑动窗口**，平滑淘汰 |
| 打开条件 | 用户自定义 `ReadyToTrip(counts)`，常见写法是连续失败 N 次 | 失败率 + **慢调用率** + 最小请求数（接近 resilience4j） |
| 慢调用 | 不支持 | 支持，流式按 TTFT |
| 半开 | `MaxRequests` 个请求，连续成功 `MaxRequests` 次后关闭 | 相同语义（`half_open_probes`） |
| 结果归属 | generation 机制 | 相同（借鉴自 gobreaker） |
| 失败分类 | `IsSuccessful(err)` 回调 | 按 `UpstreamError.Kind` 显式分类 |

不直接用 gobreaker 的原因：需要慢调用（尤其是按 TTFT）和滑动窗口；自己实现约 200 行，可以完整讲清楚每个状态转换。

### 14.4 重试

- **只在首个 chunk 之前重试**（非流式请求没有部分输出，任何可重试错误都可以重试）。
- **可在同一 target 上重试**（消耗重试次数与预算）：`Server`（5xx）、`Connection`（连接被拒绝、连接被重置、流在首个 chunk 前被截断）——这类错误通常是瞬时的，换一个连接（和 key）重发有很大概率成功。
- **不在同一 target 上重试，直接 fallback**：`Timeout`（连接/TTFT 超时）——上游慢，原地重试大概率还是慢，还会耗尽共享的超时预算。
- **换 key 重发**（不算重试，见 §14.2）：`RateLimited`、`Quota`、`Auth`。
- **不重试也不 fallback**：`BadRequest`（请求本身的问题）、`Canceled`（客户端已断开）。
- **退避**：指数退避 + **full jitter**：`sleep = rand(0, min(cap, base × 2^attempt))`，base 100ms、cap 2s；每个 target 最多 2 次尝试（即重试 1 次）。full jitter 让多个客户端/实例的重试在时间上分散开，不会同步撞向刚恢复的上游。
- **共享总超时预算**：整个请求（所有尝试、退避、fallback）共享一个截止时间——别名的 `models[].timeout`，未配置时取各目标 provider 总超时的最大值（实现中补充，见 §12 第 5 条）；每次尝试的超时 = min(目标的总超时, 剩余预算)；剩余预算不够一次退避 + 一次 TTFT 时不再重试。预算耗尽返回 504。
- **重试预算（防重试风暴）**：每个 target 一个本地令牌桶式的预算——每个**原始请求**存入 0.1 个令牌，每次**重试**取出 1 个，另有每秒 `min_retries_per_sec`（默认 5）的保底（低流量时也能重试）。效果：上游大面积故障时，重试流量最多是正常流量的 **10%**，而不是“每个请求都重试一次”把负载翻倍。思路同 Finagle 的 RetryBudget / gRPC 的 retry throttling。fallback 到另一个 target 不消耗重试预算（它去的是另一个上游）。
- **重试可能导致重复计费**：超时或连接中断时，上游可能已经处理（并计费）了第一次请求，只是响应没有回来；LLM 生成不是幂等的，没有办法确认。网关的处理：
  - 用户侧 TPM/配额按**最终成功那次**的 usage 对账，失败的尝试不向用户计费（失败是网关/上游的问题）；
  - 上游侧令牌桶按 §11.4 的规则对每次尝试单独对账（超时的尝试保留 prompt 估算）；
  - Phase 7 的计量事件记录每次尝试（`attempts` 字段），失败尝试的估算成本单独汇总，财务对账时用来解释“上游账单 > 计量汇总”的差额；
  - 重试次数上限（每 target 1 次）和重试预算（10%）同时限制了这部分成本。

### 14.5 Fallback

- **能力匹配**：target 配置 `capabilities`（如 `[tools, json_schema, vision, reasoning]`），请求的需求从请求体推导：`tools`/`tool_choice` → `tools`；`response_format.type = json_schema` → `json_schema`（`json_object` 视为 `json_mode`）；消息中有 `image_url` → `vision`。
  - 不具备所需能力的 target **跳过**，不尝试（尝试也只会得到 400 或语义错误的回答）。记为 `skip(capability)`。
  - **别名下没有任何 target 支持**所需能力：返回 **400** `model_capability_unsupported`，message 列出缺少的能力——这是请求与别名的不匹配，重试没有意义。这个判断只看配置，在编排开始前完成。
  - **有支持的 target，但暂时不可用**（熔断打开、key 全部冷却、上游容量打满）：返回 **503** + `Retry-After`（取这些 target 中最早的恢复时间：熔断的剩余打开时间、最早结束的冷却），因为稍后重试是可能成功的。
  - 主目标满足、fallback 目标不满足：主目标失败后跳过该 fallback 目标；`x-gateway-attempts` 中能看到 `skip(capability)`。
  - **客户端自带的厂商专有参数**（如 `thinking`）原样转发给每个 target。fallback 到不认识它的厂商可能得到 400；为此 target 可配置 `drop_params: [thinking]`，在调用该 target 前删掉这些字段。目标级的 `params`（§13）本来就只注入给本目标。
- **与 Phase 3 限流的衔接**：
  - **用户侧**：预扣只在进入编排之前做一次（别名级），fallback 不重新预扣；最终按成功那次尝试的 usage 对账（失败尝试不向用户计费，见 §14.4）。
  - **上游侧**：每次尝试对**本次的 target + key** 单独 `Acquire`，尝试结束（无论成败）**立即** `Release` 并按本次实际用量对账，然后才退避或切换——退避期间不占着并发名额，切换 provider 后旧上游的令牌和名额已经归还。
  - 某个 target 上游容量打满（`Acquire` 超时）：记为 `skip(capacity)`，直接 fallback，不在本 target 等待剩余预算。
- **响应头与指标**：
  - `X-Gateway-Provider` / `X-Gateway-Upstream-Model`：最终服务的目标；
  - `X-Gateway-Fallback: 1`（发生了 fallback 时）；
  - `X-Gateway-Attempts`：每次尝试与跳过的记录，如 `deepseek/deepseek-flash#k0:502,deepseek/deepseek-flash#k1:timeout,openai/gpt-4o-mini:skip(capability)`；只含 key id，不含 secret；
  - `llm_fallback_total{from, to}`（provider 名），`llm_upstream_attempts_total{provider, model, outcome}`。

### 14.6 配置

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

### 14.7 测试

- **时钟可注入**：熔断器的窗口与开闭、冷却的过期与指数增长、重试预算的补充都通过注入的 `Now` 驱动，单元测试不 sleep。
- **单元测试**：熔断器状态机（最小请求数、失败率、慢调用率、半开探测名额、全部成功才关闭、generation 丢弃旧结果、不计入失败的错误种类）；SWRR 分布；冷却时长与连续 429 的指数增长；full jitter 的取值范围；重试预算上限；能力匹配与 `drop_params`。
- **编排测试**（`internal/router`，两个 mockllm 实例作为主/备上游，用 `internal/mockllm.Server` 直接起 httptest 服务器，通过 `SetConfig` 在运行时注入故障）：
  1. 主上游 **50% 错误**：断言最终成功率 ≥ 99%、发生了 fallback、主上游收到的总请求数 ≤ 原始请求数 × (1 + 10%) + 保底（重试预算生效）。
  2. 主上游 **100% 错误**：熔断器在 `min_requests` 之后打开，之后的请求**不再到达**主上游（主上游请求计数停止增长），全部由备用上游服务；`open_duration` 之后只有 `half_open_probes` 个探测到达主上游；恢复正常后关闭。
  3. 主上游 **50% 挂起（超时）**：TTFT 超时后不在主上游重试、直接 fallback；总耗时不超过别名的总超时预算。
  4. **429 与换 key**：两个 key 中一个持续返回 429 → 该 key 冷却、请求透明地转到另一个 key 成功，不消耗重试预算、熔断器不打开；三个 key 全部返回 429 → 每个请求最多发出 3 次（1 + 换 2 次 key）上游请求，然后 fallback。
  4b. **401 探测失败**：冷却到期的 401 key 被选中、仍然返回 401 → 透明换到另一个 key，用户请求成功，该 key 重新冷却 1h。
  4c. **能力**：没有任何 target 支持 → 400；唯一支持的 target 熔断打开 → 503 + Retry-After。
  5. **流式**：首个 chunk 之前失败 → fallback 成功；首个 chunk 之后失败 → SSE error 事件，不 fallback。
  6. **上游名额**：每次尝试结束后上游并发名额立即归还（退避期间可以被其他请求使用）。
- **端到端**：smoke 增加“mockllm 注入 100% 错误后，请求由备用上游服务、响应头含 `X-Gateway-Fallback: 1`”；compose 增加第二个 mock 上游 `mockllm-b`。k6 的故障注入压测在 Phase 8。

### 14.8 交付与提交

`internal/resilience`（熔断器、退避、重试预算）、`internal/provider` 的 Key 池、`internal/router` 的编排、handler 改为调用编排、配置、指标、compose 第二个 mock；按模块分几次提交，最后打 tag `phase-4`。

## 15. Phase 5 详细设计：指标、SLO 告警与 Dashboard（v0.6，已确认）

### 15.1 直方图分桶

默认分桶（5ms ~ 10s）对这个网关两头都不合适：完整的 LLM 请求经常超过 10s（推理模式、长输出，别名超时到 360s），超过 10s 的全部挤在 +Inf；而网关自身开销通常在毫秒以下，5ms 以下没有任何分辨率。因此三类耗时分别设计：

| 指标 | 分桶（秒） | 设计依据 |
|---|---|---|
| `llm_request_duration_seconds` 总耗时 | 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600 | 覆盖到 10 分钟（别名超时 360s 之上留余量）；秒级以上按 ~2 倍递增 |
| `llm_time_to_first_token_seconds` / `llm_time_to_first_content_token_seconds` | 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 20, 30, 60 | 实测 TTFT 在 300~450ms（§13.1），这一段桶最密；覆盖到 TTFT 超时上限（30s）之上的 1 分钟 |
| `gateway_processing_seconds` 网关处理开销 | 0.0001, 0.0002, 0.0003, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1 | 正常路径是亚毫秒（L1 认证 + 一次 Redis Lua ≈ 0.5ms，§11 实测）：下限 0.1ms，**0.1ms ~ 5ms 之间加密**，压测报告里“网关自身增加的延迟”需要这一段的分辨率；50ms 是 SLO 阈值 |
| `gateway_resilience_wait_seconds` 容错等待 | 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5 | 上游名额排队最多 2s、单次退避最多 2s（cap） |

- 分位数由 `histogram_quantile` 在桶内线性插值得到，**误差上限是所在桶的宽度**，所以桶边界放在 SLO 阈值上（TTFT 的 1s / 3s、开销的 50ms 都是桶边界），SLO 判定本身不受插值误差影响。
- 标签基数：总耗时 `{model, provider, stream}`、TTFT `{model, provider}`、处理开销 `{model, stream}`、容错等待 `{model, kind}`；桶数 × 别名数 × provider 数，远低于需要担心的量级。
- 不使用 Prometheus 原生直方图：经典直方图在 promtool 规则测试、Grafana 和各种查询工具中的支持最一致，桶是确定的，便于把 SLO 阈值对齐到桶边界。

### 15.2 新增指标

| 指标 | 类型 | 说明 |
|---|---|---|
| `gateway_processing_seconds{model, stream}` | histogram | **网关处理开销 = 总耗时 − 上游耗时 − 容错等待**，只含网关自身的处理（认证、限流、token 估算、路由与编排、序列化）。**用于 SLO 和压测报告中的“网关自身增加的延迟”**：上游故障时它不会变大，只反映处理效率。上游耗时是所有尝试打开连接的墙钟时间之和（流式算到流结束）；流式请求里“向客户端写数据”与“读上游”交替进行，写入时间被计入上游耗时——慢客户端由 `stream_write_timeout` 单独约束。 |
| `gateway_resilience_wait_seconds{model, kind}` | histogram | **容错等待**，`kind` = `upstream_queue`（上游速率/并发名额的排队等待）或 `retry_backoff`（重试前的退避）。每个请求按 kind 各记录一次总和（为 0 时不记录）。放在容错面板：它变大说明上游在限流或故障，而不是网关变慢。 |
| `llm_time_to_first_content_token_seconds{model, provider}` | histogram | 从收到请求到第一个**正文** chunk（`delta.content` 或 `delta.tool_calls` 非空）写给客户端的时间。与 TTFT 的区别：TTFT 包含角色 chunk 与推理 chunk（`reasoning_content`），反映上游是否活着；首个正文 token 反映用户什么时候开始看到回答（§13.1 实测思考模式下晚 100~480ms）。 |
| `llm_requests_recovered_total{model, mechanism}` | counter | 成功、但经历过至少一次失败尝试的请求，`mechanism` = `key_switch` / `retry` / `fallback`（取最终生效的那一种）。这些请求**不算错误**，但单独展示上游的真实健康度。 |
| `llm_upstream_balance{provider, key_id, currency}`、`llm_upstream_available{provider, key_id}`、`llm_upstream_balance_alert_threshold{provider}` | gauge | 对配置了余额接口的 provider，每个上游 key 每 5 分钟轮询一次（DeepSeek `/user/balance`，§14.2 约定余额只用于告警）。**key 只以 key id 出现在标签里**，secret 不出现在任何指标和日志中。告警阈值来自配置（`providers[].balance.alert_below`），以 gauge 形式导出，告警规则与它比较——改阈值只需改网关配置，不需要改告警规则。轮询失败时保持上次的值并计数 `llm_upstream_balance_poll_failures_total{provider, key_id}`。 |

### 15.3 错误率（可用性 SLI）的定义

```
错误 = 网关返回 5xx 的请求（含流已开始后以 SSE error 事件结束的请求，指标中记为对应的 5xx）
总数 = 全部 chat 请求 − 429（限流/配额拒绝）− 499（客户端主动断开）
SLI  = 1 − 错误 / 总数
```

- **5xx 算错误**：502（上游错误）、503（全部目标不可用、Redis fail-closed）、504（超时）都是服务没能完成本应完成的请求。
- **用户的 429 不算错误，也不进分母**：它是正确执行了限流策略；放进分母会让一个被限流、疯狂重试的 key 把可用性“刷高”。
- **499 不进分母**：客户端主动放弃，不能算成功，也不是服务的失败。
- **其他 4xx（400/401/403/404）算成功**：网关正确地拒绝了无效请求。
- **上游失败但被换 key、重试或 fallback 救回的请求算成功**，但通过 `llm_requests_recovered_total` 与 `llm_upstream_attempts_total{outcome!="ok"}` 单独展示：用户没有感知到失败，但上游在变差，这是熔断和容量规划的早期信号。
- 因此**可用性 SLO 统计的是网关最终没能救回的失败**：它衡量的是网关的容错能力（上游失败时能否通过换 key、重试、fallback 完成请求），而不是上游本身的可用性；上游可用性看 `llm_upstream_attempts_total` 的失败比例。

### 15.4 SLO 与多窗口、多燃烧率告警

**SLO（初始值，Phase 8 压测和运行一段时间后校准）**：

| SLO | 目标 | 窗口 |
|---|---|---|
| 可用性 | 99.5%（错误预算 0.5%） | 30 天 |
| 网关处理开销 | 99% 的请求 `gateway_processing_seconds` < 50ms | 30 天 |
| 流式 TTFT | 95% 的流式请求 TTFT < 3s | 30 天（依赖上游，只发工单级告警） |

**燃烧率**：`燃烧率 = 窗口内错误率 ÷ (1 − SLO)`。燃烧率 1 表示正好在 30 天内用完错误预算。按 Google SRE Workbook 第 5 章的推荐组合：

| 级别 | 长窗口 | 短窗口 | 燃烧率 | 含义 |
|---|---|---|---|---|
| page | 1h | 5m | 14.4 | 1 小时内消耗 2% 的月度预算 |
| page | 6h | 30m | 6 | 6 小时内消耗 5% 的月度预算 |
| ticket | 1d | 2h | 3 | 1 天内消耗 10% |
| ticket | 3d | 6h | 1 | 3 天内消耗 10%，按这个速度月底会超 |

- **为什么要两个窗口**：只看长窗口，故障恢复后告警还会持续很久（长窗口里还留着故障期的错误）；只看短窗口，短暂的抖动就会误报。两个窗口**同时**超过阈值才告警：长窗口保证“确实消耗了足够多的预算”，短窗口保证“现在仍在发生”，恢复后几分钟内告警就会消失。
- 错误率先用**记录规则**按窗口预先计算（`slo:availability_errors:ratio_rate5m` … `ratio_rate3d`），告警规则只做比较，查询便宜且两组规则共用。
- 网关处理开销 SLO 用同样的方式（“慢请求”= 处理开销 ≥ 50ms），只配置 ticket 级。它不包含容错等待，上游故障时不会误触发。

**其他告警**：

| 告警 | 条件 | 级别 | 说明 |
|---|---|---|---|
| `GatewayErrorBudgetBurnFast` / `GatewayErrorBudgetBurnSlow` | 上表前两组 / 后两组 | page / ticket | 分成两个告警名，规则测试中能明确断言“只开工单、不呼人” |
| `CircuitBreakerOpen` | `max by (provider, model) (llm_circuit_breaker_state) == 2` 持续 1m | warning | 状态在每个实例本地，取各实例最大值 |
| `UpstreamAllKeysCoolingDown` | `max by (provider) (llm_upstream_keys_available) == 0` **且** `sum by (provider) (rate(llm_upstream_attempts_total{outcome="skip_no_key"}[5m])) > 0`，持续 1m | critical | 只看 gauge 会误报：gauge 只在选 key 时更新，没有流量时会一直停在 0；加上“确实有请求因无 key 被跳过”的条件 |
| `RateLimiterRedisDegraded` | `max (llm_ratelimit_degraded) == 1` 持续 2m | warning | 限流退化为本地 1/N，精度下降；配额执行放宽（§11.6） |
| `UpstreamBalanceLow` | `llm_upstream_balance < on (provider) group_left llm_upstream_balance_alert_threshold` 或 `llm_upstream_available == 0` | warning | 阈值来自网关配置（gauge），见 §15.2 |
| `GatewayDown` | `up{job="gateway"} == 0` 持续 1m | critical | |

- compose 中不部署 Alertmanager 与通知渠道：告警在 Prometheus 的 Alerts 页面和 Grafana 中可见；接入 Alertmanager 只需要在 `prometheus.yml` 加 `alerting` 配置。

### 15.5 规则测试

- 规则文件：`deploy/prometheus/rules/slo.yml`（记录规则 + 燃烧率告警）、`deploy/prometheus/rules/alerts.yml`（其余告警）。
- 测试文件：`deploy/prometheus/tests/*.yml`，用 `promtool test rules`。用 `input_series` 构造时间序列，`alert_rule_test` 断言在某个时刻**会**或**不会**触发、触发时的标签：
  - 快速燃烧：错误率 20%（燃烧率 40）持续 10 分钟 → 1h/5m 组触发 page；
  - 短暂抖动：错误率 20% 只持续 3 分钟 → 不触发（短窗口过后长窗口未达阈值）；
  - 恢复：故障结束后，5m 窗口很快干净，但 6h/30m 这一组要等 30m 短窗口滑过故障期才回落——故障结束 20 分钟时仍在告警，35 分钟时消失（测试中两个时刻都断言）；
  - 慢速燃烧：错误率 1%（燃烧率 2）持续 1 天 → 只触发 ticket，不触发 page；
  - 429 与 499 不影响 SLI：大量 429 时错误率不变；
  - 熔断器打开不足 1 分钟不告警；全部 key 冷却但没有流量时不告警。
- 运行：`make test-rules` 用 `prom/prometheus` 镜像里的 `promtool`（`promtool check rules` + `promtool test rules`），不需要本机安装。

### 15.6 Dashboard（配置即代码）

- 一个 dashboard “LLM Gateway”，JSON 文件 `deploy/grafana/dashboards/llm-gateway.json`，随 compose 自动加载（Phase 1 已配好 provisioning，`allowUiUpdates: false`）。
- JSON 由 `tools/dashgen`（Go）生成：面板用代码描述，统一的单位、颜色和布局；`make dashboards` 重新生成；单元测试断言**已提交的 JSON 与生成结果一致**（防止有人只改了 JSON 或只改了生成器），并且每个面板的 PromQL 都能被 Prometheus 的解析器解析。
- 变量：`model`、`provider`（来自 `llm_requests_total` 的标签值）、`tenant`（来自 `llm_cost_usd_total`，只作用于成本面板——其他指标没有 tenant 标签，§5.8 的基数约束）。
- 面板分四组：

| 组 | 面板 |
|---|---|
| 总览 | QPS（按状态码）、可用性 SLI 与剩余错误预算、P50/P95/P99 总耗时、TTFT 与首个正文 token 的 P95、网关处理开销 P50/P99、进行中请求数、goroutine 数 |
| 成本 | 按模型的 token 速率（prompt / completion）、按模型和租户的费用（`llm_cost_usd_total`，Phase 7 开始有数据；租户多时改由 PG 的 `usage_daily` 提供，§5.8） |
| 缓存 | 占位（Phase 6）：命中率趋势、按层（exact / semantic）的命中数 |
| 容错 | 熔断器状态时间线、fallback 速率（from → to）、被救回的请求（按 mechanism）、**容错等待 P95（按 kind）**、上游尝试按结果、key 冷却与可用 key 数、限流拒绝按维度、Redis 降级状态与 Redis 延迟 P99、上游余额 |

### 15.7 测试与交付

- 单元测试：新指标的埋点（处理开销 = 总耗时 − 上游耗时 − 容错等待，上游故障与退避不计入处理开销；首个正文 token 跳过角色 chunk 与推理 chunk；recovered 的 mechanism 判定）、余额轮询（httptest 模拟 `/user/balance`）、dashboard 生成与 PromQL 解析。
- 规则测试：`make test-rules`。
- 端到端：compose 起栈（`obs` profile），运行 smoke 产生流量后，用 Prometheus API 查询 dashboard 中每个面板的表达式，断言都返回数据。**豁免**（面板上标注，检查脚本中显式列出）：缓存组全部面板（Phase 6 才有数据）、按租户/模型的费用面板（`llm_cost_usd_total` 在 Phase 7 开始写入）、上游余额（compose 中的 mock 上游没有余额接口）。Grafana API 确认 dashboard 已加载。
- 提交：指标、规则与测试、dashboard 生成器与 JSON、文档，分几次提交，最后打 tag `phase-5`。

## 16. Phase 6 详细设计：响应缓存（v0.7，已确认）

### 16.1 在请求链路中的位置

```
auth → 解析 → 模型权限 → 缓存资格判断（§16.5）
   ├─ 资格不满足 / bypass ─────────────────────────────▶ 原链路（§11 预扣 → §14 编排）
   └─ 查精确缓存 →（未命中且语义缓存开启）查语义缓存
        ├─ 命中：只扣 RPM（单桶脚本，§11.1）→ 回放（非流式直接返回 / 流式按 SSE 回放）
        └─ 未命中：预扣 RPM+TPM+配额 → singleflight（§16.8）→ 编排器 → 写缓存（异步，§16.6）
```

- 命中的请求**不扣 TPM 和配额**（没有花上游 token），但**扣 RPM**（否则命中的请求完全不受限流约束）。
- 缓存只服务**别名的首选目标**产生的响应（§16.3）；回放时响应头 `X-Gateway-Cache: HIT-EXACT | HIT-SEMANTIC | MISS | BYPASS`，`X-Gateway-Provider` 为原始响应的来源。

### 16.2 独立的缓存 Redis 实例

- 缓存放在**独立的 Redis Stack 实例** `redis-cache`：`maxmemory 256mb`（compose 默认，可配置）+ `maxmemory-policy allkeys-lru`。
- 限流、配额计数、认证 L2、key 冷却留在**主实例** `redis`，显式配置 `maxmemory-policy noeviction`。
- **原因**：`maxmemory` 与淘汰策略是**实例级**的，不能按 key 前缀分别设置。
  - 共用一个实例并用 `allkeys-lru`：缓存写入把内存推到上限后，LRU 会淘汰**任何** key——包括限流令牌桶（被淘汰的桶重建时是满的，相当于限流被重置、放行更多）、当天的配额计数（配额被清零）、key 冷却状态（冷却中的 key 重新被使用）。缓存挤掉的是正确性。
  - 共用一个实例并用 `noeviction`：内存满时**所有写入**都报 OOM，限流脚本也写不进去，网关进入限流降级模式。缓存把限流拖垮。
  - 分开之后：缓存实例满了只会淘汰旧的缓存条目（这正是缓存该有的行为），主实例的内存只由有界的状态占用（每个 key 几个桶和计数器，都有 TTL）。
- 缓存实例不可用时：查找超时（`op_timeout` 50ms）即视为未命中，写入失败直接丢弃——缓存永远不影响请求成功。语义缓存的向量索引（RediSearch）在 key 被淘汰时会自动从索引中移除对应文档。
- 配置：`cache.redis.addr`（为空时使用主实例，只用于本地开发，启动时打警告）。

### 16.3 fallback 响应不缓存

- **只缓存首选目标的响应**：fallback 目标产生的响应不缓存；首选目标经过换 key 或重试之后成功的响应照常缓存（模型没有变）。
- 原因：fallback 是降级模式。缓存 fallback 的响应，会把一次上游故障的影响延长到整个 TTL（首选目标恢复后，用户在数小时内仍然拿到备用模型的回答）；同一个别名的缓存里也会混入不同模型的输出。
- 代价：首选目标故障期间，新请求的缓存命中率下降（只能命中故障前写入的条目）——这是可以接受的，故障期间用户本来就在走 fallback。
- 缓存条目仍然记录来源（`provider/model` 与版本），用于调试和 §16.4 的版本比较。

### 16.4 模型版本

- 每个目标维护“最近一次观测到的版本” = 响应中的 `model` + `system_fingerprint`（没有 fingerprint 的上游只用 `model`）。网关每收到首选目标的成功响应就更新本地值；变化时写入缓存实例的 `{prefix}cachever:{provider/model}`，其他实例每 10s 同步一次。
- 缓存条目保存写入时的版本；**命中时版本与该目标当前版本不一致，视为未命中**（并顺手删除该条目）。`deepseek-flash` 这类滚动名称升级到新版本后，旧回答不会再被返回。
- 风险：有的上游 `system_fingerprint` 会在不同的后端节点之间来回变化，那样缓存会频繁失效。增加指标 `llm_cache_version_changes_total{target}` 观察；如果某个目标的版本频繁抖动，可以按目标配置 `cache_version_source: model`，只用 `model` 字段判断版本。
- 已知的观测：DeepSeek 在 2026-10-22 的 36 次请求中 fingerprint 保持不变（§11.3）。

### 16.5 cache key 与资格

**cache key** = SHA-256(缓存 schema 版本 ‖ 租户 ID ‖ 别名 ‖ 首选目标 ID ‖ 规范化后的**有效请求体**)

- **有效请求体**：客户端请求 + 首选目标注入的默认参数（`params`，如 `thinking: {type: disabled}`）− 首选目标的 `drop_params`，即真正发给首选目标的那个请求（`model` 字段替换为目标 ID）。客户端不传 `thinking` 与显式传 `thinking: {type: disabled}` 发给上游的内容相同，得到相同的 key；与 `thinking: {type: enabled}` 不同。
- **排除**的字段（不影响输出）：`stream`、`stream_options`、`user`。其余字段**全部参与**，包括网关不认识的字段——新增参数默认参与 key，宁可少命中，不能错命中。
- **规范化的原则：上游解析后看到的内容不同，就不共用缓存**。因此只做 JSON 层面没有语义的规范化：
  - 对象键按字典序排序、去掉键值之间无意义的空白：RFC 8259 中 JSON 对象的键是无序的，上游解析后得到的是同一个对象；
  - 数字按上游实际看到的文本：网关已知的数值字段（`temperature` 等）会被网关解析后重新序列化，`0.7` 与 `0.70` 发给上游的是同一个值，key 相同；网关不认识的字段原样透传，数字保留原文（`json.Number`，不经过 float），原文不同（`1` 与 `1.0`）则 key 不同；
  - **不做** Unicode NFC 规范化：NFC 等价的两个字符串显示相同，但码点序列不同，分词器可能切出不同的 token，上游看到的输入不同；
  - **不做**单文本片段折叠：`[{"type":"text","text":"hi"}]` 与 `"hi"` 是不同的 JSON，上游套用模板时不保证得到相同的输入；
  - **不**去除首尾空白、不改大小写：这些都会改变上游看到的 prompt。
  - 代价：少数“看起来一样”的请求不能共用缓存，命中率略低；换来的是缓存永远不会因为规范化而返回一个上游本来可能给出不同结果的回答。
- **租户隔离**：租户 ID 在 key 里，语义缓存按租户标签过滤，不同租户永远不共享缓存。
- cache key 不包含 API Key ID：同一租户的不同 key 共享缓存（属于同一个组织）。

**资格（什么时候读/写缓存）**：

- `temperature = 0` 的输出也**不完全确定**：GPU 浮点运算的顺序、服务端的动态批处理、MoE 的路由都会让同样的输入偶尔得到不同的输出；各家文档也只说“基本确定”。**缓存会让它变成完全确定**——在 TTL 内同样的请求永远得到同一个回答。对大多数场景这是好事（一致、便宜），但会改变语义：例如调用方想通过重试得到一个不同的回答，缓存会让重试无效。
- 因此资格的定义：
  - 请求头 `X-Gateway-Cache: allow`：**客户端显式允许缓存**，不论 temperature（调用方接受“相同请求得到相同回答”）；
  - 请求头 `X-Gateway-Cache: bypass`：不读也不写；
  - 请求头 `X-Gateway-Cache: refresh`：不读但写入（强制刷新一条缓存）；
  - 没有请求头：只有 `temperature` **显式为 0** 时才使用缓存（未传 temperature 时上游默认值通常是 1，不缓存）；别名可以用 `cache.exact.implicit_temperature_zero: false` 关闭这条规则，只接受显式 allow。
  - OpenAI SDK 都支持 `extra_headers`，不需要改请求体。
- 别名级开关 `models[].cache.exact.enabled`（默认开启）与 TTL（默认 1h）。

### 16.6 写入与不缓存的情况

- 写入在响应完成后**异步**进行（有界队列，满了丢弃并计数），不增加请求延迟。
- **不缓存**：
  - 错误响应（任何非 200，包括流开始后以 error 事件结束的流）；
  - 不完整的流：上游中途断开、客户端中途断开、没有收到 `[DONE]`；
  - `finish_reason` 不在 `stop`、`length`、`tool_calls` 中的响应——尤其是 `content_filter`（被内容过滤的响应不应被重复返回，过滤策略也可能变化）；`length` 可以缓存，因为 `max_tokens` 在 key 里，同样的请求本来就会被同样截断；
  - fallback 目标的响应（§16.3）；
  - `n > 1` 且任一 choice 不满足上述条件。
- 存储内容：完整的响应 JSON（含 usage）、来源目标、版本、写入时间；**不单独存储 prompt 原文**（key 是哈希；语义缓存只存向量）。

### 16.7 命中时的回放

- **非流式**：返回缓存的响应 JSON，`id` 换成新的 `chatcmpl-…`、`created` 换成当前时间（避免客户端以 id 去重时把两次请求当成一次）。
- **流式**：把缓存的完整响应拆成 SSE chunk 回放，不加人为延迟：
  1. 角色 chunk（`delta.role = "assistant"`）；
  2. 正文按约 32 个字符切成若干 `delta.content` chunk（工具调用作为一个 `delta.tool_calls` chunk）；
  3. 带 `finish_reason` 的 chunk；
  4. **只有客户端请求了 `stream_options.include_usage` 才发送 usage chunk**（与未命中时的规则一致，见 Phase 1 的流式转发）；
  5. `data: [DONE]`。
- usage 中的数值为原始响应的 usage（这次请求“本来要”消耗的 token），网关的计量（Phase 7）把命中记为 0 成本并单独统计“节省的成本”。
- 命中时 TTFT 与首个正文 token 时间都很小，指标带 `cache_hit` 维度，SLO 面板可以区分。

### 16.8 singleflight

- **只做进程内合并**，key 为 cache key。
- **不做跨实例的分布式锁**：跨实例的重复调用最多是实例数 N 次（N 很小）；分布式锁要在每次未命中时多一次 Redis 往返，持有锁的实例崩溃时其他等待者要等锁超时，还要实现“等待—轮询—超时后自己调用”的协议。用确定的、很小的重复成本，换掉一个每次请求都要付的延迟和一个新的故障模式。
- **非流式**：第一个请求（leader）用**脱离请求的 context**（`context.WithoutCancel` + 别名超时）调用上游，结果分发给所有等待者；**等待者计数**降为 0（所有客户端都断开）时才取消上游调用。避免“leader 的客户端断开导致所有等待者一起失败”。
- **流式**：
  - 有进行中的同 key 调用时（leader 是流式或非流式都一样，`stream` 不在 key 里），流式请求**等待它完成后从结果回放**；等待上限为首选目标的 TTFT 超时，超时则自己调用上游。
  - 没有进行中的调用时，流式请求自己成为 leader：边向自己的客户端转发边拼装完整响应，完成后分发给等待者并写缓存。流式 leader 使用自己的请求 context（客户端断开就中断上游），此时等待者收到“leader 失败”，各自调用上游。
  - 取舍（与 §5.5 相同）：等待者的 TTFT 退化为 leader 的完整生成时间，换来不需要实时 fan-out 广播（慢消费者、晚加入者的补发、广播缓冲的内存上限）。
- 等待者的限流：等待者已经预扣了 RPM+TPM，拿到 leader 的结果后按**实际用量 0** 对账（没有消耗上游 token），效果与缓存命中相同；上游名额只由 leader 持有。
- leader 的结果不可缓存（错误、不完整、fallback）时，等待者**各自调用上游**，而不是复用一个错误。

### 16.9 语义缓存

- **默认关闭**。别名配置 `models[].cache.semantic: off | opt_in | on`：`off` 不使用；`opt_in` 只对开启了语义缓存的租户生效（`tenants.semantic_cache` 字段，Admin API 可修改，进入授权快照）；`on` 对所有租户生效。资格判断同 §16.5（显式 allow 或 temperature = 0）。
- **只在精确缓存未命中时查询**；只对**最后一条用户消息**做 embedding，其余部分（system prompt、历史消息、所有参数）的规范化哈希作为 `ctx` 标签精确过滤：只有“除了最后一个问题，其他都完全相同”的请求之间才可能语义命中（§5.5，避免“上面那段代码有什么问题？”在不同对话之间互相命中）。
- **embedding 服务**：compose 的 `embedding` profile 运行 text-embeddings-inference（CPU）+ `BAAI/bge-small-zh-v1.5`（512 维，§5.5.1）。网关调用设**短超时**（默认 150ms），超时或出错就**跳过语义缓存**（按未命中处理），不影响请求。
- **向量索引**：缓存实例上的 `FT.CREATE {prefix}semcache ON HASH PREFIX 1 {prefix}sc: SCHEMA tenant TAG alias TAG ctx TAG version TAG vec VECTOR HNSW 6 TYPE FLOAT32 DIM 512 DISTANCE_METRIC COSINE`；查询 `(@tenant:{t} @alias:{a} @ctx:{h} @version:{v})=>[KNN 1 @vec $q AS dist]`，相似度 = 1 − 余弦距离，≥ 别名的阈值（`models[].cache.semantic_threshold`，默认取 §16.10 评测得到的值）即命中。
- **写入向量索引在响应完成后异步进行**，复用查询时已经算好的 embedding（不再调用一次）；写入队列有界，满了丢弃并计数。
- 指标：`llm_cache_embedding_seconds{result=ok|timeout|error}`。

### 16.10 语义缓存阈值评测

两种评测，**阈值以检索评测为准，成对评测作为参考**。数据与工具在 `tools/semeval/`，embedding 直接调用 embedding 服务（不经过网关），评测结果写入 DESIGN.md 与 README。

**数据集**（JSONL，以中文为主，与 embedding 模型匹配）：

- **成对数据**（`pairs.jsonl`：`{id, a, b, label: same|different, category, split}`）：
  - 正例（应命中）：同一问题的改写——换说法、换语序、口语与书面语、加减礼貌用语、同义词替换；
  - **难负例**（不应命中，但表面上非常相似），按类别分层：
    - 地点/实体不同：“北京到上海的高铁要多久” vs “北京到广州的高铁要多久”；
    - 正反操作：“如何开启双重认证” vs “如何关闭双重认证”；
    - 数字不同：“3 的阶乘是多少” vs “5 的阶乘是多少”、“预算 5000 元推荐笔记本” vs “预算 15000 元推荐笔记本”；
    - 时间/单位/范围不同、主语与宾语互换、否定（“哪些食物含麸质” vs “哪些食物不含麸质”）；
  - 普通负例（话题不同），用于对照。
  - **调参集与测试集分开**，按类别分层；阈值只在调参集上选，测试集只用来报告。
  - **测试集的难负例 ≥ 1000 个**：Wilson 95% 区间在 n = 1000 时，观测到 0.5% 的误命中，上界约 1.2%；观测到 0 个，上界约 0.4%——“误命中率 ≤ 1%”的结论才有统计意义。（n = 200 时，观测到 2 个误命中（1%），区间是 0.3% ~ 3.6%，什么也说明不了。）
- **规模化生成**：用 LLM 按类别生成（DeepSeek，生成脚本与提示词随数据集一起提交），再做规则检查（两句不完全相同、去重、长度范围、负例两句必须在关键成分上不同），最后**人工抽查**：每个类别随机抽样（共不少于 200 对）人工判断标签，抽查结果和发现的标签错误率随数据集一起记录。
- **数据集准备好后先给你审核**（包括抽查样本），审核通过再跑评测。

**成对评测**：对每一对计算余弦相似度，在调参集上扫描阈值（0.80 ~ 0.99，步长 0.005），选“**误命中率 ≤ 1% 时命中率最高**”的阈值；在测试集上报告命中率与误命中率，附 Wilson 95% 置信区间，并按难负例类别分别报告。

**检索评测（选阈值的依据）**：成对评测只回答“两句话像不像”；线上的问题是“在一个装满历史问题的索引里，查到的最近邻是不是对的”。索引越大，难负例周围的“近邻”越多，误命中率越高。

- 做法：先把一批**基础问题**写入向量索引（与生产相同的 RediSearch HNSW 索引），再用两类查询：
  - **改写查询**（基础问题的改写）：top-1 必须是对应的基础问题且相似度 ≥ 阈值才算**正确命中**；top-1 是别的问题且 ≥ 阈值算**错误命中**（返回了另一个问题的答案，比未命中更糟）；
  - **难负例查询**（与某个基础问题表面相似但含义不同）：top-1 相似度 ≥ 阈值即为**误命中**。
- 在**多个索引规模**下分别测量（基础问题 + 填充问题：1k、5k、20k 条），填充问题来自同样的生成流程、话题分布广。报告每个规模下的正确命中率、错误命中率、误命中率（附 Wilson 区间），观察误命中率随索引规模的变化。
- **阈值的选择**：在**最大的索引规模**上，选“（误命中 + 错误命中）≤ 1% 时正确命中率最高”的阈值。生产中按租户、别名、上下文哈希过滤（§16.9）后，单次查询面对的候选集远小于整个索引，因此用最大规模选出的阈值是偏保守的。
- 成对评测的阈值与检索评测的阈值并列写出，差异本身说明了索引规模的影响。

### 16.11 回放数据集的命中率

- 命中率完全取决于请求分布，**不报告单一数字**。回放实验（mock 上游，`tools/cachereplay`）明确写出前提：
  - 唯一问题池大小 K、请求总数 N、问题被选中的分布（均匀、Zipf s = 1.0、Zipf s = 1.2）；
  - 改写比例（多少比例的重复请求是改写而不是原文，只有语义缓存能命中这部分）；
  - temperature = 0 / 显式 allow 的请求比例；
  - TTL 与回放时长的关系。
- 输出为表格：每种分布下 精确命中率 / 语义命中率 / 总命中率 / 命中与未命中的延迟对比，并说明“真实流量的命中率需要在生产上观测，回放结果只说明机制按预期工作”。
- 这些结果用于 Phase 8 的压测报告（场景 5），简历上的数字只能来自这里的实测。

### 16.12 指标

| 指标 | 说明 |
|---|---|
| `llm_cache_lookups_total{layer, result}` | `layer` = exact / semantic；`result` = hit / miss / version_mismatch / skipped（不满足资格、embedding 超时、缓存实例不可用） |
| `llm_cache_hits_total{layer}` | Phase 1 已注册，按层的命中数 |
| `llm_cache_saved_tokens_total{model, type}`、`llm_cache_saved_cost_usd_total{model}` | 命中节省的 token 与成本，按原始响应的 usage 与目标单价计算（§16.13） |
| `llm_cache_embedding_seconds{result}` | embedding 耗时（含超时） |
| `llm_cache_semantic_similarity{outcome}` | 语义查询最近邻的相似度分布，`outcome` = hit / miss。分桶在阈值附近加密（0.80 ~ 1.00 每 0.01 一个桶）：hit 的分布显示命中离阈值多远，miss 中贴近阈值的部分提示阈值可能偏高 |
| `llm_cache_coalesced_total{model}` | 被 singleflight 合并、没有调用上游的请求数 |
| `llm_cache_write_dropped_total{layer}` | 异步写入队列满而丢弃的次数 |
| `llm_cache_version_changes_total{target}` | 目标版本变化次数（§16.4） |

Dashboard 的缓存组（Phase 5 的占位面板）替换为：按层命中率、节省的成本、embedding 耗时 P95、相似度分布（hit/miss 叠加）、合并的请求数；数据检查不再豁免缓存组。

### 16.13 单价

- **单价放在目标配置里（`models[].targets[].price`），作为长期方案**，不建 `model_prices` 表（§4 中的该表作废）。单价跟着上游模型走，与路由配置一起评审和发布；价格变化是低频事件，改配置、滚动发布即可。
- 三项，均为**每百万 token、美元**（上游以其他币种计价时按配置时的汇率换算，配置里注明）：
  - `input_cache_hit`：命中上游 prompt 缓存的输入 token（DeepSeek 的 `prompt_cache_hit_tokens`、OpenAI 的 `prompt_tokens_details.cached_tokens`）；
  - `input_cache_miss`：其余输入 token；
  - `output`：输出 token。**思考模式的推理 token 按输出计价**——它们本来就包含在 `completion_tokens` 里（`completion_tokens_details.reasoning_tokens` 只是其中的明细），不单独定价。
- 上游 usage 没有返回缓存命中明细时，全部输入按 `input_cache_miss` 计价（偏高、保守）。`openai.Usage` 增加这几个可选字段的解析。
- **Phase 7 的计量**在写入用量事件和 `usage_daily` 时**保存当时的单价快照**（事件里带三项单价和算好的成本；`usage_daily` 把单价作为分组的一部分，同一天内调价会形成两行），**不事后用最新单价重算**：历史账单反映的是当时实际的价格，改配置不会改写过去的成本。
- 缓存“节省的成本”同样用原始响应 usage 的拆分和当时的单价计算。

### 16.14 测试

- 单元测试：规范化（键顺序、NFC、单文本片段折叠、数字原文、排除字段、目标默认参数参与 key）；资格判断（allow / bypass / refresh / temperature）；不缓存的情况；流式回放（include_usage 控制 usage chunk、`[DONE]`、工具调用）；版本不一致视为未命中；singleflight（非流式等待者计数、leader 客户端断开不影响等待者、全部等待者离开才取消上游、流式等待后回放、leader 失败时等待者各自调用）；语义缓存超时跳过。
- 集成测试（真实 Redis Stack）：精确缓存读写与 TTL；`allkeys-lru` 实例上的淘汰；向量索引的创建、KNN 查询、按 tenant/ctx/version 过滤、被淘汰的 key 从索引中消失；embedding 服务用 httptest 模拟（固定向量），评测才用真实模型。
- 端到端：compose 增加 `redis-cache`（默认）与 `embedding`（profile）；smoke 增加 temperature=0 的重复请求命中、`bypass`、流式命中回放；dashboard 数据检查覆盖缓存组。

### 16.15 交付与提交

缓存 Redis 实例与配置；目标单价与 usage 明细解析；精确缓存；singleflight；流式回放；语义缓存与 embedding 客户端；租户开关（迁移 + Admin API）；指标与 dashboard；`tools/semeval`（数据集生成、成对评测与检索评测，数据集审核后运行）；`tools/cachereplay`（回放实验）。分几次提交，评测与回放结果写入文档后打 tag `phase-6`。
