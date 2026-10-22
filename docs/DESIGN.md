# LLM Gateway 设计文档（v0.3，已确认）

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
| 5 | 配额 + TPM 预扣 | 缓存未命中才真正要花上游 token |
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

```go
package ratelimit

type Decision struct {
    Allowed    bool
    Dimension  string        // rpm | tpm | quota_daily | quota_monthly
    Limit      int64
    Remaining  int64
    RetryAfter time.Duration
    ResetAfter time.Duration
    Degraded   bool          // Redis 不可用时按降级策略做出的决定
}

type Limiter interface {
    AllowRequest(ctx context.Context, keyID string, rpm int64) (Decision, error)
    // ReserveTokens 原子地检查 TPM + 日/月配额并预扣；返回 Reservation 用于对账。
    ReserveTokens(ctx context.Context, p ReserveParams) (Decision, *Reservation, error)
}

type Reservation struct{ /* keyID, estimated, periods... */ }
// Reconcile 用真实 usage 多退少补；必须调用一次（失败/取消时以已知 usage 或 0 对账）。
func (r *Reservation) Reconcile(ctx context.Context, actualTokens int64) error

// 上游侧
type UpstreamGuard interface {
    Acquire(ctx context.Context, provider, keyID string) (release func(), err error)
}
```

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

CREATE TABLE model_prices (
    upstream_model        TEXT NOT NULL,
    provider              TEXT NOT NULL,
    input_usd_per_mtok    NUMERIC(12,6) NOT NULL,
    output_usd_per_mtok   NUMERIC(12,6) NOT NULL,
    effective_from        DATE NOT NULL,
    PRIMARY KEY (provider, upstream_model, effective_from)  -- 价格有历史，按事件日期取
);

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
- **成本** 在 metering consumer 里按事件日期查 `model_prices` 计算，而不是网关计算——价格变更不需要重启网关，也方便事后重算。

---

## 5. 关键设计决策

### 5.1 限流算法：令牌桶（Redis + Lua）

| 算法 | 突发 | 精度 | Redis 开销 | 结论 |
|---|---|---|---|---|
| 固定窗口 | 窗口边界 2× 突发 | 差 | 1 个 INCR | ✗ |
| 滑动日志 | 无 | 精确 | ZSET 存每个请求，TPM 场景下无法表达“一次扣 N” | ✗ |
| 滑动窗口计数 | 近似 | 较好 | 2 个计数器 | 可选 |
| **令牌桶** | 可控（capacity） | 好 | 1 个 HASH | ✓ |

选令牌桶的核心理由：**TPM 天然是“一次扣 N 个令牌”且需要“退还”**，令牌桶的状态就是一个余额数字，预扣/退款/欠账都是加减法；滑动窗口要退款得找到原来那条记录。此外 LLM 请求天然突发，capacity 让短时突发被容忍。

**Lua 脚本要点**
- 用 `redis.call('TIME')` 取时间而不是客户端时间——多实例时钟漂移会导致令牌凭空增减（Redis 7 默认 effects replication，脚本内调用 TIME 是安全的）。
- **Key 命名统一使用 hash tag**：`rl:{key_id}:rpm`、`rl:{key_id}:tpm`、`quota:{key_id}:d:20261021`、`quota:{key_id}:m:202610`；上游侧 `up:{provider:upkey_id}:rate`、`up:{provider:upkey_id}:conc`。同一个 key_id 的所有状态落在同一 slot，单个 Lua 脚本可以同时操作它们（Redis Cluster 要求脚本访问的 key 在同一 slot），单机 Redis 下 hash tag 无副作用，今后切 Cluster 不用改代码。
- 状态：`HSET rl:{key_id}:tpm tokens <float> ts <ms>`，`PEXPIRE` 为填满时间的 2 倍，冷 key 自动回收。
- **RPM、TPM、日配额、月配额在一个脚本里原子检查**：任何一个不通过就全部不扣。否则会出现 RPM 扣了但 TPM 拒绝的“漏扣”。
- 返回 `allowed, remaining, retry_after_ms, 哪个维度拒绝`，直接映射成 `Retry-After` 与 `x-ratelimit-{limit,remaining,reset}-{requests,tokens}`（与 OpenAI 的响应头命名一致）。

**TPM 预扣与对账**
- 预扣 = `estimate(prompt) + (max_tokens ?? 默认上限)`。客户端不传 `max_tokens` 时用模型配置的 `default_max_tokens`，否则预扣会非常保守（按上下文窗口）导致 TPM 利用率低——这是精度和利用率的取舍，写进 README。
- 对账：`delta = actual - reserved`。退款时余额不超过 capacity；**超额时允许余额为负（欠账）**，后续请求自然等待——比在请求结束时“拒绝”合理，因为 token 已经花了。
- **欠账下限**：余额最低为 `-max_debt`（默认 `max_debt = capacity`，即最多欠一个桶）。不设下限时，一次严重低估（如未传 `max_tokens` 的长输出）会让这个 key 被锁很久，惩罚与过错不成比例。被截掉的超额部分**不会丢失**：日/月配额计数器不设下限，计量也按真实 usage 记账——下限只限制“限速惩罚”，不影响“计费”。
- **Retry-After 计算**：被拒绝时需要的令牌数是 `need = cost - balance`（余额为负时即 `欠账额 + 本次 cost`），`retry_after = ceil(need / refill_rate)`。余额为负时这正是“欠账额 ÷ 补充速率”再加上本次所需；客户端按这个值等待后重试，大概率一次通过，而不是盲目退避。`need > capacity` 的请求永远不可能通过（单次请求超过桶容量），直接返回 429 并在 message 中说明，不给 Retry-After。
- 客户端中途断开：流式下以已收到的 chunk 数估算 completion tokens（include_usage 的最终 chunk 可能没收到），保守按估算对账。
- 配额同理：Redis 中 `quota:{keyID}:d:20261021`、`quota:{keyID}:m:202610` 计数，TTL 到周期结束 + 缓冲。

**Redis 不可用时的降级（可配置 `ratelimit.on_redis_error: open | closed | local`）**
- `fail-open`：放行。可用性优先，代价是限流失效期间上游额度可能被打爆——但上游自己会 429，KeyPool 冷却兜底。
- `fail-closed`：拒绝（503）。适合按量严格计费、超额代价高的场景，代价是 Redis 抖动 = 网关全挂，把 Redis 变成了单点。
- **`local`（推荐默认）**：退化为进程内令牌桶，每实例限额 = 全局限额 / N。限流仍然存在，只是精度下降。Redis 恢复后自动切回。
  - **N 用配置写死**（`ratelimit.local_fallback.instances`），不做动态发现：Redis 挂掉时恰恰没有可靠的成员信息来源，动态发现会把一个降级问题变成分布式共识问题。
  - **偏差分析**（全局限额 L，配置 N，实际实例 M）：
    - 负载均衡且 M = N：有效全局限额 = L，准确。
    - 负载不均：某个 key 的流量集中在 k 个实例上（如长连接复用、Nginx `ip_hash`），它最多拿到 `k·L/N`，**偏严**。最极端的单实例情况只有 L/N。
    - M > N（扩容后没改配置）：各实例都允许 L/N，最多放行 `M·L/N`，**偏松**。
    - M < N（缩容/实例宕机）：最多 `M·L/N`，**偏严**。
    - 结论：只有 M > N 时会超出全局限额，所以 N 应配置为**最大**实例数；负载不均只会导致偏严、不会超限。这些写入 README，并在降级期间打 `llm_ratelimit_degraded` 指标。
- 配额检查建议与 RPM/TPM 分开配置：配额是“钱”，可以选 closed；RPM/TPM 是“保护”，选 local。
- 熔断 Redis 本身：Redis 调用超时设得很短（如 20ms），连续失败后短路一段时间直接走降级，避免每个请求都等超时。

**上游侧**
- 速率：同一套令牌桶，key 为 `up:{provider}:{upstreamKeyID}`，配置值来自上游官方限额。
- 并发：**Redis ZSET 租约信号量**（member = 请求 ID，score = 过期时间；Lua 中先 `ZREMRANGEBYSCORE` 清过期租约再 `ZCARD` 判断）。租约带 TTL 是为了防止实例崩溃导致许可永久泄漏；长流式请求需要续租。备选是进程内信号量（每实例 = 总数/N），实现简单但扩缩容时不准。

### 5.2 两级认证缓存

- L1：进程内 expirable LRU，TTL 30s；L2：Redis，TTL 5min；L3：PG。无效 key 负缓存 10s。
- **失效**：先改 PG → 再删 Redis → 再 Pub/Sub 广播，各实例清 L1；Pub/Sub 不保证送达，最坏生效延迟 = L1 TTL（30s）。
- 缓存的是 key 的“授权快照”，不缓存明文。完整设计（失效顺序的理由、延迟双删、租户停用）见 §10.3。

### 5.3 熔断器（自研）

- 粒度：provider + 上游模型。**状态在每个实例本地**，不放 Redis。理由：(1) 熔断是“我观察到的下游健康度”，每个实例独立判断是业界通行做法（gobreaker、resilience4j、Envoy outlier detection 都是本地的）；(2) 共享状态意味着每次上游调用都多一次 Redis 往返，且 Redis 故障会和熔断逻辑耦合。代价：N 个实例各自需要累积足够样本才会打开，可以接受。
- 滑动窗口：**基于时间的环形桶**（如 10 个 × 1s），每桶记录 total / failures / slow；O(1) 更新，读窗口时求和。
- 打开条件：窗口内请求数 ≥ `min_requests`（避免 2 个请求失败 1 个就 50% 熔断）且（失败率 ≥ `failure_rate` 或 慢调用比例 ≥ `slow_call_rate`）。
- Open → `open_duration` 后 → Half-Open：最多放行 `half_open_max_probes` 个并发探测；全部成功 → Closed（清空窗口），任一失败 → Open。
- **什么算失败**：5xx、超时、连接错误。**不算**：4xx 客户端错误（用户的错，不代表上游不健康）、客户端取消（ctx.Canceled）、上游 429（这是 *key 级*问题，交给 KeyPool 冷却，而不是把整个 provider 熔断）。
- 与 **sony/gobreaker** 对比：gobreaker 使用固定间隔内的计数（`Interval` 到期清零）+ 用户自定义 `ReadyToTrip(counts)`，没有慢调用概念，没有真正的滑动窗口（间隔边界计数突然归零）。本实现更接近 **resilience4j**：滑动窗口 + 失败率 + 慢调用率 + 最小请求数。generation 机制与 gobreaker 相同。

### 5.4 重试与 Fallback 编排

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
  quota_on_redis_error: closed
  expected_instances: 3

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
- 文件：`migrations/00001_init.sql`（tenants、api_keys、quotas、usage_daily、audit_log 及触发器），`migrations/embed.go` 中 `//go:embed *.sql` 打包进二进制。后续阶段各自追加迁移文件（Phase 7 的 processed_events、model_prices、batches）。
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
