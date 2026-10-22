package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// UnknownLabel 用于还不知道取值的标签（例如请求体解析失败时的 model）。
// 标签值绝不能直接取自客户端输入：任意 model 字符串会让时间序列数量失控。
const UnknownLabel = "unknown"

// Metrics 集中定义网关的全部 Prometheus 指标。
//
// 所有指标在 Phase 1 一次性注册，名称和标签就此固定；各阶段只负责在对应位置埋点，
// dashboard 和告警规则可以先于实现编写。标签基数约束：
// model 是逻辑别名、provider 来自配置、tenant 是企业内部租户（几十到几百）——
// 绝不使用 api_key、request_id、user 作为标签。
type Metrics struct {
	registry *prometheus.Registry

	Requests        *prometheus.CounterVec   // llm_requests_total{model, provider, status, cache_hit}
	RequestDuration *prometheus.HistogramVec // llm_request_duration_seconds{model, provider, stream}
	TTFT            *prometheus.HistogramVec // llm_time_to_first_token_seconds{model, provider}
	Tokens          *prometheus.CounterVec   // llm_tokens_total{model, provider, type}

	// Phase 5（DESIGN.md §15.2）。
	FirstContent    *prometheus.HistogramVec // llm_time_to_first_content_token_seconds{model, provider}
	Processing      *prometheus.HistogramVec // gateway_processing_seconds{model, stream}
	ResilienceWait  *prometheus.HistogramVec // gateway_resilience_wait_seconds{model, kind}
	Recovered       *prometheus.CounterVec   // llm_requests_recovered_total{model, mechanism}
	UpstreamBalance *prometheus.GaugeVec     // llm_upstream_balance{provider, key_id, currency}
	UpstreamUsable  *prometheus.GaugeVec     // llm_upstream_available{provider, key_id}
	BalanceAlert    *prometheus.GaugeVec     // llm_upstream_balance_alert_threshold{provider}
	BalancePollFail *prometheus.CounterVec   // llm_upstream_balance_poll_failures_total{provider, key_id}

	// 缓存（Phase 6，DESIGN.md §16.12）。CacheHits 在上面（Phase 1 已注册）。
	CacheLookups        *prometheus.CounterVec   // llm_cache_lookups_total{layer, result}
	CacheSavedTokens    *prometheus.CounterVec   // llm_cache_saved_tokens_total{model, type}
	CacheSavedCost      *prometheus.CounterVec   // llm_cache_saved_cost_usd_total{model}
	CacheEmbedding      *prometheus.HistogramVec // llm_cache_embedding_seconds{result}
	CacheSimilarity     *prometheus.HistogramVec // llm_cache_semantic_similarity{outcome}
	CacheCoalesced      *prometheus.CounterVec   // llm_cache_coalesced_total{model}
	CacheWriteDropped   *prometheus.CounterVec   // llm_cache_write_dropped_total{layer}
	CacheVersionChanges *prometheus.CounterVec   // llm_cache_version_changes_total{target}

	// 以下指标由后续阶段埋点。
	CostUSD               *prometheus.CounterVec   // llm_cost_usd_total{model, tenant}（Phase 7）
	CacheHits             *prometheus.CounterVec   // llm_cache_hits_total{layer}（Phase 6）
	RateLimitRejections   *prometheus.CounterVec   // llm_ratelimit_rejections_total{dimension}（Phase 3）
	RateLimitDegraded     prometheus.Gauge         // llm_ratelimit_degraded：1 表示 Redis 不可用、限流已降级（Phase 3）
	RedisOpDuration       *prometheus.HistogramVec // gateway_redis_op_duration_seconds{op}（Phase 3）
	RedisBreakerState     prometheus.Gauge         // gateway_redis_breaker_state：0=closed 1=open（Phase 3）
	CircuitBreakerState   *prometheus.GaugeVec     // llm_circuit_breaker_state{provider, model}，0=closed 1=half_open 2=open（Phase 4）
	Fallbacks             *prometheus.CounterVec   // llm_fallback_total{from, to}（Phase 4）
	UpstreamKeyCooldowns  *prometheus.CounterVec   // llm_upstream_key_cooldowns_total{provider, reason}（Phase 4）
	UpstreamKeysAvailable *prometheus.GaugeVec     // llm_upstream_keys_available{provider}（Phase 4）
	UpstreamAttempts      *prometheus.CounterVec   // llm_upstream_attempts_total{provider, model, outcome}（Phase 4）

	Inflight prometheus.Gauge // gateway_inflight_requests

	// 认证与管理面（Phase 2）。
	AuthRequests             *prometheus.CounterVec // gateway_auth_requests_total{result}
	AuthCacheLookups         *prometheus.CounterVec // gateway_auth_cache_lookups_total{layer=l1|l2|db, result}
	AuthInvalidations        *prometheus.CounterVec // gateway_auth_invalidations_total{source=local|pubsub|reconnect_flush}
	AuthInvalidationFailures *prometheus.CounterVec // gateway_auth_invalidation_failures_total{op=delete|publish}
	AdminAuthFailures        prometheus.Counter     // gateway_admin_auth_failures_total
}

// 桶边界针对 LLM 调用定制：默认桶（5ms~10s）对动辄几十秒的生成请求没有分辨率。
var (
	// 总耗时：覆盖到 10 分钟（别名超时最长 360s）。
	durationBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600}
	// TTFT 与首个正文 token：实测 300~450ms 附近最密；1s、3s 是 SLO 阈值。
	ttftBuckets = []float64{0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 20, 30, 60}
	// 网关处理开销：下限 0.1ms，0.1ms~5ms 加密（压测报告的“网关自身增加的延迟”）；50ms 是 SLO 阈值。
	processingBuckets = []float64{0.0001, 0.0002, 0.0003, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004,
		0.005, 0.0075, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1}
	// 语义相似度：阈值附近（0.80~1.00）每 0.01 一个桶。
	similarityBuckets = []float64{0.5, 0.6, 0.7, 0.75, 0.8, 0.81, 0.82, 0.83, 0.84, 0.85, 0.86, 0.87, 0.88, 0.89,
		0.9, 0.91, 0.92, 0.93, 0.94, 0.95, 0.96, 0.97, 0.98, 0.99, 1}
	// 容错等待：上游名额排队最多 2s、单次退避最多 2s。
	waitBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}
)

// NewMetrics 创建并注册全部指标。使用独立的 Registry 而不是全局默认的，
// 这样测试可以各自创建实例，互不冲突。
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(), // goroutine 数、堆内存：流式压测场景要看
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	f := factory{reg}
	return &Metrics{
		registry: reg,
		Requests: f.counter("llm_requests_total", "Chat completion requests by outcome.",
			"model", "provider", "status", "cache_hit"),
		RequestDuration: f.histogram("llm_request_duration_seconds", "End-to-end chat completion latency as seen by the gateway.",
			durationBuckets, "model", "provider", "stream"),
		TTFT: f.histogram("llm_time_to_first_token_seconds", "Time from request arrival to the first streamed chunk sent to the client.",
			ttftBuckets, "model", "provider"),
		Tokens: f.counter("llm_tokens_total", "Tokens reported by upstream usage.",
			"model", "provider", "type"),
		FirstContent: f.histogram("llm_time_to_first_content_token_seconds", "Time from request arrival to the first answer chunk (content or tool_calls; excludes role and reasoning chunks).",
			ttftBuckets, "model", "provider"),
		Processing: f.histogram("gateway_processing_seconds", "Gateway's own processing time: total - upstream time - resilience waits.",
			processingBuckets, "model", "stream"),
		ResilienceWait: f.histogram("gateway_resilience_wait_seconds", "Time spent waiting for upstream capacity (upstream_queue) or before retries (retry_backoff), per request.",
			waitBuckets, "model", "kind"),
		Recovered: f.counter("llm_requests_recovered_total", "Successful requests that needed a key switch, retry or fallback.",
			"model", "mechanism"),
		UpstreamBalance: f.gauge("llm_upstream_balance", "Upstream account balance per key (polled).",
			"provider", "key_id", "currency"),
		UpstreamUsable: f.gauge("llm_upstream_available", "Whether the upstream reports the key's account as usable (1) or not (0).",
			"provider", "key_id"),
		BalanceAlert: f.gauge("llm_upstream_balance_alert_threshold", "Configured balance below which UpstreamBalanceLow fires.",
			"provider"),
		BalancePollFail: f.counter("llm_upstream_balance_poll_failures_total", "Failed balance polls.",
			"provider", "key_id"),
		CostUSD: f.counter("llm_cost_usd_total", "Estimated upstream cost in USD.",
			"model", "tenant"),
		CacheHits: f.counter("llm_cache_hits_total", "Response cache hits by layer.",
			"layer"),
		RateLimitRejections: f.counter("llm_ratelimit_rejections_total", "Requests rejected by user-side rate limits and quotas.",
			"dimension"),
		RateLimitDegraded: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "llm_ratelimit_degraded", Help: "1 when Redis is unavailable and rate limiting runs in its degraded mode.",
		})).(prometheus.Gauge),
		RedisOpDuration: f.histogram("gateway_redis_op_duration_seconds", "Latency of rate limiter Redis operations, including failures and timeouts.",
			[]float64{0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.03, 0.05, 0.1}, "op"),
		RedisBreakerState: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_redis_breaker_state", Help: "Rate limiter Redis short-circuit state: 0=closed, 1=open (requests bypass Redis).",
		})).(prometheus.Gauge),
		CircuitBreakerState: f.gauge("llm_circuit_breaker_state", "Circuit breaker state: 0=closed, 1=half_open, 2=open.",
			"provider", "model"),
		Fallbacks: f.counter("llm_fallback_total", "Requests served by a fallback target.",
			"from", "to"),
		UpstreamKeyCooldowns: f.counter("llm_upstream_key_cooldowns_total", "Upstream API keys put into cooldown.",
			"provider", "reason"),
		Inflight: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_inflight_requests", Help: "Requests currently being served.",
		})).(prometheus.Gauge),
		UpstreamKeysAvailable: f.gauge("llm_upstream_keys_available", "Upstream API keys not in cooldown.",
			"provider"),
		UpstreamAttempts: f.counter("llm_upstream_attempts_total", "Upstream call attempts (including retries, key switches and fallbacks) and skipped targets.",
			"provider", "model", "outcome"),
		CacheLookups: f.counter("llm_cache_lookups_total", "Cache lookups by layer and result (hit, miss, version_mismatch, skipped).",
			"layer", "result"),
		CacheSavedTokens: f.counter("llm_cache_saved_tokens_total", "Upstream tokens not spent thanks to cache hits.",
			"model", "type"),
		CacheSavedCost: f.counter("llm_cache_saved_cost_usd_total", "Upstream cost not spent thanks to cache hits, at the configured target prices.",
			"model"),
		CacheEmbedding: f.histogram("llm_cache_embedding_seconds", "Embedding latency for semantic cache lookups, including timeouts.",
			[]float64{0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 1}, "result"),
		CacheSimilarity: f.histogram("llm_cache_semantic_similarity", "Similarity of the nearest semantic cache neighbour.",
			similarityBuckets, "outcome"),
		CacheCoalesced: f.counter("llm_cache_coalesced_total", "Requests served by another in-flight identical request (singleflight) without calling upstream.",
			"model"),
		CacheWriteDropped: f.counter("llm_cache_write_dropped_total", "Cache writes dropped because the async write queue was full or the write failed.",
			"layer"),
		CacheVersionChanges: f.counter("llm_cache_version_changes_total", "Observed model version changes per target (cache entries of older versions become misses).",
			"target"),
		AuthRequests: f.counter("gateway_auth_requests_total", "API key authentication outcomes.",
			"result"),
		AuthCacheLookups: f.counter("gateway_auth_cache_lookups_total", "Auth cache lookups by layer and result.",
			"layer", "result"),
		AuthInvalidations: f.counter("gateway_auth_invalidations_total", "Local auth cache invalidations by trigger.",
			"source"),
		AuthInvalidationFailures: f.counter("gateway_auth_invalidation_failures_total", "Failed shared-cache invalidation steps (cache_invalidation=degraded).",
			"op"),
		AdminAuthFailures: f.register(prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_admin_auth_failures_total", Help: "Admin API requests rejected for a missing or wrong admin token.",
		})).(prometheus.Counter),
	}
}

// Handler 暴露 /metrics。
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}

// Registry 供测试读取指标值。
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// TrackInflight 统计进行中的请求数（流式请求在整个流结束前都计入）。
func (m *Metrics) TrackInflight(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.Inflight.Inc()
		defer m.Inflight.Dec()
		next.ServeHTTP(w, r)
	})
}

// ChatRecord 是一次 chat completion 请求的结果摘要，handler 在请求结束时上报一次。
type ChatRecord struct {
	Model    string // 逻辑别名；未解析出来时为 UnknownLabel
	Provider string // 实际服务的 provider；未选出时为 UnknownLabel
	Stream   bool
	// Status 是请求的最终结果：通常就是 HTTP 状态码；客户端提前断开记为 499；
	// 流已开始后上游失败时，HTTP 层已经是 200，这里记录 error 事件对应的状态码，
	// 这样错误率才能反映真实的失败。
	Status           int
	CacheHit         string // "" 表示未命中，否则为 exact | semantic
	Duration         time.Duration
	TTFT             time.Duration // 仅流式且至少写出一个 chunk 时 > 0
	FirstContent     time.Duration // 仅流式：第一个正文 chunk 写出的时间
	PromptTokens     int
	CompletionTokens int
	// 用于拆分耗时：处理开销 = Duration - Upstream - QueueWait - BackoffWait。
	Upstream    time.Duration
	QueueWait   time.Duration
	BackoffWait time.Duration
	// Recovered 是救回请求的机制（key_switch | retry | fallback）；没有经历失败时为空。
	Recovered string
}

func (m *Metrics) ObserveChat(rec ChatRecord) {
	cache := rec.CacheHit
	if cache == "" {
		cache = "miss"
	}
	m.Requests.WithLabelValues(rec.Model, rec.Provider, strconv.Itoa(rec.Status), cache).Inc()
	m.RequestDuration.WithLabelValues(rec.Model, rec.Provider, strconv.FormatBool(rec.Stream)).Observe(rec.Duration.Seconds())
	if rec.TTFT > 0 {
		m.TTFT.WithLabelValues(rec.Model, rec.Provider).Observe(rec.TTFT.Seconds())
	}
	if rec.FirstContent > 0 {
		m.FirstContent.WithLabelValues(rec.Model, rec.Provider).Observe(rec.FirstContent.Seconds())
	}
	processing := max(rec.Duration-rec.Upstream-rec.QueueWait-rec.BackoffWait, 0)
	m.Processing.WithLabelValues(rec.Model, strconv.FormatBool(rec.Stream)).Observe(processing.Seconds())
	if rec.QueueWait > 0 {
		m.ResilienceWait.WithLabelValues(rec.Model, "upstream_queue").Observe(rec.QueueWait.Seconds())
	}
	if rec.BackoffWait > 0 {
		m.ResilienceWait.WithLabelValues(rec.Model, "retry_backoff").Observe(rec.BackoffWait.Seconds())
	}
	if rec.Recovered != "" {
		m.Recovered.WithLabelValues(rec.Model, rec.Recovered).Inc()
	}
	if rec.PromptTokens > 0 {
		m.Tokens.WithLabelValues(rec.Model, rec.Provider, "prompt").Add(float64(rec.PromptTokens))
	}
	if rec.CompletionTokens > 0 {
		m.Tokens.WithLabelValues(rec.Model, rec.Provider, "completion").Add(float64(rec.CompletionTokens))
	}
}

type factory struct{ reg *prometheus.Registry }

func (f factory) register(c prometheus.Collector) prometheus.Collector {
	f.reg.MustRegister(c)
	return c
}

func (f factory) counter(name, help string, labels ...string) *prometheus.CounterVec {
	return f.register(prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)).(*prometheus.CounterVec)
}

func (f factory) gauge(name, help string, labels ...string) *prometheus.GaugeVec {
	return f.register(prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)).(*prometheus.GaugeVec)
}

func (f factory) histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	return f.register(prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)).(*prometheus.HistogramVec)
}
