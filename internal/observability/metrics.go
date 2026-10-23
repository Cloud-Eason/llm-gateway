package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// UnknownLabel is used for labels whose value is not yet known (e.g. model when the request body fails to parse).
// Label values must never come straight from client input: arbitrary model strings would blow up the number of time series.
const UnknownLabel = "unknown"

// Metrics defines all of the gateway's Prometheus metrics in one place.
//
// All metrics were registered at once in Phase 1, fixing names and labels; each phase only instruments the relevant code,
// so dashboards and alert rules could be written before the implementation. Label cardinality constraints:
// model is the logical alias, provider comes from configuration, tenant is an internal tenant (tens to hundreds);
// api_key, request_id and user are never used as labels.
type Metrics struct {
	registry *prometheus.Registry

	Requests        *prometheus.CounterVec   // llm_requests_total{model, provider, status, cache_hit}
	RequestDuration *prometheus.HistogramVec // llm_request_duration_seconds{model, provider, stream}
	TTFT            *prometheus.HistogramVec // llm_time_to_first_token_seconds{model, provider}
	Tokens          *prometheus.CounterVec   // llm_tokens_total{model, provider, type}

	// Phase 5 (DESIGN.md §15.2).
	FirstContent    *prometheus.HistogramVec // llm_time_to_first_content_token_seconds{model, provider}
	Processing      *prometheus.HistogramVec // gateway_processing_seconds{model, stream}
	ResilienceWait  *prometheus.HistogramVec // gateway_resilience_wait_seconds{model, kind}
	Recovered       *prometheus.CounterVec   // llm_requests_recovered_total{model, mechanism}
	UpstreamBalance *prometheus.GaugeVec     // llm_upstream_balance{provider, key_id, currency}
	UpstreamUsable  *prometheus.GaugeVec     // llm_upstream_available{provider, key_id}
	BalanceAlert    *prometheus.GaugeVec     // llm_upstream_balance_alert_threshold{provider}
	BalancePollFail *prometheus.CounterVec   // llm_upstream_balance_poll_failures_total{provider, key_id}

	// Cache (Phase 6, DESIGN.md §16.12). CacheHits is above (registered in Phase 1).
	CacheLookups        *prometheus.CounterVec   // llm_cache_lookups_total{layer, result}
	CacheSavedTokens    *prometheus.CounterVec   // llm_cache_saved_tokens_total{model, type}
	CacheSavedCost      *prometheus.CounterVec   // llm_cache_saved_cost_usd_total{model}
	CacheEmbedding      *prometheus.HistogramVec // llm_cache_embedding_seconds{result}
	CacheSimilarity     *prometheus.HistogramVec // llm_cache_semantic_similarity{outcome}
	CacheCoalesced      *prometheus.CounterVec   // llm_cache_coalesced_total{model}
	CacheWriteDropped   *prometheus.CounterVec   // llm_cache_write_dropped_total{layer}
	CacheVersionChanges *prometheus.CounterVec   // llm_cache_version_changes_total{target}

	// Usage metering publisher (Phase 7a, DESIGN.md §17.3). CostUSD is below (registered in Phase 1).
	MeteringEvents     *prometheus.CounterVec // gateway_metering_events_total{result}
	MeteringQueue      prometheus.Gauge       // gateway_metering_queue_events
	MeteringSpoolBytes prometheus.Gauge       // gateway_metering_spool_bytes
	MeteringSpoolLimit prometheus.Gauge       // gateway_metering_spool_limit_bytes (spool_max_bytes, for the alert ratio)
	MeteringStalls     prometheus.Counter     // gateway_metering_stalls_total: Kafka clients replaced by the stall watchdog

	// The following metrics are instrumented in later phases.
	CostUSD               *prometheus.CounterVec   // llm_cost_usd_total{model, tenant} (Phase 7)
	CacheHits             *prometheus.CounterVec   // llm_cache_hits_total{layer} (Phase 6)
	RateLimitRejections   *prometheus.CounterVec   // llm_ratelimit_rejections_total{dimension} (Phase 3)
	RateLimitDegraded     prometheus.Gauge         // llm_ratelimit_degraded: 1 means Redis is unavailable and rate limiting is degraded (Phase 3)
	RedisOpDuration       *prometheus.HistogramVec // gateway_redis_op_duration_seconds{op} (Phase 3)
	RedisBreakerState     prometheus.Gauge         // gateway_redis_breaker_state: 0=closed 1=open (Phase 3)
	CircuitBreakerState   *prometheus.GaugeVec     // llm_circuit_breaker_state{provider, model}, 0=closed 1=half_open 2=open (Phase 4)
	Fallbacks             *prometheus.CounterVec   // llm_fallback_total{from, to} (Phase 4)
	UpstreamKeyCooldowns  *prometheus.CounterVec   // llm_upstream_key_cooldowns_total{provider, reason} (Phase 4)
	UpstreamKeysAvailable *prometheus.GaugeVec     // llm_upstream_keys_available{provider} (Phase 4)
	UpstreamAttempts      *prometheus.CounterVec   // llm_upstream_attempts_total{provider, model, outcome} (Phase 4)

	Inflight prometheus.Gauge // gateway_inflight_requests

	// Authentication and admin plane (Phase 2).
	AuthRequests             *prometheus.CounterVec // gateway_auth_requests_total{result}
	AuthCacheLookups         *prometheus.CounterVec // gateway_auth_cache_lookups_total{layer=l1|l2|db, result}
	AuthInvalidations        *prometheus.CounterVec // gateway_auth_invalidations_total{source=local|pubsub|reconnect_flush}
	AuthInvalidationFailures *prometheus.CounterVec // gateway_auth_invalidation_failures_total{op=delete|publish}
	AdminAuthFailures        prometheus.Counter     // gateway_admin_auth_failures_total
}

// Bucket boundaries are tailored for LLM calls: the default buckets (5ms~10s) have no resolution for generations that take tens of seconds.
var (
	// Total duration: covers up to 10 minutes (the longest alias timeout is 360s).
	durationBuckets = []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 180, 300, 600}
	// TTFT and first content token: densest around the measured 300~450ms; 1s and 3s are SLO thresholds.
	ttftBuckets = []float64{0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 1.5, 2, 3, 5, 10, 20, 30, 60}
	// Gateway processing time: floor 0.1ms, denser between 0.1ms and 5ms (the "latency added by the gateway itself" in the load test report); 50ms is the SLO threshold.
	processingBuckets = []float64{0.0001, 0.0002, 0.0003, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004,
		0.005, 0.0075, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1}
	// Semantic similarity: one bucket per 0.01 from 0.80, and per 0.001 above 0.99, where the evaluated threshold (0.993) sits
	// and hit rates change by several points per 0.001 (DESIGN.md §16.10).
	similarityBuckets = []float64{0.5, 0.6, 0.7, 0.75, 0.8, 0.81, 0.82, 0.83, 0.84, 0.85, 0.86, 0.87, 0.88, 0.89,
		0.9, 0.91, 0.92, 0.93, 0.94, 0.95, 0.96, 0.97, 0.98, 0.99, 0.991, 0.992, 0.993, 0.994, 0.995, 0.996, 0.997, 0.998, 0.999, 1}
	// Resilience wait: upstream permit queuing is at most 2s, a single backoff at most 2s.
	waitBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}
)

// NewMetrics creates and registers all metrics. It uses a dedicated Registry rather than the global default,
// so tests can each create their own instance without conflicts.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(), // goroutine count, heap memory: needed for streaming load tests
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
		MeteringEvents: f.counter("gateway_metering_events_total",
			"Usage events by result: sent, spooled, replayed, dropped_buffer_full, dropped_spool_full, dropped_too_old.",
			"result"),
		MeteringQueue: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_metering_queue_events", Help: "Usage events waiting in the publisher's in-memory queue.",
		})).(prometheus.Gauge),
		MeteringSpoolBytes: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_metering_spool_bytes", Help: "Bytes of usage events in the disk spool, waiting for Kafka.",
		})).(prometheus.Gauge),
		MeteringSpoolLimit: f.register(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_metering_spool_limit_bytes", Help: "Configured size cap of the metering spool (metering.spool_max_bytes).",
		})).(prometheus.Gauge),
		MeteringStalls: f.register(prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_metering_stalls_total",
			Help: "Times the metering publisher replaced its Kafka client because nothing was acknowledged for metering.stall_timeout.",
		})).(prometheus.Counter),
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

// Handler exposes /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry})
}

// Registry lets tests read metric values.
func (m *Metrics) Registry() *prometheus.Registry { return m.registry }

// TrackInflight counts in-flight requests (streaming requests count until the stream ends).
func (m *Metrics) TrackInflight(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.Inflight.Inc()
		defer m.Inflight.Dec()
		next.ServeHTTP(w, r)
	})
}

// ChatRecord summarizes the outcome of one chat completion request; the handler reports it once when the request finishes.
type ChatRecord struct {
	Model    string // logical alias; UnknownLabel when not resolved
	Provider string // provider that actually served the request; UnknownLabel when none was selected
	Stream   bool
	// Status is the final outcome of the request: usually the HTTP status code; an early client disconnect is recorded as 499;
	// when the upstream fails after the stream has started, the HTTP layer already sent 200, so the status matching the error event is recorded here,
	// so the error rate reflects real failures.
	Status           int
	CacheHit         string // "" means miss, otherwise exact | semantic
	Duration         time.Duration
	TTFT             time.Duration // > 0 only for streams with at least one chunk written
	FirstContent     time.Duration // streaming only: when the first content chunk was written
	PromptTokens     int
	CompletionTokens int
	// Used to break down duration: processing time = Duration - Upstream - QueueWait - BackoffWait.
	Upstream    time.Duration
	QueueWait   time.Duration
	BackoffWait time.Duration
	// Recovered is the mechanism that recovered the request (key_switch | retry | fallback); empty when no failure occurred.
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
