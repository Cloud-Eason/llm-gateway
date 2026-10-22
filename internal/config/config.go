// Package config 加载网关配置：YAML 文件 + 环境变量覆盖。
//
// 两种环境变量机制：
//  1. YAML 中的 ${VAR} / ${VAR:-default} 占位符：用于密钥（API Key 不进代码库、不进镜像）
//     以及列表元素这类无法用路径覆盖的字段。
//  2. GATEWAY_ 前缀的路径覆盖：GATEWAY_SERVER__ADDR=:9090 覆盖 server.addr
//     （双下划线表示层级，单下划线保留给字段名本身，如 read_header_timeout）。
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/knadh/koanf/v2"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

const (
	EnvPrefix                    = "GATEWAY_"
	ProviderTypeOpenAICompatible = "openai_compatible"

	// MinAdminTokenLength 拒绝过短的 admin token（例如误配成 "admin"）。
	MinAdminTokenLength = 32
)

type Config struct {
	Server     ServerConfig     `koanf:"server"`
	Log        LogConfig        `koanf:"log"`
	Providers  []ProviderConfig `koanf:"providers"`
	Models     []ModelConfig    `koanf:"models"`
	Postgres   PostgresConfig   `koanf:"postgres"`
	Redis      RedisConfig      `koanf:"redis"`
	Auth       AuthConfig       `koanf:"auth"`
	Admin      AdminConfig      `koanf:"admin"`
	RateLimit  RateLimitConfig  `koanf:"ratelimit"`
	Upstream   UpstreamConfig   `koanf:"upstream"`
	Resilience ResilienceConfig `koanf:"resilience"`
	Cache      CacheConfig      `koanf:"cache"`
}

// CacheConfig 见 DESIGN.md §16。
type CacheConfig struct {
	// Redis 是独立的缓存实例（maxmemory + allkeys-lru）；addr 为空时退回主实例（只用于本地开发，启动时告警）。
	Redis     RedisConfig     `koanf:"redis"`
	Embedding EmbeddingConfig `koanf:"embedding"`
	// WriteQueue 是异步写入队列的长度，满了丢弃并计数。
	WriteQueue int `koanf:"write_queue"`
}

// EmbeddingConfig 配置语义缓存的 embedding 服务（text-embeddings-inference）；URL 为空时不启用语义缓存。
type EmbeddingConfig struct {
	URL     string        `koanf:"url"`
	Timeout time.Duration `koanf:"timeout"`
	Dim     int           `koanf:"dim"`
}

// ModelCacheConfig 是别名的缓存策略。
type ModelCacheConfig struct {
	Exact struct {
		Enabled                 *bool         `koanf:"enabled"` // 默认开启
		TTL                     time.Duration `koanf:"ttl"`
		ImplicitTemperatureZero *bool         `koanf:"implicit_temperature_zero"` // 默认开启
	} `koanf:"exact"`
	Semantic          string  `koanf:"semantic"` // off | opt_in | on，默认 off
	SemanticThreshold float64 `koanf:"semantic_threshold"`
}

// PriceConfig 是每百万 token 的美元单价（DESIGN.md §16.13）。推理 token 按输出计价。
type PriceConfig struct {
	InputCacheHit  float64 `koanf:"input_cache_hit"`
	InputCacheMiss float64 `koanf:"input_cache_miss"`
	Output         float64 `koanf:"output"`
}

// ResilienceConfig 见 DESIGN.md §14。
type ResilienceConfig struct {
	Retry   RetryConfig   `koanf:"retry"`
	Breaker CircuitConfig `koanf:"breaker"`
}

type RetryConfig struct {
	// MaxAttempts 是每个目标的最多尝试次数（含首次），换 key 不计入。
	MaxAttempts int `koanf:"max_attempts"`
	// MaxKeySwitches 是每个请求最多因 key 级错误（401/402/429）换 key 的次数。
	MaxKeySwitches   int           `koanf:"max_key_switches"`
	Base             time.Duration `koanf:"base"`
	Cap              time.Duration `koanf:"cap"`
	BudgetRatio      float64       `koanf:"budget_ratio"`
	MinRetriesPerSec float64       `koanf:"min_retries_per_sec"`
}

type CircuitConfig struct {
	Window         time.Duration `koanf:"window"`
	Buckets        int           `koanf:"buckets"`
	MinRequests    int           `koanf:"min_requests"`
	FailureRate    float64       `koanf:"failure_rate"`
	SlowCallTTFT   time.Duration `koanf:"slow_call_ttft"`
	SlowCallUnary  time.Duration `koanf:"slow_call_unary"` // 0 表示非流式不判断慢调用
	SlowCallRate   float64       `koanf:"slow_call_rate"`
	OpenDuration   time.Duration `koanf:"open_duration"`
	HalfOpenProbes int           `koanf:"half_open_probes"`
}

// 限流降级策略（DESIGN.md §11.6）。
const (
	OnErrorLocal  = "local"
	OnErrorOpen   = "open"
	OnErrorClosed = "closed"
)

// RateLimitConfig 见 DESIGN.md §11.10。
type RateLimitConfig struct {
	// Instances 是网关实例数 N：local 降级模式与上游并发信号量都按 1/N 分摊。应配置为最大实例数。
	Instances         int           `koanf:"instances"`
	RPMBurstRatio     float64       `koanf:"rpm_burst_ratio"`
	TPMBurstRatio     float64       `koanf:"tpm_burst_ratio"`
	MaxDebtRatio      float64       `koanf:"max_debt_ratio"`
	DefaultMaxTokens  int           `koanf:"default_max_tokens"`
	OnRedisError      string        `koanf:"on_redis_error"`
	QuotaOnRedisError string        `koanf:"quota_on_redis_error"`
	RedisBreaker      BreakerConfig `koanf:"redis_breaker"`
	SettleTimeout     time.Duration `koanf:"settle_timeout"`
}

type BreakerConfig struct {
	Failures int           `koanf:"failures"`
	OpenFor  time.Duration `koanf:"open_for"`
}

type UpstreamConfig struct {
	// AcquireTimeout 是上游限流或并发许可打满时的最长等待时间，超时返回 503。
	AcquireTimeout time.Duration `koanf:"acquire_timeout"`
}

// UpstreamLimits 是上游给每个 API Key 的额度；0 表示不限。
type UpstreamLimits struct {
	RPM            int `koanf:"rpm"`
	TPM            int `koanf:"tpm"`
	MaxConcurrency int `koanf:"max_concurrency"`
}

type PostgresConfig struct {
	DSN      string `koanf:"dsn"`
	MaxConns int32  `koanf:"max_conns"`
}

type RedisConfig struct {
	Addr     string `koanf:"addr"`
	Password string `koanf:"password"`
	DB       int    `koanf:"db"`
	// KeyPrefix 加在所有 Redis key 和 Pub/Sub 频道名前面：多个环境共用一个 Redis 时互不干扰，
	// 集成测试也靠它在同一个 Redis 里隔离并行的测试。
	KeyPrefix string `koanf:"key_prefix"`
	// OpTimeout 是单次 Redis 操作的超时。设得很短：Redis 慢的时候宁可降级（认证回源 PG），
	// 也不要让每个请求都等满超时。
	OpTimeout time.Duration `koanf:"op_timeout"`
}

// AuthConfig 是 API Key 认证缓存的参数，见 DESIGN.md §10.3。
type AuthConfig struct {
	L1Size      int           `koanf:"l1_size"`
	L1TTL       time.Duration `koanf:"l1_ttl"`
	L2TTL       time.Duration `koanf:"l2_ttl"`
	NegativeTTL time.Duration `koanf:"negative_ttl"`
}

// AdminConfig 配置独立端口上的 Admin API。Token 为空时不启动 Admin API。
type AdminConfig struct {
	Addr  string `koanf:"addr"`
	Token string `koanf:"token"`
}

type ServerConfig struct {
	Addr              string        `koanf:"addr"`
	ReadHeaderTimeout time.Duration `koanf:"read_header_timeout"`
	// BodyReadTimeout 只约束读取请求体的时间（防慢速攻击），不影响后续的长时间流式响应。
	BodyReadTimeout time.Duration `koanf:"body_read_timeout"`
	// StreamWriteTimeout 是单次写出（一个 chunk）的超时，防止慢客户端长期占住连接。
	StreamWriteTimeout time.Duration `koanf:"stream_write_timeout"`
	IdleTimeout        time.Duration `koanf:"idle_timeout"`
	ShutdownTimeout    time.Duration `koanf:"shutdown_timeout"`
	// DrainDelay：收到 SIGTERM 后先把 /readyz 置为 503 并等待这段时间，
	// 让负载均衡器摘掉本实例，再停止监听。docker-compose 下可为 0，K8s 下建议 5s 左右。
	DrainDelay   time.Duration `koanf:"drain_delay"`
	MaxBodyBytes int64         `koanf:"max_body_bytes"`
	// ExposeAttemptsHeader 控制是否在响应中返回 X-Gateway-Attempts（每次尝试的目标、key id 与结果）。
	// 默认关闭：它暴露了上游拓扑与 key 编号；完整记录总是写进访问日志。
	ExposeAttemptsHeader bool `koanf:"expose_attempts_header"`
}

type LogConfig struct {
	Level  string `koanf:"level"`
	Format string `koanf:"format"`
}

type ProviderConfig struct {
	Name    string `koanf:"name"`
	Type    string `koanf:"type"`
	BaseURL string `koanf:"base_url"`
	// Keys 是上游 key 列表；APIKeys 是简写（id 依次为 0、1、…，权重 1），两者不能同时使用。
	Keys                []KeyConfig       `koanf:"keys"`
	APIKeys             []string          `koanf:"api_keys"`
	Cooldown            CooldownConfig    `koanf:"cooldown"`
	Headers             map[string]string `koanf:"headers"`
	Timeouts            TimeoutConfig     `koanf:"timeouts"`
	MaxIdleConnsPerHost int               `koanf:"max_idle_conns_per_host"`
	// Limits 对该 provider 的每个上游 key 生效。
	Limits UpstreamLimits `koanf:"limits"`
	// Balance 配置余额轮询（只用于告警）；URL 为空时不轮询。
	Balance BalanceConfig `koanf:"balance"`
}

// BalanceConfig 见 DESIGN.md §15.2。响应格式为 DeepSeek 的 /user/balance。
type BalanceConfig struct {
	URL        string        `koanf:"url"`
	Interval   time.Duration `koanf:"interval"`
	AlertBelow float64       `koanf:"alert_below"` // 余额低于它时 UpstreamBalanceLow 告警
}

type KeyConfig struct {
	ID     string `koanf:"id"`
	Secret string `koanf:"secret"`
	Weight int    `koanf:"weight"`
}

// CooldownConfig 是 key 级错误后的冷却时长（DESIGN.md §14.2）。
type CooldownConfig struct {
	RateLimitedBase time.Duration `koanf:"rate_limited_base"`
	RateLimitedMax  time.Duration `koanf:"rate_limited_max"`
	Quota           time.Duration `koanf:"quota"`
	Auth            time.Duration `koanf:"auth"`
}

type TimeoutConfig struct {
	Connect time.Duration `koanf:"connect"`
	TTFT    time.Duration `koanf:"ttft"`
	// Idle 是流式响应中相邻两个 chunk 之间的最长间隔：上游卡住但不断开连接时，
	// 只有它能在总超时之前发现问题。
	Idle  time.Duration `koanf:"idle"`
	Total time.Duration `koanf:"total"`
}

type ModelConfig struct {
	Name    string         `koanf:"name"`
	Targets []TargetConfig `koanf:"targets"`
	// MaxOutputTokens 是该别名下模型的最大输出；用于 TPM 预扣的输出上限。0 表示只用 default_max_tokens。
	MaxOutputTokens int `koanf:"max_output_tokens"`
	// Timeout 是整个请求（所有尝试、退避、fallback）的超时预算；0 表示取各目标 provider 总超时的最大值。
	Timeout time.Duration    `koanf:"timeout"`
	Cache   ModelCacheConfig `koanf:"cache"`
	// DefaultMaxTokens 覆盖 ratelimit.default_max_tokens：请求没带 max_tokens 时的预扣输出上限。
	// 思考模式的输出（含推理过程）远长于普通对话，需要单独设置（DESIGN.md §13.1）。
	DefaultMaxTokens int `koanf:"default_max_tokens"`
}

type TargetConfig struct {
	Provider string `koanf:"provider"`
	Model    string `koanf:"model"`
	// Params 是调用这个目标时注入的默认参数，只补客户端没有传的顶层字段。
	// 挂在目标而不是别名上：厂商专有参数（如 DeepSeek 的 thinking）不能被 fallback 带到其他厂商。
	Params map[string]any `koanf:"params"`
	// Capabilities 声明目标支持的能力（tools、json_mode、json_schema、vision）；不声明表示不限制。
	Capabilities []string `koanf:"capabilities"`
	// DropParams 是调用该目标前从请求中删除的字段（例如客户端自带的其他厂商专有参数）。
	DropParams []string    `koanf:"drop_params"`
	Price      PriceConfig `koanf:"price"`
}

// KnownCapabilities 是可以在 targets[].capabilities 中声明的能力。
var KnownCapabilities = map[string]bool{"tools": true, "json_mode": true, "json_schema": true, "vision": true}

// UsableKeys 返回 secret 非空的 key（未设置的 ${VAR} 会展开成空字符串）。
// api_keys 简写的 id 取其在列表中的位置，空的条目被跳过时其余 key 的 id 不变。
func (p ProviderConfig) UsableKeys() []KeyConfig {
	var out []KeyConfig
	for _, k := range p.Keys {
		if k.Secret = strings.TrimSpace(k.Secret); k.Secret != "" {
			out = append(out, KeyConfig{ID: k.ID, Secret: k.Secret, Weight: max(k.Weight, 1)})
		}
	}
	for i, s := range p.APIKeys {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, KeyConfig{ID: strconv.Itoa(i), Secret: s, Weight: 1})
		}
	}
	return out
}

// Load 读取并校验配置。
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	k := koanf.New(".")
	if err := k.Load(rawbytes.Provider([]byte(ExpandEnv(string(raw)))), yaml.Parser()); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := k.Load(env.Provider(EnvPrefix, ".", envKey), nil); err != nil {
		return nil, fmt.Errorf("load env overrides: %w", err)
	}
	var cfg Config
	if err := k.Unmarshal("", &cfg); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	return &cfg, nil
}

// envKey: GATEWAY_SERVER__READ_HEADER_TIMEOUT -> server.read_header_timeout
func envKey(s string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(s, EnvPrefix)), "__", ".")
}

// ExpandEnv 展开 ${VAR} 和 ${VAR:-default}。注意：YAML 中不能再出现字面量 "$"。
func ExpandEnv(s string) string {
	return os.Expand(s, func(key string) string {
		name, def, hasDefault := strings.Cut(key, ":-")
		if v, ok := os.LookupEnv(name); ok && v != "" {
			return v
		}
		if hasDefault {
			return def
		}
		return ""
	})
}

func (c *Config) applyDefaults() {
	s := &c.Server
	setDefault(&s.Addr, ":8080")
	setDefault(&s.ReadHeaderTimeout, 5*time.Second)
	setDefault(&s.BodyReadTimeout, 30*time.Second)
	setDefault(&s.StreamWriteTimeout, 30*time.Second)
	setDefault(&s.IdleTimeout, 120*time.Second)
	setDefault(&s.ShutdownTimeout, 30*time.Second)
	setDefault(&s.MaxBodyBytes, int64(10<<20))
	setDefault(&c.Postgres.DSN, "postgres://gateway:gateway@localhost:5432/gateway?sslmode=disable")
	setDefault(&c.Postgres.MaxConns, int32(20))
	setDefault(&c.Redis.Addr, "localhost:6379")
	setDefault(&c.Redis.KeyPrefix, "gw:")
	setDefault(&c.Redis.OpTimeout, 50*time.Millisecond)
	setDefault(&c.Auth.L1Size, 10000)
	setDefault(&c.Auth.L1TTL, 30*time.Second)
	setDefault(&c.Auth.L2TTL, 5*time.Minute)
	setDefault(&c.Auth.NegativeTTL, 10*time.Second)
	setDefault(&c.Admin.Addr, "127.0.0.1:8081")
	rl := &c.RateLimit
	setDefault(&rl.Instances, 1)
	setDefault(&rl.RPMBurstRatio, 1.0)
	setDefault(&rl.TPMBurstRatio, 1.0)
	setDefault(&rl.MaxDebtRatio, 1.0)
	setDefault(&rl.DefaultMaxTokens, 4096)
	setDefault(&rl.OnRedisError, OnErrorLocal)
	setDefault(&rl.QuotaOnRedisError, OnErrorOpen)
	setDefault(&rl.RedisBreaker.Failures, 5)
	setDefault(&rl.RedisBreaker.OpenFor, 5*time.Second)
	setDefault(&rl.SettleTimeout, time.Second)
	setDefault(&c.Upstream.AcquireTimeout, 2*time.Second)
	setDefault(&c.Cache.Redis.KeyPrefix, c.Redis.KeyPrefix)
	setDefault(&c.Cache.Redis.OpTimeout, 50*time.Millisecond)
	setDefault(&c.Cache.Embedding.Timeout, 150*time.Millisecond)
	setDefault(&c.Cache.Embedding.Dim, 512)
	setDefault(&c.Cache.WriteQueue, 1000)
	for i := range c.Models {
		mc := &c.Models[i].Cache
		setDefault(&mc.Exact.TTL, time.Hour)
		setDefault(&mc.Semantic, "off")
		setDefault(&mc.SemanticThreshold, 0.95)
	}
	rt, br := &c.Resilience.Retry, &c.Resilience.Breaker
	setDefault(&rt.MaxAttempts, 2)
	setDefault(&rt.MaxKeySwitches, 2)
	setDefault(&rt.Base, 100*time.Millisecond)
	setDefault(&rt.Cap, 2*time.Second)
	setDefault(&rt.BudgetRatio, 0.1)
	setDefault(&rt.MinRetriesPerSec, 5.0)
	setDefault(&br.Window, 10*time.Second)
	setDefault(&br.Buckets, 10)
	setDefault(&br.MinRequests, 20)
	setDefault(&br.FailureRate, 0.5)
	setDefault(&br.SlowCallTTFT, 10*time.Second)
	setDefault(&br.SlowCallRate, 0.8)
	setDefault(&br.OpenDuration, 15*time.Second)
	setDefault(&br.HalfOpenProbes, 3)
	setDefault(&c.Log.Level, "info")
	setDefault(&c.Log.Format, "json")
	for i := range c.Providers {
		p := &c.Providers[i]
		setDefault(&p.Type, ProviderTypeOpenAICompatible)
		setDefault(&p.Timeouts.Connect, 5*time.Second)
		setDefault(&p.Timeouts.TTFT, 30*time.Second)
		setDefault(&p.Timeouts.Total, 300*time.Second)
		setDefault(&p.Timeouts.Idle, min(30*time.Second, p.Timeouts.Total))
		setDefault(&p.MaxIdleConnsPerHost, 256)
		setDefault(&p.Cooldown.RateLimitedBase, time.Second)
		setDefault(&p.Cooldown.RateLimitedMax, 60*time.Second)
		setDefault(&p.Cooldown.Quota, 30*time.Minute)
		setDefault(&p.Cooldown.Auth, time.Hour)
		setDefault(&p.Balance.Interval, 5*time.Minute)
	}
}

func setDefault[T comparable](field *T, def T) {
	var zero T
	if *field == zero {
		*field = def
	}
}

// Warnings 返回不影响启动、但很可能是配置错误的情况。
func (c *Config) Warnings() []string {
	var out []string
	if c.Cache.Redis.Addr == "" {
		out = append(out, "cache.redis.addr is empty: the response cache shares the main Redis instance; its memory limit and eviction policy are instance-wide and cache entries can evict rate-limit state (DESIGN.md §16.2) — use a separate instance outside local development")
	}
	totals := make(map[string]time.Duration, len(c.Providers))
	for _, p := range c.Providers {
		totals[p.Name] = p.Timeouts.Total
	}
	for _, m := range c.Models {
		if len(m.Targets) < 2 {
			continue
		}
		budget := m.Timeout
		if budget <= 0 {
			for _, t := range m.Targets {
				budget = max(budget, totals[t.Provider])
			}
		}
		if primary := totals[m.Targets[0].Provider]; primary >= budget {
			out = append(out, fmt.Sprintf(
				"model %q: primary target total timeout (%s) >= model timeout (%s): if the primary hangs, the whole budget is spent and fallback cannot happen; set models[].timeout above the primary's total",
				m.Name, primary, budget))
		}
	}
	return out
}

// Validate 只做结构性校验。"某个 provider 没配 Key"不算错误：启动时禁用它并告警，
// 这样只配置了 mock 也能直接跑起来。
func (c *Config) Validate() error {
	var errs []error
	providers := make(map[string]bool, len(c.Providers))
	for i, p := range c.Providers {
		switch {
		case p.Name == "":
			errs = append(errs, fmt.Errorf("providers[%d]: name is required", i))
		case providers[p.Name]:
			errs = append(errs, fmt.Errorf("providers[%d]: duplicate name %q", i, p.Name))
		}
		providers[p.Name] = true
		if p.Type != ProviderTypeOpenAICompatible {
			errs = append(errs, fmt.Errorf("provider %q: unsupported type %q", p.Name, p.Type))
		}
		if p.BaseURL == "" {
			errs = append(errs, fmt.Errorf("provider %q: base_url is required", p.Name))
		}
		if p.Timeouts.TTFT > p.Timeouts.Total {
			errs = append(errs, fmt.Errorf("provider %q: timeouts.ttft must not exceed timeouts.total", p.Name))
		}
		if len(p.Keys) > 0 && len(p.APIKeys) > 0 {
			errs = append(errs, fmt.Errorf("provider %q: use either keys or api_keys, not both", p.Name))
		}
		ids := map[string]bool{}
		for j, k := range p.Keys {
			if k.ID == "" || ids[k.ID] {
				errs = append(errs, fmt.Errorf("provider %q keys[%d]: id must be non-empty and unique", p.Name, j))
			}
			ids[k.ID] = true
		}
		if p.Timeouts.Idle > p.Timeouts.Total {
			errs = append(errs, fmt.Errorf("provider %q: timeouts.idle must not exceed timeouts.total", p.Name))
		}
	}
	aliases := make(map[string]bool, len(c.Models))
	for i, m := range c.Models {
		switch {
		case m.Name == "":
			errs = append(errs, fmt.Errorf("models[%d]: name is required", i))
		case aliases[m.Name]:
			errs = append(errs, fmt.Errorf("models[%d]: duplicate name %q", i, m.Name))
		}
		aliases[m.Name] = true
		if len(m.Targets) == 0 {
			errs = append(errs, fmt.Errorf("model %q: at least one target is required", m.Name))
		}
		for j, t := range m.Targets {
			if !providers[t.Provider] {
				errs = append(errs, fmt.Errorf("model %q targets[%d]: unknown provider %q", m.Name, j, t.Provider))
			}
			if t.Model == "" {
				errs = append(errs, fmt.Errorf("model %q targets[%d]: model is required", m.Name, j))
			}
			for _, c := range t.Capabilities {
				if !KnownCapabilities[c] {
					errs = append(errs, fmt.Errorf("model %q targets[%d]: unknown capability %q", m.Name, j, c))
				}
			}
			for k := range t.Params {
				if openai.ReservedParams[k] {
					errs = append(errs, fmt.Errorf("model %q targets[%d]: params.%s is reserved and cannot be set", m.Name, j, k))
				}
			}
		}
	}
	if len(c.Models) == 0 {
		errs = append(errs, errors.New("at least one model alias is required"))
	}
	if c.Admin.Token != "" && len(c.Admin.Token) < MinAdminTokenLength {
		errs = append(errs, fmt.Errorf("admin.token must be at least %d characters (generate one with: openssl rand -hex 32)", MinAdminTokenLength))
	}
	rl := c.RateLimit
	switch rl.OnRedisError {
	case OnErrorLocal, OnErrorOpen, OnErrorClosed:
	default:
		errs = append(errs, fmt.Errorf("ratelimit.on_redis_error must be local, open or closed, got %q", rl.OnRedisError))
	}
	if rl.QuotaOnRedisError != OnErrorOpen && rl.QuotaOnRedisError != OnErrorClosed {
		errs = append(errs, fmt.Errorf("ratelimit.quota_on_redis_error must be open or closed, got %q", rl.QuotaOnRedisError))
	}
	if rl.Instances < 1 || rl.RPMBurstRatio <= 0 || rl.TPMBurstRatio <= 0 || rl.MaxDebtRatio < 0 || rl.DefaultMaxTokens < 1 {
		errs = append(errs, errors.New("ratelimit: instances, burst ratios and default_max_tokens must be positive, max_debt_ratio non-negative"))
	}
	for _, m := range c.Models {
		switch m.Cache.Semantic {
		case "off", "opt_in", "on":
		default:
			errs = append(errs, fmt.Errorf("model %q: cache.semantic must be off, opt_in or on", m.Name))
		}
		if t := m.Cache.SemanticThreshold; t <= 0 || t > 1 {
			errs = append(errs, fmt.Errorf("model %q: cache.semantic_threshold must be within (0, 1]", m.Name))
		}
	}
	if c.Auth.L1TTL > c.Auth.L2TTL {
		errs = append(errs, errors.New("auth.l1_ttl must not exceed auth.l2_ttl"))
	}
	return errors.Join(errs...)
}
