// Package config loads gateway configuration: a YAML file plus environment-variable overrides.
//
// Two environment-variable mechanisms:
//  1. ${VAR} / ${VAR:-default} placeholders in YAML: for secrets (API keys stay out of the repo and the image)
//     and for fields that cannot be overridden by path, such as list elements.
//  2. GATEWAY_-prefixed path overrides: GATEWAY_SERVER__ADDR=:9090 overrides server.addr
//     (a double underscore separates levels; single underscores belong to field names, e.g. read_header_timeout).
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

	// MinAdminTokenLength rejects admin tokens that are too short (e.g. accidentally set to "admin").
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
	Metering   MeteringConfig   `koanf:"metering"`
}

// MeteringConfig: usage events through Kafka into the PostgreSQL ledger (DESIGN.md §17). The gateway publishes;
// cmd/metering consumes with the Consumer settings.
type MeteringConfig struct {
	// Brokers is a comma-separated list; empty disables metering in the gateway (a warning at startup).
	Brokers string `koanf:"brokers"`
	Topic   string `koanf:"topic"`
	// BufferEvents is the publisher's in-memory queue; when full, events are dropped and counted.
	BufferEvents int `koanf:"buffer_events"`
	// SpoolDir holds events Kafka could not take. It must be on a volume, and each gateway instance needs its own.
	SpoolDir      string        `koanf:"spool_dir"`
	SpoolMaxBytes int64         `koanf:"spool_max_bytes"`
	SpoolMaxAge   time.Duration `koanf:"spool_max_age"`
	// StallTimeout: buffered events with no acknowledgement from Kafka for this long make the publisher replace its
	// client and spool them (a hung broker, DESIGN.md §17.3). It must exceed Kafka's normal acknowledgement latency
	// under load, or a busy but healthy broker would trigger it.
	StallTimeout time.Duration          `koanf:"stall_timeout"`
	Consumer     MeteringConsumerConfig `koanf:"consumer"`
}

type MeteringConsumerConfig struct {
	Group string `koanf:"group"`
	// TopicPartitions and TopicRetention apply when cmd/metering creates the topic.
	TopicPartitions int32         `koanf:"topic_partitions"`
	TopicRetention  time.Duration `koanf:"topic_retention"`
	// DedupRetention: days of processed_events kept; TopicRetention + SpoolMaxAge must be shorter (§17.6).
	DedupRetention time.Duration `koanf:"dedup_retention"`
	BatchSize      int           `koanf:"batch_size"`
	// Addr serves /metrics and /healthz.
	Addr string `koanf:"addr"`
}

// BrokerList splits Brokers, dropping empty entries.
func (m MeteringConfig) BrokerList() []string {
	var out []string
	for _, b := range strings.Split(m.Brokers, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// CacheConfig: see DESIGN.md §16.
type CacheConfig struct {
	// Redis is a dedicated cache instance (maxmemory + allkeys-lru); an empty addr falls back to the main instance (local development only; warns at startup).
	Redis     RedisConfig     `koanf:"redis"`
	Embedding EmbeddingConfig `koanf:"embedding"`
	// WriteQueue is the length of the async write queue; when full, writes are dropped and counted.
	WriteQueue int `koanf:"write_queue"`
}

// EmbeddingConfig configures the semantic-cache embedding service (text-embeddings-inference); an empty URL disables the semantic cache.
type EmbeddingConfig struct {
	URL     string        `koanf:"url"`
	Timeout time.Duration `koanf:"timeout"`
	Dim     int           `koanf:"dim"`
	Prefix  string        `koanf:"prefix"` // prepended to every input; "query: " for E5 models
	// SemanticLanguages: only queries in these languages (en, zh) may use the semantic cache; every other language uses the
	// exact cache only (DESIGN.md §16.9). Default ["en"]: the only language for which the evaluation found a safe threshold
	// (§16.10); a language that was not evaluated cannot be shown safe either.
	SemanticLanguages *[]string `koanf:"semantic_languages"`
	// MaxInFlight caps embedding calls in flight per gateway instance; a lookup over the cap skips the semantic cache at
	// once instead of waiting out the timeout (DESIGN.md §16.11). Default 8: measured with tools/cachereplay, it keeps
	// timeouts at or under 0.6% up to 120 lookups/s; 12 (from Little's law, 90/s × 150ms) let up to 12.7% time out.
	// With several gateway instances sharing one embedding service, divide it among them. -1: no cap.
	MaxInFlight int `koanf:"max_in_flight"`
}

// ModelCacheConfig is an alias's cache policy.
type ModelCacheConfig struct {
	Exact struct {
		Enabled                 *bool         `koanf:"enabled"` // enabled by default
		TTL                     time.Duration `koanf:"ttl"`
		ImplicitTemperatureZero *bool         `koanf:"implicit_temperature_zero"` // enabled by default
	} `koanf:"exact"`
	Semantic          string  `koanf:"semantic"` // off | opt_in | on; default off
	SemanticThreshold float64 `koanf:"semantic_threshold"`
}

// PriceConfig is the USD price per million tokens (DESIGN.md §16.13). Reasoning tokens are billed as output.
type PriceConfig struct {
	InputCacheHit  float64 `koanf:"input_cache_hit"`
	InputCacheMiss float64 `koanf:"input_cache_miss"`
	Output         float64 `koanf:"output"`
}

// ResilienceConfig: see DESIGN.md §14.
type ResilienceConfig struct {
	Retry   RetryConfig   `koanf:"retry"`
	Breaker CircuitConfig `koanf:"breaker"`
}

type RetryConfig struct {
	// MaxAttempts is the maximum number of attempts per target (including the first); key switches do not count.
	MaxAttempts int `koanf:"max_attempts"`
	// MaxKeySwitches is the maximum number of key switches per request caused by key-level errors (401/402/429).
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
	SlowCallUnary  time.Duration `koanf:"slow_call_unary"` // 0 disables slow-call detection for non-streaming requests
	SlowCallRate   float64       `koanf:"slow_call_rate"`
	OpenDuration   time.Duration `koanf:"open_duration"`
	HalfOpenProbes int           `koanf:"half_open_probes"`
}

// Rate-limit degradation policy (DESIGN.md §11.6).
const (
	OnErrorLocal  = "local"
	OnErrorOpen   = "open"
	OnErrorClosed = "closed"
)

// RateLimitConfig: see DESIGN.md §11.10.
type RateLimitConfig struct {
	// Instances is the number of gateway instances N: local degraded mode and the upstream concurrency semaphore are both split 1/N. Set it to the maximum instance count.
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
	// AcquireTimeout is the maximum wait when upstream rate limits or concurrency permits are exhausted; on timeout the gateway returns 503.
	AcquireTimeout time.Duration `koanf:"acquire_timeout"`
}

// UpstreamLimits are the limits the upstream grants each API key; 0 means unlimited.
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
	// KeyPrefix is prepended to every Redis key and Pub/Sub channel name, so multiple environments can share one Redis without interfering;
	// integration tests also rely on it to isolate parallel tests within the same Redis.
	KeyPrefix string `koanf:"key_prefix"`
	// OpTimeout is the timeout for a single Redis operation. It is deliberately short: when Redis is slow, it is better to degrade (auth falls back to PG)
	// than to make every request wait out the full timeout.
	OpTimeout time.Duration `koanf:"op_timeout"`
}

// AuthConfig holds the API key authentication cache parameters; see DESIGN.md §10.3.
type AuthConfig struct {
	L1Size      int           `koanf:"l1_size"`
	L1TTL       time.Duration `koanf:"l1_ttl"`
	L2TTL       time.Duration `koanf:"l2_ttl"`
	NegativeTTL time.Duration `koanf:"negative_ttl"`
}

// AdminConfig configures the Admin API on a separate port. The Admin API is not started when Token is empty.
type AdminConfig struct {
	Addr  string `koanf:"addr"`
	Token string `koanf:"token"`
}

type ServerConfig struct {
	Addr              string        `koanf:"addr"`
	ReadHeaderTimeout time.Duration `koanf:"read_header_timeout"`
	// BodyReadTimeout bounds only the time spent reading the request body (against slow-body attacks); it does not affect long streaming responses afterwards.
	BodyReadTimeout time.Duration `koanf:"body_read_timeout"`
	// StreamWriteTimeout is the timeout for a single write (one chunk), so slow clients cannot hold connections indefinitely.
	StreamWriteTimeout time.Duration `koanf:"stream_write_timeout"`
	IdleTimeout        time.Duration `koanf:"idle_timeout"`
	ShutdownTimeout    time.Duration `koanf:"shutdown_timeout"`
	// DrainDelay: after SIGTERM, /readyz is switched to 503 and the server waits this long
	// so the load balancer can remove this instance before listeners stop. Can be 0 under docker-compose; around 5s is recommended on K8s.
	DrainDelay   time.Duration `koanf:"drain_delay"`
	MaxBodyBytes int64         `koanf:"max_body_bytes"`
	// ExposeAttemptsHeader controls whether responses include X-Gateway-Attempts (target, key id and outcome of each attempt).
	// Off by default: it exposes upstream topology and key ids; the full record is always written to the access log.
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
	// Keys is the list of upstream keys; APIKeys is the shorthand (ids 0, 1, … in order, weight 1). The two cannot be used together.
	Keys                []KeyConfig       `koanf:"keys"`
	APIKeys             []string          `koanf:"api_keys"`
	Cooldown            CooldownConfig    `koanf:"cooldown"`
	Headers             map[string]string `koanf:"headers"`
	Timeouts            TimeoutConfig     `koanf:"timeouts"`
	MaxIdleConnsPerHost int               `koanf:"max_idle_conns_per_host"`
	// Limits applies to each upstream key of this provider.
	Limits UpstreamLimits `koanf:"limits"`
	// Balance configures balance polling (alerting only); no polling when URL is empty.
	Balance BalanceConfig `koanf:"balance"`
}

// BalanceConfig: see DESIGN.md §15.2. The response format is DeepSeek's /user/balance.
type BalanceConfig struct {
	URL        string        `koanf:"url"`
	Interval   time.Duration `koanf:"interval"`
	AlertBelow float64       `koanf:"alert_below"` // UpstreamBalanceLow fires when the balance drops below this
}

type KeyConfig struct {
	ID     string `koanf:"id"`
	Secret string `koanf:"secret"`
	Weight int    `koanf:"weight"`
}

// CooldownConfig is the cooldown duration after key-level errors (DESIGN.md §14.2).
type CooldownConfig struct {
	RateLimitedBase time.Duration `koanf:"rate_limited_base"`
	RateLimitedMax  time.Duration `koanf:"rate_limited_max"`
	Quota           time.Duration `koanf:"quota"`
	Auth            time.Duration `koanf:"auth"`
}

type TimeoutConfig struct {
	Connect time.Duration `koanf:"connect"`
	TTFT    time.Duration `koanf:"ttft"`
	// Idle is the maximum gap between two consecutive chunks of a streaming response: when the upstream stalls without closing the connection,
	// only this catches it before the total timeout.
	Idle  time.Duration `koanf:"idle"`
	Total time.Duration `koanf:"total"`
}

type ModelConfig struct {
	Name    string         `koanf:"name"`
	Targets []TargetConfig `koanf:"targets"`
	// MaxOutputTokens is the maximum output of the models behind this alias; it caps the output part of the TPM reservation. 0 means use default_max_tokens only.
	MaxOutputTokens int `koanf:"max_output_tokens"`
	// Timeout is the timeout budget for the whole request (all attempts, backoff, fallback); 0 means the maximum total timeout of the targets' providers.
	Timeout time.Duration    `koanf:"timeout"`
	Cache   ModelCacheConfig `koanf:"cache"`
	// DefaultMaxTokens overrides ratelimit.default_max_tokens: the output cap reserved when a request carries no max_tokens.
	// Thinking-mode output (including the reasoning) is far longer than ordinary chat and needs its own setting (DESIGN.md §13.1).
	DefaultMaxTokens int `koanf:"default_max_tokens"`
}

type TargetConfig struct {
	Provider string `koanf:"provider"`
	Model    string `koanf:"model"`
	// Params are default parameters injected when calling this target; they only fill top-level fields the client did not send.
	// They live on the target rather than the alias: vendor-specific parameters (e.g. DeepSeek's thinking) must not be carried to other vendors by fallback.
	Params map[string]any `koanf:"params"`
	// Capabilities declares what the target supports (tools, json_mode, json_schema, vision); omitting it means no restriction.
	Capabilities []string `koanf:"capabilities"`
	// DropParams are fields removed from the request before calling this target (e.g. other vendors' proprietary parameters sent by the client).
	DropParams []string    `koanf:"drop_params"`
	Price      PriceConfig `koanf:"price"`
}

// KnownCapabilities are the capabilities that can be declared in targets[].capabilities.
var KnownCapabilities = map[string]bool{"tools": true, "json_mode": true, "json_schema": true, "vision": true}

// UsableKeys returns keys with a non-empty secret (an unset ${VAR} expands to an empty string).
// With the api_keys shorthand, the id is the position in the list, so skipping empty entries does not change the other keys' ids.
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

// Load reads and validates the configuration.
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

// ExpandEnv expands ${VAR} and ${VAR:-default}. Note: a literal "$" can no longer appear in the YAML.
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
	setDefault(&c.Cache.Embedding.Dim, 384)
	setDefault(&c.Cache.Embedding.MaxInFlight, 8)
	mc := &c.Metering
	setDefault(&mc.Topic, "usage-events")
	setDefault(&mc.BufferEvents, 10_000)
	setDefault(&mc.SpoolDir, "data/metering-spool")
	setDefault(&mc.SpoolMaxBytes, int64(1<<30))
	setDefault(&mc.SpoolMaxAge, 72*time.Hour)
	setDefault(&mc.StallTimeout, 15*time.Second)
	setDefault(&mc.Consumer.Group, "metering")
	setDefault(&mc.Consumer.TopicPartitions, int32(6))
	setDefault(&mc.Consumer.TopicRetention, 72*time.Hour)
	setDefault(&mc.Consumer.DedupRetention, 7*24*time.Hour)
	setDefault(&mc.Consumer.BatchSize, 500)
	setDefault(&mc.Consumer.Addr, ":9101")
	if c.Cache.Embedding.SemanticLanguages == nil {
		c.Cache.Embedding.SemanticLanguages = &[]string{"en"}
	}
	setDefault(&c.Cache.WriteQueue, 1000)
	for i := range c.Models {
		mc := &c.Models[i].Cache
		setDefault(&mc.Exact.TTL, time.Hour)
		setDefault(&mc.Semantic, "off")
		setDefault(&mc.SemanticThreshold, 0.993) // DESIGN.md §16.10: multilingual-e5-small, English retrieval at 20k entries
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

// Warnings returns conditions that do not prevent startup but are probably configuration mistakes.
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

// Validate performs structural checks only. "A provider has no key" is not an error: it is disabled with a warning at startup,
// so a config with only the mock provider runs out of the box.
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
	if sl := c.Cache.Embedding.SemanticLanguages; sl != nil {
		for _, l := range *sl {
			if l != "en" && l != "zh" {
				errs = append(errs, fmt.Errorf("cache.embedding.semantic_languages: only \"en\" and \"zh\" are detected, got %q", l))
			}
		}
	}
	if mc := c.Metering; mc.BufferEvents < 1 || mc.SpoolMaxBytes < 1<<20 || mc.SpoolMaxAge <= 0 || mc.Consumer.BatchSize < 1 || mc.StallTimeout < time.Second {
		errs = append(errs, errors.New("metering: buffer_events and consumer.batch_size must be positive, spool_max_bytes at least 1 MiB, spool_max_age positive, stall_timeout at least 1s"))
	}
	if mc := c.Metering.Consumer; mc.TopicRetention+c.Metering.SpoolMaxAge >= mc.DedupRetention {
		errs = append(errs, fmt.Errorf("metering: consumer.topic_retention (%s) + spool_max_age (%s) must be shorter than consumer.dedup_retention (%s), or an event could be counted twice (DESIGN.md §17.6)",
			mc.TopicRetention, c.Metering.SpoolMaxAge, mc.DedupRetention))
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
