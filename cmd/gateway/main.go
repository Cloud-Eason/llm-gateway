// Command gateway 启动 LLM API 网关。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/admin"
	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/openaicompat"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/resilience"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/server"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

func main() {
	cfgPath := flag.String("config", "configs/gateway.yaml", "path to the gateway config file")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: gateway [-config path] [serve | migrate up|down|status]\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	var err error
	switch args := flag.Args(); {
	case len(args) == 0 || args[0] == "serve":
		err = run(*cfgPath)
	case args[0] == "migrate" && len(args) == 2:
		err = migrate(*cfgPath, args[1])
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

// migrate 执行数据库迁移。compose 里由一次性容器在网关启动前运行；网关自身启动时不迁移。
func migrate(cfgPath, command string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	st, err := store.Open(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer st.Close()
	return store.Migrate(ctx, st.Pool(), command, os.Stdout)
}

func run(cfgPath string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	logger, err := observability.NewLogger(os.Stdout, cfg.Log.Level, cfg.Log.Format)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	for _, w := range cfg.Warnings() {
		logger.Warn("config warning", slog.String("warning", w))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg, timeouts, upstreamKeys, err := buildProviders(cfg, logger)
	if err != nil {
		return err
	}
	rt, err := buildRouter(cfg, reg, timeouts, logger)
	if err != nil {
		return err
	}

	st, err := store.Open(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer st.Close()

	// Redis 在启动时不可用不算致命：认证会回源 PG，go-redis 会在后台重连。
	// ContextTimeoutEnabled：让 context 的截止时间作用到连接读写上，redis.op_timeout（50ms）才真正生效；
	// 否则 Redis 卡住时会一直等到默认的 3s 读超时。
	rdb := redis.NewClient(&redis.Options{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB, ContextTimeoutEnabled: true})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Warn("redis unavailable at startup, auth falls back to postgres", slog.Any("err", err))
	}

	metrics := observability.NewMetrics()
	l2 := auth.NewRedisCache(rdb, cfg.Redis.KeyPrefix, cfg.Redis.OpTimeout, logger)
	authn := auth.New(st, l2, auth.Options{
		L1Size: cfg.Auth.L1Size, L1TTL: cfg.Auth.L1TTL, L2TTL: cfg.Auth.L2TTL, NegativeTTL: cfg.Auth.NegativeTTL,
		Metrics: metrics, Logger: logger,
	})
	subCtx, stopSub := context.WithCancel(context.Background())
	defer stopSub()
	go authn.Run(subCtx)

	estimator, err := tokenize.New()
	if err != nil {
		return err
	}
	limiter := ratelimit.New(rdb, ratelimit.Options{
		Config: cfg.RateLimit, KeyPrefix: cfg.Redis.KeyPrefix, OpTimeout: cfg.Redis.OpTimeout, Metrics: metrics, Logger: logger,
	})
	upstreamLimits := make(map[string]config.UpstreamLimits, len(cfg.Providers))
	for _, pc := range cfg.Providers {
		upstreamLimits[pc.Name] = pc.Limits
	}
	guard := ratelimit.NewUpstreamGuard(limiter, upstreamLimits, cfg.Upstream.AcquireTimeout)

	// Key 池：冷却状态存 Redis，多实例共享（DESIGN.md §14.2）。
	cooldowns := provider.NewRedisCooldownStore(rdb, cfg.Redis.KeyPrefix, cfg.Redis.OpTimeout)
	pools := make(map[string]*provider.KeyPool, len(upstreamKeys))
	for _, pc := range cfg.Providers {
		if keys, ok := upstreamKeys[pc.Name]; ok {
			pools[pc.Name] = provider.NewKeyPool(pc.Name, keys, provider.KeyPoolOptions{
				Cooldown: provider.CooldownConfig(pc.Cooldown), Store: cooldowns, Metrics: metrics, Logger: logger,
			})
		}
	}
	// 余额轮询：只用于告警，阈值以 gauge 导出，告警规则与它比较（DESIGN.md §15.2）。
	for _, pc := range cfg.Providers {
		if keys, ok := upstreamKeys[pc.Name]; ok && pc.Balance.URL != "" {
			metrics.BalanceAlert.WithLabelValues(pc.Name).Set(pc.Balance.AlertBelow)
			go provider.NewBalancePoller(pc.Name, pc.Balance.URL, keys, pc.Balance.Interval, metrics, logger).Run(subCtx)
		}
	}

	rc, bc := cfg.Resilience.Retry, cfg.Resilience.Breaker
	executor := router.NewExecutor(reg, pools, router.GuardAcquire(guard), router.ExecutorOptions{
		Config: router.ExecConfig{
			MaxAttempts: rc.MaxAttempts, MaxKeySwitches: rc.MaxKeySwitches, BackoffBase: rc.Base, BackoffCap: rc.Cap,
			BudgetRatio: rc.BudgetRatio, MinRetriesPerSec: rc.MinRetriesPerSec,
			Breaker: resilience.BreakerConfig{
				Window: bc.Window, Buckets: bc.Buckets, MinRequests: bc.MinRequests, FailureRate: bc.FailureRate,
				SlowCallRate: bc.SlowCallRate, OpenDuration: bc.OpenDuration, HalfOpenProbes: bc.HalfOpenProbes,
			},
			SlowCallTTFT: bc.SlowCallTTFT, SlowCallUnary: bc.SlowCallUnary,
		},
		Metrics: metrics, Logger: logger,
	})

	responseCache, closeCache := buildCache(cfg, rdb, metrics, logger)
	defer closeCache()

	app := api.NewHandler(api.Options{
		Authenticate:       authn.Middleware,
		Reserve:            api.LimiterReserve(limiter),
		ReserveRequest:     limiter.ReserveRequest,
		Executor:           executor,
		Cache:              responseCache,
		Estimator:          estimator,
		DefaultMaxTokens:   cfg.RateLimit.DefaultMaxTokens,
		Router:             rt,
		MaxBodyBytes:       cfg.Server.MaxBodyBytes,
		BodyReadTimeout:    cfg.Server.BodyReadTimeout,
		StreamWriteTimeout: cfg.Server.StreamWriteTimeout,
		ExposeAttempts:     cfg.Server.ExposeAttemptsHeader,
		Metrics:            metrics,
	})
	srvOpts := []server.Option{server.WithMetrics(metrics.Handler())}

	inv := auth.NewInvalidator(l2, authn, auth.InvalidatorOptions{RetryWindow: cfg.Auth.L2TTL, Metrics: metrics, Logger: logger})
	if cfg.Admin.Token != "" {
		srvOpts = append(srvOpts, server.WithAdmin(cfg.Admin.Addr, admin.NewHandler(admin.Options{
			Store: st, Invalidator: inv, Token: cfg.Admin.Token, Metrics: metrics,
		})))
	} else {
		logger.Warn("admin API disabled: admin.token is not configured")
	}

	srv := server.New(cfg.Server, app, logger, srvOpts...)
	err = srv.Run(ctx)

	// HTTP 已停止：等待失效相关的后台任务（延迟双删、重试），超时则放弃（由缓存 TTL 兜底）。
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inv.Close(closeCtx)
	return err
}

// buildProviders 为每个配置了 API Key 的 provider 创建适配器；没有 Key 的 provider 被禁用并告警。
// buildProviders 为每个配置了 API Key 的 provider 创建适配器，并返回各 provider 的上游 key 列表；
// 没有 Key 的 provider 被禁用并告警。
func buildProviders(cfg *config.Config, log *slog.Logger) (*provider.Registry, map[string]router.Timeouts, map[string][]provider.Key, error) {
	var ps []provider.Provider
	timeouts := make(map[string]router.Timeouts)
	keysByProvider := make(map[string][]provider.Key)
	for _, pc := range cfg.Providers {
		keys := pc.UsableKeys()
		if len(keys) == 0 {
			log.Warn("provider disabled: no API key configured", slog.String("provider", pc.Name))
			continue
		}
		c, err := openaicompat.New(openaicompat.Config{
			Name:                pc.Name,
			BaseURL:             pc.BaseURL,
			ConnectTimeout:      pc.Timeouts.Connect,
			Headers:             pc.Headers,
			MaxIdleConnsPerHost: pc.MaxIdleConnsPerHost,
		})
		if err != nil {
			return nil, nil, nil, fmt.Errorf("provider %s: %w", pc.Name, err)
		}
		ps = append(ps, c)
		for _, k := range keys {
			keysByProvider[pc.Name] = append(keysByProvider[pc.Name], provider.Key{ID: k.ID, Secret: k.Secret, Weight: k.Weight})
		}
		timeouts[pc.Name] = router.Timeouts{TTFT: pc.Timeouts.TTFT, Idle: pc.Timeouts.Idle, Total: pc.Timeouts.Total}
		log.Info("provider enabled", slog.String("provider", pc.Name), slog.String("base_url", pc.BaseURL), slog.Int("keys", len(keys)))
	}
	reg, err := provider.NewRegistry(ps...)
	return reg, timeouts, keysByProvider, err
}

// buildRouter 跳过引用已禁用 provider 的目标；一个别名的目标全部不可用时禁用该别名。
func buildRouter(cfg *config.Config, reg *provider.Registry, timeouts map[string]router.Timeouts, log *slog.Logger) (*router.Router, error) {
	var routes []router.Route
	for _, mc := range cfg.Models {
		var targets []router.Target
		for _, tc := range mc.Targets {
			if !reg.Has(tc.Provider) {
				log.Warn("target skipped: provider disabled", slog.String("model", mc.Name), slog.String("provider", tc.Provider))
				continue
			}
			params := make(map[string]json.RawMessage, len(tc.Params))
			for k, v := range tc.Params {
				b, err := json.Marshal(v)
				if err != nil {
					return nil, fmt.Errorf("model %s: params.%s: %w", mc.Name, k, err)
				}
				params[k] = b
			}
			targets = append(targets, router.Target{Provider: tc.Provider, Model: tc.Model, Timeouts: timeouts[tc.Provider],
				Params: params, Capabilities: tc.Capabilities, DropParams: tc.DropParams, Price: pricing.Price(tc.Price)})
		}
		if len(targets) == 0 {
			log.Warn("model alias disabled: no available target", slog.String("model", mc.Name))
			continue
		}
		mcc := mc.Cache
		policy := cache.Policy{
			Enabled: mcc.Exact.Enabled == nil || *mcc.Exact.Enabled, TTL: mcc.Exact.TTL,
			ImplicitTemperatureZero: mcc.Exact.ImplicitTemperatureZero == nil || *mcc.Exact.ImplicitTemperatureZero,
			Semantic:                cache.ParseSemanticMode(mcc.Semantic), SemanticThreshold: mcc.SemanticThreshold,
		}
		routes = append(routes, router.Route{Alias: mc.Name, Targets: targets, MaxOutputTokens: mc.MaxOutputTokens,
			DefaultMaxTokens: mc.DefaultMaxTokens, Timeout: mc.Timeout, Cache: policy})
		log.Info("model alias enabled", slog.String("model", mc.Name), slog.Int("targets", len(targets)))
	}
	if len(routes) == 0 {
		return nil, errors.New("no model alias is available, check provider API keys")
	}
	return router.New(routes, reg.Has)
}

// buildCache 创建响应缓存（DESIGN.md §16）。缓存使用独立的 Redis 实例（maxmemory + allkeys-lru）；
// 未配置时退回主实例（只用于本地开发，Config.Warnings 会告警）。配置了 embedding 服务时启用语义缓存。
func buildCache(cfg *config.Config, main *redis.Client, metrics *observability.Metrics, log *slog.Logger) (*cache.Cache, func()) {
	cc := cfg.Cache
	addr, password, db := cc.Redis.Addr, cc.Redis.Password, cc.Redis.DB
	if addr == "" {
		addr, password, db = cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB
	}
	// RESP2：FT.SEARCH 的结果按数组解析。ContextTimeoutEnabled：让 op_timeout 作用于连接读写（§12）。
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db, Protocol: 2, ContextTimeoutEnabled: true})
	opts := cache.Options{
		Store:     cache.NewStore(rdb, cc.Redis.KeyPrefix, cc.Redis.OpTimeout),
		Versions:  cache.NewVersions(rdb, cc.Redis.KeyPrefix, cc.Redis.OpTimeout, metrics),
		QueueSize: cc.WriteQueue, Metrics: metrics, Logger: log,
	}
	if cc.Embedding.URL != "" {
		opts.Embedder, opts.EmbedTimeout = cache.NewTEI(cc.Embedding.URL), cc.Embedding.Timeout
		// 向量写入与查询的超时要大于普通操作：HNSW 插入比 GET/SET 慢。
		opts.Index = cache.NewIndex(rdb, cc.Redis.KeyPrefix, cc.Embedding.Dim, max(cc.Redis.OpTimeout, 200*time.Millisecond))
		log.Info("semantic cache available", slog.String("embedding", cc.Embedding.URL), slog.Int("dim", cc.Embedding.Dim))
	}
	c := cache.New(opts)
	return c, func() {
		c.Close()
		_ = rdb.Close()
	}
}
