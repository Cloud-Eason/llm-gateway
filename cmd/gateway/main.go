// Command gateway starts the LLM API gateway.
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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/admin"
	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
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

// migrate runs database migrations. In compose, a one-off container runs it before the gateway starts; the gateway itself does not migrate on startup.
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
	var signaled atomic.Pointer[time.Time] // when shutdown began: later steps share the shutdown timeout
	go func() {
		<-ctx.Done()
		t := time.Now()
		signaled.Store(&t)
	}()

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

	// Redis being unavailable at startup is not fatal: auth falls back to PG, and go-redis reconnects in the background.
	// ContextTimeoutEnabled: applies the context deadline to connection reads/writes so that redis.op_timeout (50ms) actually takes effect;
	// otherwise a stuck Redis would block until the default 3s read timeout.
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

	// Key pool: cooldown state is stored in Redis and shared across instances (DESIGN.md §14.2).
	cooldowns := provider.NewRedisCooldownStore(rdb, cfg.Redis.KeyPrefix, cfg.Redis.OpTimeout)
	pools := make(map[string]*provider.KeyPool, len(upstreamKeys))
	for _, pc := range cfg.Providers {
		if keys, ok := upstreamKeys[pc.Name]; ok {
			pools[pc.Name] = provider.NewKeyPool(pc.Name, keys, provider.KeyPoolOptions{
				Cooldown: provider.CooldownConfig(pc.Cooldown), Store: cooldowns, Metrics: metrics, Logger: logger,
			})
		}
	}
	// Balance polling: used only for alerting; the threshold is exported as a gauge and the alert rule compares against it (DESIGN.md §15.2).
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

	publisher, err := buildPublisher(cfg, metrics, logger)
	if err != nil {
		return err
	}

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
		Metering:           publisher,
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

	// HTTP has stopped, so every request's usage event is queued. The publisher sends them to Kafka within what is left
	// of the shutdown timeout and spools the rest (DESIGN.md §17.3).
	pubCtx, cancelPub := context.WithDeadline(context.Background(), shutdownDeadline(signaled.Load(), cfg.Server, time.Now()))
	if perr := publisher.Close(pubCtx); perr != nil {
		logger.Error("metering publisher did not close cleanly", slog.Any("err", perr))
	}
	cancelPub()

	// Wait for invalidation-related background tasks (delayed double delete, retries); give up on timeout (cache TTLs are the backstop).
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inv.Close(closeCtx)
	return err
}

// buildPublisher creates the usage-event publisher (DESIGN.md §17.3); without brokers metering is disabled.
func buildPublisher(cfg *config.Config, metrics *observability.Metrics, log *slog.Logger) (metering.Publisher, error) {
	mc := cfg.Metering
	brokers := mc.BrokerList()
	if len(brokers) == 0 {
		log.Warn("config warning", slog.String("warning", "metering.brokers is empty: usage events are not recorded and /admin/usage stays empty"))
		return metering.Nop{}, nil
	}
	p, err := metering.NewKafkaPublisher(metering.KafkaOptions{
		Brokers: brokers, Topic: mc.Topic, QueueSize: mc.BufferEvents,
		SpoolDir: mc.SpoolDir, SpoolMaxBytes: mc.SpoolMaxBytes, SpoolMaxAge: mc.SpoolMaxAge, StallTimeout: mc.StallTimeout,
		Metrics: metrics, Logger: log,
	})
	if err != nil {
		return nil, fmt.Errorf("metering: %w", err)
	}
	log.Info("metering enabled", slog.Any("brokers", brokers), slog.String("topic", mc.Topic), slog.String("spool_dir", mc.SpoolDir))
	return p, nil
}

// shutdownDeadline is when the metering publisher must be done: the end of the shutdown timeout that started at the
// signal (drain delay + shutdown timeout, as in server.shutdown), but never less than spoolFloor from now, so the
// events still in memory can at least be written to the spool. Without a signal (the server failed), a full timeout.
func shutdownDeadline(signaled *time.Time, sc config.ServerConfig, now time.Time) time.Time {
	const spoolFloor = 1500 * time.Millisecond
	timeout := sc.ShutdownTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	end := now.Add(timeout)
	if signaled != nil {
		end = signaled.Add(sc.DrainDelay + timeout)
	}
	if floor := now.Add(spoolFloor); end.Before(floor) {
		return floor
	}
	return end
}

// buildProviders creates an adapter for every provider configured with an API key and returns each provider's upstream key list;
// providers without a key are disabled with a warning.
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

// buildRouter skips targets that reference disabled providers; an alias is disabled when none of its targets are available.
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

// buildCache creates the response cache (DESIGN.md §16). The cache uses a separate Redis instance (maxmemory + allkeys-lru);
// when not configured it falls back to the primary instance (local development only; Config.Warnings warns about it). The semantic cache is enabled when an embedding service is configured.
func buildCache(cfg *config.Config, main *redis.Client, metrics *observability.Metrics, log *slog.Logger) (*cache.Cache, func()) {
	cc := cfg.Cache
	addr, password, db := cc.Redis.Addr, cc.Redis.Password, cc.Redis.DB
	if addr == "" {
		addr, password, db = cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB
	}
	// RESP2: FT.SEARCH results are parsed as arrays. ContextTimeoutEnabled: applies op_timeout to connection reads/writes (§12).
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db, Protocol: 2, ContextTimeoutEnabled: true})
	opts := cache.Options{
		Store:     cache.NewStore(rdb, cc.Redis.KeyPrefix, cc.Redis.OpTimeout),
		Versions:  cache.NewVersions(rdb, cc.Redis.KeyPrefix, cc.Redis.OpTimeout, metrics),
		QueueSize: cc.WriteQueue, Metrics: metrics, Logger: log,
	}
	if cc.Embedding.URL != "" {
		tei := cache.NewTEI(cc.Embedding.URL, cc.Embedding.Prefix)
		opts.Embedder, opts.EmbedTimeout = cache.LimitEmbedder(tei, cc.Embedding.MaxInFlight), cc.Embedding.Timeout
		checkEmbeddingModel(log, tei)
		opts.SemanticLanguages = append([]string{}, *cc.Embedding.SemanticLanguages...) // non-nil: [] allows no language
		// Vector writes and queries need a longer timeout than ordinary operations: HNSW inserts are slower than GET/SET.
		opts.Index = cache.NewIndex(rdb, cc.Redis.KeyPrefix, cc.Embedding.Dim, max(cc.Redis.OpTimeout, 200*time.Millisecond))
		log.Info("semantic cache available", slog.String("embedding", cc.Embedding.URL), slog.Int("dim", cc.Embedding.Dim),
			slog.Any("semantic_languages", opts.SemanticLanguages),
			slog.Int("max_in_flight", cc.Embedding.MaxInFlight))
	}
	c := cache.New(opts)
	return c, func() {
		c.Close()
		_ = rdb.Close()
	}
}

// checkEmbeddingModel warns when the embedding service is not the model the semantic-cache defaults were evaluated with.
// It never blocks startup: the service may still be loading the model, and the semantic cache skips itself until it answers.
func checkEmbeddingModel(log *slog.Logger, tei *cache.TEI) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	id, err := tei.ModelID(ctx)
	if err != nil {
		log.Warn("config warning", slog.String("warning", "could not check which model the embedding service serves: "+err.Error()))
		return
	}
	if w := cache.EvaluationWarning(id, tei.Prefix()); w != "" {
		log.Warn("config warning", slog.String("warning", w))
	}
}
