// Command gateway 启动 LLM API 网关。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/openaicompat"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/server"
)

func main() {
	cfgPath := flag.String("config", "configs/gateway.yaml", "path to the gateway config file")
	flag.Parse()
	if err := run(*cfgPath); err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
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

	reg, timeouts, err := buildProviders(cfg, logger)
	if err != nil {
		return err
	}
	rt, err := buildRouter(cfg, reg, timeouts, logger)
	if err != nil {
		return err
	}

	metrics := observability.NewMetrics()
	app := api.NewHandler(api.Options{
		Router:             rt,
		Providers:          reg,
		MaxBodyBytes:       cfg.Server.MaxBodyBytes,
		BodyReadTimeout:    cfg.Server.BodyReadTimeout,
		StreamWriteTimeout: cfg.Server.StreamWriteTimeout,
		Metrics:            metrics,
	})
	srv := server.New(cfg.Server, app, logger, server.WithMetrics(metrics.Handler()))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return srv.Run(ctx)
}

// buildProviders 为每个配置了 API Key 的 provider 创建适配器；没有 Key 的 provider 被禁用并告警。
func buildProviders(cfg *config.Config, log *slog.Logger) (*provider.Registry, map[string]router.Timeouts, error) {
	var ps []provider.Provider
	timeouts := make(map[string]router.Timeouts)
	for _, pc := range cfg.Providers {
		keys := pc.UsableKeys()
		if len(keys) == 0 {
			log.Warn("provider disabled: no API key configured", slog.String("provider", pc.Name))
			continue
		}
		c, err := openaicompat.New(openaicompat.Config{
			Name:                pc.Name,
			BaseURL:             pc.BaseURL,
			APIKey:              keys[0], // Phase 4：替换为 Key 池
			ConnectTimeout:      pc.Timeouts.Connect,
			Headers:             pc.Headers,
			MaxIdleConnsPerHost: pc.MaxIdleConnsPerHost,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("provider %s: %w", pc.Name, err)
		}
		ps = append(ps, c)
		timeouts[pc.Name] = router.Timeouts{TTFT: pc.Timeouts.TTFT, Idle: pc.Timeouts.Idle, Total: pc.Timeouts.Total}
		log.Info("provider enabled", slog.String("provider", pc.Name), slog.String("base_url", pc.BaseURL), slog.Int("keys", len(keys)))
	}
	reg, err := provider.NewRegistry(ps...)
	return reg, timeouts, err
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
			targets = append(targets, router.Target{Provider: tc.Provider, Model: tc.Model, Timeouts: timeouts[tc.Provider]})
		}
		if len(targets) == 0 {
			log.Warn("model alias disabled: no available target", slog.String("model", mc.Name))
			continue
		}
		routes = append(routes, router.Route{Alias: mc.Name, Targets: targets})
		log.Info("model alias enabled", slog.String("model", mc.Name), slog.Int("targets", len(targets)))
	}
	if len(routes) == 0 {
		return nil, errors.New("no model alias is available, check provider API keys")
	}
	return router.New(routes, reg.Has)
}
