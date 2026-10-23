// Command metering consumes usage events from Kafka into the PostgreSQL ledger (DESIGN.md §17.4).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

func main() {
	cfgPath := flag.String("config", "configs/gateway.yaml", "path to the config file (shared with the gateway)")
	flag.Parse()
	if err := run(*cfgPath); err != nil {
		fmt.Fprintln(os.Stderr, "metering:", err)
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
	mc := cfg.Metering
	brokers := mc.BrokerList()
	if len(brokers) == 0 {
		return errors.New("metering.brokers is empty")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer st.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	consumer, err := metering.NewConsumer(metering.ConsumerOptions{
		Brokers: brokers, Topic: mc.Topic, Group: mc.Consumer.Group,
		Partitions: mc.Consumer.TopicPartitions, Retention: mc.Consumer.TopicRetention,
		DedupRetention: mc.Consumer.DedupRetention, SpoolMaxAge: mc.SpoolMaxAge,
		BatchSize: mc.Consumer.BatchSize, Ledger: st, Metrics: metering.NewConsumerMetrics(reg), Logger: logger,
	})
	if err != nil {
		return err
	}
	defer consumer.Close()

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{Addr: mc.Consumer.Addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", slog.Any("err", err))
		}
	}()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	// Kafka may still be starting (compose): retry the topic setup, but a broken retention constraint is fatal.
	for attempt := 1; ; attempt++ {
		err := consumer.EnsureTopic(ctx)
		if err == nil {
			break
		}
		var re *metering.RetentionError
		if errors.As(err, &re) || ctx.Err() != nil {
			return err
		}
		logger.Warn("waiting for Kafka", slog.Int("attempt", attempt), slog.Any("err", err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(min(time.Duration(attempt)*time.Second, 10*time.Second)):
		}
	}
	ready.Store(true)
	logger.Info("metering consumer started", slog.Any("brokers", brokers), slog.String("topic", mc.Topic), slog.String("group", mc.Consumer.Group))
	return consumer.Run(ctx)
}
