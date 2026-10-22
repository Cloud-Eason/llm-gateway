// Command mockllm starts an OpenAI-compatible mock upstream. Every parameter can be set via command-line flags or environment variables.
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
	"strconv"
	"syscall"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/mockllm"
)

func main() {
	addr := flag.String("addr", envString("MOCK_ADDR", ":9000"), "listen address")
	latency := flag.Duration("latency", envDuration("MOCK_LATENCY", 300*time.Millisecond), "non-stream base latency")
	jitter := flag.Duration("jitter", envDuration("MOCK_JITTER", 100*time.Millisecond), "extra uniform random latency")
	ttft := flag.Duration("ttft", envDuration("MOCK_TTFT", 200*time.Millisecond), "stream time to first token")
	interval := flag.Duration("chunk-interval", envDuration("MOCK_CHUNK_INTERVAL", 20*time.Millisecond), "interval between stream chunks")
	tokens := flag.Int("tokens", envInt("MOCK_COMPLETION_TOKENS", 50), "completion tokens per response")
	errorRate := flag.Float64("error-rate", envFloat("MOCK_ERROR_RATE", 0), "ratio of 500 responses")
	rateLimitRate := flag.Float64("rate-limit-rate", envFloat("MOCK_RATE_LIMIT_RATE", 0), "ratio of 429 responses")
	hangRate := flag.Float64("hang-rate", envFloat("MOCK_HANG_RATE", 0), "ratio of requests that hang until the client gives up")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	srv, err := mockllm.New(mockllm.Config{
		Latency:          mockllm.Duration(*latency),
		Jitter:           mockllm.Duration(*jitter),
		TTFT:             mockllm.Duration(*ttft),
		ChunkInterval:    mockllm.Duration(*interval),
		CompletionTokens: *tokens,
		ErrorRate:        *errorRate,
		RateLimitRate:    *rateLimitRate,
		HangRate:         *hangRate,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "mockllm:", err)
		os.Exit(1)
	}

	httpSrv := &http.Server{Addr: *addr, Handler: srv, ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(sctx)
	}()

	logger.Info("mockllm listening", slog.String("addr", *addr), slog.Any("config", srv.Config()))
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server failed", slog.Any("err", err))
		os.Exit(1)
	}
}

func envString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	return envParse(key, def, time.ParseDuration)
}

func envInt(key string, def int) int { return envParse(key, def, strconv.Atoi) }

func envFloat(key string, def float64) float64 {
	return envParse(key, def, func(s string) (float64, error) { return strconv.ParseFloat(s, 64) })
}

func envParse[T any](key string, def T, parse func(string) (T, error)) T {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	out, err := parse(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockllm: invalid %s=%q: %v\n", key, v, err)
		os.Exit(2)
	}
	return out
}
