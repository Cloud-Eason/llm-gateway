package server_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/server"
)

func TestGracefulShutdownWaitsForInflightRequests(t *testing.T) {
	started := make(chan struct{})
	app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		time.Sleep(300 * time.Millisecond) // simulate an in-flight request
		_, _ = w.Write([]byte("done"))
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := server.New(config.ServerConfig{ReadHeaderTimeout: time.Second, ShutdownTimeout: 5 * time.Second}, app, logger)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx, ln) }()

	type result struct {
		body string
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		resp, err := http.Get(url + "/slow")
		if err != nil {
			resCh <- result{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		resCh <- result{string(b), err}
	}()

	<-started
	cancel() // simulate SIGTERM

	res := <-resCh
	if res.err != nil || res.body != "done" {
		t.Fatalf("in-flight request should complete during shutdown, got %q, %v", res.body, res.err)
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve returned %v, want nil after graceful shutdown", err)
	}
	if srv.Ready() {
		t.Error("server must report not-ready after shutdown")
	}
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if _, err := client.Get(url + "/slow"); err == nil {
		t.Error("new connections must be refused after shutdown")
	}
}

func TestMetricsEndpointBypassesMiddleware(t *testing.T) {
	app := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("metrics")) })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := server.New(config.ServerConfig{ReadHeaderTimeout: time.Second}, app, logger, server.WithMetrics(metrics))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Serve(ctx, ln) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(body) != "metrics" {
		t.Fatalf("got %d %q, want the metrics handler", resp.StatusCode, body)
	}
	if resp.Header.Get(server.HeaderRequestID) != "" {
		t.Error("/metrics must not go through the request middleware chain")
	}
}

func TestAdminListenerIsSeparateAndShutsDownTogether(t *testing.T) {
	app := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("app")) })
	adminH := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("admin")) })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := server.New(config.ServerConfig{ReadHeaderTimeout: time.Second, ShutdownTimeout: 5 * time.Second}, app, logger,
		server.WithAdmin("127.0.0.1:0", adminH))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx, ln) }()

	get := func(url string) (string, error) {
		resp, err := (&http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}).Get(url)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}
	deadline := time.Now().Add(2 * time.Second)
	for srv.AdminAddr() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if body, err := get("http://" + srv.AdminAddr() + "/admin/x"); err != nil || body != "admin" {
		t.Fatalf("admin listener: %q %v", body, err)
	}
	if body, _ := get("http://" + ln.Addr().String() + "/admin/x"); body != "app" {
		t.Fatalf("business listener must not serve the admin handler, got %q", body)
	}

	adminAddr := srv.AdminAddr()
	cancel()
	if err := <-serveErr; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
	if _, err := get("http://" + adminAddr + "/admin/x"); err == nil {
		t.Fatal("admin listener must be closed after shutdown")
	}
}
