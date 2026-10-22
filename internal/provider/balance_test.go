package provider_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

func TestBalancePoller(t *testing.T) {
	var fail atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case fail.Load():
			http.Error(w, "boom, key sk-secret-a leaked in body", http.StatusInternalServerError)
		case r.Header.Get("Authorization") == "Bearer sk-secret-a":
			_, _ = io.WriteString(w, `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"110.50"},{"currency":"USD","total_balance":"3.00"}]}`)
		default:
			_, _ = io.WriteString(w, `{"is_available":false,"balance_infos":[{"currency":"CNY","total_balance":"0.00"}]}`)
		}
	}))
	defer ts.Close()

	var logs strings.Builder
	m := observability.NewMetrics()
	keys := []provider.Key{{ID: "k0", Secret: "sk-secret-a"}, {ID: "k1", Secret: "sk-secret-b"}}
	p := provider.NewBalancePoller("deepseek", ts.URL, keys, time.Hour, m, slog.New(slog.NewTextHandler(&logs, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	deadline := time.Now().Add(2 * time.Second)
	for testutil.CollectAndCount(m.UpstreamUsable) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if got := testutil.ToFloat64(m.UpstreamBalance.WithLabelValues("deepseek", "k0", "CNY")); got != 110.5 {
		t.Errorf("k0 CNY balance = %v", got)
	}
	if got := testutil.ToFloat64(m.UpstreamBalance.WithLabelValues("deepseek", "k0", "USD")); got != 3 {
		t.Errorf("k0 USD balance = %v", got)
	}
	if got := testutil.ToFloat64(m.UpstreamUsable.WithLabelValues("deepseek", "k1")); got != 0 {
		t.Errorf("k1 available = %v, want 0", got)
	}

	// On failure, keep the previous value, count the failure, and never log the secret or the response body.
	fail.Store(true)
	if err := p.Poll(context.Background(), keys[0]); err == nil {
		t.Fatal("expected an error")
	}
	if got := testutil.ToFloat64(m.UpstreamBalance.WithLabelValues("deepseek", "k0", "CNY")); got != 110.5 {
		t.Errorf("a failed poll must keep the last value, got %v", got)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() { time.Sleep(200 * time.Millisecond); cancel2() }()
	p.Run(ctx2)
	if got := testutil.ToFloat64(m.BalancePollFail.WithLabelValues("deepseek", "k0")); got < 1 {
		t.Errorf("poll failures = %v", got)
	}
	if strings.Contains(logs.String(), "sk-secret") {
		t.Fatalf("logs leak the key: %s", logs.String())
	}
}
