package ratelimit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var errBoom = errors.New("boom")

func TestBreakerOpensAfterConsecutiveFailuresAndProbesOnce(t *testing.T) {
	c := newClock()
	var changes []bool
	b := newBreaker(3, time.Second, c.now, func(open bool) { changes = append(changes, open) })

	for i := 0; i < 2; i++ {
		b.record(false, errBoom)
	}
	b.record(false, nil) // a success resets the consecutive-failure count
	for i := 0; i < 2; i++ {
		b.record(false, errBoom)
	}
	if ok, _ := b.allow(); !ok {
		t.Fatal("2 consecutive failures must not open a threshold-3 breaker")
	}
	b.record(false, context.DeadlineExceeded) // timeouts count as failures too
	if ok, _ := b.allow(); ok || b.closed() {
		t.Fatal("breaker must be open after 3 consecutive failures")
	}

	c.advance(time.Second)
	ok, probe := b.allow()
	if !ok || !probe {
		t.Fatal("after the cooldown exactly one probe must be allowed")
	}
	for i := 0; i < 5; i++ {
		if ok, _ := b.allow(); ok {
			t.Fatal("only one probe may be in flight")
		}
	}
	b.record(true, errBoom) // probe failed: short-circuit for another round
	if ok, _ := b.allow(); ok {
		t.Fatal("failed probe must re-open the breaker")
	}
	c.advance(time.Second)
	_, probe = b.allow()
	b.record(probe, nil)
	if !b.closed() {
		t.Fatal("successful probe must close the breaker")
	}
	if len(changes) != 2 || !changes[0] || changes[1] {
		t.Fatalf("state changes = %v, want [open, closed]", changes)
	}
}

func TestLocalBucketsMatchLuaSemantics(t *testing.T) {
	c := newClock()
	l := newLocalBuckets()
	rpm := bucketSpec{key: "r", rate: 1.0 / 1000, cap: 2} // 1 per second, capacity 2
	tpm := bucketSpec{key: "t", rate: 10.0 / 1000, cap: 100}

	for i := 0; i < 2; i++ {
		if d := l.reserve(rpm, tpm, 10, 100, c.now()); !d.allowed {
			t.Fatalf("request %d should pass", i)
		}
	}
	d := l.reserve(rpm, tpm, 10, 100, c.now())
	if d.allowed || d.dim != DimRPM || d.retry != time.Second {
		t.Fatalf("got %+v, want rpm rejection with 1s retry", d)
	}
	if d.tpmRemaining != 80 {
		t.Fatalf("rejected request must not consume TPM: remaining %d, want 80", d.tpmRemaining)
	}

	// Debt: actual usage far exceeds the reservation; the balance is clamped at -maxDebt
	l.adjust(tpm, 1000, 50, c.now())
	c.advance(time.Second)
	d = l.reserve(rpm, tpm, 10, 100, c.now())
	// balance -50 + 10 (refill) = -40, need 10 → wait (40+10)/0.01 = 5000ms
	if d.allowed || d.dim != DimTPM || d.retry != 5*time.Second {
		t.Fatalf("got %+v, want tpm rejection with 5s retry", d)
	}

	// A large request allowed by global capacity but exceeding the local 1/N capacity: let through when the local bucket is full, going into debt
	small := bucketSpec{key: "s", rate: 1, cap: 30}
	if d := l.reserve(bucketSpec{key: "r2", rate: 1, cap: 10}, small, 50, 90, c.now()); !d.allowed {
		t.Fatal("a request within the global capacity must pass when the local bucket is full")
	}
	if d := l.reserve(bucketSpec{key: "r3", rate: 1, cap: 10}, bucketSpec{key: "s2", rate: 1, cap: 30}, 91, 90, c.now()); d.dim != DimRequestTooLarge {
		t.Fatalf("got %+v, want request_too_large above the global capacity", d)
	}
}

func TestFormatReset(t *testing.T) {
	for d, want := range map[time.Duration]string{0: "0s", 20 * time.Millisecond: "20ms", time.Second: "1s",
		6 * time.Minute: "6m0s", 1500*time.Millisecond + 400*time.Microsecond: "1.5s"} {
		if got := FormatReset(d); got != want {
			t.Errorf("FormatReset(%s) = %q, want %q", d, got, want)
		}
	}
}

// When Redis is unreachable (connection refused) it degrades per configuration; no Docker needed.
func TestDegradedModes(t *testing.T) {
	unreachable := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, ContextTimeoutEnabled: true})
	defer unreachable.Close()
	base := config.RateLimitConfig{Instances: 2, RPMBurstRatio: 1, TPMBurstRatio: 1, MaxDebtRatio: 1,
		RedisBreaker: config.BreakerConfig{Failures: 3, OpenFor: time.Minute}, SettleTimeout: time.Second}
	lim := Limits{RPM: 4, TPM: 1000}

	cases := []struct {
		name, onErr, quotaOnErr string
		lim                     Limits
		allowed                 bool
		dim                     string
	}{
		{"local", config.OnErrorLocal, config.OnErrorOpen, lim, true, ""},
		{"open", config.OnErrorOpen, config.OnErrorOpen, lim, true, ""},
		{"closed", config.OnErrorClosed, config.OnErrorOpen, lim, false, DimUnavailable},
		{"quota closed with quota", config.OnErrorLocal, config.OnErrorClosed, Limits{RPM: 4, TPM: 1000, DailyQuota: 10}, false, DimUnavailable},
		{"quota closed without quota", config.OnErrorLocal, config.OnErrorClosed, lim, true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			cfg.OnRedisError, cfg.QuotaOnRedisError = tc.onErr, tc.quotaOnErr
			m := observability.NewMetrics()
			l := New(unreachable, Options{Config: cfg, Metrics: m})
			d, res := l.Reserve(context.Background(), "k", tc.lim, 10)
			if d.Allowed != tc.allowed || d.Dimension != tc.dim || !d.Degraded {
				t.Fatalf("got %+v", d)
			}
			res.Settle(5)
			if testutil.ToFloat64(m.RateLimitDegraded) != 1 {
				t.Error("degraded gauge must be 1")
			}
		})
	}

	// local mode: per-instance RPM = 4 / 2 = 2
	m := observability.NewMetrics()
	cfg := base
	cfg.OnRedisError, cfg.QuotaOnRedisError = config.OnErrorLocal, config.OnErrorOpen
	l := New(unreachable, Options{Config: cfg, Metrics: m})
	allowed := 0
	for i := 0; i < 5; i++ {
		if d, _ := l.Reserve(context.Background(), "k", lim, 1); d.Allowed {
			allowed++
		}
	}
	if allowed != 2 {
		t.Fatalf("local mode admitted %d, want 2 (RPM 4 / instances 2)", allowed)
	}
	if testutil.ToFloat64(m.RedisBreakerState) != 1 {
		t.Error("breaker must be open after repeated failures")
	}
}
