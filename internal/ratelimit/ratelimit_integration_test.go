//go:build integration

package ratelimit_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func defaultCfg() config.RateLimitConfig {
	return config.RateLimitConfig{Instances: 1, RPMBurstRatio: 1, TPMBurstRatio: 1, MaxDebtRatio: 1,
		OnRedisError: config.OnErrorLocal, QuotaOnRedisError: config.OnErrorOpen,
		RedisBreaker: config.BreakerConfig{Failures: 5, OpenFor: 5 * time.Second}, SettleTimeout: time.Second}
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// newLimiter creates a Limiter with injected time (the Lua scripts use the given now instead of Redis TIME).
func newLimiter(t *testing.T, cfg config.RateLimitConfig) (*ratelimit.Limiter, *clock, *redis.Client, string) {
	t.Helper()
	rdb, prefix := env.NewRedis(t)
	c := &clock{t: time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)}
	return ratelimit.New(rdb, ratelimit.Options{Config: cfg, KeyPrefix: prefix, Logger: quiet, Now: c.now}), c, rdb, prefix
}

func mustReserve(t *testing.T, l *ratelimit.Limiter, lim ratelimit.Limits, cost int64) (ratelimit.Decision, *ratelimit.Reservation) {
	t.Helper()
	d, r := l.Reserve(context.Background(), "key1", lim, cost)
	if d.Degraded {
		t.Fatal("decision must come from Redis")
	}
	return d, r
}

func TestRPMRefillAndRetryAfter(t *testing.T) {
	l, c, _, _ := newLimiter(t, defaultCfg())
	lim := ratelimit.Limits{RPM: 60, TPM: 1_000_000} // 1 per second, capacity 60
	for i := 0; i < 60; i++ {
		if d, _ := mustReserve(t, l, lim, 1); !d.Allowed {
			t.Fatalf("request %d of the burst rejected", i)
		}
	}
	d, _ := mustReserve(t, l, lim, 1)
	if d.Allowed || d.Dimension != ratelimit.DimRPM || d.RetryAfter != time.Second || d.Requests.Remaining != 0 || d.Requests.Reset != 60*time.Second {
		t.Fatalf("got %+v, want rpm rejection, retry 1s, reset 60s", d)
	}
	c.advance(500 * time.Millisecond)
	if d, _ = mustReserve(t, l, lim, 1); d.Allowed || d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("after 500ms: %+v, want retry 500ms", d)
	}
	c.advance(500 * time.Millisecond)
	if d, _ = mustReserve(t, l, lim, 1); !d.Allowed {
		t.Fatal("after 1s one token must have been refilled")
	}
	c.advance(time.Hour)
	if d, _ = mustReserve(t, l, lim, 1); d.Requests.Remaining != 59 {
		t.Fatalf("refill must be capped at the bucket capacity: remaining %d, want 59", d.Requests.Remaining)
	}
}

func TestTPMSettlementDebtFloorAndRetryAfter(t *testing.T) {
	l, c, _, _ := newLimiter(t, defaultCfg())
	lim := ratelimit.Limits{RPM: 1000, TPM: 6000} // 100 tokens/s, capacity 6000, debt floor -6000

	_, r := mustReserve(t, l, lim, 6000)
	r.Settle(9000) // under-reserved by 3000: balance 0 - 3000 = -3000
	d, _ := mustReserve(t, l, lim, 1000)
	// needs (debt 3000 + cost 1000) / 0.1 per ms = 40s
	if d.Allowed || d.Dimension != ratelimit.DimTPM || d.RetryAfter != 40*time.Second {
		t.Fatalf("got %+v, want tpm rejection with 40s retry", d)
	}
	c.advance(40 * time.Second)
	_, r = mustReserve(t, l, lim, 1000)
	r.Settle(1_000_000) // severe underestimate: the balance is clamped at -6000, not -1,000,000
	d, _ = mustReserve(t, l, lim, 1000)
	if d.RetryAfter != 70*time.Second {
		t.Fatalf("retry %s, want 70s ((6000 + 1000) / 100 per second)", d.RetryAfter)
	}

	c.advance(time.Hour)
	_, r = mustReserve(t, l, lim, 5000)
	r.Settle(0) // full refund
	r.Settle(0) // repeated calls are no-ops
	if d, _ = mustReserve(t, l, lim, 1); d.Tokens.Remaining != 5999 {
		t.Fatalf("refund must restore exactly the reservation, capped at capacity: remaining %d, want 5999", d.Tokens.Remaining)
	}
}

func TestRequestTooLargeAndAllOrNothing(t *testing.T) {
	l, _, rdb, prefix := newLimiter(t, defaultCfg())
	lim := ratelimit.Limits{RPM: 60, TPM: 100, DailyQuota: 150}

	d, r := mustReserve(t, l, lim, 101)
	if d.Allowed || d.Dimension != ratelimit.DimRequestTooLarge || d.RetryAfter != 0 || r != nil {
		t.Fatalf("got %+v, want request_too_large without Retry-After", d)
	}
	_, r1 := mustReserve(t, l, lim, 60)
	d, _ = mustReserve(t, l, lim, 60) // insufficient TPM
	if d.Allowed || d.Dimension != ratelimit.DimTPM {
		t.Fatalf("got %+v, want tpm rejection", d)
	}
	if d.Requests.Remaining != 59 {
		t.Fatalf("TPM rejection consumed RPM: remaining %d, want 59", d.Requests.Remaining)
	}

	// Quota: check first, charge actual usage afterwards
	r1.Settle(160)
	day := prefix + "quota:{key1}:d:20261022"
	if v, _ := rdb.Get(context.Background(), day).Int64(); v != 160 {
		t.Fatalf("daily counter = %d, want 160 (actual usage)", v)
	}
	if ttl := rdb.PTTL(context.Background(), day).Val(); ttl <= 0 {
		t.Fatalf("daily counter must have a TTL, got %s", ttl)
	}
	if v, _ := rdb.Get(context.Background(), prefix+"quota:{key1}:m:202610").Int64(); v != 160 {
		t.Fatalf("monthly counter = %d, want 160", v)
	}
	d, _ = mustReserve(t, l, lim, 1)
	if d.Allowed || d.Dimension != ratelimit.DimQuotaDaily || d.Requests.Remaining != 59 {
		t.Fatalf("got %+v, want quota_daily rejection without consuming RPM", d)
	}
}

// The production path injects no time: the scripts use Redis TIME.
func TestProductionPathUsesRedisTime(t *testing.T) {
	rdb, prefix := env.NewRedis(t)
	l := ratelimit.New(rdb, ratelimit.Options{Config: defaultCfg(), KeyPrefix: prefix, Logger: quiet})
	d, r := l.Reserve(context.Background(), "k", ratelimit.Limits{RPM: 60, TPM: 1000}, 10)
	if !d.Allowed || d.Degraded {
		t.Fatalf("got %+v", d)
	}
	r.Settle(10)
	ts, _ := rdb.HGet(context.Background(), prefix+"rl:{k}:rpm", "ts").Int64()
	if diff := time.Since(time.UnixMilli(ts)); math.Abs(float64(diff)) > float64(5*time.Second) {
		t.Fatalf("bucket timestamp %v is not Redis server time (diff %s)", time.UnixMilli(ts), diff)
	}
}

// Multi-instance accuracy: 3 Limiters (separate connections) hammer the same key concurrently at far above the limit.
func TestMultiInstanceAccuracy(t *testing.T) {
	rdbs := make([]*redis.Client, 3)
	_, prefix := env.NewRedis(t)
	cfg := defaultCfg()
	cfg.RPMBurstRatio = 0.1 // small capacity so the refill rate dominates the result
	lim := ratelimit.Limits{RPM: 1200, TPM: 100_000_000}
	const (
		capacity = 120.0 // 1200 × 0.1
		rate     = 20.0  // refill per second
		window   = 3 * time.Second
	)
	limiters := make([]*ratelimit.Limiter, len(rdbs))
	for i := range rdbs {
		rdbs[i] = redis.NewClient(&redis.Options{Addr: env.RedisAddr, ContextTimeoutEnabled: true, PoolSize: 16})
		defer rdbs[i].Close()
		limiters[i] = ratelimit.New(rdbs[i], ratelimit.Options{Config: cfg, KeyPrefix: prefix, Logger: quiet})
	}

	// The 3 separate connections must point to the same Redis server (same run_id); otherwise this is not testing shared state.
	runIDs := map[string]bool{}
	for _, c := range rdbs {
		info, err := c.Info(context.Background(), "server").Result()
		if err != nil {
			t.Fatal(err)
		}
		runIDs[regexp.MustCompile(`run_id:(\w+)`).FindStringSubmatch(info)[1]] = true
	}
	if len(runIDs) != 1 {
		t.Fatalf("instances are connected to %d different Redis servers, want 1", len(runIDs))
	}

	var allowed, attempts, degraded atomic.Int64
	start := time.Now()
	stop := start.Add(window)
	var wg sync.WaitGroup
	for _, l := range limiters {
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(stop) {
					d, _ := l.Reserve(context.Background(), "shared", lim, 1)
					attempts.Add(1)
					if d.Degraded {
						degraded.Add(1)
					}
					if d.Allowed {
						allowed.Add(1)
					}
				}
			}()
		}
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	limit := capacity + rate*elapsed
	t.Logf("redis run_id=%v attempts=%d allowed=%d bound=%.1f pressure=%.0fx elapsed=%.2fs",
		runIDs, attempts.Load(), allowed.Load(), limit, float64(attempts.Load())/limit, elapsed)

	if degraded.Load() > 0 {
		t.Fatalf("%d decisions were degraded; the test must measure Redis", degraded.Load())
	}
	if float64(attempts.Load()) < 3*limit {
		t.Fatalf("pressure too low: %d attempts for a bound of %.0f (need at least 3x)", attempts.Load(), limit)
	}
	if got := float64(allowed.Load()); got > limit+1 {
		t.Fatalf("allowed %v > capacity + rate*T = %.1f: the limit was breached under concurrency", got, limit)
	}
	if got := float64(allowed.Load()); got < 0.9*limit {
		t.Fatalf("allowed %v < 90%% of %.1f: concurrency caused under-admission", got, limit)
	}
}

// CLIENT PAUSE makes Redis temporarily unresponsive: 50ms timeouts → consecutive failures → short circuit → local mode → probe recovers after the pause ends.
func TestRedisStallDegradesAndRecovers(t *testing.T) {
	rdb, prefix := env.NewRedis(t)
	cfg := defaultCfg()
	cfg.RedisBreaker = config.BreakerConfig{Failures: 3, OpenFor: 300 * time.Millisecond}
	m := observability.NewMetrics()
	l := ratelimit.New(rdb, ratelimit.Options{Config: cfg, KeyPrefix: prefix, Logger: quiet, Metrics: m, OpTimeout: 50 * time.Millisecond})
	lim := ratelimit.Limits{RPM: 6000, TPM: 1_000_000}
	ctx := context.Background()

	admin := redis.NewClient(&redis.Options{Addr: env.RedisAddr})
	defer admin.Close()
	if err := admin.Do(ctx, "CLIENT", "PAUSE", "1500", "ALL").Err(); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	for i := 0; i < 3; i++ {
		callStart := time.Now()
		d, _ := l.Reserve(ctx, "k", lim, 1)
		if !d.Allowed || !d.Degraded {
			t.Fatalf("call %d: %+v, want degraded local admission", i, d)
		}
		if took := time.Since(callStart); took > 300*time.Millisecond {
			t.Fatalf("call %d took %s; the 50ms op timeout is not enforced", i, took)
		}
	}
	if testutil.ToFloat64(m.RedisBreakerState) != 1 || testutil.ToFloat64(m.RateLimitDegraded) != 1 {
		t.Fatal("breaker must be open and degraded gauge 1 after 3 timeouts")
	}
	shortStart := time.Now()
	if d, _ := l.Reserve(ctx, "k", lim, 1); !d.Degraded || time.Since(shortStart) > 10*time.Millisecond {
		t.Fatal("while short-circuited, requests must skip Redis entirely")
	}

	time.Sleep(time.Until(begin.Add(1600 * time.Millisecond)))
	deadline := time.Now().Add(3 * time.Second)
	for {
		d, _ := l.Reserve(ctx, "k", lim, 1)
		if !d.Degraded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("limiter did not recover after Redis came back")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if testutil.ToFloat64(m.RedisBreakerState) != 0 || testutil.ToFloat64(m.RateLimitDegraded) != 0 {
		t.Fatal("breaker and degraded gauge must reset after recovery")
	}
}

func TestUpstreamGuard(t *testing.T) {
	rdb, prefix := env.NewRedis(t)
	cfg := defaultCfg()
	cfg.Instances = 2
	l := ratelimit.New(rdb, ratelimit.Options{Config: cfg, KeyPrefix: prefix, Logger: quiet})
	g := ratelimit.NewUpstreamGuard(l, map[string]config.UpstreamLimits{
		"conc": {MaxConcurrency: 4}, // ⌈4/2⌉ = 2 per instance
		"slow": {RPM: 6},            // 0.1 per second, capacity 6
	}, 150*time.Millisecond)
	ctx := context.Background()

	a, err1 := g.Acquire(ctx, "conc", "0", 1)
	b, err2 := g.Acquire(ctx, "conc", "0", 1)
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	start := time.Now()
	if _, err := g.Acquire(ctx, "conc", "0", 1); !errors.Is(err, ratelimit.ErrUpstreamBusy) {
		t.Fatalf("third concurrent acquire: got %v, want ErrUpstreamBusy", err)
	}
	if waited := time.Since(start); waited < 140*time.Millisecond || waited > time.Second {
		t.Fatalf("waited %s, want about the 150ms acquire timeout", waited)
	}
	a.Release(1)
	if c, err := g.Acquire(ctx, "conc", "0", 1); err != nil {
		t.Fatalf("after a release the permit must be available: %v", err)
	} else {
		c.Release(1)
	}
	b.Release(1)

	for i := 0; i < 6; i++ {
		lease, err := g.Acquire(ctx, "slow", "0", 1)
		if err != nil {
			t.Fatalf("burst %d: %v", i, err)
		}
		lease.Release(1)
	}
	start = time.Now()
	if _, err := g.Acquire(ctx, "slow", "0", 1); !errors.Is(err, ratelimit.ErrUpstreamBusy) {
		t.Fatalf("got %v, want ErrUpstreamBusy when the refill (10s) exceeds the wait budget", err)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("must fail fast when Retry-After exceeds the wait budget instead of waiting")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := g.Acquire(canceled, "slow", "0", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller: got %v, want context.Canceled", err)
	}
}

// A cache hit only consumes RPM: TPM and quotas are unaffected, and it is rejected just the same when RPM is exhausted.
func TestReserveRequestConsumesOnlyRPM(t *testing.T) {
	l, _, _, _ := newLimiter(t, defaultCfg())
	lim := ratelimit.Limits{RPM: 2, TPM: 1000, DailyQuota: 10}
	if d := l.ReserveRequest(context.Background(), "key1", lim); !d.Allowed || d.Requests.Remaining != 1 || d.Tokens.Limit != 0 {
		t.Fatalf("got %+v", d)
	}
	d, _ := mustReserve(t, l, lim, 100)
	if !d.Allowed || d.Requests.Remaining != 0 || d.Tokens.Remaining != 900 {
		t.Fatalf("full reservation after a cache hit: %+v (TPM must be untouched by the hit)", d)
	}
	if d := l.ReserveRequest(context.Background(), "key1", lim); d.Allowed || d.Dimension != ratelimit.DimRPM || d.RetryAfter != 30*time.Second {
		t.Fatalf("RPM exhausted: %+v, want rpm rejection with 30s retry", d)
	}
}
