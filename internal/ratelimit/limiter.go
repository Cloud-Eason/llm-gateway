// Package ratelimit implements distributed rate limiting: user-side RPM / TPM / daily and monthly quotas, plus upstream-side rate and concurrency protection.
// Design: docs/DESIGN.md §11.
package ratelimit

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

// Rejection dimensions, also used as labels of llm_ratelimit_rejections_total.
const (
	DimRPM             = "rpm"
	DimTPM             = "tpm"
	DimRequestTooLarge = "request_too_large"
	DimQuotaDaily      = "quota_daily"
	DimQuotaMonthly    = "quota_monthly"
	// DimUnavailable: Redis is unavailable and the degradation policy is closed.
	DimUnavailable = "unavailable"
)

//go:embed lua/*.lua
var luaFS embed.FS

func loadScript(name string) *redis.Script {
	common, err := luaFS.ReadFile("lua/common.lua")
	if err != nil {
		panic(err)
	}
	body, err := luaFS.ReadFile("lua/" + name)
	if err != nil {
		panic(err)
	}
	return redis.NewScript(string(common) + "\n" + string(body))
}

var (
	reserveScript = loadScript("reserve.lua")
	settleScript  = loadScript("settle.lua")
	bucketScript  = loadScript("bucket.lua")
)

var errShortCircuited = errors.New("redis short-circuited")

// Parameters used when there is no limit: large enough that the token bucket is never the bottleneck. Upstream side only (user key limits in the database must be positive).
const (
	unlimitedRate = 1e12
	unlimitedCap  = 1e15
)

type Options struct {
	Config    config.RateLimitConfig
	KeyPrefix string
	// OpTimeout is the timeout of a single Redis call (redis.op_timeout, default 50ms).
	OpTimeout time.Duration
	Metrics   *observability.Metrics
	Logger    *slog.Logger
	// Now is for tests only: when set, the Lua scripts use the injected time instead of Redis TIME, and so do local buckets and quota periods.
	Now func() time.Time
}

// Limiter is safe for concurrent use.
type Limiter struct {
	rdb       redis.UniversalClient
	cfg       config.RateLimitConfig
	prefix    string
	opTimeout time.Duration
	brk       *breaker
	local     *localBuckets
	m         *observability.Metrics
	log       *slog.Logger
	now       func() time.Time
	injected  bool
}

func New(rdb redis.UniversalClient, opts Options) *Limiter {
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.OpTimeout <= 0 {
		opts.OpTimeout = 50 * time.Millisecond
	}
	l := &Limiter{
		rdb: rdb, cfg: opts.Config, prefix: opts.KeyPrefix, opTimeout: opts.OpTimeout,
		local: newLocalBuckets(), m: opts.Metrics, log: opts.Logger, now: opts.Now, injected: opts.Now != nil,
	}
	if l.now == nil {
		l.now = time.Now
	}
	if l.cfg.Instances < 1 {
		l.cfg.Instances = 1
	}
	l.brk = newBreaker(max(1, l.cfg.RedisBreaker.Failures), l.cfg.RedisBreaker.OpenFor, l.now, func(open bool) {
		if open {
			l.m.RedisBreakerState.Set(1)
			l.log.Error("rate limiter redis short-circuited, using degraded mode",
				slog.String("on_redis_error", l.cfg.OnRedisError), slog.Duration("open_for", l.cfg.RedisBreaker.OpenFor))
		} else {
			l.m.RedisBreakerState.Set(0)
			l.log.Info("rate limiter redis recovered")
		}
	})
	return l
}

// Limits are an API key's limits (from the authorization snapshot). A quota of 0 means unlimited.
type Limits struct {
	RPM          int
	TPM          int
	DailyQuota   int64
	MonthlyQuota int64
}

// BucketState feeds the x-ratelimit-* response headers.
type BucketState struct {
	Limit     int64
	Remaining int64
	Reset     time.Duration
}

// Decision is the result of one rate-limit check.
type Decision struct {
	Allowed    bool
	Dimension  string // the rejected dimension; empty when allowed
	RetryAfter time.Duration
	Requests   BucketState
	Tokens     BucketState
	Degraded   bool // decision made by the degradation logic
	// Cost and TPMCapacity are used in the request_too_large error message.
	Cost        int64
	TPMCapacity int64
}

type bucketSpec struct {
	key  string
	rate float64 // tokens per millisecond
	cap  float64
}

// scaled returns the 1/N share for local degraded mode.
func (s bucketSpec) scaled(n int) bucketSpec {
	return bucketSpec{key: s.key, rate: s.rate / float64(n), cap: math.Max(1, s.cap/float64(n))}
}

type rawDecision struct {
	allowed      bool
	dim          string
	retry        time.Duration
	rpmRemaining int64
	rpmReset     time.Duration
	tpmRemaining int64
	tpmReset     time.Duration
}

type backendKind int

const (
	backendNone  backendKind = iota // open degradation: nothing was deducted, so nothing to settle
	backendRedis                    //
	backendLocal                    //
)

func (l *Limiter) spec(key string, limit int, ratio float64) bucketSpec {
	if limit <= 0 {
		return bucketSpec{key: l.prefix + key, rate: unlimitedRate, cap: unlimitedCap}
	}
	return bucketSpec{key: l.prefix + key, rate: float64(limit) / 60000, cap: math.Max(1, math.Ceil(float64(limit)*ratio))}
}

// quotaKeys returns the quota counter keys for the current UTC day/month and their TTLs (one extra day after the period ends).
func (l *Limiter) quotaKeys(keyID string) (day, month string, dayTTL, monthTTL time.Duration) {
	now := l.now().UTC()
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	tag := "{" + keyID + "}"
	return l.prefix + "quota:" + tag + ":d:" + now.Format("20060102"),
		l.prefix + "quota:" + tag + ":m:" + now.Format("200601"),
		dayStart.AddDate(0, 0, 2).Sub(now),
		monthStart.AddDate(0, 1, 1).Sub(now)
}

func (l *Limiter) nowArg() string {
	if !l.injected {
		return "" // the script uses Redis TIME
	}
	return strconv.FormatInt(l.now().UnixMilli(), 10)
}

// call runs one Redis operation: through the short-circuit breaker, with a context detached from the request plus a short timeout (a client disconnect must not count as a Redis failure),
// and records latency. Timeouts also count as failures.
func (l *Limiter) call(ctx context.Context, op string, timeout time.Duration, probeAllowed bool, fn func(context.Context) error) error {
	var ok, probe bool
	if probeAllowed {
		ok, probe = l.brk.allow()
	} else {
		ok = l.brk.closed()
	}
	if !ok {
		return errShortCircuited
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	start := time.Now()
	err := fn(cctx)
	l.m.RedisOpDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	l.brk.record(probe, err)
	return err
}

// reserveReq is one atomic check: RPM + TPM, optionally quotas.
type reserveReq struct {
	rpm, tpm         bucketSpec
	cost             int64
	dayKey, monthKey string
	daily, monthly   int64
}

func (l *Limiter) redisReserve(ctx context.Context, op string, q reserveReq) (rawDecision, error) {
	var vals []any
	err := l.call(ctx, op, l.opTimeout, true, func(ctx context.Context) error {
		var err error
		vals, err = reserveScript.Run(ctx, l.rdb, []string{q.rpm.key, q.tpm.key, q.dayKey, q.monthKey},
			l.nowArg(), q.rpm.rate, q.rpm.cap, q.tpm.rate, q.tpm.cap, q.cost, q.daily, q.monthly).Slice()
		return err
	})
	if err != nil {
		return rawDecision{}, err
	}
	if len(vals) != 7 {
		return rawDecision{}, fmt.Errorf("reserve.lua: unexpected reply %v", vals)
	}
	n := func(i int) int64 { v, _ := vals[i].(int64); return v }
	dim, _ := vals[1].(string)
	return rawDecision{
		allowed: n(0) == 1, dim: dim, retry: time.Duration(n(2)) * time.Millisecond,
		rpmRemaining: n(3), rpmReset: time.Duration(n(4)) * time.Millisecond,
		tpmRemaining: n(5), tpmReset: time.Duration(n(6)) * time.Millisecond,
	}, nil
}

// reserve tries Redis first and degrades per on_redis_error on failure or short circuit. When it returns backendNone, raw.allowed is already set.
func (l *Limiter) reserve(ctx context.Context, op string, q reserveReq) (rawDecision, backendKind) {
	raw, err := l.redisReserve(ctx, op, q)
	if err == nil {
		l.m.RateLimitDegraded.Set(0)
		return raw, backendRedis
	}
	l.m.RateLimitDegraded.Set(1)
	if !errors.Is(err, errShortCircuited) {
		l.log.Warn("rate limiter redis call failed, using degraded mode", slog.String("op", op), slog.Any("err", err))
	}
	if (q.daily > 0 || q.monthly > 0) && l.cfg.QuotaOnRedisError == config.OnErrorClosed {
		return rawDecision{dim: DimUnavailable}, backendNone
	}
	switch l.cfg.OnRedisError {
	case config.OnErrorOpen:
		return rawDecision{allowed: true}, backendNone
	case config.OnErrorClosed:
		return rawDecision{dim: DimUnavailable}, backendNone
	}
	n := l.cfg.Instances
	return l.local.reserve(q.rpm.scaled(n), q.tpm.scaled(n), q.cost, q.tpm.cap, l.now()), backendLocal
}

// Reserve atomically checks RPM, TPM and daily/monthly quotas, and reserves 1 request and cost tokens (DESIGN.md §11.1).
// If any check fails, no state is modified and the returned Reservation is nil. When allowed, the caller must call Settle on every path.
func (l *Limiter) Reserve(ctx context.Context, keyID string, lim Limits, cost int64) (Decision, *Reservation) {
	q := reserveReq{
		rpm:     l.spec("rl:{"+keyID+"}:rpm", lim.RPM, l.cfg.RPMBurstRatio),
		tpm:     l.spec("rl:{"+keyID+"}:tpm", lim.TPM, l.cfg.TPMBurstRatio),
		cost:    cost,
		daily:   lim.DailyQuota,
		monthly: lim.MonthlyQuota,
	}
	var dayTTL, monthTTL time.Duration
	q.dayKey, q.monthKey, dayTTL, monthTTL = l.quotaKeys(keyID)

	raw, kind := l.reserve(ctx, "reserve", q)
	d := Decision{
		Allowed: raw.allowed, Dimension: raw.dim, RetryAfter: raw.retry, Degraded: kind != backendRedis,
		Requests:    BucketState{Limit: int64(lim.RPM), Remaining: raw.rpmRemaining, Reset: raw.rpmReset},
		Tokens:      BucketState{Limit: int64(lim.TPM), Remaining: raw.tpmRemaining, Reset: raw.tpmReset},
		Cost:        cost,
		TPMCapacity: int64(q.tpm.cap),
	}
	if kind == backendNone {
		d.Requests, d.Tokens = BucketState{}, BucketState{} // open/closed degradation has no bucket state, so no response headers
	}
	if !d.Allowed {
		l.m.RateLimitRejections.WithLabelValues(d.Dimension).Inc()
		return d, nil
	}
	return d, &Reservation{
		l: l, kind: kind, tpm: q.tpm, reserved: cost,
		maxDebt: q.tpm.cap * l.cfg.MaxDebtRatio,
		dayKey:  q.dayKey, monthKey: q.monthKey, dayTTL: dayTTL, monthTTL: monthTTL,
	}
}

// ReserveRequest consumes only 1 RPM token, for cache-hit requests: no upstream tokens are spent, so TPM and quotas are not charged,
// but RPM still applies (otherwise cache-hit requests would be entirely unlimited). Degradation policy is the same as Reserve (the quota policy does not apply).
func (l *Limiter) ReserveRequest(ctx context.Context, keyID string, lim Limits) Decision {
	rpm := l.spec("rl:{"+keyID+"}:rpm", lim.RPM, l.cfg.RPMBurstRatio)
	var vals []any
	err := l.call(ctx, "reserve_request", l.opTimeout, true, func(ctx context.Context) error {
		var err error
		vals, err = bucketScript.Run(ctx, l.rdb, []string{rpm.key}, l.nowArg(), rpm.rate, rpm.cap, 1).Slice()
		return err
	})
	var raw rawDecision
	kind := backendRedis
	if err == nil && len(vals) == 4 {
		n := func(i int) int64 { v, _ := vals[i].(int64); return v }
		l.m.RateLimitDegraded.Set(0)
		raw = rawDecision{allowed: n(0) == 1, retry: time.Duration(n(1)) * time.Millisecond,
			rpmRemaining: n(2), rpmReset: time.Duration(n(3)) * time.Millisecond}
		if !raw.allowed {
			raw.dim = DimRPM
		}
	} else {
		l.m.RateLimitDegraded.Set(1)
		switch l.cfg.OnRedisError {
		case config.OnErrorOpen:
			raw, kind = rawDecision{allowed: true}, backendNone
		case config.OnErrorClosed:
			raw, kind = rawDecision{dim: DimUnavailable}, backendNone
		default:
			unlimited := bucketSpec{key: l.prefix + "rl:{" + keyID + "}:unlimited", rate: unlimitedRate, cap: unlimitedCap}
			raw, kind = l.local.reserve(rpm.scaled(l.cfg.Instances), unlimited, 0, unlimitedCap, l.now()), backendLocal
		}
	}
	d := Decision{Allowed: raw.allowed, Dimension: raw.dim, RetryAfter: raw.retry, Degraded: kind != backendRedis}
	if kind != backendNone {
		d.Requests = BucketState{Limit: int64(lim.RPM), Remaining: raw.rpmRemaining, Reset: raw.rpmReset}
	}
	if !d.Allowed {
		l.m.RateLimitRejections.WithLabelValues(d.Dimension).Inc()
	}
	return d
}

// Reservation is the reservation made when a request is allowed; Settle reconciles it against actual usage.
type Reservation struct {
	l                *Limiter
	kind             backendKind
	tpm              bucketSpec
	reserved         int64
	maxDebt          float64
	dayKey, monthKey string
	dayTTL, monthTTL time.Duration // 0 means quotas are not accumulated (upstream side)
	once             sync.Once
}

// Reserved returns the number of reserved tokens.
func (r *Reservation) Reserved() int64 {
	if r == nil {
		return 0
	}
	return r.reserved
}

// Settle reconciles against actual usage; it takes effect once and may be called on nil.
// It uses a separate context: when the client disconnects the request context is already canceled, so using it for Redis would always fail and the refund would be lost.
// Failed writes are not retried: under-refunded tokens refill over time; quota counters may read low (looser enforcement), and PG is the source of truth for usage (DESIGN.md §11.5).
func (r *Reservation) Settle(actual int64) {
	if r == nil {
		return
	}
	r.once.Do(func() { r.l.settle(r, max(actual, 0)) })
}

func (l *Limiter) settle(r *Reservation, actual int64) {
	delta := actual - r.reserved
	switch r.kind {
	case backendLocal:
		n := l.cfg.Instances
		l.local.adjust(r.tpm.scaled(n), delta, r.maxDebt/float64(n), l.now())
	case backendRedis:
		err := l.call(context.Background(), "settle", l.cfg.SettleTimeout, false, func(ctx context.Context) error {
			return settleScript.Run(ctx, l.rdb, []string{r.tpm.key, r.dayKey, r.monthKey},
				l.nowArg(), r.tpm.rate, r.tpm.cap, r.maxDebt, delta, actual, r.dayTTL.Milliseconds(), r.monthTTL.Milliseconds()).Err()
		})
		if err != nil {
			l.log.Warn("rate limit settlement dropped", slog.Int64("delta", delta), slog.Int64("actual", actual), slog.Any("err", err))
		}
	}
}
