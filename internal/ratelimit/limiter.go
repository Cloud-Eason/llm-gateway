// Package ratelimit 实现分布式限流：用户侧的 RPM / TPM / 日月配额，以及上游侧的速率与并发保护。
// 设计见 docs/DESIGN.md §11。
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

// 拒绝的维度，同时用作 llm_ratelimit_rejections_total 的标签。
const (
	DimRPM             = "rpm"
	DimTPM             = "tpm"
	DimRequestTooLarge = "request_too_large"
	DimQuotaDaily      = "quota_daily"
	DimQuotaMonthly    = "quota_monthly"
	// DimUnavailable：Redis 不可用且降级策略为 closed。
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

// 不限额时使用的参数：足够大，令牌桶永远不会成为瓶颈。只用于上游侧（用户 key 的限额在库里必须为正）。
const (
	unlimitedRate = 1e12
	unlimitedCap  = 1e15
)

type Options struct {
	Config    config.RateLimitConfig
	KeyPrefix string
	// OpTimeout 是单次 Redis 调用的超时（redis.op_timeout，默认 50ms）。
	OpTimeout time.Duration
	Metrics   *observability.Metrics
	Logger    *slog.Logger
	// Now 仅用于测试：设置后 Lua 脚本使用注入的时间而不是 Redis TIME，本地桶和配额周期也使用它。
	Now func() time.Time
}

// Limiter 并发安全。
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

// Limits 是一个 API Key 的限额（来自授权快照）。配额为 0 表示不限。
type Limits struct {
	RPM          int
	TPM          int
	DailyQuota   int64
	MonthlyQuota int64
}

// BucketState 用于 x-ratelimit-* 响应头。
type BucketState struct {
	Limit     int64
	Remaining int64
	Reset     time.Duration
}

// Decision 是一次限流检查的结果。
type Decision struct {
	Allowed    bool
	Dimension  string // 被拒绝的维度；放行时为空
	RetryAfter time.Duration
	Requests   BucketState
	Tokens     BucketState
	Degraded   bool // 由降级逻辑做出的决定
	// Cost 和 TPMCapacity 用于 request_too_large 的错误信息。
	Cost        int64
	TPMCapacity int64
}

type bucketSpec struct {
	key  string
	rate float64 // 令牌/毫秒
	cap  float64
}

// scaled 返回本地降级模式下的 1/N 份额。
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
	backendNone  backendKind = iota // open 降级：没有扣减，也不需要对账
	backendRedis                    //
	backendLocal                    //
)

func (l *Limiter) spec(key string, limit int, ratio float64) bucketSpec {
	if limit <= 0 {
		return bucketSpec{key: l.prefix + key, rate: unlimitedRate, cap: unlimitedCap}
	}
	return bucketSpec{key: l.prefix + key, rate: float64(limit) / 60000, cap: math.Max(1, math.Ceil(float64(limit)*ratio))}
}

// quotaKeys 返回当前 UTC 日/月的配额计数 key 及其 TTL（周期结束后再留 1 天）。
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
		return "" // 脚本内使用 Redis TIME
	}
	return strconv.FormatInt(l.now().UnixMilli(), 10)
}

// call 执行一个 Redis 操作：经过短路器、使用脱离请求的 context + 短超时（客户端断开不应被计为 Redis 故障），
// 并记录延迟。超时同样计为失败。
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

// reserveReq 是一次原子检查：RPM + TPM，可选配额。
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

// reserve 先走 Redis，失败或短路时按 on_redis_error 降级。返回 backendNone 时 raw.allowed 已经设置好。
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

// Reserve 原子地检查 RPM、TPM 与日/月配额，并预扣 1 个请求和 cost 个 token（DESIGN.md §11.1）。
// 任何一项不通过就不修改任何状态，返回的 Reservation 为 nil。放行时调用方必须在所有路径上调用 Settle。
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
		d.Requests, d.Tokens = BucketState{}, BucketState{} // open/closed 降级没有桶状态，不写响应头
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

// ReserveRequest 只扣 1 个 RPM 令牌，用于缓存命中的请求：没有花上游 token，不扣 TPM 和配额，
// 但仍受 RPM 约束（否则命中缓存的请求完全不受限流）。降级策略与 Reserve 相同（配额策略不适用）。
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

// Reservation 是一次放行后的预扣，Settle 按实际用量对账。
type Reservation struct {
	l                *Limiter
	kind             backendKind
	tpm              bucketSpec
	reserved         int64
	maxDebt          float64
	dayKey, monthKey string
	dayTTL, monthTTL time.Duration // 为 0 时不累加配额（上游侧）
	once             sync.Once
}

// Reserved 返回预扣的 token 数。
func (r *Reservation) Reserved() int64 {
	if r == nil {
		return 0
	}
	return r.reserved
}

// Settle 按实际用量对账，只生效一次，可以对 nil 调用。
// 使用独立的 context：客户端断开时请求 context 已取消，用它访问 Redis 必然失败，退款就丢了。
// 写入失败不重试：少退的令牌会随时间补回；配额计数会偏低（执行偏松），准确用量以 PG 为准（DESIGN.md §11.5）。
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
