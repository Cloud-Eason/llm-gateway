package provider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

// Key 是一个上游 API Key。ID 出现在日志、指标、Redis key 和响应头里；Secret 只用于调用上游。
type Key struct {
	ID     string
	Secret string
	Weight int
}

// CooldownConfig 见 DESIGN.md §14.2。
type CooldownConfig struct {
	RateLimitedBase time.Duration // 429 的首次冷却（上游没给 Retry-After 时）
	RateLimitedMax  time.Duration // 连续 429 指数增加的上限
	Quota           time.Duration // 402：余额耗尽
	Auth            time.Duration // 401/403：key 无效
}

// CooldownStore 在多个网关实例间共享冷却状态（生产实现为 Redis）。
type CooldownStore interface {
	// Load 返回各 key 的冷却截止时间；没有冷却的 key 不出现在结果中。
	Load(ctx context.Context, provider string, ids []string) (map[string]time.Time, error)
	Set(ctx context.Context, provider, id string, until time.Time) error
	// IncrStreak 增加连续 429 计数并返回新值；ResetStreak 在成功后清零。
	IncrStreak(ctx context.Context, provider, id string) (int64, error)
	ResetStreak(ctx context.Context, provider, id string) error
}

// NoKeyError 表示没有可用的 key：全部在冷却，或者都已在本请求中失败过。
type NoKeyError struct {
	Provider   string
	RetryAfter time.Duration // 最早结束的冷却；0 表示没有处于冷却的 key（都被本请求排除）
}

func (e *NoKeyError) Error() string {
	return fmt.Sprintf("provider %s: no upstream key available (retry after %s)", e.Provider, e.RetryAfter)
}

// KeyPool 用平滑加权轮询（SWRR，Nginx 的算法）在一个 provider 的多个 key 之间选择，跳过冷却中的 key。
//
// 不按“剩余额度”加权：DeepSeek 不返回任何限流头，OpenAI 的剩余额度头只在调用之后才有且多实例间会震荡；
// 额度不足由上游令牌桶（调用前）和冷却（上游返回 429 后）两层覆盖（DESIGN.md §14.2）。
type KeyPool struct {
	provider string
	keys     []Key
	cfg      CooldownConfig
	store    CooldownStore
	now      func() time.Time
	m        *observability.Metrics
	log      *slog.Logger

	mu          sync.Mutex
	current     []int                // SWRR 当前权重
	until       map[string]time.Time // 冷却截止时间的本地视图
	streak      map[string]bool      // 本实例记录到连续 429 的 key：成功时才需要去 Redis 清零
	refreshedAt time.Time
	refreshing  bool
}

// refreshEvery：本地视图最多这么久从共享存储同步一次。Pick 因此不需要每次访问 Redis，
// 代价是其他实例设置的冷却最多晚这么久生效（期间最多多打几个 429，上游会再次拒绝）。
const refreshEvery = time.Second

type KeyPoolOptions struct {
	Cooldown CooldownConfig
	Store    CooldownStore // nil 时只用本地冷却
	Now      func() time.Time
	Metrics  *observability.Metrics
	Logger   *slog.Logger
}

func NewKeyPool(provider string, keys []Key, opts KeyPoolOptions) *KeyPool {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	for i := range keys {
		keys[i].Weight = max(keys[i].Weight, 1)
	}
	return &KeyPool{
		provider: provider, keys: keys, cfg: opts.Cooldown, store: opts.Store, now: opts.Now,
		m: opts.Metrics, log: opts.Logger,
		current: make([]int, len(keys)), until: map[string]time.Time{}, streak: map[string]bool{},
	}
}

// Pick 选出一个没有冷却、也不在 exclude 中的 key。
func (p *KeyPool) Pick(ctx context.Context, exclude map[string]bool) (Key, error) {
	p.refresh(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	total, best, available := 0, -1, 0
	var soonest time.Duration
	for i, k := range p.keys {
		if u, ok := p.until[k.ID]; ok && now.Before(u) {
			if wait := u.Sub(now); soonest == 0 || wait < soonest {
				soonest = wait
			}
			continue
		}
		available++
		if exclude[k.ID] {
			continue
		}
		p.current[i] += k.Weight
		total += k.Weight
		if best < 0 || p.current[i] > p.current[best] {
			best = i
		}
	}
	p.m.UpstreamKeysAvailable.WithLabelValues(p.provider).Set(float64(available))
	if best < 0 {
		return Key{}, &NoKeyError{Provider: p.provider, RetryAfter: soonest}
	}
	p.current[best] -= total
	return p.keys[best], nil
}

// Report 根据一次调用的结果更新 key 的状态：成功清零连续 429 计数；key 级错误设置冷却。
func (p *KeyPool) Report(ctx context.Context, k Key, err error) {
	if err == nil {
		p.mu.Lock()
		had := p.streak[k.ID]
		delete(p.streak, k.ID)
		p.mu.Unlock()
		if had && p.store != nil {
			_ = p.store.ResetStreak(ctx, p.provider, k.ID)
		}
		return
	}
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		return
	}
	var d time.Duration
	var reason string
	switch ue.Kind {
	case KindRateLimited:
		reason = "rate_limited"
		d = p.rateLimitedCooldown(ctx, k, ue.RetryAfter)
	case KindQuota:
		reason, d = "quota", p.cfg.Quota
		p.log.Error("upstream key out of quota, cooling down", slog.String("provider", p.provider), slog.String("key_id", k.ID), slog.Duration("cooldown", d))
	case KindAuth:
		reason, d = "auth", p.cfg.Auth
		p.log.Error("upstream key rejected (invalid or revoked), cooling down", slog.String("provider", p.provider), slog.String("key_id", k.ID), slog.Duration("cooldown", d))
	default:
		return
	}
	until := p.now().Add(d)
	p.mu.Lock()
	if until.After(p.until[k.ID]) {
		p.until[k.ID] = until
	}
	p.mu.Unlock()
	p.m.UpstreamKeyCooldowns.WithLabelValues(p.provider, reason).Inc()
	if p.store != nil {
		if err := p.store.Set(ctx, p.provider, k.ID, until); err != nil {
			p.log.Warn("failed to share key cooldown, other instances will learn it from their own 429s", slog.Any("err", err))
		}
	}
}

// rateLimitedCooldown：连续 429 时冷却指数增加（base, 2·base, 4·base … ≤ max）；上游给了 Retry-After 时不短于它。
func (p *KeyPool) rateLimitedCooldown(ctx context.Context, k Key, retryAfter time.Duration) time.Duration {
	var n int64 = 1
	p.mu.Lock()
	p.streak[k.ID] = true
	p.mu.Unlock()
	if p.store != nil {
		if v, err := p.store.IncrStreak(ctx, p.provider, k.ID); err == nil {
			n = v
		}
	}
	d := p.cfg.RateLimitedBase << min(n-1, 20)
	if d <= 0 || d > p.cfg.RateLimitedMax {
		d = p.cfg.RateLimitedMax
	}
	return max(d, retryAfter)
}

// refresh 从共享存储同步冷却视图（最多每 refreshEvery 一次，IO 不持有锁）。
func (p *KeyPool) refresh(ctx context.Context) {
	if p.store == nil {
		return
	}
	p.mu.Lock()
	if p.refreshing || p.now().Sub(p.refreshedAt) < refreshEvery {
		p.mu.Unlock()
		return
	}
	p.refreshing = true
	p.mu.Unlock()

	ids := make([]string, len(p.keys))
	for i, k := range p.keys {
		ids[i] = k.ID
	}
	remote, err := p.store.Load(ctx, p.provider, ids)

	p.mu.Lock()
	defer p.mu.Unlock()
	p.refreshing = false
	p.refreshedAt = p.now()
	if err != nil {
		return // 共享存储不可用：继续使用本地视图
	}
	for id, u := range remote {
		if u.After(p.until[id]) {
			p.until[id] = u
		}
	}
}
