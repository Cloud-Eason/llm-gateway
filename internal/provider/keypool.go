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

// Key is an upstream API key. ID appears in logs, metrics, Redis keys and response headers; Secret is used only to call the upstream.
type Key struct {
	ID     string
	Secret string
	Weight int
}

// CooldownConfig: see DESIGN.md §14.2.
type CooldownConfig struct {
	RateLimitedBase time.Duration // initial cooldown for 429 (when the upstream gives no Retry-After)
	RateLimitedMax  time.Duration // cap for the exponential growth on consecutive 429s
	Quota           time.Duration // 402: balance exhausted
	Auth            time.Duration // 401/403: invalid key
}

// CooldownStore shares cooldown state across gateway instances (Redis in production).
type CooldownStore interface {
	// Load returns each key's cooldown deadline; keys not in cooldown are absent from the result.
	Load(ctx context.Context, provider string, ids []string) (map[string]time.Time, error)
	Set(ctx context.Context, provider, id string, until time.Time) error
	// IncrStreak increments the consecutive-429 count and returns the new value; ResetStreak clears it after a success.
	IncrStreak(ctx context.Context, provider, id string) (int64, error)
	ResetStreak(ctx context.Context, provider, id string) error
}

// NoKeyError means no key is available: all are in cooldown, or all have already failed in this request.
type NoKeyError struct {
	Provider   string
	RetryAfter time.Duration // earliest cooldown expiry; 0 means no key is in cooldown (all were excluded by this request)
}

func (e *NoKeyError) Error() string {
	return fmt.Sprintf("provider %s: no upstream key available (retry after %s)", e.Provider, e.RetryAfter)
}

// KeyPool picks among a provider's keys with smooth weighted round-robin (SWRR, Nginx's algorithm), skipping keys in cooldown.
//
// It does not weight by "remaining quota": DeepSeek returns no rate-limit headers, and OpenAI's remaining-quota headers arrive only after a call and oscillate across instances;
// insufficient quota is covered by two layers: the upstream token bucket (before the call) and cooldown (after the upstream returns 429) (DESIGN.md §14.2).
type KeyPool struct {
	provider string
	keys     []Key
	cfg      CooldownConfig
	store    CooldownStore
	now      func() time.Time
	m        *observability.Metrics
	log      *slog.Logger

	mu          sync.Mutex
	current     []int                // SWRR current weights
	until       map[string]time.Time // local view of cooldown deadlines
	streak      map[string]bool      // keys this instance has seen consecutive 429s for: only these need a Redis reset on success
	refreshedAt time.Time
	refreshing  bool
}

// refreshEvery: the local view is synced from the shared store at most this often. Pick therefore does not hit Redis every time,
// at the cost of cooldowns set by other instances taking effect up to this much later (a few extra 429s at most; the upstream rejects them again).
const refreshEvery = time.Second

type KeyPoolOptions struct {
	Cooldown CooldownConfig
	Store    CooldownStore // nil means local cooldowns only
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

// Pick selects a key that is neither in cooldown nor in exclude.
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

// Report updates key state from a call's outcome: success clears the consecutive-429 count; key-level errors set a cooldown.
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

// rateLimitedCooldown: on consecutive 429s the cooldown grows exponentially (base, 2·base, 4·base … ≤ max); never shorter than the upstream's Retry-After when given.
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

// refresh syncs the cooldown view from the shared store (at most once per refreshEvery; no lock held during IO).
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
		return // shared store unavailable: keep using the local view
	}
	for id, u := range remote {
		if u.After(p.until[id]) {
			p.until[id] = u
		}
	}
}
