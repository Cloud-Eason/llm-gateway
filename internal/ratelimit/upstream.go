package ratelimit

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
)

// DimUpstream 是上游容量不足的拒绝维度（llm_ratelimit_rejections_total 的标签）。
const DimUpstream = "upstream"

// ErrUpstreamBusy 表示上游速率或并发许可在等待预算内没有空出来。对客户端返回 503 而不是 429：
// 429 的语义是“你超过了你的限额”，而这里是网关/上游的容量不足（DESIGN.md §11.7）。
var ErrUpstreamBusy = errors.New("upstream capacity exhausted")

// UpstreamGuard 保护上游额度：速率（RPM/TPM）用 Redis 令牌桶在多实例间共享；
// 并发用本地信号量，每实例许可数 = ⌈max_concurrency / N⌉。
// 不做分布式信号量的原因见 DESIGN.md §11.7：热路径多两次 Redis 往返、实例崩溃时许可泄漏
// （长流式请求还需要租约续期）、Redis 故障时与全部上游调用耦合。
type UpstreamGuard struct {
	l              *Limiter
	limits         map[string]config.UpstreamLimits
	acquireTimeout time.Duration

	mu   sync.Mutex
	sems map[string]*semaphore.Weighted
}

func NewUpstreamGuard(l *Limiter, limits map[string]config.UpstreamLimits, acquireTimeout time.Duration) *UpstreamGuard {
	return &UpstreamGuard{l: l, limits: limits, acquireTimeout: acquireTimeout, sems: map[string]*semaphore.Weighted{}}
}

func (g *UpstreamGuard) semaphore(id string, maxConcurrency int) *semaphore.Weighted {
	g.mu.Lock()
	defer g.mu.Unlock()
	s, ok := g.sems[id]
	if !ok {
		n := g.l.cfg.Instances
		s = semaphore.NewWeighted(int64((maxConcurrency + n - 1) / n))
		g.sems[id] = s
	}
	return s
}

// Lease 是一次上游调用持有的速率预扣和并发许可。
type Lease struct {
	res    *Reservation
	sem    *semaphore.Weighted
	once   sync.Once
	waited time.Duration
}

// Waited 是取得这个 Lease 时真正等待的时间（速率令牌的等待 + 并发许可的排队），不含没有等待时的 Redis 调用。
func (l *Lease) Waited() time.Duration { return l.waited }

// Release 按实际用量对账上游 TPM 桶并归还并发许可；只生效一次，可以对 nil 调用。
func (l *Lease) Release(actual int64) {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.res.Settle(actual)
		if l.sem != nil {
			l.sem.Release(1)
		}
	})
}

// Acquire 为一次上游调用取得速率令牌和并发许可，最多等待 acquire_timeout（且不超过 ctx 的截止时间）。
// 超时返回 ErrUpstreamBusy；调用方 context 取消时返回 ctx.Err()。
func (g *UpstreamGuard) Acquire(ctx context.Context, provider, keyID string, cost int64) (*Lease, error) {
	lim := g.limits[provider]
	wctx, cancel := context.WithTimeout(ctx, g.acquireTimeout)
	defer cancel()
	busy := func() (*Lease, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		g.l.m.RateLimitRejections.WithLabelValues(DimUpstream).Inc()
		return nil, ErrUpstreamBusy
	}

	lease := &Lease{}
	if lim.RPM > 0 || lim.TPM > 0 {
		id := "{" + provider + ":" + keyID + "}"
		q := reserveReq{
			rpm:  g.l.spec("up:"+id+":rpm", lim.RPM, g.l.cfg.RPMBurstRatio),
			tpm:  g.l.spec("up:"+id+":tpm", lim.TPM, g.l.cfg.TPMBurstRatio),
			cost: cost,
		}
		for {
			raw, kind := g.l.reserve(wctx, "upstream_reserve", q)
			if raw.allowed {
				// dayTTL 为 0：上游桶只对账 TPM，不累加配额。
				lease.res = &Reservation{l: g.l, kind: kind, tpm: q.tpm, reserved: cost, maxDebt: q.tpm.cap * g.l.cfg.MaxDebtRatio}
				break
			}
			deadline, _ := wctx.Deadline()
			if raw.retry <= 0 || raw.retry > time.Until(deadline) {
				return busy()
			}
			t := time.NewTimer(raw.retry)
			select {
			case <-wctx.Done():
				t.Stop()
				return busy()
			case <-t.C:
				lease.waited += raw.retry
			}
		}
	}
	if lim.MaxConcurrency > 0 {
		sem := g.semaphore(provider+":"+keyID, lim.MaxConcurrency)
		if !sem.TryAcquire(1) {
			start := time.Now()
			if err := sem.Acquire(wctx, 1); err != nil {
				lease.res.Settle(0) // 没调用上游：全额退还速率预扣
				return busy()
			}
			lease.waited += time.Since(start)
		}
		lease.sem = sem
	}
	return lease, nil
}
