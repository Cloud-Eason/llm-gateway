package ratelimit

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
)

// DimUpstream is the rejection dimension for insufficient upstream capacity (a label of llm_ratelimit_rejections_total).
const DimUpstream = "upstream"

// ErrUpstreamBusy means upstream rate or concurrency permits did not free up within the wait budget. Clients get 503 rather than 429:
// 429 means "you exceeded your limit", whereas this is insufficient gateway/upstream capacity (DESIGN.md §11.7).
var ErrUpstreamBusy = errors.New("upstream capacity exhausted")

// UpstreamGuard protects upstream limits: rate (RPM/TPM) uses Redis token buckets shared across instances;
// concurrency uses a local semaphore with ⌈max_concurrency / N⌉ permits per instance.
// Why not a distributed semaphore (DESIGN.md §11.7): two extra Redis round trips on the hot path, permits leak when an instance crashes
// (long streaming requests would also need lease renewal), and every upstream call becomes coupled to Redis failures.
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

// Lease is the rate reservation and concurrency permit held by one upstream call.
type Lease struct {
	res    *Reservation
	sem    *semaphore.Weighted
	once   sync.Once
	waited time.Duration
}

// Waited is the time actually spent waiting to obtain this Lease (waiting for rate tokens + queuing for a concurrency permit), excluding Redis calls that did not wait.
func (l *Lease) Waited() time.Duration { return l.waited }

// Release settles the upstream TPM bucket against actual usage and returns the concurrency permit; it takes effect once and may be called on nil.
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

// Acquire obtains rate tokens and a concurrency permit for one upstream call, waiting at most acquire_timeout (and no longer than ctx's deadline).
// Returns ErrUpstreamBusy on timeout, and ctx.Err() when the caller's context is canceled.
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
				// dayTTL is 0: upstream buckets only settle TPM and do not accumulate quota.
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
				lease.res.Settle(0) // upstream not called: refund the whole rate reservation
				return busy()
			}
			lease.waited += time.Since(start)
		}
		lease.sem = sem
	}
	return lease, nil
}
