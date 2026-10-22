package ratelimit

import (
	"math"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/expirable"
)

// localBuckets are in-process token buckets used when Redis is unavailable, with the same semantics as the Lua scripts but not shared across instances.
// Callers scale rates and capacities down by 1/N (see the deviation analysis in DESIGN.md §5.1). Quotas are not implemented: quota degradation is configured separately.
type localBuckets struct {
	mu      sync.Mutex
	buckets *expirable.LRU[string, *localBucket]
}

type localBucket struct {
	tokens float64
	ts     time.Time
}

func newLocalBuckets() *localBuckets {
	// A bucket idle for 10 minutes is long since full; evicting it and recreating it (full) is equivalent to the original state.
	return &localBuckets{buckets: expirable.NewLRU[string, *localBucket](100_000, nil, 10*time.Minute)}
}

// load returns the refilled bucket. The caller must hold mu.
func (l *localBuckets) load(s bucketSpec, now time.Time) *localBucket {
	b, ok := l.buckets.Get(s.key)
	if !ok {
		b = &localBucket{tokens: s.cap, ts: now}
		l.buckets.Add(s.key, b)
		return b
	}
	if elapsed := now.Sub(b.ts); elapsed > 0 {
		b.tokens += float64(elapsed.Milliseconds()) * s.rate
	}
	b.tokens = math.Min(b.tokens, s.cap)
	b.ts = now
	return b
}

// reserve has the same all-or-nothing semantics as reserve.lua (without quotas).
// globalTPMCap is used to decide request_too_large: local capacity is 1/N of the global one, and a large request that would pass globally
// should not be rejected forever because of degradation; when the local bucket is full it is let through and goes into debt.
func (l *localBuckets) reserve(rpm, tpm bucketSpec, cost int64, globalTPMCap float64, now time.Time) rawDecision {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, t := l.load(rpm, now), l.load(tpm, now)
	c := float64(cost)
	d := rawDecision{}
	fill := func() {
		d.rpmRemaining, d.rpmReset = remaining(r.tokens), msUntil(rpm.cap-r.tokens, rpm.rate)
		d.tpmRemaining, d.tpmReset = remaining(t.tokens), msUntil(tpm.cap-t.tokens, tpm.rate)
	}
	if c > globalTPMCap {
		d.dim = DimRequestTooLarge
		fill()
		return d
	}
	need := math.Min(c, tpm.cap)
	rWait, tWait := msUntil(1-r.tokens, rpm.rate), msUntil(need-t.tokens, tpm.rate)
	if rWait > 0 || tWait > 0 {
		d.dim, d.retry = DimRPM, max(rWait, tWait)
		if tWait > rWait {
			d.dim = DimTPM
		}
		fill()
		return d
	}
	r.tokens--
	t.tokens -= c
	d.allowed = true
	fill()
	return d
}

// adjust settles: subtracts delta from the balance, clamped to [-maxDebt, cap].
func (l *localBuckets) adjust(s bucketSpec, delta int64, maxDebt float64, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.load(s, now)
	b.tokens = math.Max(-maxDebt, math.Min(s.cap, b.tokens-float64(delta)))
}

func remaining(tokens float64) int64 { return int64(math.Floor(math.Max(tokens, 0))) }

func msUntil(need, rate float64) time.Duration {
	if need <= 0 {
		return 0
	}
	return time.Duration(math.Ceil(need/rate)) * time.Millisecond
}
