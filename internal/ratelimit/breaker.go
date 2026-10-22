package ratelimit

import (
	"sync"
	"time"
)

// breaker is the Redis short-circuit breaker: after threshold consecutive failures it short-circuits for openFor, during which Redis is not accessed
// and requests go straight to the degradation logic instead of each waiting out a timeout. When the cooldown ends, only one probe request is let through;
// other requests stay degraded until the probe returns. If the probe succeeds it recovers, otherwise it short-circuits for another round (DESIGN.md §11.6).
//
// It looks only at "consecutive failures" rather than a sliding-window failure rate: Redis failures are usually all-or-nothing, so consecutive failures suffice;
// only the Phase 4 upstream circuit breaker needs failure rates and slow-call ratios.
type breaker struct {
	mu        sync.Mutex
	threshold int
	openFor   time.Duration
	now       func() time.Time
	onChange  func(open bool)

	failures  int
	open      bool
	openUntil time.Time
	probing   bool
}

func newBreaker(threshold int, openFor time.Duration, now func() time.Time, onChange func(open bool)) *breaker {
	return &breaker{threshold: threshold, openFor: openFor, now: now, onChange: onChange}
}

// allow reports whether Redis may be accessed; probe = true means this is the probe after the cooldown, and the caller must report the result via record.
func (b *breaker) allow() (ok, probe bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open {
		return true, false
	}
	if b.probing || b.now().Before(b.openUntil) {
		return false, false
	}
	b.probing = true
	return true, true
}

// closed reports whether ordinary (non-probe) access is currently allowed. Calls unsuitable as probes, such as settlement, use it.
func (b *breaker) closed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.open
}

// record reports the result of one Redis call. Timeouts are failures too (the caller's err includes context.DeadlineExceeded).
func (b *breaker) record(probe bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if probe {
		b.probing = false
	}
	if err == nil {
		b.failures = 0
		if b.open {
			b.open = false
			b.notify(false)
		}
		return
	}
	b.failures++
	if probe || (!b.open && b.failures >= b.threshold) {
		wasOpen := b.open
		b.open = true
		b.openUntil = b.now().Add(b.openFor)
		if !wasOpen {
			b.notify(true)
		}
	}
}

func (b *breaker) notify(open bool) {
	if b.onChange != nil {
		b.onChange(open)
	}
}
