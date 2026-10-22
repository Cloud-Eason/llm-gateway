package resilience

import (
	"math/rand/v2"
	"sync"
	"time"
)

// FullJitter returns the wait before the attempt-th retry (starting at 1): rand(0, min(cap, base × 2^(attempt-1))).
// Full randomization spreads retries from many clients/instances over time so they don't hit a just-recovered upstream in sync (full jitter from the AWS Architecture Blog).
func FullJitter(attempt int, base, cap time.Duration, r *rand.Rand) time.Duration {
	if attempt < 1 || base <= 0 {
		return 0
	}
	d := base << min(attempt-1, 30)
	if d <= 0 || d > cap {
		d = cap
	}
	if r == nil {
		return time.Duration(rand.Int64N(int64(d) + 1))
	}
	return time.Duration(r.Int64N(int64(d) + 1))
}

// RetryBudget caps retry traffic as a fraction of original traffic (DESIGN.md §14.4, same idea as Finagle's RetryBudget):
// within the sliding window, retries ≤ ratio × original requests + minPerSec × window seconds.
// During a widespread upstream outage, retries add at most ratio extra load upstream, instead of every request retrying once and doubling the load;
// minPerSec ensures retries are still possible at low traffic.
type RetryBudget struct {
	mu        sync.Mutex
	ratio     float64
	minPerSec float64
	windowDur time.Duration
	now       func() time.Time
	win       *window // cTotal = original requests; the cFailure slot is reused as the retry count
}

const cRetry = cFailure

func NewRetryBudget(ratio, minPerSec float64, windowDur time.Duration, now func() time.Time) *RetryBudget {
	if now == nil {
		now = time.Now
	}
	if windowDur <= 0 {
		windowDur = 10 * time.Second
	}
	return &RetryBudget{ratio: ratio, minPerSec: minPerSec, windowDur: windowDur, now: now, win: newWindow(windowDur, 10)}
}

// Deposit records one original request.
func (b *RetryBudget) Deposit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.win.add(b.now(), cTotal, 1)
}

// TryWithdraw tries to obtain budget for one retry.
func (b *RetryBudget) TryWithdraw() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	allowed := b.ratio*float64(b.win.sum(now, cTotal)) + b.minPerSec*b.windowDur.Seconds()
	if float64(b.win.sum(now, cRetry))+1 > allowed {
		return false
	}
	b.win.add(now, cRetry, 1)
	return true
}
