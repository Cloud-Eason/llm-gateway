// Package resilience provides business-agnostic resilience primitives: circuit breaker, backoff, retry budget.
// Orchestration (target selection, key switch, retries, fallback) lives in internal/router; see docs/DESIGN.md §14 for the design.
package resilience

import "time"

// window is a time-based sliding window: a ring array of n equal-width buckets, O(1) recording, summing unexpired buckets on read.
// Unlike a tumbling window that "periodically resets everything", it evicts old data smoothly at the boundary. Not safe for concurrent use; the caller locks.
type window struct {
	bucketDur time.Duration
	buckets   []windowBucket
}

type windowBucket struct {
	epoch  int64 // time-slice number of the bucket (UnixNano / bucketDur)
	counts [3]int
}

// Kinds of counts.
const (
	cTotal = iota
	cFailure
	cSlow
)

func newWindow(size time.Duration, n int) *window {
	if n < 1 {
		n = 1
	}
	if size <= 0 {
		size = 10 * time.Second
	}
	return &window{bucketDur: size / time.Duration(n), buckets: make([]windowBucket, n)}
}

func (w *window) bucket(now time.Time) *windowBucket {
	epoch := now.UnixNano() / int64(w.bucketDur)
	b := &w.buckets[epoch%int64(len(w.buckets))]
	if b.epoch != epoch {
		*b = windowBucket{epoch: epoch}
	}
	return b
}

func (w *window) add(now time.Time, kind, n int) { w.bucket(now).counts[kind] += n }

// sum returns the total of one kind of count within the window (the most recent n time slices).
func (w *window) sum(now time.Time, kind int) int {
	cur := now.UnixNano() / int64(w.bucketDur)
	total := 0
	for i := range w.buckets {
		if b := &w.buckets[i]; b.epoch > cur-int64(len(w.buckets)) && b.epoch <= cur {
			total += b.counts[kind]
		}
	}
	return total
}

func (w *window) reset() {
	for i := range w.buckets {
		w.buckets[i] = windowBucket{}
	}
}
