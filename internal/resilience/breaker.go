package resilience

import (
	"errors"
	"sync"
	"time"
)

// State is the circuit breaker state; its numeric values match the llm_circuit_breaker_state metric.
type State int

const (
	Closed State = iota
	HalfOpen
	Open
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case HalfOpen:
		return "half_open"
	default:
		return "open"
	}
}

// ErrOpen means the circuit breaker rejected the call (open, or half-open with probe slots full).
var ErrOpen = errors.New("circuit breaker is open")

// BreakerConfig: see DESIGN.md §14.3.
type BreakerConfig struct {
	Window         time.Duration
	Buckets        int
	MinRequests    int
	FailureRate    float64
	SlowCallRate   float64
	OpenDuration   time.Duration
	HalfOpenProbes int
}

// Outcome is the result of a call from the circuit breaker's point of view.
type Outcome int

const (
	// Success: the call succeeded (streaming: the first chunk was received).
	Success Outcome = iota
	// Failure: a signal that upstream is unhealthy (5xx, timeout, connection error, protocol error).
	Failure
	// Ignored: unrelated to upstream health (key-level 401/402/429, a 400 from the request itself, client cancellation); not counted.
	Ignored
)

// Breaker is a three-state circuit breaker (Closed / Open / Half-Open), based on failure rate and slow-call rate over a time-based sliding window.
//
// Difference from sony/gobreaker: gobreaker resets all counts every Interval in the Closed state (tumbling window)
// and has no notion of slow calls; this uses a ring-bucket sliding window and looks at both failure rate and slow-call rate (close to resilience4j).
// The generation mechanism is the same as gobreaker's: after a state transition, results of calls issued before it are discarded.
type Breaker struct {
	mu       sync.Mutex
	cfg      BreakerConfig
	now      func() time.Time
	onChange func(from, to State)

	state      State
	generation uint64
	win        *window
	openedAt   time.Time
	probes     int // probes in flight while half-open
	probeOK    int // probes that have succeeded while half-open
}

func NewBreaker(cfg BreakerConfig, now func() time.Time, onChange func(from, to State)) *Breaker {
	if now == nil {
		now = time.Now
	}
	if cfg.HalfOpenProbes < 1 {
		cfg.HalfOpenProbes = 1
	}
	return &Breaker{cfg: cfg, now: now, onChange: onChange, win: newWindow(cfg.Window, cfg.Buckets)}
}

// Ticket represents one permitted call; Done must be called exactly once when the call finishes.
type Ticket struct {
	b          *Breaker
	generation uint64
	probe      bool
}

// Allow decides whether to permit a call. The open state lazily transitions to half-open after OpenDuration.
func (b *Breaker) Allow() (*Ticket, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if b.state == Open && !now.Before(b.openedAt.Add(b.cfg.OpenDuration)) {
		b.transition(HalfOpen, now)
	}
	switch b.state {
	case Open:
		return nil, ErrOpen
	case HalfOpen:
		if b.probes >= b.cfg.HalfOpenProbes-b.probeOK {
			return nil, ErrOpen
		}
		b.probes++
		return &Ticket{b: b, generation: b.generation, probe: true}, nil
	default:
		return &Ticket{b: b, generation: b.generation}, nil
	}
}

// Done reports the call's result. slow marks a slow call (for streams judged by TTFT; decided by the caller).
// In half-open: close only if all probes succeed, reopen immediately on any failure; Ignored only returns the probe slot.
func (t *Ticket) Done(o Outcome, slow bool) {
	if t == nil {
		return
	}
	b := t.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if t.generation != b.generation {
		return // the state has already transitioned; this call's result no longer reflects the current state
	}
	now := b.now()
	if t.probe {
		b.probes--
		switch o {
		case Failure:
			b.transition(Open, now)
		case Success:
			if slow {
				b.transition(Open, now) // the probe was still a slow call: upstream hasn't recovered
				return
			}
			b.probeOK++
			if b.probeOK >= b.cfg.HalfOpenProbes {
				b.transition(Closed, now)
			}
		}
		return
	}
	if o == Ignored {
		return
	}
	b.win.add(now, cTotal, 1)
	if o == Failure {
		b.win.add(now, cFailure, 1)
	}
	if slow {
		b.win.add(now, cSlow, 1)
	}
	b.evaluate(now)
}

// RecordFailure appends one failure to the sliding window (used when a streaming request fails midway after the first chunk).
// It only counts toward the failure rate and doesn't take part in half-open probe decisions (probes are decided at the first chunk).
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Closed {
		return
	}
	now := b.now()
	b.win.add(now, cTotal, 1)
	b.win.add(now, cFailure, 1)
	b.evaluate(now)
}

// State returns the current state (if the open period has expired but no call has triggered the transition yet, it still reports Open).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// RetryAfter returns how long until a probe is allowed; 0 when not open.
func (b *Breaker) RetryAfter() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Open {
		return 0
	}
	return max(0, b.openedAt.Add(b.cfg.OpenDuration).Sub(b.now()))
}

func (b *Breaker) evaluate(now time.Time) {
	total := b.win.sum(now, cTotal)
	if b.state != Closed || total < b.cfg.MinRequests || total == 0 {
		return
	}
	failRate := float64(b.win.sum(now, cFailure)) / float64(total)
	slowRate := float64(b.win.sum(now, cSlow)) / float64(total)
	if failRate >= b.cfg.FailureRate || (b.cfg.SlowCallRate > 0 && slowRate >= b.cfg.SlowCallRate) {
		b.transition(Open, now)
	}
}

func (b *Breaker) transition(to State, now time.Time) {
	from := b.state
	if from == to && to != Open {
		return
	}
	b.state = to
	b.generation++
	b.probes, b.probeOK = 0, 0
	switch to {
	case Open:
		b.openedAt = now
	case Closed:
		b.win.reset()
	}
	if b.onChange != nil && from != to {
		b.onChange(from, to)
	}
}
