package cache

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Group coalesces concurrent misses for the same cache key within a process (DESIGN.md §16.8). There is no cross-instance distributed lock:
// duplicate calls across instances are at most N (the instance count); a distributed lock would add a Redis round trip on every miss,
// and introduce a new failure mode where "the instance holding the lock crashes and waiters wait for the lock to time out".
type Group struct {
	mu      sync.Mutex
	flights map[string]*Flight
}

func NewGroup() *Group { return &Group{flights: map[string]*Flight{}} }

// Outcome is the result of an upstream call. When Reusable is true, Resp can be handed to waiters (a complete, cacheable response from the primary target);
// Private holds information only the leader needs (e.g. the executor report and error); waiters don't use it.
type Outcome struct {
	Resp     *openai.ChatCompletionResponse
	Reusable bool
	Private  any
}

// Flight is an in-flight upstream call.
type Flight struct {
	key     string
	done    chan struct{}
	out     Outcome
	waiters int
	// A non-nil cancel means the call runs on a context detached from the request (non-streaming leader): the last waiter to leave cancels it.
	cancel context.CancelFunc
}

// ErrNotReusable: the leader's result can't be reused (error, incomplete, or fallback response); the waiter should call upstream itself.
var ErrNotReusable = errors.New("in-flight result is not reusable")

// ErrWaitTimeout: the wait exceeded its limit; the waiter should call upstream itself.
var ErrWaitTimeout = errors.New("timed out waiting for in-flight call")

// Join joins the in-flight call for key; if there is none, registers a new one and returns leader = true. The returned Flight already counts one waiter.
func (g *Group) Join(key string) (f *Flight, leader bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f, ok := g.flights[key]; ok {
		f.waiters++
		return f, false
	}
	f = &Flight{key: key, done: make(chan struct{}), waiters: 1}
	g.flights[key] = f
	return f, true
}

// Detach marks the leader's call as running on a context detached from the request: it is cancelled only when all waiters have left.
// This avoids "the leader's client disconnects and every waiter fails with it".
func (g *Group) Detach(f *Flight, cancel context.CancelFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.cancel = cancel
}

// Publish is called once by the leader: it unregisters the key and wakes all waiters.
func (g *Group) Publish(f *Flight, out Outcome) {
	g.mu.Lock()
	if g.flights[f.key] == f {
		delete(g.flights, f.key)
	}
	g.mu.Unlock()
	f.out = out
	close(f.done)
}

// Wait waits for the call to complete, for at most maxWait (0 means bounded only by ctx). It returns when ctx is cancelled or times out:
// the waiter count is decremented, and if it reaches 0 and the call is detached, the call is cancelled.
func (g *Group) Wait(ctx context.Context, f *Flight, maxWait time.Duration) (Outcome, error) {
	var timeout <-chan time.Time
	if maxWait > 0 {
		t := time.NewTimer(maxWait)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-f.done:
		return f.out, nil
	case <-ctx.Done():
		g.leave(f)
		return Outcome{}, ctx.Err()
	case <-timeout:
		g.leave(f)
		return Outcome{}, ErrWaitTimeout
	}
}

func (g *Group) leave(f *Flight) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.waiters--
	if f.waiters == 0 && f.cancel != nil {
		f.cancel()
	}
}
