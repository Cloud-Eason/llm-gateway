package provider_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/provider"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// memStore is an in-memory CooldownStore, simulating the Redis shared by multiple instances.
type memStore struct {
	mu     sync.Mutex
	until  map[string]time.Time
	streak map[string]int64
}

func newMemStore() *memStore {
	return &memStore{until: map[string]time.Time{}, streak: map[string]int64{}}
}

func (m *memStore) Load(_ context.Context, _ string, ids []string) (map[string]time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]time.Time{}
	for _, id := range ids {
		if u, ok := m.until[id]; ok {
			out[id] = u
		}
	}
	return out, nil
}
func (m *memStore) Set(_ context.Context, _, id string, until time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.until[id] = until
	return nil
}
func (m *memStore) IncrStreak(_ context.Context, _, id string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.streak[id]++
	return m.streak[id], nil
}
func (m *memStore) ResetStreak(_ context.Context, _, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.streak, id)
	return nil
}

var cooldown = provider.CooldownConfig{RateLimitedBase: time.Second, RateLimitedMax: 60 * time.Second, Quota: 30 * time.Minute, Auth: time.Hour}

func newPool(c *clock, store provider.CooldownStore, keys ...provider.Key) *provider.KeyPool {
	return provider.NewKeyPool("ds", keys, provider.KeyPoolOptions{Cooldown: cooldown, Store: store, Now: c.now})
}

func pickID(t *testing.T, p *provider.KeyPool, exclude map[string]bool) string {
	t.Helper()
	k, err := p.Pick(context.Background(), exclude)
	if err != nil {
		t.Fatal(err)
	}
	return k.ID
}

func TestSmoothWeightedRoundRobin(t *testing.T) {
	c := &clock{t: time.Now()}
	p := newPool(c, nil, provider.Key{ID: "a", Weight: 2}, provider.Key{ID: "b", Weight: 1})
	var seq string
	counts := map[string]int{}
	for i := 0; i < 300; i++ {
		id := pickID(t, p, nil)
		counts[id]++
		if i < 6 {
			seq += id
		}
	}
	if counts["a"] != 200 || counts["b"] != 100 {
		t.Fatalf("counts = %v, want a:200 b:100", counts)
	}
	if seq != "abaaba" { // SWRR spreads b evenly between the a's, rather than aab aab
		t.Fatalf("sequence %q, want smooth interleaving abaaba", seq)
	}
}

func rl(retryAfter time.Duration) error {
	return &provider.UpstreamError{Kind: provider.KindRateLimited, StatusCode: 429, RetryAfter: retryAfter}
}

func TestCooldowns(t *testing.T) {
	c := &clock{t: time.Now()}
	store := newMemStore()
	p := newPool(c, store, provider.Key{ID: "a"}, provider.Key{ID: "b"})
	ctx := context.Background()
	a := provider.Key{ID: "a"}

	// consecutive 429s: 1s → 2s → 4s
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		p.Report(ctx, a, rl(0))
		if got := pickID(t, p, nil); got != "b" {
			t.Fatalf("429 #%d: picked %s while a is cooling", i+1, got)
		}
		c.advance(want - time.Millisecond)
		if _, err := p.Pick(ctx, map[string]bool{"b": true}); err == nil {
			t.Fatalf("429 #%d: a available before %s", i+1, want)
		}
		c.advance(time.Millisecond)
	}
	// when the upstream's Retry-After is longer, it wins
	p.Report(ctx, a, rl(30*time.Second))
	c.advance(29 * time.Second)
	if _, err := p.Pick(ctx, map[string]bool{"b": true}); err == nil {
		t.Fatal("Retry-After 30s must be honored")
	}
	c.advance(time.Second)
	// a success resets the consecutive count; the next 429 goes back to base
	p.Report(ctx, a, nil)
	p.Report(ctx, a, rl(0))
	c.advance(time.Second)
	if pickID(t, p, map[string]bool{"b": true}) != "a" {
		t.Fatal("after a success the 429 streak must restart from the base cooldown")
	}

	p.Report(ctx, a, &provider.UpstreamError{Kind: provider.KindQuota, StatusCode: 402})
	c.advance(29 * time.Minute)
	if _, err := p.Pick(ctx, map[string]bool{"b": true}); err == nil {
		t.Fatal("402 must cool down for 30 minutes")
	}
	c.advance(time.Minute)
	p.Report(ctx, a, &provider.UpstreamError{Kind: provider.KindAuth, StatusCode: 401})
	p.Report(ctx, provider.Key{ID: "b"}, &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}) // 5xx does not trigger cooldown
	_, err := p.Pick(ctx, map[string]bool{"b": true})
	var nk *provider.NoKeyError
	if !errors.As(err, &nk) || nk.RetryAfter != time.Hour {
		t.Fatalf("got %v, want NoKeyError with 1h retry (401 cooldown)", err)
	}
	if pickID(t, p, nil) != "b" {
		t.Fatal("5xx must not cool down a key")
	}
}

func TestCooldownIsSharedAcrossInstances(t *testing.T) {
	c := &clock{t: time.Now()}
	store := newMemStore()
	keys := []provider.Key{{ID: "a"}, {ID: "b"}}
	p1 := newPool(c, store, append([]provider.Key(nil), keys...)...)
	p2 := newPool(c, store, append([]provider.Key(nil), keys...)...)
	pickID(t, p2, nil) // p2 has already synced once
	p1.Report(context.Background(), provider.Key{ID: "a"}, rl(time.Minute))
	c.advance(time.Second) // past the local view's refresh interval
	for i := 0; i < 4; i++ {
		if got := pickID(t, p2, nil); got != "b" {
			t.Fatalf("instance 2 picked %s; the cooldown set by instance 1 must be shared", got)
		}
	}
}
