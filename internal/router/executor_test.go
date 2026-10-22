package router_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/mockllm"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/openaicompat"
	"github.com/Cloud-Eason/llm-gateway/internal/resilience"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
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

// upstream is a mockllm running on httptest, acting as one provider.
type upstream struct {
	name string
	mock *mockllm.Server
	keys []provider.Key
}

func newUpstream(t *testing.T, name string, keys ...string) *upstream {
	t.Helper()
	m, err := mockllm.New(mockllm.Config{CompletionTokens: 3, ChunkInterval: 0})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(m)
	t.Cleanup(ts.Close)
	u := &upstream{name: name, mock: m}
	if len(keys) == 0 {
		keys = []string{"k0"}
	}
	for _, k := range keys {
		u.keys = append(u.keys, provider.Key{ID: k, Secret: name + "-" + k})
	}
	clients[name] = must(openaicompat.New(openaicompat.Config{Name: name, BaseURL: ts.URL + "/v1"}))
	return u
}

var clients = map[string]provider.Provider{}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func (u *upstream) set(t *testing.T, mutate func(*mockllm.Config)) {
	t.Helper()
	c := u.mock.Config()
	mutate(&c)
	if err := u.mock.SetConfig(c); err != nil {
		t.Fatal(err)
	}
}

func (u *upstream) requests() int64 { return u.mock.Stats().Requests }

// leaseLog records the order in which upstream slots are acquired and released.
type leaseLog struct {
	mu       sync.Mutex
	events   []string
	inflight int
}

func (l *leaseLog) acquire(_ context.Context, p, k string, _ int64) (router.Lease, time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, "acquire")
	l.inflight++
	return leaseFn(func(int64) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.events = append(l.events, "release")
		l.inflight--
	}), 0, nil
}

type leaseFn func(int64)

func (f leaseFn) Settle(a int64) { f(a) }

type setup struct {
	ups      []*upstream
	clk      *clock
	breaker  resilience.BreakerConfig
	retry    func(*router.ExecConfig)
	leases   *leaseLog
	timeouts router.Timeouts
	caps     [][]string
}

func defaultBreaker() resilience.BreakerConfig {
	return resilience.BreakerConfig{Window: 10 * time.Second, Buckets: 10, MinRequests: 10, FailureRate: 0.5,
		OpenDuration: 15 * time.Second, HalfOpenProbes: 1}
}

func (s *setup) build(t *testing.T) (*router.Executor, router.Route) {
	t.Helper()
	var ps []provider.Provider
	pools := map[string]*provider.KeyPool{}
	route := router.Route{Alias: "chat", Timeout: 5 * time.Second}
	for i, u := range s.ups {
		ps = append(ps, clients[u.name])
		pools[u.name] = provider.NewKeyPool(u.name, append([]provider.Key(nil), u.keys...), provider.KeyPoolOptions{
			Now: s.clk.now, Cooldown: provider.CooldownConfig{RateLimitedBase: time.Second, RateLimitedMax: time.Minute, Quota: time.Hour, Auth: time.Hour}})
		tg := router.Target{Provider: u.name, Model: "m", Timeouts: s.timeouts}
		if i < len(s.caps) {
			tg.Capabilities = s.caps[i]
		}
		route.Targets = append(route.Targets, tg)
	}
	reg := must(provider.NewRegistry(ps...))
	cfg := router.ExecConfig{MaxAttempts: 2, MaxKeySwitches: 2, BackoffBase: time.Millisecond, BackoffCap: 2 * time.Millisecond,
		BudgetRatio: 0.1, MinRetriesPerSec: 0, Breaker: s.breaker}
	if s.retry != nil {
		s.retry(&cfg)
	}
	if s.leases == nil {
		s.leases = &leaseLog{}
	}
	return router.NewExecutor(reg, pools, s.leases.acquire, router.ExecutorOptions{Config: cfg, Now: s.clk.now}), route
}

func chatReq(stream bool, extra string) *openai.ChatCompletionRequest {
	var r openai.ChatCompletionRequest
	body := `{"model":"chat","messages":[{"role":"user","content":"hi"}]` + extra + `}`
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		panic(err)
	}
	r.Stream = stream
	return &r
}

func unary(e *router.Executor, route router.Route) (*router.Report, error) {
	_, rep, err := e.Unary(context.Background(), router.Call{Route: route, Request: chatReq(false, ""), Reserved: 100, PromptEstimate: 10})
	return rep, err
}

// 1. Primary upstream at 50% errors: with retries + fallback the final success rate is ≥ 99%, and retries are bounded by the budget.
func TestFaultInjection50PercentErrors(t *testing.T) {
	a, b := newUpstream(t, "a50"), newUpstream(t, "b50")
	a.set(t, func(c *mockllm.Config) { c.ErrorRate = 0.5 })
	br := defaultBreaker()
	br.FailureRate = 0.9 // this case only observes retries and fallback; keep the circuit breaker out of it
	s := &setup{ups: []*upstream{a, b}, clk: &clock{t: time.Now()}, breaker: br}
	e, route := s.build(t)

	const n = 400
	ok, fallbacks := 0, 0
	for i := 0; i < n; i++ {
		rep, err := unary(e, route)
		if err == nil {
			ok++
		}
		if rep.Fallback {
			fallbacks++
		}
	}
	t.Logf("success=%d/%d fallbacks=%d primary_requests=%d", ok, n, fallbacks, a.requests())
	if float64(ok)/n < 0.99 {
		t.Fatalf("success rate %.3f < 0.99", float64(ok)/n)
	}
	if fallbacks == 0 {
		t.Fatal("expected some requests to be served by the fallback")
	}
	// retry budget 10%: requests reaching the primary upstream ≤ original requests × 1.1 (plus 1 for rounding)
	if got := a.requests(); got > n*11/10+1 {
		t.Fatalf("primary received %d requests for %d originals: retry budget not enforced", got, n)
	}
}

// 2. Primary upstream at 100% errors: once the breaker opens, nothing reaches the primary; half-open lets exactly one probe through; closes after recovery.
func TestCircuitBreakerStopsTrafficAndRecovers(t *testing.T) {
	a, b := newUpstream(t, "a100"), newUpstream(t, "b100")
	a.set(t, func(c *mockllm.Config) { c.ErrorRate = 1 })
	clk := &clock{t: time.Now()}
	s := &setup{ups: []*upstream{a, b}, clk: clk, breaker: defaultBreaker(), retry: func(c *router.ExecConfig) { c.MinRetriesPerSec = 0; c.BudgetRatio = 0 }}
	e, route := s.build(t)

	for i := 0; i < 10; i++ {
		if _, err := unary(e, route); err != nil {
			t.Fatalf("request %d failed despite the fallback: %v", i, err)
		}
	}
	opened := a.requests()
	for i := 0; i < 50; i++ {
		rep, err := unary(e, route)
		if err != nil || !strings.Contains(rep.AttemptsHeader(), "a100/m:skip(circuit_open)") {
			t.Fatalf("request after open: %v %s", err, rep.AttemptsHeader())
		}
	}
	if a.requests() != opened {
		t.Fatalf("primary received %d requests while the breaker was open", a.requests()-opened)
	}

	clk.advance(15 * time.Second) // half-open: only one probe passes; probe fails → reopen
	for i := 0; i < 5; i++ {
		_, _ = unary(e, route)
	}
	if got := a.requests() - opened; got != 1 {
		t.Fatalf("half-open let %d requests through, want exactly 1 probe", got)
	}

	a.set(t, func(c *mockllm.Config) { c.ErrorRate = 0 })
	clk.advance(15 * time.Second)
	rep, err := unary(e, route)
	if err != nil || rep.Fallback {
		t.Fatalf("successful probe must be served by the primary: %v %s", err, rep.AttemptsHeader())
	}
	before := a.requests()
	for i := 0; i < 5; i++ {
		_, _ = unary(e, route)
	}
	if a.requests()-before != 5 {
		t.Fatal("breaker must be closed after a successful probe")
	}
}

// 3. Primary upstream hangs 50% of the time: after the TTFT timeout, don't retry on the primary; fall back directly and finish within the total budget.
func TestTimeoutFallsBackWithoutRetry(t *testing.T) {
	a, b := newUpstream(t, "ahang"), newUpstream(t, "bhang")
	a.set(t, func(c *mockllm.Config) { c.HangRate = 0.5 })
	br := defaultBreaker()
	br.MinRequests = 1000
	s := &setup{ups: []*upstream{a, b}, clk: &clock{t: time.Now()}, breaker: br,
		timeouts: router.Timeouts{TTFT: 50 * time.Millisecond, Total: time.Second}}
	e, route := s.build(t)

	const n = 40
	for i := 0; i < n; i++ {
		start := time.Now()
		sess, rep, err := e.Stream(context.Background(), router.Call{Route: route, Request: chatReq(true, ""), Reserved: 100})
		if err != nil {
			t.Fatalf("request %d: %v (%s)", i, err, rep.AttemptsHeader())
		}
		sess.Close(0)
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("request %d took %s", i, time.Since(start))
		}
	}
	if got := a.requests(); got != n {
		t.Fatalf("primary received %d requests for %d originals: a timed-out attempt must not be retried on the same target", got, n)
	}
}

// 4. 429: cool down that key and switch keys transparently without consuming retry budget; when all keys return 429, each request makes at most 1 + 2 upstream requests.
func TestRateLimitedKeySwitching(t *testing.T) {
	a, b := newUpstream(t, "a429", "k0", "k1"), newUpstream(t, "b429")
	a.set(t, func(c *mockllm.Config) { c.RateLimitKeys = []string{"a429-k0"} })
	s := &setup{ups: []*upstream{a, b}, clk: &clock{t: time.Now()}, breaker: defaultBreaker(),
		retry: func(c *router.ExecConfig) { c.BudgetRatio, c.MinRetriesPerSec = 0, 0 }} // no retry budget at all
	e, route := s.build(t)

	for i := 0; i < 20; i++ {
		rep, err := unary(e, route)
		if err != nil || rep.Fallback {
			t.Fatalf("request %d: %v %s — a rate-limited key must be switched within the provider", i, err, rep.AttemptsHeader())
		}
	}
	if got := a.mock.Stats().ByKey["a429-k0"]; got != 1 {
		t.Fatalf("rate-limited key was tried %d times, want 1 (then cooled down)", got)
	}

	c := newUpstream(t, "c429", "k0", "k1", "k2")
	c.set(t, func(cfg *mockllm.Config) { cfg.RateLimitKeys = []string{"c429-k0", "c429-k1", "c429-k2"} })
	s2 := &setup{ups: []*upstream{c, b}, clk: &clock{t: time.Now()}, breaker: defaultBreaker()}
	e2, route2 := s2.build(t)
	rep, err := unary(e2, route2)
	if err != nil || !rep.Fallback {
		t.Fatalf("all keys rate limited: want fallback, got %v %s", err, rep.AttemptsHeader())
	}
	if got := c.requests(); got != 3 {
		t.Fatalf("all keys 429: primary received %d requests, want 3 (1 + 2 key switches)", got)
	}
}

// 4b. Probe fails after a 401 cooldown expires: switch transparently to another key; the user request succeeds.
func TestAuthProbeFailureIsTransparent(t *testing.T) {
	a, b := newUpstream(t, "a401", "k0", "k1"), newUpstream(t, "b401")
	a.set(t, func(c *mockllm.Config) { c.AuthFailKeys = []string{"a401-k0"} })
	clk := &clock{t: time.Now()}
	s := &setup{ups: []*upstream{a, b}, clk: clk, breaker: defaultBreaker()}
	e, route := s.build(t)

	for round := 0; round < 2; round++ {
		for i := 0; i < 5; i++ {
			rep, err := unary(e, route)
			if err != nil || rep.Fallback {
				t.Fatalf("round %d request %d: %v %s", round, i, err, rep.AttemptsHeader())
			}
		}
		clk.advance(time.Hour) // cooldown expired; the first request of the next round probes k0
	}
	if got := a.mock.Stats().ByKey["a401-k0"]; got != 2 {
		t.Fatalf("invalid key was tried %d times, want 2 (initial + one probe after the cooldown)", got)
	}
}

// 4c. Capabilities: no target supports it → CapabilityError; the only supporting target's breaker is open → UnavailableError.
func TestCapabilities(t *testing.T) {
	a, b := newUpstream(t, "acap"), newUpstream(t, "bcap")
	a.set(t, func(c *mockllm.Config) { c.ErrorRate = 1 })
	s := &setup{ups: []*upstream{a, b}, clk: &clock{t: time.Now()}, breaker: defaultBreaker(),
		caps: [][]string{{"tools", "vision"}, {"tools"}}}
	e, route := s.build(t)
	call := func(extra string) (*router.Report, error) {
		_, rep, err := e.Unary(context.Background(), router.Call{Route: route, Request: chatReq(false, extra)})
		return rep, err
	}

	var capErr *router.CapabilityError
	if _, err := call(`,"response_format":{"type":"json_schema","json_schema":{}}`); !errors.As(err, &capErr) || capErr.Need[0] != "json_schema" {
		t.Fatalf("got %v, want CapabilityError(json_schema)", err)
	}
	vision := `,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"x"}}]}]`
	for i := 0; i < 10; i++ { // only a supports vision; open its circuit breaker
		_, _ = call(vision)
	}
	rep, err := call(vision)
	var un *router.UnavailableError
	if !errors.As(err, &un) || un.RetryAfter <= 0 {
		t.Fatalf("got %v, want UnavailableError with Retry-After", err)
	}
	if !strings.Contains(rep.AttemptsHeader(), "bcap/m:skip(capability)") {
		t.Fatalf("attempts %q should show the incapable fallback was skipped", rep.AttemptsHeader())
	}
}

// 6. The upstream slot is released right after each attempt (no slot held during backoff); a successful streaming request releases it on Close.
func TestLeasesReleasedPerAttempt(t *testing.T) {
	a, b := newUpstream(t, "alease"), newUpstream(t, "blease")
	a.set(t, func(c *mockllm.Config) { c.ErrorRate = 1 })
	leases := &leaseLog{}
	s := &setup{ups: []*upstream{a, b}, clk: &clock{t: time.Now()}, breaker: defaultBreaker(), leases: leases,
		retry: func(c *router.ExecConfig) { c.MinRetriesPerSec = 10 }}
	e, route := s.build(t)

	sess, rep, err := e.Stream(context.Background(), router.Call{Route: route, Request: chatReq(true, ""), Reserved: 100})
	if err != nil {
		t.Fatal(err)
	}
	if got := rep.AttemptsHeader(); got != "alease/m#k0:500,alease/m#k0:500,blease/m#k0:ok" {
		t.Fatalf("attempts = %q", got)
	}
	leases.mu.Lock()
	events, inflight := strings.Join(leases.events, ","), leases.inflight
	leases.mu.Unlock()
	if events != "acquire,release,acquire,release,acquire" || inflight != 1 {
		t.Fatalf("lease events %q inflight %d: failed attempts must release before the next acquire", events, inflight)
	}
	sess.Close(5)
	if leases.inflight != 0 {
		t.Fatal("the stream's lease must be released on Close")
	}
}
