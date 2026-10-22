package api_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/openaicompat"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/providertest"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/resilience"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

const (
	unaryBody  = `{"model":"test-model","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`
	streamBody = `{"model":"test-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`
)

func newHandler(t *testing.T, p provider.Provider, to router.Timeouts) http.Handler {
	t.Helper()
	return newHandlerWithMetrics(t, p, to, nil)
}

func newHandlerWithMetrics(t *testing.T, p provider.Provider, to router.Timeouts, m *observability.Metrics) http.Handler {
	t.Helper()
	reg, err := provider.NewRegistry(p)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := router.New([]router.Route{{
		Alias:   "test-model",
		Targets: []router.Target{{Provider: p.Name(), Model: "up-model", Timeouts: to}},
	}}, reg.Has)
	if err != nil {
		t.Fatal(err)
	}
	return api.NewHandler(withLimits(reg, api.Options{Router: rt, StreamWriteTimeout: 5 * time.Second, Metrics: m,
		Authenticate: asPrincipal(&auth.Principal{KeyID: "k1", TenantID: "t1", AllowedModels: []string{auth.AllModels}, RPMLimit: 60, TPMLimit: 100000})}))
}

// ---- rate limiter fake ----

var (
	estimatorOnce sync.Once
	estimator     *tokenize.Estimator
)

// fakeLimiter records every reservation and settlement; when decide is nil everything is allowed.
type fakeLimiter struct {
	mu       sync.Mutex
	decide   func(cost int64) ratelimit.Decision
	reserved []int64
	settled  []int64
}

type fakeSettler struct {
	f    *fakeLimiter
	once sync.Once
}

func (s *fakeSettler) Settle(actual int64) {
	s.once.Do(func() {
		s.f.mu.Lock()
		defer s.f.mu.Unlock()
		s.f.settled = append(s.f.settled, actual)
	})
}

func (f *fakeLimiter) reserve(_ context.Context, _ string, _ ratelimit.Limits, cost int64) (ratelimit.Decision, api.Settler) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := ratelimit.Decision{Allowed: true}
	if f.decide != nil {
		d = f.decide(cost)
	}
	if !d.Allowed {
		return d, nil
	}
	f.reserved = append(f.reserved, cost)
	return d, &fakeSettler{f: f}
}

func (f *fakeLimiter) snapshot() (reserved, settled []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.reserved...), append([]int64(nil), f.settled...)
}

func allowUpstream(context.Context, string, string, int64) (router.Lease, time.Duration, error) {
	return noopSettler{}, 0, nil
}

type noopSettler struct{}

func (noopSettler) Settle(int64) {}

var permissive = &fakeLimiter{}

// testExecutor builds a single-key pool per provider; the circuit breaker's minimum request count is set very high (these tests don't care about breaking),
// and backoff is short. Circuit breaker, key switch, and fallback behaviour is tested in internal/router.
func testExecutor(reg *provider.Registry, acquire router.AcquireFunc) *router.Executor {
	pools := map[string]*provider.KeyPool{}
	for _, name := range reg.Names() {
		pools[name] = provider.NewKeyPool(name, []provider.Key{{ID: "k0", Secret: "test-key"}}, provider.KeyPoolOptions{
			Cooldown: provider.CooldownConfig{RateLimitedBase: time.Second, RateLimitedMax: time.Minute, Quota: time.Minute, Auth: time.Minute}})
	}
	return router.NewExecutor(reg, pools, acquire, router.ExecutorOptions{Config: router.ExecConfig{
		MaxAttempts: 2, MaxKeySwitches: 2, BackoffBase: time.Millisecond, BackoffCap: 5 * time.Millisecond,
		BudgetRatio: 0.1, MinRetriesPerSec: 100,
		Breaker: resilience.BreakerConfig{Window: 10 * time.Second, Buckets: 10, MinRequests: 1000, FailureRate: 0.5, OpenDuration: time.Second, HalfOpenProbes: 1},
	}})
}

// withLimits fills in the required rate-limiting and executor dependencies (allow everything).
func withLimits(reg *provider.Registry, o api.Options) api.Options {
	if o.Executor == nil {
		o.Executor = testExecutor(reg, allowUpstream)
	}
	if o.Reserve == nil {
		o.Reserve = permissive.reserve
	}
	if o.Estimator == nil {
		o.Estimator = estimatorForTests()
	}
	return o
}

func estimatorForTests() *tokenize.Estimator {
	estimatorOnce.Do(func() {
		var err error
		if estimator, err = tokenize.New(); err != nil {
			panic(err)
		}
	})
	return estimator
}

// asPrincipal is a test auth middleware: it puts a fixed Principal into the context.
func asPrincipal(p *auth.Principal) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(auth.WithPrincipal(r.Context(), p)))
		})
	}
}

func do(h http.Handler, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) openai.APIError {
	t.Helper()
	var er openai.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
		t.Fatalf("body is not an OpenAI error: %q", rec.Body.String())
	}
	return er.Error
}

// sseData splits an SSE response body into the data payload of each event.
func sseData(t *testing.T, body string) []string {
	t.Helper()
	var out []string
	for _, ev := range strings.Split(body, "\n\n") {
		if ev = strings.TrimSpace(ev); ev == "" {
			continue
		}
		if !strings.HasPrefix(ev, "data: ") {
			t.Fatalf("unexpected SSE frame %q", ev)
		}
		out = append(out, strings.TrimPrefix(ev, "data: "))
	}
	return out
}

func TestUnaryPassesThroughRawBodyAndRewritesModel(t *testing.T) {
	raw := `{"id":"x","object":"chat.completion","model":"up-model","choices":[],"provider_specific":"kept"}`
	var got *openai.ChatCompletionRequest
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(_ context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		got = req
		return &openai.ChatCompletionResponse{Raw: json.RawMessage(raw)}, nil
	}}
	rec := do(newHandler(t, fake, router.Timeouts{}), unaryBody)

	if rec.Code != http.StatusOK || rec.Body.String() != raw {
		t.Fatalf("got %d %q, want raw upstream body", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(api.HeaderProvider) != "fake" || rec.Header().Get(api.HeaderUpstreamModel) != "up-model" {
		t.Errorf("missing gateway debug headers: %v", rec.Header())
	}
	if got.Model != "up-model" {
		t.Errorf("upstream model = %q, alias was not mapped", got.Model)
	}
	if _, ok := got.Extra["tools"]; !ok {
		t.Errorf("unknown field tools must be forwarded upstream")
	}
}

func TestRequestValidation(t *testing.T) {
	fake := &providertest.Fake{ProviderName: "fake"}
	h := newHandler(t, fake, router.Timeouts{})
	cases := []struct {
		body   string
		status int
		code   string
	}{
		{`{not json`, 400, "invalid_json"},
		{`{"model":"test-model","messages":[]}`, 400, "invalid_value"},
		{`{"model":"unknown","messages":[{"role":"user","content":"hi"}]}`, 404, "model_not_found"},
	}
	for _, tc := range cases {
		rec := do(h, tc.body)
		if rec.Code != tc.status || decodeError(t, rec).Code != tc.code {
			t.Errorf("body %s: got %d %s, want %d %s", tc.body, rec.Code, rec.Body.String(), tc.status, tc.code)
		}
	}
}

func TestUpstreamErrorMapping(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		status     int
		retryAfter string
	}{
		{"bad request passes through", &provider.UpstreamError{Kind: provider.KindBadRequest, StatusCode: 422, Message: "bad temperature"}, 422, ""},
		{"upstream 429 becomes 503", &provider.UpstreamError{Kind: provider.KindRateLimited, StatusCode: 429, RetryAfter: 2 * time.Second}, 503, "2"},
		{"upstream auth hidden as 502", &provider.UpstreamError{Kind: provider.KindAuth, StatusCode: 401}, 502, ""},
		{"upstream 5xx becomes 502", &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}, 502, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
				return nil, tc.err
			}}
			rec := do(newHandler(t, fake, router.Timeouts{}), unaryBody)
			if rec.Code != tc.status || rec.Header().Get("Retry-After") != tc.retryAfter {
				t.Fatalf("got %d Retry-After=%q, want %d %q", rec.Code, rec.Header().Get("Retry-After"), tc.status, tc.retryAfter)
			}
			decodeError(t, rec)
		})
	}
}

func streamFake(steps ...providertest.Step) *providertest.Fake {
	return &providertest.Fake{ProviderName: "fake", StreamFunc: func(ctx context.Context, _ *openai.ChatCompletionRequest) (provider.Stream, error) {
		return providertest.NewScriptedStream(ctx, steps...), nil
	}}
}

func TestStreamHidesUsageUnlessRequested(t *testing.T) {
	fake := streamFake(
		providertest.Step{Chunk: providertest.ContentChunk("Hello")},
		providertest.Step{Chunk: providertest.ContentChunk(" world")},
		providertest.Step{Chunk: providertest.UsageChunk(5, 2)},
	)
	h := newHandler(t, fake, router.Timeouts{TTFT: time.Second, Total: 5 * time.Second})

	rec := do(h, streamBody)
	if ct := rec.Header().Get("Content-Type"); rec.Code != 200 || ct != "text/event-stream" {
		t.Fatalf("got %d %q", rec.Code, ct)
	}
	data := sseData(t, rec.Body.String())
	if len(data) != 3 || data[2] != "[DONE]" {
		t.Fatalf("want 2 content chunks + [DONE] (usage hidden), got %q", data)
	}

	withUsage := strings.Replace(streamBody, `"stream":true`, `"stream":true,"stream_options":{"include_usage":true}`, 1)
	data = sseData(t, do(h, withUsage).Body.String())
	if len(data) != 4 || !strings.Contains(data[2], `"usage"`) {
		t.Fatalf("usage chunk should be forwarded when requested, got %q", data)
	}
}

func TestStreamErrorBeforeFirstChunkIsHTTPError(t *testing.T) {
	fake := &providertest.Fake{ProviderName: "fake", StreamFunc: func(context.Context, *openai.ChatCompletionRequest) (provider.Stream, error) {
		return nil, &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}
	}}
	rec := do(newHandler(t, fake, router.Timeouts{}), streamBody)
	if rec.Code != http.StatusBadGateway || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("got %d %q, want JSON 502", rec.Code, rec.Header().Get("Content-Type"))
	}
}

func TestStreamErrorAfterFirstChunkIsSSEErrorEvent(t *testing.T) {
	fake := streamFake(
		providertest.Step{Chunk: providertest.ContentChunk("partial")},
		providertest.Step{Err: &provider.UpstreamError{Kind: provider.KindConnection, Message: "reset"}},
	)
	rec := do(newHandler(t, fake, router.Timeouts{}), streamBody)
	data := sseData(t, rec.Body.String())
	if rec.Code != 200 || len(data) != 2 || !strings.Contains(data[1], `"error"`) {
		t.Fatalf("want 200 + content + error event, got %d %q", rec.Code, data)
	}
	for _, d := range data {
		if d == "[DONE]" {
			t.Fatal("must not send [DONE] after a mid-stream failure")
		}
	}
}

func TestStreamTTFTTimeout(t *testing.T) {
	fake := streamFake(providertest.Step{Delay: time.Second, Chunk: providertest.ContentChunk("too late")})
	rec := do(newHandler(t, fake, router.Timeouts{TTFT: 50 * time.Millisecond, Total: 5 * time.Second}), streamBody)
	if rec.Code != http.StatusGatewayTimeout || decodeError(t, rec).Code != "upstream_ttft_timeout" {
		t.Fatalf("got %d %s, want 504 upstream_ttft_timeout", rec.Code, rec.Body.String())
	}
}

// Upstream stalls after the first chunk without disconnecting: the idle timeout should end the stream before the total timeout and cancel upstream.
func TestStreamIdleTimeoutEndsStreamWithErrorEvent(t *testing.T) {
	var upstreamCtx context.Context
	fake := &providertest.Fake{ProviderName: "fake", StreamFunc: func(ctx context.Context, _ *openai.ChatCompletionRequest) (provider.Stream, error) {
		upstreamCtx = ctx
		return providertest.NewScriptedStream(ctx,
			providertest.Step{Chunk: providertest.ContentChunk("first")},
			providertest.Step{Delay: 5 * time.Second, Chunk: providertest.ContentChunk("never")},
		), nil
	}}
	h := newHandler(t, fake, router.Timeouts{TTFT: time.Second, Idle: 100 * time.Millisecond, Total: 10 * time.Second})

	begin := time.Now()
	rec := do(h, streamBody)
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("stream took %s, idle timeout did not fire", elapsed)
	}
	data := sseData(t, rec.Body.String())
	if rec.Code != 200 || len(data) != 2 || !strings.Contains(data[1], "upstream_idle_timeout") {
		t.Fatalf("want 200 + first chunk + idle timeout error event, got %d %q", rec.Code, data)
	}
	if upstreamCtx.Err() == nil {
		t.Error("upstream context must be canceled after the idle timeout")
	}
}

// keepAliveUpstream is a real SSE upstream: it sends firstChunks chunks, then only ": keep-alive" comments
// until the gateway closes the connection. The returned channel is closed when upstream observes the disconnect.
func keepAliveUpstream(t *testing.T, firstChunks int) (*openaicompat.Client, <-chan struct{}) {
	t.Helper()
	disconnected := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := 0; i < firstChunks; i++ {
			_, _ = io.WriteString(w, `data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"hi"}}]}`+"\n\n")
		}
		_ = rc.Flush()
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-r.Context().Done():
				close(disconnected)
				return
			case <-tick.C:
				if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil || rc.Flush() != nil {
					close(disconnected)
					return
				}
			}
		}
	}))
	t.Cleanup(ts.Close)
	c, err := openaicompat.New(openaicompat.Config{Name: "keepalive", BaseURL: ts.URL + "/v1"})
	if err != nil {
		t.Fatal(err)
	}
	return c, disconnected
}

// DeepSeek keeps sending ": keep-alive" comments under high load. Comments are not data: an upstream that only sends heartbeats and no chunks
// still counts as "stalled"; heartbeats must not reset the idle timer.
func TestStreamKeepAliveCommentsDoNotResetIdleTimeout(t *testing.T) {
	up, disconnected := keepAliveUpstream(t, 1)
	h := newHandler(t, up, router.Timeouts{TTFT: time.Second, Idle: 150 * time.Millisecond, Total: 10 * time.Second})

	begin := time.Now()
	rec := do(h, streamBody)
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("stream took %s, keep-alive comments kept resetting the idle timer", elapsed)
	}
	data := sseData(t, rec.Body.String())
	if len(data) != 2 || !strings.Contains(data[1], "upstream_idle_timeout") {
		t.Fatalf("want first chunk + idle timeout error event, got %q", data)
	}
	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream connection was not closed after the idle timeout")
	}
}

// Only heartbeats before the first chunk: that's the TTFT timeout's job (the idle timer starts only after the first chunk), returning a normal 504.
func TestStreamKeepAliveOnlyBeforeFirstChunkHitsTTFT(t *testing.T) {
	up, disconnected := keepAliveUpstream(t, 0)
	h := newHandler(t, up, router.Timeouts{TTFT: 150 * time.Millisecond, Idle: 150 * time.Millisecond, Total: 10 * time.Second})

	rec := do(h, streamBody)
	if rec.Code != http.StatusGatewayTimeout || decodeError(t, rec).Code != "upstream_ttft_timeout" {
		t.Fatalf("got %d %s, want 504 upstream_ttft_timeout", rec.Code, rec.Body.String())
	}
	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream connection was not closed after the TTFT timeout")
	}
}

// The idle timeout bounds the gap between consecutive chunks, not total duration: a stream longer than Idle overall must not be cut off.
func TestStreamIdleTimeoutResetsOnEveryChunk(t *testing.T) {
	steps := []providertest.Step{{Chunk: providertest.ContentChunk("a")}}
	for i := 0; i < 6; i++ {
		steps = append(steps, providertest.Step{Delay: 40 * time.Millisecond, Chunk: providertest.ContentChunk("b")})
	}
	rec := do(newHandler(t, streamFake(steps...), router.Timeouts{Idle: 100 * time.Millisecond, Total: 5 * time.Second}), streamBody)
	data := sseData(t, rec.Body.String())
	if len(data) != 8 || data[7] != "[DONE]" {
		t.Fatalf("want 7 chunks + [DONE], got %q", data)
	}
}

func TestMetricsRecordOutcome(t *testing.T) {
	m := observability.NewMetrics()
	fake := streamFake(
		providertest.Step{Chunk: providertest.ContentChunk("Hello")},
		providertest.Step{Chunk: providertest.UsageChunk(5, 2)},
	)
	h := newHandlerWithMetrics(t, fake, router.Timeouts{Total: 5 * time.Second}, m)

	if rec := do(h, streamBody); rec.Code != 200 {
		t.Fatalf("stream failed: %d", rec.Code)
	}
	do(h, `{"model":"attacker-controlled-name","messages":[{"role":"user","content":"hi"}]}`)

	if got := testutil.ToFloat64(m.Requests.WithLabelValues("test-model", "fake", "200", "miss")); got != 1 {
		t.Errorf("successful requests = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.Requests.WithLabelValues(observability.UnknownLabel, observability.UnknownLabel, "404", "miss")); got != 1 {
		t.Errorf("unknown model must be recorded under the %q label, got %v", observability.UnknownLabel, got)
	}
	if got := testutil.ToFloat64(m.Tokens.WithLabelValues("test-model", "fake", "completion")); got != 2 {
		t.Errorf("completion tokens = %v, want 2 (usage is counted even when hidden from the client)", got)
	}
	if n := testutil.CollectAndCount(m.TTFT); n != 1 {
		t.Errorf("TTFT series = %d, want 1", n)
	}
	if got := testutil.ToFloat64(m.Inflight); got != 0 {
		t.Errorf("inflight = %v after all requests finished, want 0", got)
	}
}

// Core scenario: the client disconnects mid-stream; the upstream request must be cancelled immediately.
func TestStreamClientDisconnectCancelsUpstream(t *testing.T) {
	upstreamCanceled := make(chan struct{})
	fake := &providertest.Fake{ProviderName: "fake", StreamFunc: func(ctx context.Context, _ *openai.ChatCompletionRequest) (provider.Stream, error) {
		go func() { <-ctx.Done(); close(upstreamCanceled) }()
		steps := []providertest.Step{{Chunk: providertest.ContentChunk("first")}}
		for i := 0; i < 200; i++ {
			steps = append(steps, providertest.Step{Delay: 50 * time.Millisecond, Chunk: providertest.ContentChunk("x")})
		}
		return providertest.NewScriptedStream(ctx, steps...), nil
	}}
	ts := httptest.NewServer(newHandler(t, fake, router.Timeouts{Total: time.Minute}))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/chat/completions", strings.NewReader(streamBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "data: ") {
		t.Fatalf("expected first data line, got %q (%v)", line, err)
	}
	cancel()
	resp.Body.Close()

	select {
	case <-upstreamCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream context was not canceled after the client disconnected")
	}
}

func TestModelsList(t *testing.T) {
	h := newHandler(t, &providertest.Fake{ProviderName: "fake"}, router.Timeouts{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	var list openai.ModelList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 1 || list.Data[0].ID != "test-model" {
		t.Fatalf("unexpected models: %+v", list)
	}
}

func TestModelPermissions(t *testing.T) {
	reg, _ := provider.NewRegistry(&providertest.Fake{ProviderName: "fake"}, &providertest.Fake{ProviderName: "other"})
	rt, err := router.New([]router.Route{
		{Alias: "test-model", Targets: []router.Target{{Provider: "fake", Model: "up"}}},
		{Alias: "secret-model", Targets: []router.Target{{Provider: "other", Model: "up"}}},
	}, reg.Has)
	if err != nil {
		t.Fatal(err)
	}
	h := api.NewHandler(withLimits(reg, api.Options{Router: rt,
		Authenticate: asPrincipal(&auth.Principal{AllowedModels: []string{"test-model", "not-deployed-yet"}})}))

	rec := do(h, `{"model":"secret-model","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusForbidden || decodeError(t, rec).Code != "model_not_allowed" {
		t.Fatalf("got %d %s, want 403 model_not_allowed", rec.Code, rec.Body.String())
	}
	rec = do(h, `{"model":"nope","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown alias: got %d, want 404 (existence is checked before permission)", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	var list openai.ModelList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Data) != 1 || list.Data[0].ID != "test-model" {
		t.Fatalf("models must be filtered to allowed and deployed aliases, got %+v", list.Data)
	}
}

func TestHandlerWithoutPrincipalFailsClosed(t *testing.T) {
	reg, _ := provider.NewRegistry(&providertest.Fake{ProviderName: "fake"})
	rt, _ := router.New([]router.Route{{Alias: "test-model", Targets: []router.Target{{Provider: "fake", Model: "up"}}}}, reg.Has)
	noop := func(next http.Handler) http.Handler { return next }
	h := api.NewHandler(withLimits(reg, api.Options{Router: rt, Authenticate: noop}))
	if rec := do(h, unaryBody); rec.Code != http.StatusInternalServerError {
		t.Fatalf("got %d, want 500 when no principal is present", rec.Code)
	}
}

func TestTargetParamsAreInjectedWithoutOverridingClient(t *testing.T) {
	var got []string
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(_ context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		got = append(got, string(req.Extra["thinking"]))
		return &openai.ChatCompletionResponse{Raw: json.RawMessage(`{}`)}, nil
	}}
	reg, _ := provider.NewRegistry(fake)
	rt, _ := router.New([]router.Route{{Alias: "test-model", Targets: []router.Target{{Provider: "fake", Model: "up",
		Params: map[string]json.RawMessage{"thinking": json.RawMessage(`{"type":"disabled"}`)}}}}}, reg.Has)
	h := api.NewHandler(withLimits(reg, api.Options{Router: rt,
		Authenticate: asPrincipal(&auth.Principal{AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000})}))

	do(h, `{"model":"test-model","messages":[{"role":"user","content":"hi"}]}`)
	do(h, `{"model":"test-model","messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled"}}`)
	if len(got) != 2 || got[0] != `{"type":"disabled"}` || got[1] != `{"type":"enabled"}` {
		t.Fatalf("thinking sent upstream = %q, want [disabled (default), enabled (client)]", got)
	}
}

func TestAttemptsHeaderIsOptInButAlwaysLogged(t *testing.T) {
	calls := 0
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		calls++
		if calls == 1 {
			return nil, &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}
		}
		return &openai.ChatCompletionResponse{Raw: json.RawMessage(`{}`)}, nil
	}}
	reg, _ := provider.NewRegistry(fake)
	rt, _ := router.New([]router.Route{{Alias: "test-model", Targets: []router.Target{{Provider: "fake", Model: "up"}}}}, reg.Has)
	for _, expose := range []bool{false, true} {
		calls = 0
		h := api.NewHandler(withLimits(reg, api.Options{Router: rt, ExposeAttempts: expose,
			Authenticate: asPrincipal(&auth.Principal{AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000})}))
		info := &observability.RequestInfo{}
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(unaryBody))
		req = req.WithContext(observability.WithRequestInfo(req.Context(), info))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		const want = "fake/up#k0:500,fake/up#k0:ok"
		if got := rec.Header().Get(api.HeaderAttempts); (got == want) != expose || (!expose && got != "") {
			t.Errorf("expose=%v: X-Gateway-Attempts = %q", expose, got)
		}
		if rec.Header().Get(api.HeaderProvider) != "fake" {
			t.Errorf("X-Gateway-Provider must always be returned")
		}
		if info.Attempts != want {
			t.Errorf("expose=%v: access log attempts = %q, want %q", expose, info.Attempts, want)
		}
	}
}
