package api_test

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/providertest"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

type limitedSetup struct {
	to       router.Timeouts
	maxOut   int // route.MaxOutputTokens
	acquire  router.AcquireFunc
	limiter  *fakeLimiter
	principl *auth.Principal
}

func newLimitedHandler(t *testing.T, p provider.Provider, s limitedSetup) http.Handler {
	t.Helper()
	reg, _ := provider.NewRegistry(p)
	rt, err := router.New([]router.Route{{
		Alias: "test-model", MaxOutputTokens: s.maxOut,
		Targets: []router.Target{{Provider: p.Name(), Model: "up-model", Timeouts: s.to}},
	}}, reg.Has)
	if err != nil {
		t.Fatal(err)
	}
	pr := s.principl
	if pr == nil {
		pr = &auth.Principal{KeyID: "k1", AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000}
	}
	return api.NewHandler(withLimits(reg, api.Options{
		Router: rt, Authenticate: asPrincipal(pr), Executor: testExecutor(reg, s.acquire),
		Reserve: s.limiter.reserve, DefaultMaxTokens: 4096,
	}))
}

func promptEstimate(t *testing.T, content string) int64 {
	t.Helper()
	return int64(estimatorForTests().Prompt([]openai.Message{{Role: "user", Content: []byte(`"` + content + `"`)}}))
}

func TestRateLimitRejections(t *testing.T) {
	upstreamCalled := false
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		upstreamCalled = true
		return &openai.ChatCompletionResponse{Raw: []byte(`{}`)}, nil
	}}
	cases := []struct {
		name       string
		decision   ratelimit.Decision
		status     int
		typ, code  string
		retryAfter string
		contains   string
	}{
		{"rpm", ratelimit.Decision{Dimension: ratelimit.DimRPM, RetryAfter: 1500 * time.Millisecond,
			Requests: ratelimit.BucketState{Limit: 60, Remaining: 0, Reset: 1500 * time.Millisecond},
			Tokens:   ratelimit.BucketState{Limit: 1000, Remaining: 900, Reset: 6 * time.Second}},
			429, openai.ErrTypeRateLimit, "rate_limit_exceeded", "2", "RPM"},
		{"too large", ratelimit.Decision{Dimension: ratelimit.DimRequestTooLarge, Cost: 9120, TPMCapacity: 8000,
			Requests: ratelimit.BucketState{Limit: 60}, Tokens: ratelimit.BucketState{Limit: 8000}},
			429, openai.ErrTypeRateLimit, "request_too_large", "", "TPM bucket holds at most 8000. Reduce max_tokens"},
		{"quota", ratelimit.Decision{Dimension: ratelimit.DimQuotaDaily},
			429, openai.ErrTypeInsufficientQuota, "insufficient_quota", "", "00:00 UTC"},
		{"redis closed", ratelimit.Decision{Dimension: ratelimit.DimUnavailable},
			503, openai.ErrTypeAPI, "rate_limiter_unavailable", "1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl := &fakeLimiter{decide: func(int64) ratelimit.Decision { return tc.decision }}
			rec := do(newLimitedHandler(t, fake, limitedSetup{limiter: fl, acquire: allowUpstream}), unaryBody)
			e := decodeError(t, rec)
			if rec.Code != tc.status || e.Type != tc.typ || e.Code != tc.code || !strings.Contains(e.Message, tc.contains) {
				t.Fatalf("got %d %+v", rec.Code, e)
			}
			if got := rec.Header().Get("Retry-After"); got != tc.retryAfter {
				t.Errorf("Retry-After = %q, want %q", got, tc.retryAfter)
			}
			if upstreamCalled {
				t.Fatal("rejected request must not reach the upstream")
			}
		})
	}

	// response headers use OpenAI's naming and format
	fl := &fakeLimiter{decide: func(int64) ratelimit.Decision { return cases[0].decision }}
	rec := do(newLimitedHandler(t, fake, limitedSetup{limiter: fl, acquire: allowUpstream}), unaryBody)
	for h, want := range map[string]string{
		"x-ratelimit-limit-requests": "60", "x-ratelimit-remaining-requests": "0", "x-ratelimit-reset-requests": "1.5s",
		"x-ratelimit-limit-tokens": "1000", "x-ratelimit-remaining-tokens": "900", "x-ratelimit-reset-tokens": "6s",
	} {
		if got := rec.Header().Get(h); got != want {
			t.Errorf("%s = %q, want %q", h, got, want)
		}
	}
}

func TestReservationUsesOutputCap(t *testing.T) {
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		return &openai.ChatCompletionResponse{Raw: []byte(`{}`)}, nil
	}}
	prompt := promptEstimate(t, "hi")
	cases := []struct {
		name   string
		maxOut int
		body   string
		want   int64
	}{
		{"no max_tokens, no model cap -> default", 0, `{"model":"test-model","messages":[{"role":"user","content":"hi"}]}`, prompt + 4096},
		{"no max_tokens -> min(model cap, default)", 1000, `{"model":"test-model","messages":[{"role":"user","content":"hi"}]}`, prompt + 1000},
		{"max_tokens is used", 8192, `{"model":"test-model","max_tokens":50,"messages":[{"role":"user","content":"hi"}]}`, prompt + 50},
		{"max_tokens capped by model", 1000, `{"model":"test-model","max_tokens":99999,"messages":[{"role":"user","content":"hi"}]}`, prompt + 1000},
	}
	for _, tc := range cases {
		fl := &fakeLimiter{}
		do(newLimitedHandler(t, fake, limitedSetup{limiter: fl, acquire: allowUpstream, maxOut: tc.maxOut}), tc.body)
		if reserved, _ := fl.snapshot(); len(reserved) != 1 || reserved[0] != tc.want {
			t.Errorf("%s: reserved %v, want %d", tc.name, reserved, tc.want)
		}
	}
}

// Settlement covers every path (DESIGN.md §11.4).
func TestSettlementOnEveryPath(t *testing.T) {
	const maxTokens = 100
	prompt := promptEstimate(t, "hi")
	reserved := prompt + maxTokens
	unary := `{"model":"test-model","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`
	stream := `{"model":"test-model","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`

	unaryFake := func(resp *openai.ChatCompletionResponse, err error) *providertest.Fake {
		return &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return resp, err
		}}
	}
	busy := func(context.Context, string, string, int64) (router.Lease, time.Duration, error) {
		return nil, 0, ratelimit.ErrUpstreamBusy
	}

	cases := []struct {
		name    string
		p       provider.Provider
		body    string
		to      router.Timeouts
		acquire router.AcquireFunc
		status  int
		want    int64
	}{
		{"unary with usage", unaryFake(&openai.ChatCompletionResponse{Raw: []byte(`{}`), Usage: &openai.Usage{PromptTokens: 5, CompletionTokens: 2}}, nil),
			unary, router.Timeouts{}, allowUpstream, 200, 7},
		{"unary without usage keeps reservation", unaryFake(&openai.ChatCompletionResponse{Raw: []byte(`{}`)}, nil),
			unary, router.Timeouts{}, allowUpstream, 200, reserved},
		{"upstream error before generation: full refund", unaryFake(nil, &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}),
			unary, router.Timeouts{}, allowUpstream, 502, 0},
		{"upstream capacity exhausted: full refund, 503", unaryFake(nil, nil),
			unary, router.Timeouts{}, busy, 503, 0},
		{"TTFT timeout: keep prompt, refund max_tokens", streamFake(providertest.Step{Delay: time.Second, Chunk: providertest.ContentChunk("late")}),
			stream, router.Timeouts{TTFT: 30 * time.Millisecond, Total: 5 * time.Second}, allowUpstream, 504, prompt},
		{"stream with usage", streamFake(providertest.Step{Chunk: providertest.ContentChunk("a")}, providertest.Step{Chunk: providertest.UsageChunk(4, 1)}),
			stream, router.Timeouts{Total: 5 * time.Second}, allowUpstream, 200, 5},
		{"mid-stream upstream error without usage: prompt + chunks", streamFake(
			providertest.Step{Chunk: providertest.ContentChunk("a")}, providertest.Step{Chunk: providertest.ContentChunk("b")},
			providertest.Step{Err: &provider.UpstreamError{Kind: provider.KindConnection}}),
			stream, router.Timeouts{Total: 5 * time.Second}, allowUpstream, 200, prompt + 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl := &fakeLimiter{}
			rec := do(newLimitedHandler(t, tc.p, limitedSetup{limiter: fl, acquire: tc.acquire, to: tc.to}), tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status %d %s, want %d", rec.Code, rec.Body.String(), tc.status)
			}
			if _, settled := fl.snapshot(); len(settled) != 1 || settled[0] != tc.want {
				t.Fatalf("settled %v, want [%d]", settled, tc.want)
			}
		})
	}
}

// When the client disconnects the request context is already cancelled; settlement must still run.
func TestSettlementOnClientDisconnect(t *testing.T) {
	prompt := promptEstimate(t, "hi")
	cases := []struct {
		name      string
		steps     []providertest.Step
		readFirst bool
		check     func(settled int64) bool
		want      string
	}{
		{"before first chunk: keep prompt only",
			[]providertest.Step{{Delay: 5 * time.Second, Chunk: providertest.ContentChunk("never")}}, false,
			func(s int64) bool { return s == prompt }, "== prompt estimate"},
		{"mid-stream: prompt + forwarded chunks",
			append([]providertest.Step{{Chunk: providertest.ContentChunk("a")}}, repeat(providertest.Step{Delay: 20 * time.Millisecond, Chunk: providertest.ContentChunk("x")}, 500)...), true,
			func(s int64) bool { return s > prompt && s < prompt+100 }, "between prompt and the reservation"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl := &fakeLimiter{}
			ts := httptest.NewServer(newLimitedHandler(t, streamFake(tc.steps...), limitedSetup{limiter: fl, acquire: allowUpstream, to: router.Timeouts{Total: time.Minute}}))
			defer ts.Close()

			ctx, cancel := context.WithCancel(context.Background())
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"test-model","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`))
			go func() {
				if !tc.readFirst {
					time.Sleep(100 * time.Millisecond)
					cancel()
				}
			}()
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				if tc.readFirst {
					_, _ = bufio.NewReader(resp.Body).ReadString('\n')
					time.Sleep(60 * time.Millisecond) // forward a few more chunks
					cancel()
				}
				resp.Body.Close()
			}
			waitFor(t, func() bool { _, s := fl.snapshot(); return len(s) == 1 }, "settlement did not happen after the client disconnected")
			if _, s := fl.snapshot(); !tc.check(s[0]) {
				t.Fatalf("settled %d, want %s (prompt=%d)", s[0], tc.want, prompt)
			}
		})
	}
}

func repeat(s providertest.Step, n int) []providertest.Step {
	out := make([]providertest.Step, n)
	for i := range out {
		out[i] = s
	}
	return out
}

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
