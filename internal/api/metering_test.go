package api_test

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/providertest"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []metering.Event
}

func (p *recordingPublisher) Publish(e metering.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
}

func (p *recordingPublisher) Close(context.Context) error { return nil }

func (p *recordingPublisher) all() []metering.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]metering.Event(nil), p.events...)
}

var testPrice = pricing.Price{InputCacheHit: 0.07, InputCacheMiss: 0.28, Output: 1.1}

const (
	meterTenant = "0b8f2f5e-5c55-4a39-9c3c-2f1c3e0d9a01"
	meterKey    = "6a1c7d84-0f7e-4f5e-8a3b-9b2d4c6e8f10"
)

func newMeteredHandler(t *testing.T, p provider.Provider, to router.Timeouts, fl *fakeLimiter, pub metering.Publisher, m *observability.Metrics,
	principal *auth.Principal) http.Handler {
	t.Helper()
	reg, _ := provider.NewRegistry(p)
	rt, err := router.New([]router.Route{{Alias: "test-model",
		Targets: []router.Target{{Provider: p.Name(), Model: "up-model", Timeouts: to, Price: testPrice}}}}, reg.Has)
	if err != nil {
		t.Fatal(err)
	}
	if principal == nil {
		principal = &auth.Principal{KeyID: meterKey, TenantID: meterTenant, TenantName: "acme", AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000}
	}
	return api.NewHandler(withLimits(reg, api.Options{Router: rt, Authenticate: asPrincipal(principal),
		Reserve: fl.reserve, DefaultMaxTokens: 4096, Metering: pub, Metrics: m, StreamWriteTimeout: 5 * time.Second}))
}

// Every request that reaches routing produces exactly one event; its usage is what the user was charged (§17.1, §17.2).
func TestUsageEventPerOutcome(t *testing.T) {
	prompt := int(promptEstimate(t, "hi"))
	unary := `{"model":"test-model","max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`
	stream := `{"model":"test-model","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`
	upstreamErr := func(code int) error {
		kind := provider.KindServer
		if code < 500 {
			kind = provider.KindBadRequest
		}
		return &provider.UpstreamError{Kind: kind, StatusCode: code}
	}
	// sequence answers the n-th call with errs[n] (nil: success with usage 5/2, 3 of them cached).
	sequence := func(errs ...error) *providertest.Fake {
		var n atomic.Int64
		return &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			i := int(n.Add(1)) - 1
			if i < len(errs) && errs[i] != nil {
				return nil, errs[i]
			}
			return &openai.ChatCompletionResponse{Raw: []byte(`{}`), Usage: &openai.Usage{PromptTokens: 5, CompletionTokens: 2, PromptCacheHitTokens: 3}}, nil
		}}
	}
	type attempt struct {
		outcome    string
		prompt     int
		completion int
	}
	cases := []struct {
		name     string
		p        provider.Provider
		body     string
		status   int
		served   bool
		usage    metering.Usage
		attempts []attempt
	}{
		{"success", sequence(), unary, 200, true,
			metering.Usage{Prompt: 5, CachedPrompt: 3, Completion: 2, Source: metering.UsageReported}, []attempt{{"ok", 5, 2}}},
		{"retry then success: the failed attempt may still have been billed", sequence(upstreamErr(502)), unary, 200, true,
			metering.Usage{Prompt: 5, CachedPrompt: 3, Completion: 2, Source: metering.UsageReported}, []attempt{{"502", prompt, 0}, {"ok", 5, 2}}},
		{"every attempt fails: the user is not charged, the upstream ledger keeps the estimates", sequence(upstreamErr(500), upstreamErr(500)), unary, 502, false,
			metering.Usage{Source: metering.UsageNone}, []attempt{{"500", prompt, 0}, {"500", prompt, 0}}},
		{"upstream 4xx: rejected before processing, nothing billed", sequence(upstreamErr(400)), unary, 400, false,
			metering.Usage{Source: metering.UsageNone}, []attempt{{"400", 0, 0}}},
		{"mid-stream failure: prompt estimate plus forwarded chunks, recorded as partial", streamFake(
			providertest.Step{Chunk: providertest.ContentChunk("a")}, providertest.Step{Chunk: providertest.ContentChunk("b")},
			providertest.Step{Err: &provider.UpstreamError{Kind: provider.KindConnection}}), stream, 200, true,
			metering.Usage{Prompt: prompt, Completion: 2, Source: metering.UsageEstimated}, []attempt{{"partial", prompt, 2}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fl, pub, m := &fakeLimiter{}, &recordingPublisher{}, observability.NewMetrics()
			rec := do(newMeteredHandler(t, tc.p, router.Timeouts{Total: 5 * time.Second}, fl, pub, m, nil), tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status %d %s, want %d", rec.Code, rec.Body.String(), tc.status)
			}
			events := pub.all()
			if len(events) != 1 {
				t.Fatalf("%d events, want 1", len(events))
			}
			e := events[0]
			if err := e.Validate(); err != nil {
				t.Fatalf("invalid event: %v", err)
			}
			if e.Usage != tc.usage {
				t.Fatalf("usage %+v, want %+v", e.Usage, tc.usage)
			}
			// The ledger and the quota charge agree (§17.9 follow-up relies on it).
			if _, settled := fl.snapshot(); len(settled) != 1 || int64(e.Usage.Prompt+e.Usage.Completion) != settled[0] {
				t.Fatalf("event tokens %d, settled %v", e.Usage.Prompt+e.Usage.Completion, settled)
			}
			if (e.Provider == "fake") != tc.served || e.TenantID != meterTenant || e.APIKeyID != meterKey || e.Model != "test-model" {
				t.Fatalf("event %+v", e)
			}
			if e.Price.Output != testPrice.Output {
				t.Fatalf("price snapshot %+v: a failed request is priced at the target that was tried", e.Price)
			}
			if want := metering.Cost(e.Usage, e.Price); math.Abs(e.CostUSD-want) > 1e-15 {
				t.Fatalf("cost %v, want %v", e.CostUSD, want)
			}
			if got := testutil.ToFloat64(m.CostUSD.WithLabelValues("test-model", "acme")); math.Abs(got-e.CostUSD) > 1e-15 {
				t.Fatalf("llm_cost_usd_total = %v, want %v", got, e.CostUSD)
			}
			if len(e.Attempts) != len(tc.attempts) {
				t.Fatalf("attempts %+v, want %+v", e.Attempts, tc.attempts)
			}
			for i, a := range tc.attempts {
				got := e.Attempts[i]
				if got.Outcome != a.outcome || got.Usage.Prompt != a.prompt || got.Usage.Completion != a.completion || got.KeyID != "k0" || got.UpstreamModel != "up-model" ||
					math.Abs(got.EstCostUSD-metering.Cost(got.Usage, got.Price)) > 1e-15 {
					t.Fatalf("attempt %d: %+v, want %+v", i, got, a)
				}
			}
		})
	}
}

// Requests rejected before the cache lookup or routing consume no upstream tokens and are not metered (§17.1).
func TestRejectedRequestsAreNotMetered(t *testing.T) {
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		return &openai.ChatCompletionResponse{Raw: []byte(`{}`)}, nil
	}}
	pub := &recordingPublisher{}
	forbidden := &auth.Principal{KeyID: meterKey, TenantID: meterTenant, AllowedModels: []string{"other-model"}, RPMLimit: 60, TPMLimit: 100000}
	if rec := do(newMeteredHandler(t, fake, router.Timeouts{}, &fakeLimiter{}, pub, nil, forbidden), unaryBody); rec.Code != http.StatusForbidden {
		t.Fatalf("status %d, want 403", rec.Code)
	}
	limited := &fakeLimiter{decide: func(int64) ratelimit.Decision {
		return ratelimit.Decision{Allowed: false, Dimension: ratelimit.DimRPM, RetryAfter: time.Second}
	}}
	if rec := do(newMeteredHandler(t, fake, router.Timeouts{}, limited, pub, nil, nil), unaryBody); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", rec.Code)
	}
	if rec := do(newMeteredHandler(t, fake, router.Timeouts{}, &fakeLimiter{}, pub, nil, nil), `{"model":"test-model"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", rec.Code)
	}
	if n := len(pub.all()); n != 0 {
		t.Fatalf("%d events for rejected requests, want 0", n)
	}
}

// The request id comes from the client and may repeat; the event id must not (§17.2).
func TestEventIDsDoNotFollowRequestIDs(t *testing.T) {
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		return &openai.ChatCompletionResponse{Raw: []byte(`{}`), Usage: &openai.Usage{PromptTokens: 1, CompletionTokens: 1}}, nil
	}}
	pub := &recordingPublisher{}
	h := newMeteredHandler(t, fake, router.Timeouts{}, &fakeLimiter{}, pub, nil, nil)
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(unaryBody))
		req = req.WithContext(observability.WithRequestID(req.Context(), "fixed-id-from-an-sdk"))
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	events := pub.all()
	if len(events) != 2 || events[0].RequestID != "fixed-id-from-an-sdk" || events[1].RequestID != "fixed-id-from-an-sdk" ||
		events[0].EventID == events[1].EventID {
		t.Fatalf("events %+v: same request id, distinct event ids expected", events)
	}
}
