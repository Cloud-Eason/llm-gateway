package api_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/providertest"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// histSum returns the sample count and sum of a histogram (filtered by labels).
func histSum(t *testing.T, m *observability.Metrics, name string, labels map[string]string) (count uint64, sum float64) {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
	metrics:
		for _, mt := range mf.GetMetric() {
			for _, lp := range mt.GetLabel() {
				if v, ok := labels[lp.GetName()]; ok && v != lp.GetValue() {
					continue metrics
				}
			}
			count += mt.GetHistogram().GetSampleCount()
			sum += mt.GetHistogram().GetSampleSum()
		}
	}
	return count, sum
}

// Slow upstream, retry after failure, queueing for an upstream slot: none of these may count as gateway processing time.
func TestProcessingExcludesUpstreamAndResilienceWaits(t *testing.T) {
	calls := 0
	fake := &providertest.Fake{ProviderName: "fake", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		calls++
		time.Sleep(150 * time.Millisecond) // upstream time
		if calls == 1 {
			return nil, &provider.UpstreamError{Kind: provider.KindServer, StatusCode: 500}
		}
		return &openai.ChatCompletionResponse{Raw: json.RawMessage(`{}`)}, nil
	}}
	queued := func(context.Context, string, string, int64) (router.Lease, time.Duration, error) {
		time.Sleep(100 * time.Millisecond) // simulate queueing for an upstream slot
		return noopSettler{}, 100 * time.Millisecond, nil
	}
	reg, _ := provider.NewRegistry(fake)
	rt, _ := router.New([]router.Route{{Alias: "test-model", Targets: []router.Target{{Provider: "fake", Model: "up"}}}}, reg.Has)
	m := observability.NewMetrics()
	h := api.NewHandler(withLimits(reg, api.Options{Router: rt, Metrics: m, Executor: testExecutor(reg, queued),
		Authenticate: asPrincipal(&auth.Principal{AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000})}))

	if rec := do(h, unaryBody); rec.Code != 200 {
		t.Fatalf("status %d", rec.Code)
	}
	_, total := histSum(t, m, "llm_request_duration_seconds", nil)
	_, processing := histSum(t, m, "gateway_processing_seconds", map[string]string{"model": "test-model"})
	queueN, queue := histSum(t, m, "gateway_resilience_wait_seconds", map[string]string{"kind": "upstream_queue"})
	backoffN, _ := histSum(t, m, "gateway_resilience_wait_seconds", map[string]string{"kind": "retry_backoff"})
	t.Logf("total=%.3fs processing=%.4fs queue=%.3fs", total, processing, queue)
	if total < 0.5 {
		t.Fatalf("total %.3fs: expected two 150ms upstream calls and two 100ms queue waits", total)
	}
	if processing > 0.05 {
		t.Fatalf("processing %.4fs includes upstream or resilience time", processing)
	}
	if queueN != 1 || queue < 0.2 {
		t.Fatalf("upstream_queue: %d samples, %.3fs; want one sample summing both attempts' waits (~0.2s)", queueN, queue)
	}
	if backoffN != 1 {
		t.Fatalf("retry_backoff samples = %d, want 1", backoffN)
	}
	if got := testutil.ToFloat64(m.Recovered.WithLabelValues("test-model", "retry")); got != 1 {
		t.Fatalf("recovered{retry} = %v, want 1", got)
	}
}

func TestFirstContentTokenSkipsRoleAndReasoning(t *testing.T) {
	role := &openai.ChatCompletionChunk{ID: "c", Choices: []openai.ChunkChoice{{Delta: openai.Delta{Role: "assistant"}}}}
	reasoning := &openai.ChatCompletionChunk{ID: "c", Choices: []openai.ChunkChoice{{Delta: openai.Delta{ReasoningContent: "thinking"}}}}
	fake := streamFake(
		providertest.Step{Chunk: role},
		providertest.Step{Delay: 60 * time.Millisecond, Chunk: reasoning},
		providertest.Step{Delay: 60 * time.Millisecond, Chunk: reasoning},
		providertest.Step{Delay: 60 * time.Millisecond, Chunk: providertest.ContentChunk("answer")},
	)
	m := observability.NewMetrics()
	h := newHandlerWithMetrics(t, fake, router.Timeouts{Total: 5 * time.Second}, m)
	if rec := do(h, streamBody); rec.Code != 200 {
		t.Fatalf("status %d", rec.Code)
	}
	_, ttft := histSum(t, m, "llm_time_to_first_token_seconds", nil)
	n, first := histSum(t, m, "llm_time_to_first_content_token_seconds", nil)
	if n != 1 || first < ttft+0.15 {
		t.Fatalf("first content %.3fs vs TTFT %.3fs: the role and two reasoning chunks (~180ms) must not count", first, ttft)
	}
	if got := testutil.CollectAndCount(m.Recovered); got != 0 {
		t.Fatalf("a request without failures must not be counted as recovered")
	}
}
