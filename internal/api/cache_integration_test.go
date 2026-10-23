//go:build integration

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/api"
	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/pricing"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/provider/providertest"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

// upstreamResp builds a complete upstream response (Raw consistent with the parsed fields).
func upstreamResp(content, finish, fingerprint string) *openai.ChatCompletionResponse {
	r := &openai.ChatCompletionResponse{ID: "up-1", Object: "chat.completion", Created: 1, Model: "up-model", SystemFingerprint: fingerprint,
		Choices: []openai.Choice{{Message: openai.Message{Role: "assistant", Content: json.RawMessage(`"` + content + `"`)}, FinishReason: finish}},
		Usage:   &openai.Usage{PromptTokens: 10, CompletionTokens: 20, TotalTokens: 30}}
	r.Raw, _ = json.Marshal(r)
	return r
}

type cacheFixture struct {
	t        *testing.T
	rdb      *redis.Client
	prefix   string
	h        http.Handler
	m        *observability.Metrics
	c        *cache.Cache
	limiter  *fakeLimiter
	rpmCalls atomic.Int64
	tenant   string
}

type fixtureOpts struct {
	primary, backup provider.Provider
	embedder        cache.Embedder
	semantic        cache.SemanticMode
	semanticLangs   []string
	metering        metering.Publisher
	timeouts        router.Timeouts
	tenant          string
}

func newCacheFixture(t *testing.T, o fixtureOpts) *cacheFixture {
	t.Helper()
	rdb, prefix := env.NewRedis(t)
	resp2 := redis.NewClient(&redis.Options{Addr: env.RedisAddr, Protocol: 2, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = resp2.Close() })
	m := observability.NewMetrics()
	opts := cache.Options{Store: cache.NewStore(rdb, prefix, time.Second), Versions: cache.NewVersions(rdb, prefix, time.Second, m),
		Metrics: m, EmbedTimeout: 100 * time.Millisecond, SemanticLanguages: o.semanticLangs}
	if o.embedder != nil {
		opts.Index, opts.Embedder = cache.NewIndex(resp2, prefix, 4, time.Second), o.embedder
	}
	c := cache.New(opts)
	t.Cleanup(c.Close)

	ps := []provider.Provider{o.primary}
	targets := []router.Target{{Provider: o.primary.Name(), Model: "up-model", Timeouts: o.timeouts,
		Price: pricing.Price{InputCacheMiss: 1, Output: 2}}}
	if o.backup != nil {
		ps = append(ps, o.backup)
		targets = append(targets, router.Target{Provider: o.backup.Name(), Model: "backup-model", Timeouts: o.timeouts})
	}
	reg, _ := provider.NewRegistry(ps...)
	rt, err := router.New([]router.Route{{Alias: "test-model", Targets: targets,
		Cache: cache.Policy{Enabled: true, TTL: time.Minute, ImplicitTemperatureZero: true, Semantic: o.semantic, SemanticThreshold: 0.9}}}, reg.Has)
	if err != nil {
		t.Fatal(err)
	}
	tenant := o.tenant
	if tenant == "" {
		tenant = "t1"
	}
	f := &cacheFixture{t: t, rdb: rdb, prefix: prefix, m: m, c: c, limiter: &fakeLimiter{}, tenant: tenant}
	f.h = api.NewHandler(withLimits(reg, api.Options{Router: rt, Metrics: m, Cache: c, Reserve: f.limiter.reserve, Metering: o.metering,
		ReserveRequest: func(context.Context, string, ratelimit.Limits) ratelimit.Decision {
			f.rpmCalls.Add(1)
			return ratelimit.Decision{Allowed: true, Requests: ratelimit.BucketState{Limit: 60, Remaining: 59}}
		},
		Authenticate: asPrincipal(&auth.Principal{KeyID: "k1", TenantID: tenant, AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 100000, SemanticCache: true})}))
	return f
}

const zeroBody = `{"model":"test-model","temperature":0,"messages":[{"role":"user","content":"hi"}]}`

func (f *cacheFixture) do(body string, header ...string) *httptest.ResponseRecorder {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

// waitKeys waits for async writes to finish: at least n keys of the given kind appear in the cache instance ("cache:" exact entries, "sc:" semantic documents).
// We can't wait by "resending until it hits": a probe request sent before the write completes would itself miss and write a new entry, changing the state under test.
func (f *cacheFixture) waitKeys(kind string, n int) {
	f.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		keys, _ := f.rdb.Keys(context.Background(), f.prefix+kind+"*").Result()
		if len(keys) >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("cache write never completed: %d %s keys", len(keys), kind)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func countingUnary(calls *atomic.Int64, resp func() *openai.ChatCompletionResponse, delay time.Duration) *providertest.Fake {
	return &providertest.Fake{ProviderName: "primary", ChatFunc: func(ctx context.Context, _ *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		calls.Add(1)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, provider.FromContext("primary", ctx, ctx.Err())
		}
		return resp(), nil
	}}
}

func TestExactCacheUnary(t *testing.T) {
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("hello", "stop", "fp1") }, 0)})

	first := f.do(zeroBody)
	if first.Code != 200 || first.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatalf("first: %d %v", first.Code, first.Header())
	}
	f.waitKeys("cache:", 1)
	hit := f.do(zeroBody)
	if hit.Header().Get(cache.HeaderCache) != "HIT-EXACT" {
		t.Fatalf("second request: %s", hit.Header().Get(cache.HeaderCache))
	}
	var a, b openai.ChatCompletionResponse
	_ = json.Unmarshal(first.Body.Bytes(), &a)
	_ = json.Unmarshal(hit.Body.Bytes(), &b)
	if calls.Load() != 1 || b.Choices[0].Message.Text() != "hello" || a.ID == b.ID || hit.Header().Get(api.HeaderProvider) != "primary" {
		t.Fatalf("calls=%d body=%s id=%s/%s", calls.Load(), hit.Body.String(), a.ID, b.ID)
	}
	if f.rpmCalls.Load() == 0 || len(f.limiter.reserved) != 1 {
		t.Fatalf("hits must only take RPM: rpm-only=%d full reservations=%v", f.rpmCalls.Load(), f.limiter.reserved)
	}
	if hit.Header().Get("x-ratelimit-limit-tokens") != "" || hit.Header().Get("x-ratelimit-limit-requests") != "60" {
		t.Fatalf("hit rate limit headers: %v", hit.Header())
	}
	if got := testutil.ToFloat64(f.m.CacheSavedCost.WithLabelValues("test-model")); got <= 0 {
		t.Fatalf("saved cost = %v", got)
	}

	// bypass: neither read nor write; temperature unset: cache not used
	if rec := f.do(zeroBody, cache.HeaderCache, "bypass"); rec.Header().Get(cache.HeaderCache) != "BYPASS" {
		t.Fatalf("bypass header: %v", rec.Header())
	}
	if rec := f.do(`{"model":"test-model","messages":[{"role":"user","content":"hi"}]}`); rec.Header().Get(cache.HeaderCache) != "BYPASS" {
		t.Fatal("temperature unset must not use the cache")
	}
	if rec := f.do(`{"model":"test-model","temperature":0.7,"messages":[{"role":"user","content":"hi"}]}`, cache.HeaderCache, "allow"); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatal("explicit allow must use the cache regardless of temperature")
	}
}

func TestNotCached(t *testing.T) {
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("x", "content_filter", "") }, 0)})
	f.do(zeroBody)
	time.Sleep(100 * time.Millisecond)
	if rec := f.do(zeroBody); rec.Header().Get(cache.HeaderCache) != "MISS" || calls.Load() != 2 {
		t.Fatal("content_filter responses must not be cached")
	}

	// fallback responses are not cached
	var bcalls atomic.Int64
	down := &providertest.Fake{ProviderName: "primary", ChatFunc: func(context.Context, *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
		return nil, &provider.UpstreamError{Provider: "primary", Kind: provider.KindTimeout}
	}}
	backup := countingUnary(&bcalls, func() *openai.ChatCompletionResponse { return upstreamResp("from backup", "stop", "") }, 0)
	backup.ProviderName = "backup"
	g := newCacheFixture(t, fixtureOpts{primary: down, backup: backup})
	for i := 0; i < 2; i++ {
		rec := g.do(zeroBody)
		if rec.Code != 200 || rec.Header().Get(api.HeaderFallback) != "1" || rec.Header().Get(cache.HeaderCache) != "MISS" {
			t.Fatalf("request %d: %d %v", i, rec.Code, rec.Header())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if bcalls.Load() != 2 {
		t.Fatalf("fallback responses must not be cached: backup calls = %d", bcalls.Load())
	}
}

func TestVersionMismatchIsAMiss(t *testing.T) {
	var calls atomic.Int64
	var fp atomic.Value
	fp.Store("fp1")
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse {
		return upstreamResp("v", "stop", fp.Load().(string))
	}, 0)})
	f.do(zeroBody)
	f.waitKeys("cache:", 1)
	if rec := f.do(zeroBody); rec.Header().Get(cache.HeaderCache) != "HIT-EXACT" {
		t.Fatal("no hit before the upgrade")
	}

	// upstream upgrade: once another request observes the new version, old entries no longer hit
	fp.Store("fp2")
	f.do(`{"model":"test-model","temperature":0,"messages":[{"role":"user","content":"other"}]}`)
	if rec := f.do(zeroBody); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatalf("entry of an older model version must be a miss, got %s", rec.Header().Get(cache.HeaderCache))
	}
	if got := testutil.ToFloat64(f.m.CacheLookups.WithLabelValues("exact", "version_mismatch")); got != 1 {
		t.Fatalf("version_mismatch = %v", got)
	}
}

func TestStreamMissThenReplay(t *testing.T) {
	var calls atomic.Int64
	fin := "stop"
	fake := &providertest.Fake{ProviderName: "primary", StreamFunc: func(ctx context.Context, _ *openai.ChatCompletionRequest) (provider.Stream, error) {
		calls.Add(1)
		return providertest.NewScriptedStream(ctx,
			providertest.Step{Chunk: &openai.ChatCompletionChunk{ID: "s", Model: "up-model", Choices: []openai.ChunkChoice{{Delta: openai.Delta{Role: "assistant"}}}}},
			providertest.Step{Chunk: providertest.ContentChunk("Hello, ")},
			providertest.Step{Chunk: providertest.ContentChunk("streaming world")},
			providertest.Step{Chunk: &openai.ChatCompletionChunk{ID: "s", Model: "up-model", Choices: []openai.ChunkChoice{{Delta: openai.Delta{}, FinishReason: &fin}}}},
			providertest.Step{Chunk: providertest.UsageChunk(5, 3)},
		), nil
	}}
	f := newCacheFixture(t, fixtureOpts{primary: fake, timeouts: router.Timeouts{Total: 5 * time.Second}})
	stream := `{"model":"test-model","temperature":0,"stream":true,"messages":[{"role":"user","content":"hi"}]}`
	if rec := f.do(stream); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatal("first stream must miss")
	}
	f.waitKeys("cache:", 1)

	for _, includeUsage := range []bool{false, true} {
		body := stream
		if includeUsage {
			body = strings.Replace(stream, `"stream":true`, `"stream":true,"stream_options":{"include_usage":true}`, 1)
		}
		rec := f.do(body)
		data := sseData(t, rec.Body.String())
		var text strings.Builder
		usage := 0
		for _, d := range data[:len(data)-1] {
			var c openai.ChatCompletionChunk
			_ = json.Unmarshal([]byte(d), &c)
			for _, ch := range c.Choices {
				text.WriteString(ch.Delta.Content)
			}
			if c.IsUsageOnly() {
				usage++
			}
		}
		if rec.Header().Get(cache.HeaderCache) != "HIT-EXACT" || data[len(data)-1] != "[DONE]" || text.String() != "Hello, streaming world" || (usage == 1) != includeUsage {
			t.Fatalf("include_usage=%v: header=%s text=%q usage chunks=%d", includeUsage, rec.Header().Get(cache.HeaderCache), text.String(), usage)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls = %d", calls.Load())
	}
}

func TestSingleflightCoalescesConcurrentMisses(t *testing.T) {
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("shared", "stop", "") }, 300*time.Millisecond),
		timeouts: router.Timeouts{TTFT: 2 * time.Second, Total: 5 * time.Second}})

	var wg sync.WaitGroup
	headers := make([]string, 6)
	for i := range headers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := zeroBody
			if i == 5 { // a streaming request waits for the non-streaming leader to finish, then replays
				body = strings.Replace(zeroBody, `"temperature":0`, `"temperature":0,"stream":true`, 1)
			}
			time.Sleep(time.Duration(i) * 20 * time.Millisecond)
			rec := f.do(body)
			headers[i] = rec.Header().Get(cache.HeaderCache)
		}(i)
	}
	wg.Wait()
	coalesced := 0
	for _, h := range headers {
		if h == "COALESCED" {
			coalesced++
		}
	}
	if calls.Load() != 1 || coalesced != 5 {
		t.Fatalf("upstream calls=%d headers=%v: want 1 call and 5 coalesced", calls.Load(), headers)
	}
	_, settled := f.limiter.snapshot()
	zero := 0
	for _, s := range settled {
		if s == 0 {
			zero++
		}
	}
	if zero != 5 {
		t.Fatalf("coalesced requests must settle 0 tokens: %v", settled)
	}
}

func TestLeaderDisconnectDoesNotFailWaiters(t *testing.T) {
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("ok", "stop", "") }, 300*time.Millisecond)})

	ctx, cancel := context.WithCancel(context.Background())
	leaderDone := make(chan int)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(zeroBody)).WithContext(ctx)
		rec := httptest.NewRecorder()
		f.h.ServeHTTP(rec, req)
		leaderDone <- rec.Code
	}()
	time.Sleep(50 * time.Millisecond)
	followerDone := make(chan *httptest.ResponseRecorder)
	go func() { followerDone <- f.do(zeroBody) }()
	time.Sleep(50 * time.Millisecond)
	cancel() // the leader's client disconnects

	<-leaderDone
	rec := <-followerDone
	if rec.Code != 200 || rec.Header().Get(cache.HeaderCache) != "COALESCED" || calls.Load() != 1 {
		t.Fatalf("follower: %d %s, calls=%d: the shared upstream call must survive the leader's disconnect", rec.Code, rec.Header().Get(cache.HeaderCache), calls.Load())
	}
}

// fakeEmbedder maps text to fixed vectors: paraphrases in the same group get nearly identical vectors.
type fakeEmbedder struct {
	vecs  map[string][]float32
	delay time.Duration
	calls atomic.Int64
}

func (e *fakeEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	e.calls.Add(1)
	select {
	case <-time.After(e.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	v, ok := e.vecs[text]
	if !ok {
		return nil, errors.New("unknown text")
	}
	return v, nil
}

func TestSemanticCache(t *testing.T) {
	emb := &fakeEmbedder{vecs: map[string][]float32{
		"北京到上海多远":  {1, 0, 0, 0},
		"上海离北京有多远": {0.99, 0.14, 0, 0}, // cosine similarity ≈ 0.99
		"北京到广州多远":  {0.7, 0.7, 0, 0},   // ≈ 0.71, below the threshold
	}}
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("about 1200 km", "stop", "") }, 0),
		embedder: emb, semantic: cache.SemanticOptIn})
	q := func(text string) string {
		return `{"model":"test-model","temperature":0,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"` + text + `"}]}`
	}
	f.do(q("北京到上海多远"))
	f.waitKeys("sc:", 1)
	if rec := f.do(q("上海离北京有多远")); rec.Header().Get(cache.HeaderCache) != "HIT-SEMANTIC" {
		t.Fatalf("paraphrase: %s, want HIT-SEMANTIC", rec.Header().Get(cache.HeaderCache))
	}
	if rec := f.do(q("北京到广州多远")); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatal("a different question below the threshold must miss")
	}
	other := `{"model":"test-model","temperature":0,"messages":[{"role":"system","content":"be verbose"},{"role":"user","content":"上海离北京有多远"}]}`
	if rec := f.do(other); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatal("a different system prompt must not share the semantic context")
	}
	if n := testutil.CollectAndCount(f.m.CacheSimilarity); n != 2 {
		t.Fatalf("similarity series (hit, miss) = %d", n)
	}

	// a different tenant, and an embedding timeout: neither hits
	g := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("x", "stop", "") }, 0),
		embedder: &fakeEmbedder{vecs: emb.vecs, delay: 300 * time.Millisecond}, semantic: cache.SemanticOn, tenant: "t2"})
	if rec := g.do(q("上海离北京有多远")); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatal("embedding timeout must skip the semantic cache")
	}
	if got := testutil.ToFloat64(g.m.CacheLookups.WithLabelValues("semantic", "skipped")); got != 1 {
		t.Fatalf("semantic skipped = %v", got)
	}
}

// Only languages in SemanticLanguages use the semantic cache (DESIGN.md §16.9): a Chinese or Spanish query gets no
// embedding and no semantic document, only the exact cache; English queries on the same alias still hit semantically.
func TestSemanticCacheLanguages(t *testing.T) {
	emb := &fakeEmbedder{vecs: map[string][]float32{
		"北京到上海多远":                                 {1, 0, 0, 0},
		"上海离北京有多远":                                {0.99, 0.14, 0, 0},
		"¿Qué distancia hay de Pekín a Shanghái?": {1, 0, 0, 0},
		"How far is Beijing from Shanghai?":       {0, 0, 1, 0},
		"How far is Shanghai from Beijing?":       {0, 0, 0.99, 0.14},
	}}
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("about 1200 km", "stop", "") }, 0),
		embedder: emb, semantic: cache.SemanticOn, semanticLangs: []string{cache.LangEN}})
	q := func(text string) string {
		return `{"model":"test-model","temperature":0,"messages":[{"role":"user","content":"` + text + `"}]}`
	}
	f.do(q("北京到上海多远"))
	f.waitKeys("cache:", 1)
	if rec := f.do(q("上海离北京有多远")); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatalf("Chinese paraphrase: %s, want MISS (semantic cache skipped)", rec.Header().Get(cache.HeaderCache))
	}
	if rec := f.do(q("北京到上海多远")); rec.Header().Get(cache.HeaderCache) != "HIT-EXACT" {
		t.Fatalf("Chinese repeat: %s, want HIT-EXACT (the exact cache still applies)", rec.Header().Get(cache.HeaderCache))
	}
	if rec := f.do(q("¿Qué distancia hay de Pekín a Shanghái?")); rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatalf("Spanish query: %s, want MISS (not an evaluated language)", rec.Header().Get(cache.HeaderCache))
	}
	if n := emb.calls.Load(); n != 0 {
		t.Fatalf("embedding calls for non-English queries = %d, want 0", n)
	}
	if got := testutil.ToFloat64(f.m.CacheLookups.WithLabelValues("semantic", "skipped_language")); got != 3 {
		t.Fatalf("semantic skipped_language = %v, want 3", got)
	}

	f.do(q("How far is Beijing from Shanghai?"))
	f.waitKeys("sc:", 1)
	if rec := f.do(q("How far is Shanghai from Beijing?")); rec.Header().Get(cache.HeaderCache) != "HIT-SEMANTIC" {
		t.Fatalf("English paraphrase: %s, want HIT-SEMANTIC", rec.Header().Get(cache.HeaderCache))
	}
	if keys, _ := f.rdb.Keys(context.Background(), f.prefix+"sc:*").Result(); len(keys) != 1 {
		t.Fatalf("semantic documents = %d, want 1 (only the English query is indexed)", len(keys))
	}
}

// Over the embedding in-flight cap, a lookup skips the semantic cache at once (DESIGN.md §16.11) and is counted as skipped_busy.
func TestSemanticCacheSkipsWhenEmbeddingBusy(t *testing.T) {
	emb := &fakeEmbedder{vecs: map[string][]float32{
		"How far is Beijing from Shanghai?": {0, 0, 1, 0},
		"How far is Shanghai from Beijing?": {0, 0, 0.99, 0.14},
	}, delay: 80 * time.Millisecond}
	var calls atomic.Int64
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("about 1200 km", "stop", "") }, 0),
		embedder: cache.LimitEmbedder(emb, 1), semantic: cache.SemanticOn})
	q := func(text string) string {
		return `{"model":"test-model","temperature":0,"messages":[{"role":"user","content":"` + text + `"}]}`
	}
	first := make(chan struct{})
	go func() {
		defer close(first)
		f.do(q("How far is Beijing from Shanghai?"))
	}()
	time.Sleep(20 * time.Millisecond) // the first lookup holds the only slot for 80ms
	start := time.Now()
	if rec := f.do(q("How far is Shanghai from Beijing?")); rec.Code != 200 || rec.Header().Get(cache.HeaderCache) != "MISS" {
		t.Fatalf("second lookup: %d %s, want 200 MISS", rec.Code, rec.Header().Get(cache.HeaderCache))
	}
	if d := time.Since(start); d > 60*time.Millisecond {
		t.Errorf("the busy lookup took %s: it must not wait for the embedding service", d)
	}
	<-first
	if got := testutil.ToFloat64(f.m.CacheLookups.WithLabelValues("semantic", "skipped_busy")); got != 1 {
		t.Fatalf("semantic skipped_busy = %v, want 1", got)
	}
}

// A cache hit is metered with no upstream tokens and the cost it saved; the miss before it is metered as usual (§17.1, §17.2).
func TestCacheHitIsMetered(t *testing.T) {
	var calls atomic.Int64
	pub := &recordingPublisher{}
	f := newCacheFixture(t, fixtureOpts{primary: countingUnary(&calls, func() *openai.ChatCompletionResponse { return upstreamResp("ok", "stop", "") }, 0),
		metering: pub})
	f.do(zeroBody)
	f.waitKeys("cache:", 1)
	if rec := f.do(zeroBody); rec.Header().Get(cache.HeaderCache) != "HIT-EXACT" {
		t.Fatalf("second request: %s, want HIT-EXACT", rec.Header().Get(cache.HeaderCache))
	}
	events := pub.all()
	if len(events) != 2 {
		t.Fatalf("%d events, want 2", len(events))
	}
	miss, hit := events[0], events[1]
	// 10 prompt × 1 + 20 completion × 2 = 50 per million tokens at the primary target's price
	if miss.Cache != "" || miss.Usage.Prompt != 10 || math.Abs(miss.CostUSD-0.00005) > 1e-15 {
		t.Fatalf("miss event %+v", miss)
	}
	if hit.Cache != metering.CacheExact || hit.Usage.Source != metering.UsageNone || hit.CostUSD != 0 || math.Abs(hit.CostSavedUSD-0.00005) > 1e-15 ||
		len(hit.Attempts) != 0 || hit.Provider == "" {
		t.Fatalf("hit event %+v", hit)
	}
}
