// Package mockllm is an OpenAI-compatible mock upstream for development, load testing and fault injection, without spending real money.
//
// Features: configurable latency/jitter, first-token latency, chunk interval and output token count,
// plus probabilistic injection of 500s, 429s and hangs (no response until the client disconnects).
// The config can be partially updated at runtime via PUT /mock/config, so fault-injection tests can "cause failures" midway.
package mockllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Duration is represented in JSON as a string such as "200ms".
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		v, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		*d = Duration(v)
		return nil
	}
	var n int64
	if err := json.Unmarshal(b, &n); err != nil {
		return fmt.Errorf(`duration must be a string like "200ms": %w`, err)
	}
	*d = Duration(n)
	return nil
}

// Config is the mock's behavior configuration.
type Config struct {
	Latency          Duration `json:"latency"`        // base latency of non-streaming responses
	Jitter           Duration `json:"jitter"`         // extra uniformly random latency in [0, jitter)
	TTFT             Duration `json:"ttft"`           // streaming first-token latency
	ChunkInterval    Duration `json:"chunk_interval"` // streaming chunk interval
	CompletionTokens int      `json:"completion_tokens"`
	ErrorRate        float64  `json:"error_rate"`      // fraction of requests returning 500
	RateLimitRate    float64  `json:"rate_limit_rate"` // fraction of requests returning 429
	HangRate         float64  `json:"hang_rate"`       // fraction of requests that hang until the client disconnects (simulates timeouts)
	// Inject key-level errors by upstream key (Bearer token), to verify the gateway's key switching and cooldown.
	RateLimitKeys []string `json:"rate_limit_keys,omitempty"` // these keys always return 429
	AuthFailKeys  []string `json:"auth_fail_keys,omitempty"`  // these keys always return 401
}

func (c Config) Validate() error {
	var errs []error
	for name, v := range map[string]float64{"error_rate": c.ErrorRate, "rate_limit_rate": c.RateLimitRate, "hang_rate": c.HangRate} {
		if v < 0 || v > 1 {
			errs = append(errs, fmt.Errorf("%s must be within [0,1], got %v", name, v))
		}
	}
	if c.ErrorRate+c.RateLimitRate+c.HangRate > 1 {
		errs = append(errs, errors.New("error_rate + rate_limit_rate + hang_rate must be <= 1"))
	}
	if c.CompletionTokens < 1 {
		errs = append(errs, errors.New("completion_tokens must be >= 1"))
	}
	if c.Latency < 0 || c.Jitter < 0 || c.TTFT < 0 || c.ChunkInterval < 0 {
		errs = append(errs, errors.New("durations must be >= 0"))
	}
	return errors.Join(errs...)
}

// Stats is a snapshot of the mock's counters; tests use it to verify gateway behavior (e.g. that the upstream really is canceled after a client disconnect).
type Stats struct {
	Requests       int64            `json:"requests"`
	Streams        int64            `json:"streams"`
	Canceled       int64            `json:"canceled"`
	InjectedErrors int64            `json:"injected_errors"`
	ByKey          map[string]int64 `json:"by_key"` // request count per upstream key
}

// Server is the mock upstream's http.Handler.
type Server struct {
	cfg            atomic.Pointer[Config]
	requests       atomic.Int64
	streams        atomic.Int64
	canceled       atomic.Int64
	injectedErrors atomic.Int64
	byKey          sync.Map // key -> *atomic.Int64
	mux            *http.ServeMux
}

func New(cfg Config) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Server{mux: http.NewServeMux()}
	s.cfg.Store(&cfg)
	s.mux.HandleFunc("POST /v1/chat/completions", s.chat)
	s.mux.HandleFunc("GET /v1/models", s.models)
	s.mux.HandleFunc("GET /mock/config", s.getConfig)
	s.mux.HandleFunc("PUT /mock/config", s.putConfig)
	s.mux.HandleFunc("GET /mock/stats", s.getStats)
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) Config() Config { return *s.cfg.Load() }

func (s *Server) SetConfig(c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	s.cfg.Store(&c)
	return nil
}

func (s *Server) Stats() Stats {
	byKey := map[string]int64{}
	s.byKey.Range(func(k, v any) bool {
		byKey[k.(string)] = v.(*atomic.Int64).Load()
		return true
	})
	return Stats{
		Requests:       s.requests.Load(),
		Streams:        s.streams.Load(),
		Canceled:       s.canceled.Load(),
		InjectedErrors: s.injectedErrors.Load(),
		ByKey:          byKey,
	}
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	cfg := s.cfg.Load()

	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		writeError(w, http.StatusUnauthorized, openai.ErrTypeAuthentication, "invalid_api_key", "missing bearer token")
		return
	}
	counter, _ := s.byKey.LoadOrStore(key, new(atomic.Int64))
	counter.(*atomic.Int64).Add(1)
	if slices.Contains(cfg.AuthFailKeys, key) {
		writeError(w, http.StatusUnauthorized, openai.ErrTypeAuthentication, "invalid_api_key", "injected: key rejected")
		return
	}
	if slices.Contains(cfg.RateLimitKeys, key) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, openai.ErrTypeRateLimit, "rate_limit_exceeded", "injected: key rate limited")
		return
	}
	var req openai.ChatCompletionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_json", err.Error())
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_messages", "messages must not be empty")
		return
	}

	switch roll := rand.Float64(); {
	case roll < cfg.ErrorRate:
		s.injectedErrors.Add(1)
		writeError(w, http.StatusInternalServerError, openai.ErrTypeAPI, "mock_injected_error", "injected upstream failure")
		return
	case roll < cfg.ErrorRate+cfg.RateLimitRate:
		s.injectedErrors.Add(1)
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, openai.ErrTypeRateLimit, "rate_limit_exceeded", "injected rate limit")
		return
	case roll < cfg.ErrorRate+cfg.RateLimitRate+cfg.HangRate:
		s.injectedErrors.Add(1)
		<-r.Context().Done()
		s.canceled.Add(1)
		return
	}

	n, finish := cfg.CompletionTokens, "stop"
	if limit := maxTokens(&req); limit > 0 && limit < n {
		n, finish = limit, "length"
	}
	usage := openai.Usage{PromptTokens: estimatePromptTokens(req.Messages), CompletionTokens: n}
	usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens

	if req.Stream {
		s.streams.Add(1)
		s.stream(w, r, cfg, &req, usage, finish)
		return
	}

	delay := time.Duration(cfg.Latency)
	if j := time.Duration(cfg.Jitter); j > 0 {
		delay += time.Duration(rand.Int64N(int64(j)))
	}
	if !sleep(r.Context(), delay) {
		s.canceled.Add(1)
		return
	}
	content, _ := json.Marshal(generateText(n))
	writeJSON(w, http.StatusOK, openai.ChatCompletionResponse{
		ID:      newID(),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []openai.Choice{{
			Index:        0,
			Message:      openai.Message{Role: "assistant", Content: content},
			FinishReason: finish,
		}},
		Usage: &usage,
	})
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request, cfg *Config, req *openai.ChatCompletionRequest, usage openai.Usage, finish string) {
	ctx := r.Context()
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush() // send the headers first, mimicking a real upstream that returns 200 immediately and emits tokens later

	id, created := newID(), time.Now().Unix()
	emit := func(c openai.ChatCompletionChunk) bool {
		c.ID, c.Object, c.Created, c.Model = id, "chat.completion.chunk", created, req.Model
		b, err := json.Marshal(c)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
			return false
		}
		return rc.Flush() == nil && ctx.Err() == nil
	}
	abort := func() { s.canceled.Add(1) }

	// Chunks are paced against absolute deadlines from the start, so timer overshoot does not accumulate over a long
	// stream: the total stays TTFT + (tokens-1) x interval plus one overshoot, a constant reference for load tests.
	start := time.Now()
	if !sleep(ctx, time.Until(start.Add(time.Duration(cfg.TTFT)))) {
		abort()
		return
	}
	if !emit(openai.ChatCompletionChunk{Choices: []openai.ChunkChoice{{Delta: openai.Delta{Role: "assistant"}}}}) {
		abort()
		return
	}
	for i := 0; i < usage.CompletionTokens; i++ {
		if i > 0 && !sleep(ctx, time.Until(start.Add(time.Duration(cfg.TTFT)+time.Duration(i)*time.Duration(cfg.ChunkInterval)))) {
			abort()
			return
		}
		if !emit(openai.ChatCompletionChunk{Choices: []openai.ChunkChoice{{Delta: openai.Delta{Content: word(i)}}}}) {
			abort()
			return
		}
	}
	if !emit(openai.ChatCompletionChunk{Choices: []openai.ChunkChoice{{Delta: openai.Delta{}, FinishReason: &finish}}}) {
		abort()
		return
	}
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		u := usage
		if !emit(openai.ChatCompletionChunk{Choices: []openai.ChunkChoice{}, Usage: &u}) {
			abort()
			return
		}
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
}

func (s *Server) models(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, openai.ModelList{Object: "list", Data: []openai.Model{
		{ID: "mock-1", Object: "model", Created: time.Now().Unix(), OwnedBy: "mockllm"},
	}})
}

func (s *Server) getConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Config())
}

// putConfig supports partial updates: only fields present in the request body are changed.
func (s *Server) putConfig(w http.ResponseWriter, r *http.Request) {
	next := s.Config()
	if err := json.NewDecoder(r.Body).Decode(&next); err != nil {
		writeError(w, http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_json", err.Error())
		return
	}
	if err := s.SetConfig(next); err != nil {
		writeError(w, http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_config", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, next)
}

func (s *Server) getStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Stats())
}

// ---- helpers ----

var vocabulary = strings.Fields("the gateway streams tokens from a mock upstream so that load tests never spend real money")

func word(i int) string { return vocabulary[i%len(vocabulary)] + " " }

func generateText(n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		b.WriteString(word(i))
	}
	return strings.TrimSpace(b.String())
}

func maxTokens(req *openai.ChatCompletionRequest) int {
	if req.MaxCompletionTokens != nil {
		return *req.MaxCompletionTokens
	}
	if req.MaxTokens != nil {
		return *req.MaxTokens
	}
	return 0
}

// estimatePromptTokens is a rough estimate (about 4 characters per token); the mock does not need precision.
func estimatePromptTokens(msgs []openai.Message) int {
	n := 3
	for _, m := range msgs {
		n += 4 + (len(m.Text())+3)/4
	}
	return n
}

func newID() string { return fmt.Sprintf("chatcmpl-mock-%016x", rand.Uint64()) }

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, typ, code, msg string) {
	openai.WriteError(w, openai.NewHTTPError(status, typ, code, msg))
}
