// Package api implements the public OpenAI-compatible HTTP API.
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
	"github.com/Cloud-Eason/llm-gateway/internal/tokenize"
)

// Debug response headers. Phase 6 adds X-Gateway-Cache.
const (
	HeaderProvider      = "X-Gateway-Provider"       // provider that ultimately served the request
	HeaderUpstreamModel = "X-Gateway-Upstream-Model" // upstream model that ultimately served the request
	HeaderFallback      = "X-Gateway-Fallback"       // 1 when served by a non-primary target of the alias
	HeaderAttempts      = "X-Gateway-Attempts"       // record of each attempt and skip (key ids only)
)

// Options holds the API layer's dependencies and parameters.
type Options struct {
	// Authenticate is the auth middleware; it must put *auth.Principal into the context. Required:
	// there is no "auth disabled" mode; the handler rejects requests when there is no Principal in the context (fail closed).
	Authenticate func(http.Handler) http.Handler
	// Reserve, Estimator, and Executor are required too (rate limiting has no off mode).
	Reserve          ReserveFunc
	Estimator        *tokenize.Estimator
	DefaultMaxTokens int
	Router           *router.Router
	// Executor orchestrates upstream calls: capability matching, circuit breaking, key selection, upstream concurrency slots, retries, fallback.
	Executor *router.Executor
	// A nil Cache disables response caching; when non-nil, ReserveRequest is required (hit requests only charge RPM).
	Cache              *cache.Cache
	ReserveRequest     func(ctx context.Context, keyID string, lim ratelimit.Limits) ratelimit.Decision
	MaxBodyBytes       int64
	BodyReadTimeout    time.Duration
	StreamWriteTimeout time.Duration
	// When ExposeAttempts is true, X-Gateway-Attempts is returned in the response; it is always written to the access log regardless.
	ExposeAttempts bool
	// A nil Metrics uses an instance that is not exposed externally (convenient for tests).
	Metrics *observability.Metrics
	// Metering receives one usage event per request that reaches the cache or routing (DESIGN.md §17); nil disables it.
	Metering metering.Publisher
}

// NewHandler returns a handler with all /v1 routes mounted.
// It uses Go 1.22's standard-library ServeMux "METHOD /path/{param}" routing instead of chi/gin:
// the routing needs are simple, one less dependency is one less thing to explain and upgrade, and middleware composes fine as plain functions.
func NewHandler(opts Options) http.Handler {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = 10 << 20
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}
	if opts.Metering == nil {
		opts.Metering = metering.Nop{}
	}
	if opts.Authenticate == nil || opts.Reserve == nil || opts.Estimator == nil || opts.Executor == nil {
		panic("api: Authenticate, Reserve, Estimator and Executor are required")
	}
	if opts.Cache != nil && opts.ReserveRequest == nil {
		panic("api: ReserveRequest is required when Cache is set")
	}
	if opts.DefaultMaxTokens <= 0 {
		opts.DefaultMaxTokens = 4096
	}
	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", &ChatHandler{opts: opts})
	mux.Handle("GET /v1/models", modelsHandler(opts.Router))
	return opts.Metrics.TrackInflight(opts.Authenticate(mux))
}

func modelsHandler(rt *router.Router) http.Handler {
	created := time.Now().Unix()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := principalOrFail(w, r)
		if p == nil {
			return
		}
		// Only return aliases the current key is authorized for and that are currently available.
		list := openai.ModelList{Object: "list", Data: []openai.Model{}}
		for _, name := range rt.Models() {
			if p.CanUse(name) {
				list.Data = append(list.Data, openai.Model{ID: name, Object: "model", Created: created, OwnedBy: "llm-gateway"})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list)
	})
}

// principalOrFail fetches the auth result; if absent, the route wasn't wrapped in the auth middleware, so reject it as a server error.
func principalOrFail(w http.ResponseWriter, r *http.Request) *auth.Principal {
	p := auth.PrincipalFrom(r.Context())
	if p == nil {
		openai.WriteError(w, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Request was not authenticated"))
	}
	return p
}
