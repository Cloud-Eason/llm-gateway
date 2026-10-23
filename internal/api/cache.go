package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/auth"
	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// Values of the X-Gateway-Cache response header.
const (
	cacheHitExact    = "HIT-EXACT"
	cacheHitSemantic = "HIT-SEMANTIC"
	cacheMiss        = "MISS"
	cacheBypass      = "BYPASS"
	cacheCoalesced   = "COALESCED" // served by an identical in-flight request (singleflight); upstream was not called
)

// cacheCtx is a request's cache context; nil when the request is not eligible for caching.
type cacheCtx struct {
	lookup  cache.Lookup
	primary router.Target
	vec     []float32 // embedding computed for the semantic lookup, reused on write
	hit     *cache.Hit
}

// lookupCache checks cache eligibility and performs the lookup (DESIGN.md §16.1, §16.5). The cache only serves an alias's primary target;
// the cache key is based on the request actually sent to the primary target (target default params injected, drop_params removed).
func (h *ChatHandler) lookupCache(r *http.Request, w http.ResponseWriter, req *openai.ChatCompletionRequest,
	route router.Route, p *auth.Principal) *cacheCtx {

	c := h.opts.Cache
	if c == nil {
		return nil
	}
	dec := cache.Decide(route.Cache, cache.ParseMode(r.Header.Get(cache.HeaderCache)), req, p.SemanticCache)
	if !dec.Read && !dec.Write {
		w.Header().Set(cache.HeaderCache, cacheBypass)
		return nil
	}
	primary := route.Targets[0]
	effective, err := req.WithModel(primary.Model).WithDefaults(primary.Params)
	if err != nil {
		return nil
	}
	mat, err := cache.Compute(p.TenantID, route.Alias, primary.ID(), effective.WithoutParams(primary.DropParams))
	if err != nil {
		return nil
	}
	cc := &cacheCtx{primary: primary, lookup: cache.Lookup{Material: mat, Decision: dec, Tenant: p.TenantID,
		Alias: route.Alias, Target: primary.ID(), TTL: route.Cache.TTL, Threshold: route.Cache.SemanticThreshold}}
	cc.hit, cc.vec = c.Get(r.Context(), cc.lookup)
	if cc.hit == nil {
		w.Header().Set(cache.HeaderCache, cacheMiss)
	}
	return cc
}

// serveHit replays a hit: only RPM is charged (no upstream tokens were spent, so no TPM or quota charge).
// It reports whether the hit was served (false when RPM rejected it; such requests are not metered, §17.1).
func (h *ChatHandler) serveHit(w http.ResponseWriter, r *http.Request, req *openai.ChatCompletionRequest,
	p *auth.Principal, cc *cacheCtx, start time.Time, rec *observability.ChatRecord) bool {

	d := h.opts.ReserveRequest(r.Context(), p.KeyID, limitsOf(p))
	d.WriteHeaders(w.Header())
	if !d.Allowed {
		e := rateLimitError(d, 0, 0)
		openai.WriteError(w, e)
		rec.Status = e.Status
		return false
	}
	hit := cc.hit
	hdr := w.Header()
	hdr.Set(cache.HeaderCache, map[string]string{cache.LayerExact: cacheHitExact, cache.LayerSemantic: cacheHitSemantic}[hit.Layer])
	hdr.Set(HeaderProvider, hit.Entry.Provider)
	hdr.Set(HeaderUpstreamModel, hit.Entry.Model)
	rec.Provider, rec.CacheHit = hit.Entry.Provider, hit.Layer
	h.recordSaved(rec.Model, cc.primary, hit.Resp)

	log := observability.LoggerFrom(r.Context()).With(slog.String("model", req.Model), slog.String("cache", hit.Layer))
	if req.Stream {
		res := h.writeReplay(w, log, hit.Resp, req.StreamOptions != nil && req.StreamOptions.IncludeUsage, start)
		rec.Status, rec.TTFT, rec.FirstContent = res.status, res.ttft, res.firstContent
		return true
	}
	rec.Status = h.writeCachedJSON(w, log, hit.Resp)
	return true
}

// recordSaved records the tokens and cost saved by a hit (or coalesced) request, using the original response's usage and the primary target's prices.
func (h *ChatHandler) recordSaved(model string, primary router.Target, resp *openai.ChatCompletionResponse) {
	if resp == nil || resp.Usage == nil {
		return
	}
	m := h.opts.Metrics
	m.CacheSavedTokens.WithLabelValues(model, "prompt").Add(float64(resp.Usage.PromptTokens))
	m.CacheSavedTokens.WithLabelValues(model, "completion").Add(float64(resp.Usage.CompletionTokens))
	if !primary.Price.Zero() {
		m.CacheSavedCost.WithLabelValues(model).Add(primary.Price.Cost(resp.Usage))
	}
}

func newCompletionID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "chatcmpl-" + hex.EncodeToString(b[:])
}

// writeCachedJSON writes a non-streaming cached response with a fresh id and created.
func (h *ChatHandler) writeCachedJSON(w http.ResponseWriter, log *slog.Logger, resp *openai.ChatCompletionResponse) int {
	raw, err := cache.Rewrite(resp.Raw, newCompletionID(), time.Now().Unix())
	if err != nil {
		openai.WriteError(w, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Failed to replay cached response"))
		return http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(raw); err != nil {
		log.Info("failed to write cached response", slog.Any("err", err))
		return statusClientClosed
	}
	return http.StatusOK
}

// writeReplay replays a complete response as SSE (DESIGN.md §16.7); the usage chunk is still sent only if the client asked for it.
func (h *ChatHandler) writeReplay(w http.ResponseWriter, log *slog.Logger, resp *openai.ChatCompletionResponse, wantUsage bool, start time.Time) result {
	var res result
	pieces, err := cache.Replay(resp, newCompletionID(), time.Now().Unix(), wantUsage)
	if err != nil {
		openai.WriteError(w, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Failed to replay cached response"))
		res.status = http.StatusInternalServerError
		return res
	}
	sse := newSSEWriter(w, h.opts.StreamWriteTimeout)
	defer sse.close()
	sse.start()
	for i, p := range pieces {
		if err := sse.writeData(p); err != nil {
			log.Info("failed to write replayed chunk, client likely gone", slog.Any("err", err))
			res.status = statusClientClosed
			return res
		}
		if i == 0 {
			res.ttft = time.Since(start)
		}
		var c openai.ChatCompletionChunk
		if res.firstContent == 0 && json.Unmarshal(p, &c) == nil && hasAnswer(&c) {
			res.firstContent = time.Since(start)
		}
		res.chunks++
	}
	if err := sse.writeDone(); err != nil {
		log.Info("failed to write [DONE]", slog.Any("err", err))
	}
	res.status = http.StatusOK
	return res
}

// storeIfReusable handles the result of an upstream call: a successful response from the primary target records the version; a complete, cacheable response from the primary target
// is written to the cache (asynchronously) and may be handed to singleflight waiters. Fallback responses are not cached (DESIGN.md §16.3).
func (h *ChatHandler) storeIfReusable(ctx context.Context, cc *cacheCtx, resp *openai.ChatCompletionResponse, rep *router.Report, err error) bool {
	if err != nil || resp == nil || rep == nil || rep.Served == nil || rep.Served.ID() != cc.primary.ID() {
		return false
	}
	h.opts.Cache.ObserveVersion(ctx, cc.primary.ID(), resp)
	if !cache.Cacheable(resp) {
		return false
	}
	h.opts.Cache.Put(cc.lookup, resp, cc.primary.Provider, cc.primary.Model, cc.vec)
	return true
}

type unaryOutcome struct {
	resp *openai.ChatCompletionResponse
	rep  *router.Report
	err  error
}

// unaryCall performs a non-streaming call; with a cache context it goes through singleflight (DESIGN.md §16.8):
// the leader calls upstream on a context detached from the request and is cancelled only once all waiters have left; waiters reuse a reusable result,
// and when the result is not reusable (error, fallback, not cacheable) each calls upstream itself. coalesced reports that the result came from another request.
func (h *ChatHandler) unaryCall(r *http.Request, call router.Call, cc *cacheCtx) (*openai.ChatCompletionResponse, *router.Report, error, bool) {
	exec := h.opts.Executor
	if cc == nil {
		resp, rep, err := exec.Unary(r.Context(), call)
		return resp, rep, err, false
	}
	g := h.opts.Cache.Group()
	f, leader := g.Join(cc.lookup.Material.Key)
	if !leader {
		waitStart := time.Now()
		out, err := g.Wait(r.Context(), f, 0)
		if err == nil && out.Reusable {
			return out.Resp, coalescedReport(cc, time.Since(waitStart)), nil, true
		}
		if r.Context().Err() != nil {
			return nil, &router.Report{}, r.Context().Err(), false
		}
		resp, rep, err := exec.Unary(r.Context(), call)
		h.storeIfReusable(r.Context(), cc, resp, rep, err)
		return resp, rep, err, false
	}
	dctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	g.Detach(f, cancel)
	go func() {
		defer cancel()
		resp, rep, err := exec.Unary(dctx, call)
		reusable := h.storeIfReusable(dctx, cc, resp, rep, err)
		g.Publish(f, cache.Outcome{Resp: resp, Reusable: reusable, Private: unaryOutcome{resp, rep, err}})
	}()
	out, err := g.Wait(r.Context(), f, 0)
	if err != nil {
		return nil, &router.Report{Stage: router.StageAwaitingOutput}, err, false
	}
	o := out.Private.(unaryOutcome)
	return o.resp, o.rep, o.err, false
}

// coalescedReport is the executor report for a coalesced request: served by the primary target; time spent waiting for the leader counts as upstream time (not gateway processing time).
func coalescedReport(cc *cacheCtx, waited time.Duration) *router.Report {
	return &router.Report{Served: &cc.primary, Provider: cc.primary.Provider, UpstreamTime: waited}
}
