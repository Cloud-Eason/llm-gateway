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

// X-Gateway-Cache 响应头的取值。
const (
	cacheHitExact    = "HIT-EXACT"
	cacheHitSemantic = "HIT-SEMANTIC"
	cacheMiss        = "MISS"
	cacheBypass      = "BYPASS"
	cacheCoalesced   = "COALESCED" // 由进行中的相同请求（singleflight）服务，没有调用上游
)

// cacheCtx 是一个请求的缓存上下文；不满足缓存资格时为 nil。
type cacheCtx struct {
	lookup  cache.Lookup
	primary router.Target
	vec     []float32 // 语义查询时算出的 embedding，写入时复用
	hit     *cache.Hit
}

// lookupCache 判断缓存资格并查询（DESIGN.md §16.1、§16.5）。缓存只服务别名的首选目标，
// cache key 基于真正发给首选目标的请求（注入目标默认参数、删除 drop_params）。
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

// serveHit 回放一次命中：只扣 RPM（没有花上游 token，不扣 TPM 和配额）。
func (h *ChatHandler) serveHit(w http.ResponseWriter, r *http.Request, req *openai.ChatCompletionRequest,
	p *auth.Principal, cc *cacheCtx, start time.Time, rec *observability.ChatRecord) {

	d := h.opts.ReserveRequest(r.Context(), p.KeyID, limitsOf(p))
	d.WriteHeaders(w.Header())
	if !d.Allowed {
		e := rateLimitError(d, 0, 0)
		openai.WriteError(w, e)
		rec.Status = e.Status
		return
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
		return
	}
	rec.Status = h.writeCachedJSON(w, log, hit.Resp)
}

// recordSaved 记录命中（或被合并）的请求节省的 token 与成本：按原始响应的 usage 与首选目标的单价。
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

// writeCachedJSON 写出非流式的缓存响应，id 与 created 换成新的。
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

// writeReplay 按 SSE 回放一个完整的响应（DESIGN.md §16.7）；usage chunk 仍按客户端是否请求决定。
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

// storeIfReusable 处理一次上游调用的结果：首选目标的成功响应记录版本；完整、可缓存、来自首选目标的响应
// 写入缓存（异步）并可以分发给 singleflight 的等待者。fallback 的响应不缓存（DESIGN.md §16.3）。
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

// unaryCall 执行非流式调用；有缓存上下文时经过 singleflight（DESIGN.md §16.8）：
// leader 在脱离请求的 context 上调用上游，只有所有等待者都离开才取消；等待者复用可复用的结果，
// 结果不可复用（错误、fallback、不可缓存）时各自调用上游。返回值 coalesced 表示结果来自另一个请求。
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

// coalescedReport 是被合并请求的编排报告：由首选目标服务，等待 leader 的时间计为上游耗时（不是网关的处理开销）。
func coalescedReport(cc *cacheCtx, waited time.Duration) *router.Report {
	return &router.Report{Served: &cc.primary, Provider: cc.primary.Provider, UpstreamTime: waited}
}
