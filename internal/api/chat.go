package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

// ChatHandler 处理 POST /v1/chat/completions。
//
// 请求链路（Phase 1）：解析 → 解析模型别名 → 选择目标 → 调用上游 → 透传响应。
// 后续阶段会在"选择目标"前插入认证、限流、缓存，在"调用上游"处包上熔断/重试/fallback。
type ChatHandler struct {
	opts Options
}

// result 是一次上游调用的最终结果，用于上报指标。
type result struct {
	status   int
	usage    *openai.Usage
	ttft     time.Duration
	stage    router.Stage // 对账用：请求进行到了哪一步
	chunks   int          // 已转发给客户端的 chunk 数
	provider string       // 最后尝试的 provider（指标用）

	firstContent time.Duration // 第一个正文 chunk（content / tool_calls）写出的时间
	timing       timing
	// coalesced 表示结果来自另一个进行中的相同请求（singleflight），sharedResp 是那个结果。
	coalesced  bool
	sharedResp *openai.ChatCompletionResponse
	report     *router.Report // 流式：编排报告（判断是否由首选目标服务）
}

// timing 是耗时拆分（DESIGN.md §15.2），来自编排器的 Report，流式的上游耗时在流结束时补上。
type timing struct {
	upstream, queueWait, backoffWait time.Duration
	recovered                        string
}

func timingOf(rep *router.Report) timing {
	return timing{upstream: rep.UpstreamTime, queueWait: rep.QueueWait, backoffWait: rep.BackoffWait, recovered: rep.Recovered}
}

func (h *ChatHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := observability.ChatRecord{Model: observability.UnknownLabel, Provider: observability.UnknownLabel}
	defer func() {
		rec.Duration = time.Since(start)
		h.opts.Metrics.ObserveChat(rec)
	}()

	req, herr := h.decode(w, r)
	if herr != nil {
		openai.WriteError(w, herr)
		rec.Status = herr.Status
		return
	}
	rec.Stream = req.Stream

	route, ok := h.opts.Router.Resolve(req.Model)
	if !ok {
		e := openai.NewHTTPError(http.StatusNotFound, openai.ErrTypeInvalidRequest, "model_not_found",
			fmt.Sprintf("The model %q does not exist or you do not have access to it", req.Model))
		e.Param = "model"
		openai.WriteError(w, e)
		rec.Status = e.Status
		return
	}
	rec.Model = route.Alias
	principal := principalOrFail(w, r)
	if principal == nil {
		rec.Status = http.StatusInternalServerError
		return
	}
	if !principal.CanUse(route.Alias) {
		e := openai.NewHTTPError(http.StatusForbidden, openai.ErrTypePermission, "model_not_allowed",
			fmt.Sprintf("This API key is not allowed to use model %q", route.Alias))
		e.Param = "model"
		openai.WriteError(w, e)
		h.opts.Metrics.AuthRequests.WithLabelValues("forbidden_model").Inc()
		rec.Status = e.Status
		return
	}
	// 响应缓存（DESIGN.md §16）：命中时只扣 RPM，直接回放，不经过 TPM 预扣与编排器。
	cc := h.lookupCache(r, w, req, route, principal)
	if cc != nil && cc.hit != nil {
		h.serveHit(w, r, req, principal, cc, start, &rec)
		return
	}

	// 用户侧限流：RPM + TPM 预扣 + 配额检查，全过或全不过（DESIGN.md §11.1）。
	promptEst := int64(h.opts.Estimator.Prompt(req.Messages))
	defaultMax := h.opts.DefaultMaxTokens
	if route.DefaultMaxTokens > 0 {
		defaultMax = route.DefaultMaxTokens
	}
	maxOut := int64(outputCap(req, route.MaxOutputTokens, defaultMax))
	reserved := promptEst + maxOut
	decision, settler := h.opts.Reserve(r.Context(), principal.KeyID, limitsOf(principal), reserved)
	decision.WriteHeaders(w.Header())
	if !decision.Allowed {
		e := rateLimitError(decision, promptEst, maxOut)
		openai.WriteError(w, e)
		rec.Status = e.Status
		return
	}
	// 从这里开始，所有返回路径都要对账；res 在下面的上游调用中被填充。
	var res result
	defer func() { settler.Settle(actualUsage(res, promptEst, reserved)) }()

	// 能力匹配、熔断、选 key、上游名额、重试、fallback 都在编排器里（DESIGN.md §14）。
	call := router.Call{Route: route, Request: req, PromptEstimate: promptEst, Reserved: reserved}
	log := observability.LoggerFrom(r.Context()).With(slog.String("model", req.Model), slog.Bool("stream", req.Stream))
	if req.Stream {
		wantUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage
		res = h.serveStream(w, r, log, call, wantUsage, start, cc)
	} else {
		res = h.serveUnary(w, r, log, call, start, cc)
	}
	if res.coalesced {
		// 由进行中的相同请求服务：没有花上游 token（对账为 0，§16.8），按命中统计节省。
		rec.CacheHit = "coalesced"
		h.opts.Metrics.CacheCoalesced.WithLabelValues(route.Alias).Inc()
		h.recordSaved(route.Alias, cc.primary, res.sharedResp)
	}
	if res.provider != "" {
		rec.Provider = res.provider
	}
	rec.Status, rec.TTFT, rec.FirstContent = res.status, res.ttft, res.firstContent
	rec.Upstream, rec.QueueWait, rec.BackoffWait = res.timing.upstream, res.timing.queueWait, res.timing.backoffWait
	if res.status < 400 {
		rec.Recovered = res.timing.recovered
	}
	if res.usage != nil && !res.coalesced {
		rec.PromptTokens, rec.CompletionTokens = res.usage.PromptTokens, res.usage.CompletionTokens
	}
}

// writeRouting 写出路由响应头：最终服务的目标、是否 fallback；每次尝试的记录默认只进访问日志，
// 开启 server.expose_attempts_header 后才写进响应头（它暴露上游拓扑与 key 编号）。
func (h *ChatHandler) writeRouting(w http.ResponseWriter, r *http.Request, rep *router.Report) {
	if info := observability.RequestInfoFrom(r.Context()); info != nil && len(rep.Attempts) > 0 {
		info.Attempts, info.Fallback = rep.AttemptsHeader(), rep.Fallback
	}
	hdr := w.Header()
	if rep.Served != nil {
		hdr.Set(HeaderProvider, rep.Served.Provider)
		hdr.Set(HeaderUpstreamModel, rep.Served.Model)
	}
	if rep.Fallback {
		hdr.Set(HeaderFallback, "1")
	}
	if h.opts.ExposeAttempts && len(rep.Attempts) > 0 {
		hdr.Set(HeaderAttempts, rep.AttemptsHeader())
	}
}

func (h *ChatHandler) decode(w http.ResponseWriter, r *http.Request) (*openai.ChatCompletionRequest, *openai.HTTPError) {
	// 只给"读请求体"这一步设读超时，读完立即清除。不用 http.Server.ReadTimeout，
	// 因为它是连接级的，可能波及请求处理期间（长时间流式响应）对客户端断开的检测。
	if h.opts.BodyReadTimeout > 0 {
		rc := http.NewResponseController(w)
		if err := rc.SetReadDeadline(time.Now().Add(h.opts.BodyReadTimeout)); err == nil {
			defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
		}
	}
	body := http.MaxBytesReader(w, r.Body, h.opts.MaxBodyBytes)

	var req openai.ChatCompletionRequest
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		var mbe *http.MaxBytesError
		var ne net.Error
		switch {
		case errors.As(err, &mbe):
			return nil, openai.NewHTTPError(http.StatusRequestEntityTooLarge, openai.ErrTypeInvalidRequest, "request_too_large",
				fmt.Sprintf("Request body exceeds %d bytes", mbe.Limit))
		case errors.As(err, &ne) && ne.Timeout():
			return nil, openai.NewHTTPError(http.StatusRequestTimeout, openai.ErrTypeInvalidRequest, "request_timeout", "Timed out reading request body")
		default:
			return nil, openai.NewHTTPError(http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_json", "Invalid JSON body: "+err.Error())
		}
	}
	if herr := validate(&req); herr != nil {
		return nil, herr
	}
	return &req, nil
}

func validate(req *openai.ChatCompletionRequest) *openai.HTTPError {
	invalid := func(param, msg string) *openai.HTTPError {
		e := openai.NewHTTPError(http.StatusBadRequest, openai.ErrTypeInvalidRequest, "invalid_value", msg)
		e.Param = param
		return e
	}
	if req.Model == "" {
		return invalid("model", "model is required")
	}
	if len(req.Messages) == 0 {
		return invalid("messages", "messages must be a non-empty array")
	}
	for i, m := range req.Messages {
		if m.Role == "" {
			return invalid(fmt.Sprintf("messages[%d].role", i), "role is required")
		}
	}
	if req.MaxTokens != nil && *req.MaxTokens <= 0 {
		return invalid("max_tokens", "max_tokens must be a positive integer")
	}
	return nil
}

func (h *ChatHandler) serveUnary(w http.ResponseWriter, r *http.Request, log *slog.Logger, call router.Call, start time.Time, cc *cacheCtx) result {
	resp, rep, err, coalesced := h.unaryCall(r, call, cc)
	h.writeRouting(w, r, rep)
	res := result{provider: rep.Provider, timing: timingOf(rep), coalesced: coalesced}
	if coalesced {
		w.Header().Set(cache.HeaderCache, cacheCoalesced)
		res.sharedResp = resp
		res.status = h.writeCachedJSON(w, log, resp)
		return res
	}
	if err != nil {
		res.status, res.stage = h.fail(w, r, log, err), rep.Stage
		return res
	}
	log = log.With(slog.String("provider", rep.Served.Provider), slog.String("upstream_model", rep.Served.Model))
	sse := newSSEWriter(w, h.opts.StreamWriteTimeout) // 复用其写超时管理
	defer sse.close()
	if h.opts.StreamWriteTimeout > 0 {
		if err := sse.rc.SetWriteDeadline(time.Now().Add(h.opts.StreamWriteTimeout)); err == nil {
			sse.deadlineSet = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	// 上游已经产生了 token，即使写给客户端失败也要计入用量。
	res.status, res.usage, res.stage = http.StatusOK, resp.Usage, router.StageComplete
	if _, err := w.Write(resp.Raw); err != nil {
		log.Info("failed to write response to client", slog.Any("err", err))
		res.status = statusClientClosed
		return res
	}
	logCompletion(log, resp.Usage, start, 0, 0)
	return res
}

// serveStream 转发流式响应。编排器在拿到首个 chunk（提交点）时才返回：在此之前的失败
// 已经在编排器里重试或 fallback 过，这里只会收到最终错误，仍然可以返回正常的 HTTP 错误。
func (h *ChatHandler) serveStream(w http.ResponseWriter, r *http.Request, log *slog.Logger, call router.Call,
	wantUsage bool, start time.Time, cc *cacheCtx) (res result) {

	// singleflight（DESIGN.md §16.8）：有进行中的相同请求时等待它完成后回放（最多等首选目标的 TTFT 超时）；
	// 没有时自己成为 leader，边转发边拼装，结束时把结果分发给等待者并写缓存。
	var asm *cache.Assembler
	if cc != nil {
		g := h.opts.Cache.Group()
		f, leader := g.Join(cc.lookup.Material.Key)
		if !leader {
			waitStart := time.Now()
			out, err := g.Wait(r.Context(), f, cc.primary.Timeouts.TTFT)
			if err == nil && out.Reusable {
				w.Header().Set(cache.HeaderCache, cacheCoalesced)
				h.writeRouting(w, r, coalescedReport(cc, time.Since(waitStart)))
				res = h.writeReplay(w, log, out.Resp, wantUsage, start)
				res.provider, res.coalesced, res.sharedResp = cc.primary.Provider, true, out.Resp
				res.timing = timingOf(coalescedReport(cc, time.Since(waitStart)))
				return res
			}
			if r.Context().Err() != nil {
				res.status = statusClientClosed
				return res
			}
			// 等待超时或 leader 的结果不可复用：自己调用上游（不再登记为 leader）。
		} else {
			asm = cache.NewAssembler()
			var published cache.Outcome
			defer func() { g.Publish(f, published) }()
			defer func() {
				if res.status != http.StatusOK || res.stage != router.StageComplete {
					return // 错误、不完整的流不缓存、不分发（§16.6）
				}
				resp, err := asm.Response()
				if err == nil {
					published = cache.Outcome{Resp: resp, Reusable: h.storeIfReusable(r.Context(), cc, resp, res.report, nil)}
				}
			}()
		}
	}

	sess, rep, err := h.opts.Executor.Stream(r.Context(), call)
	res.report = rep
	h.writeRouting(w, r, rep)
	res.provider, res.timing = rep.Provider, timingOf(rep)
	if err != nil {
		res.status, res.stage = h.fail(w, r, log, err), rep.Stage
		return res
	}
	// 上游名额在整个流结束时才归还，并按实际用量对账；成功那次尝试的上游耗时在这里补上。
	defer func() {
		sess.Close(actualUsage(res, call.PromptEstimate, call.Reserved))
		res.timing.upstream += time.Since(sess.Started)
	}()
	log = log.With(slog.String("provider", rep.Served.Provider), slog.String("upstream_model", rep.Served.Model))

	// 空闲计时器只覆盖"等待上游下一个 chunk"的时间：每次 Recv 前启动、返回后立即停表，
	// 写客户端的耗时由 StreamWriteTimeout 单独约束，慢客户端不会被误判为上游卡住。
	// 注意上游的 SSE 注释（": keep-alive"）在 Recv 内部被跳过，不会重置计时器。
	idle := rep.Served.Timeouts.Idle
	var idleTimer *time.Timer
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()

	sse := newSSEWriter(w, h.opts.StreamWriteTimeout)
	defer sse.close()
	sse.start()
	res.ttft, res.stage = time.Since(start), router.StagePartial

	chunk := sess.First
	for {
		if chunk.Usage != nil {
			res.usage = chunk.Usage
		}
		if asm != nil {
			asm.Add(chunk)
		}
		// 网关为了计量总是向上游要 usage；客户端没要就不转发，
		// 避免老版本 SDK 访问 choices[0] 时因空数组崩溃。
		if !chunk.IsUsageOnly() || wantUsage {
			if err := sse.writeData(chunk.Raw); err != nil {
				log.Info("failed to write chunk, client likely gone", slog.Int("chunks_sent", res.chunks), slog.Any("err", err))
				res.status = statusClientClosed
				return res
			}
			res.chunks++
			if res.firstContent == 0 && hasAnswer(chunk) {
				res.firstContent = time.Since(start)
			}
		}

		if idle > 0 {
			if idleTimer == nil {
				idleTimer = time.AfterFunc(idle, func() { sess.Cancel(errIdleTimeout) })
			} else {
				idleTimer.Reset(idle)
			}
		}
		chunk, err = sess.Recv()
		if idleTimer != nil && !idleTimer.Stop() && err == nil {
			// 计时器已经触发（chunk 恰好卡在超时边界到达）：上游 context 已被取消，统一按空闲超时处理。
			chunk, err = nil, context.Cause(sess.Context())
		}
		if errors.Is(err, io.EOF) {
			if err := sse.writeDone(); err != nil {
				log.Info("failed to write [DONE]", slog.Any("err", err))
			}
			logCompletion(log, res.usage, start, res.ttft, res.chunks)
			res.status, res.stage = http.StatusOK, router.StageComplete
			return res
		}
		if err != nil {
			if r.Context().Err() != nil {
				log.Info("client disconnected mid-stream, upstream canceled", slog.Int("chunks_sent", res.chunks))
				res.status = statusClientClosed
				return res
			}
			// 已经向客户端写出过数据：不能再 fallback，只能以 error 事件结束；熔断器追加一次失败。
			sess.MidStreamFailure()
			herr := toHTTPError(sess.Context(), err)
			log.Warn("upstream failed mid-stream", slog.Int("chunks_sent", res.chunks), slog.String("code", herr.Code), slog.Any("err", err))
			_ = sse.writeError(herr)
			res.status = herr.Status
			return res
		}
	}
}

// statusClientClosed 沿用 Nginx 的 499：客户端在响应完成前断开。
const statusClientClosed = 499

// fail 处理"尚未向客户端写出任何内容"时的错误，返回用于指标的状态码。
func (h *ChatHandler) fail(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) int {
	if r.Context().Err() != nil {
		// 客户端已经断开，写什么都没意义；访问日志会记为 499。
		log.Info("client disconnected before response", slog.Any("err", err))
		return statusClientClosed
	}
	herr := toHTTPError(nil, err)
	log.Warn("chat completion failed", slog.Int("status", herr.Status), slog.String("code", herr.Code), slog.Any("err", err))
	openai.WriteError(w, herr)
	return herr.Status
}

func logCompletion(log *slog.Logger, usage *openai.Usage, start time.Time, ttft time.Duration, chunks int) {
	attrs := []any{slog.Float64("duration_ms", ms(time.Since(start)))}
	if ttft > 0 {
		attrs = append(attrs, slog.Float64("ttft_ms", ms(ttft)), slog.Int("chunks", chunks))
	}
	if usage != nil {
		attrs = append(attrs,
			slog.Int("prompt_tokens", usage.PromptTokens),
			slog.Int("completion_tokens", usage.CompletionTokens))
	}
	log.Info("chat completion finished", attrs...)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// hasAnswer 判断 chunk 是否包含回答本身（正文或工具调用），而不是角色、推理过程或用量。
func hasAnswer(c *openai.ChatCompletionChunk) bool {
	for _, ch := range c.Choices {
		if ch.Delta.Content != "" || len(ch.Delta.ToolCalls) > 0 {
			return true
		}
	}
	return false
}
