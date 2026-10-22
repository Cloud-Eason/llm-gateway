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

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
	"github.com/Cloud-Eason/llm-gateway/internal/provider"
	"github.com/Cloud-Eason/llm-gateway/internal/ratelimit"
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
	status int
	usage  *openai.Usage
	ttft   time.Duration
	stage  stage // 对账用：请求进行到了哪一步
	chunks int   // 已转发给客户端的 chunk 数
}

// upstreamKeyID 是 Phase 3 中每个 provider 唯一的上游 key 的 ID；Phase 4 由 Key 池提供。
const upstreamKeyID = "0"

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

	// TODO(phase4): 熔断器判断 + 按 route.Targets 顺序 fallback（编排逻辑放在 internal/router）。
	target := route.Targets[0]
	p, ok := h.opts.Providers.Get(target.Provider)
	if !ok {
		openai.WriteError(w, openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Provider is not registered"))
		rec.Status = http.StatusInternalServerError
		return
	}
	rec.Provider = p.Name()

	log := observability.LoggerFrom(r.Context()).With(
		slog.String("model", req.Model),
		slog.String("provider", p.Name()),
		slog.String("upstream_model", target.Model),
		slog.Bool("stream", req.Stream),
	)
	w.Header().Set(HeaderProvider, p.Name())
	w.Header().Set(HeaderUpstreamModel, target.Model)

	lease, err := h.opts.AcquireUpstream(r.Context(), p.Name(), upstreamKeyID, reserved)
	if err != nil {
		res.status = statusClientClosed
		if errors.Is(err, ratelimit.ErrUpstreamBusy) {
			e := upstreamBusyError()
			openai.WriteError(w, e)
			res.status = e.Status
		}
		rec.Status = res.status
		return
	}
	defer func() { lease.Settle(actualUsage(res, promptEst, reserved)) }()

	upReq, err := req.WithModel(target.Model).WithDefaults(target.Params)
	if err != nil {
		e := openai.NewHTTPError(http.StatusInternalServerError, openai.ErrTypeAPI, "internal_error", "Failed to apply target parameters")
		openai.WriteError(w, e)
		res.status, rec.Status = e.Status, e.Status
		return
	}
	if req.Stream {
		wantUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage
		res = h.serveStream(w, r, log, p, target.Timeouts, upReq, wantUsage, start)
	} else {
		res = h.serveUnary(w, r, log, p, target.Timeouts, upReq, start)
	}
	rec.Status, rec.TTFT = res.status, res.ttft
	if res.usage != nil {
		rec.PromptTokens, rec.CompletionTokens = res.usage.PromptTokens, res.usage.CompletionTokens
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

func (h *ChatHandler) serveUnary(w http.ResponseWriter, r *http.Request, log *slog.Logger, p provider.Provider,
	to router.Timeouts, req *openai.ChatCompletionRequest, start time.Time) result {

	ctx, cancel := withTimeoutCause(r.Context(), to.Total, errTotalTimeout)
	defer cancel()

	resp, err := p.ChatCompletion(ctx, req)
	if err != nil {
		return result{status: h.fail(w, r, ctx, log, err), stage: failedStage(r, ctx, err)}
	}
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
	res := result{status: http.StatusOK, usage: resp.Usage, stage: stageComplete}
	if _, err := w.Write(resp.Raw); err != nil {
		log.Info("failed to write response to client", slog.Any("err", err))
		res.status = statusClientClosed
		return res
	}
	logCompletion(log, resp.Usage, start, 0, 0)
	return res
}

func (h *ChatHandler) serveStream(w http.ResponseWriter, r *http.Request, log *slog.Logger, p provider.Provider,
	to router.Timeouts, req *openai.ChatCompletionRequest, wantUsage bool, start time.Time) result {

	// context 结构：r.Context()（客户端断开即取消）
	//   └─ WithCancelCause（TTFT / 空闲计时器分别用 errTTFTTimeout / errIdleTimeout 取消它）
	//        └─ WithTimeoutCause（总超时，原因 errTotalTimeout）
	// 任何一层取消都会传到上游 HTTP 请求，立即断开上游连接，不再浪费 token。
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	ctx, cancelTotal := withTimeoutCause(ctx, to.Total, errTotalTimeout)
	defer cancelTotal()

	var ttftTimer *time.Timer
	if to.TTFT > 0 {
		ttftTimer = time.AfterFunc(to.TTFT, func() { cancel(errTTFTTimeout) })
		defer ttftTimer.Stop()
	}
	// 空闲计时器只覆盖"等待上游下一个 chunk"的时间：每次 Recv 前启动、返回后立即停表，
	// 写客户端的耗时由 StreamWriteTimeout 单独约束，慢客户端不会被误判为上游卡住。
	// 注意上游的 SSE 注释（": keep-alive"）在 Recv 内部被跳过，不会重置计时器。
	var idleTimer *time.Timer
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()

	stream, err := p.ChatCompletionStream(ctx, req)
	if err != nil {
		return result{status: h.fail(w, r, ctx, log, err), stage: failedStage(r, ctx, err)}
	}
	defer stream.Close()

	sse := newSSEWriter(w, h.opts.StreamWriteTimeout)
	defer sse.close()

	var (
		started bool
		res     result
	)
	for {
		if started && to.Idle > 0 {
			if idleTimer == nil {
				idleTimer = time.AfterFunc(to.Idle, func() { cancel(errIdleTimeout) })
			} else {
				idleTimer.Reset(to.Idle)
			}
		}
		chunk, err := stream.Recv()
		if idleTimer != nil && !idleTimer.Stop() && err == nil {
			// 计时器已经触发（chunk 恰好卡在超时边界到达）：ctx 已被取消，统一按空闲超时处理。
			chunk, err = nil, context.Cause(ctx)
		}
		if errors.Is(err, io.EOF) {
			if !started {
				res.status = h.fail(w, r, ctx, log, &provider.UpstreamError{Provider: p.Name(), Kind: provider.KindProtocol, Message: "upstream stream ended without any chunk"})
				return res
			}
			if err := sse.writeDone(); err != nil {
				log.Info("failed to write [DONE]", slog.Any("err", err))
			}
			logCompletion(log, res.usage, start, res.ttft, res.chunks)
			res.status, res.stage = http.StatusOK, stageComplete
			return res
		}
		if err != nil {
			if !started {
				// 还没向客户端写过任何字节：可以返回正常的 HTTP 错误（Phase 4 在这里 fallback）。
				res.status, res.stage = h.fail(w, r, ctx, log, err), failedStage(r, ctx, err)
				return res
			}
			res.stage = stagePartial
			if r.Context().Err() != nil {
				log.Info("client disconnected mid-stream, upstream canceled", slog.Int("chunks_sent", res.chunks))
				res.status = statusClientClosed
				return res
			}
			herr := toHTTPError(ctx, err)
			log.Warn("upstream failed mid-stream", slog.Int("chunks_sent", res.chunks), slog.String("code", herr.Code), slog.Any("err", err))
			_ = sse.writeError(herr)
			res.status = herr.Status
			return res
		}

		if !started {
			if ttftTimer != nil && !ttftTimer.Stop() {
				// 计时器已经触发（首 token 恰好卡在超时边界到达）：统一按超时处理，保证语义确定。
				res.status, res.stage = h.fail(w, r, ctx, log, context.Cause(ctx)), stageAwaitingOutput
				return res
			}
			started = true
			res.ttft = time.Since(start)
			sse.start()
		}
		if chunk.Usage != nil {
			res.usage = chunk.Usage
		}
		if chunk.IsUsageOnly() && !wantUsage {
			// 网关为了计量总是向上游要 usage；客户端没要就不转发，
			// 避免老版本 SDK 访问 choices[0] 时因空数组崩溃。
			continue
		}
		if err := sse.writeData(chunk.Raw); err != nil {
			log.Info("failed to write chunk, client likely gone", slog.Int("chunks_sent", res.chunks), slog.Any("err", err))
			res.status, res.stage = statusClientClosed, stagePartial
			return res
		}
		res.chunks++
	}
}

// statusClientClosed 沿用 Nginx 的 499：客户端在响应完成前断开。
const statusClientClosed = 499

// fail 处理"尚未向客户端写出任何内容"时的错误，返回用于指标的状态码。
func (h *ChatHandler) fail(w http.ResponseWriter, r *http.Request, ctx context.Context, log *slog.Logger, err error) int {
	if r.Context().Err() != nil {
		// 客户端已经断开，写什么都没意义；访问日志会记为 499。
		log.Info("client disconnected before response", slog.Any("err", err))
		return statusClientClosed
	}
	herr := toHTTPError(ctx, err)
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
