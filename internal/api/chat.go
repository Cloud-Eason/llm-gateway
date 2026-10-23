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

// ChatHandler handles POST /v1/chat/completions.
//
// Request path (Phase 1): parse → resolve model alias → select target → call upstream → pass the response through.
// Later phases insert auth, rate limiting, and caching before "select target", and wrap "call upstream" with circuit breaking/retries/fallback.
type ChatHandler struct {
	opts Options
}

// result is the final outcome of an upstream call, used for metrics.
type result struct {
	status   int
	usage    *openai.Usage
	ttft     time.Duration
	stage    router.Stage // for settlement: how far the request got
	chunks   int          // number of chunks forwarded to the client
	provider string       // provider of the last attempt (for metrics)
	errCode  string       // error code returned to the client, for metering

	firstContent time.Duration // time the first content chunk (content / tool_calls) was written
	timing       timing
	// coalesced means the result came from an identical in-flight request (singleflight); sharedResp is that result.
	coalesced  bool
	sharedResp *openai.ChatCompletionResponse
	report     *router.Report // streaming: executor report (whether the primary target served it)
}

// timing is the latency breakdown (DESIGN.md §15.2), taken from the executor's Report; for streaming, upstream time is filled in when the stream ends.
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
	// Response cache (DESIGN.md §16): a hit only charges RPM and is replayed directly, bypassing the TPM reservation and the executor.
	cc := h.lookupCache(r, w, req, route, principal)
	if cc != nil && cc.hit != nil {
		if h.serveHit(w, r, req, principal, cc, start, &rec) {
			h.meterHit(r, principal, route.Alias, req.Stream, start, rec.Status, rec.TTFT, cc)
		}
		return
	}

	// User-side rate limiting: RPM + TPM reservation + quota check, all or nothing (DESIGN.md §11.1).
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
	// From here on, every return path must settle and be metered; res is filled in by the upstream call below.
	// Defers run last-in first-out: settlement first, then the usage event (DESIGN.md §17.1).
	var res result
	defer func() { h.meterRequest(r, principal, route.Alias, req.Stream, start, res, promptEst, reserved, cc) }()
	defer func() { settler.Settle(actualUsage(res, promptEst, reserved)) }()

	// Capability matching, circuit breaking, key selection, upstream slots, retries, and fallback all live in the executor (DESIGN.md §14).
	call := router.Call{Route: route, Request: req, PromptEstimate: promptEst, Reserved: reserved}
	log := observability.LoggerFrom(r.Context()).With(slog.String("model", req.Model), slog.Bool("stream", req.Stream))
	if req.Stream {
		wantUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage
		res = h.serveStream(w, r, log, call, wantUsage, start, cc)
	} else {
		res = h.serveUnary(w, r, log, call, start, cc)
	}
	if res.coalesced {
		// Served by an identical in-flight request: no upstream tokens spent (settles to 0, §16.8); savings are recorded as for a hit.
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

// writeRouting writes the routing response headers: the target that ultimately served the request and whether it was a fallback; the per-attempt record goes only to the access log by default,
// and is written to a response header only with server.expose_attempts_header enabled (it exposes upstream topology and key ids).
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
	// Set a read deadline only for "reading the request body", cleared right after. Not http.Server.ReadTimeout,
	// because that is connection-level and may interfere with detecting client disconnects during request handling (long streaming responses).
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
	res := result{provider: rep.Provider, timing: timingOf(rep), coalesced: coalesced, report: rep}
	if coalesced {
		w.Header().Set(cache.HeaderCache, cacheCoalesced)
		res.sharedResp = resp
		res.status = h.writeCachedJSON(w, log, resp)
		return res
	}
	if err != nil {
		res.status, res.errCode = h.fail(w, r, log, err)
		res.stage = rep.Stage
		return res
	}
	log = log.With(slog.String("provider", rep.Served.Provider), slog.String("upstream_model", rep.Served.Model))
	sse := newSSEWriter(w, h.opts.StreamWriteTimeout) // reuse its write-deadline management
	defer sse.close()
	if h.opts.StreamWriteTimeout > 0 {
		if err := sse.rc.SetWriteDeadline(time.Now().Add(h.opts.StreamWriteTimeout)); err == nil {
			sse.deadlineSet = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	// Upstream has already produced tokens; count the usage even if writing to the client fails.
	res.status, res.usage, res.stage = http.StatusOK, resp.Usage, router.StageComplete
	if _, err := w.Write(resp.Raw); err != nil {
		log.Info("failed to write response to client", slog.Any("err", err))
		res.status = statusClientClosed
		return res
	}
	logCompletion(log, resp.Usage, start, 0, 0)
	return res
}

// serveStream forwards a streaming response. The executor returns only once it has the first chunk (commit point): failures before that
// were already retried or fell back inside the executor, so here we only see the final error and can still return a normal HTTP error.
func (h *ChatHandler) serveStream(w http.ResponseWriter, r *http.Request, log *slog.Logger, call router.Call,
	wantUsage bool, start time.Time, cc *cacheCtx) (res result) {

	// singleflight (DESIGN.md §16.8): if an identical request is in flight, wait for it to finish and replay (waiting at most the primary target's TTFT timeout);
	// otherwise become the leader, assemble while forwarding, and at the end hand the result to waiters and write the cache.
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
			// Wait timed out or the leader's result isn't reusable: call upstream ourselves (without registering as leader again).
		} else {
			asm = cache.NewAssembler()
			var published cache.Outcome
			defer func() { g.Publish(f, published) }()
			defer func() {
				if res.status != http.StatusOK || res.stage != router.StageComplete {
					return // errors and incomplete streams are neither cached nor shared (§16.6)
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
		res.status, res.errCode = h.fail(w, r, log, err)
		res.stage = rep.Stage
		return res
	}
	// The upstream slot is returned only when the whole stream ends, and settlement uses actual usage; the successful attempt's upstream time is filled in here.
	defer func() {
		sess.Close(actualUsage(res, call.PromptEstimate, call.Reserved))
		res.timing.upstream += time.Since(sess.Started)
	}()
	log = log.With(slog.String("provider", rep.Served.Provider), slog.String("upstream_model", rep.Served.Model))

	// The idle timer covers only the time "waiting for upstream's next chunk": started before each Recv and stopped right after it returns.
	// Time spent writing to the client is bounded separately by StreamWriteTimeout, so a slow client isn't mistaken for a stalled upstream.
	// Note that upstream SSE comments (": keep-alive") are skipped inside Recv and don't reset the timer.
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
		// The gateway always asks upstream for usage for metering; if the client didn't ask, don't forward it,
		// so older SDKs don't crash on an empty choices array when accessing choices[0].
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
			// The timer has already fired (the chunk arrived right at the timeout boundary): the upstream context is already cancelled, so treat it uniformly as an idle timeout.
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
			// Data has already been written to the client: fallback is no longer possible, so end with an error event; record one more failure on the circuit breaker.
			sess.MidStreamFailure()
			herr := toHTTPError(sess.Context(), err)
			log.Warn("upstream failed mid-stream", slog.Int("chunks_sent", res.chunks), slog.String("code", herr.Code), slog.Any("err", err))
			_ = sse.writeError(herr)
			res.status, res.errCode = herr.Status, herr.Code
			return res
		}
	}
}

// statusClientClosed borrows Nginx's 499: the client disconnected before the response completed.
const statusClientClosed = 499

// fail handles errors when "nothing has been written to the client yet", returning the status code and error code used for metrics and metering.
func (h *ChatHandler) fail(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) (int, string) {
	if r.Context().Err() != nil {
		// The client has already disconnected; writing anything is pointless. The access log records it as 499.
		log.Info("client disconnected before response", slog.Any("err", err))
		return statusClientClosed, "client_closed"
	}
	herr := toHTTPError(nil, err)
	log.Warn("chat completion failed", slog.Int("status", herr.Status), slog.String("code", herr.Code), slog.Any("err", err))
	openai.WriteError(w, herr)
	return herr.Status, herr.Code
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

// hasAnswer reports whether a chunk carries the answer itself (content or tool calls), rather than a role, reasoning, or usage.
func hasAnswer(c *openai.ChatCompletionChunk) bool {
	for _, ch := range c.Choices {
		if ch.Delta.Content != "" || len(ch.Delta.ToolCalls) > 0 {
			return true
		}
	}
	return false
}
